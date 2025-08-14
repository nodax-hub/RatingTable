from __future__ import annotations

import asyncio
import os
import re
from dataclasses import dataclass
from enum import Enum
from typing import Iterable, Optional, List, Tuple

import requests
from bs4 import BeautifulSoup, Tag

from sqlalchemy import (
    String, Integer, Boolean, create_engine, select, delete, func, UniqueConstraint
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session, sessionmaker

from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.types import Message
from apscheduler.schedulers.asyncio import AsyncIOScheduler

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass


# --------------------------- НАСТРОЙКИ ---------------------------

@dataclass(frozen=True)
class Settings:
    bot_token: str = os.getenv("BOT_TOKEN", "")
    rating_url: str = os.getenv("RATING_URL", "https://priemsamara.ru/ratings/?pk=1003&pay=budget")
    db_path: str = os.getenv("DB_PATH", "ratings.db")
    check_interval_minutes: int = int(os.getenv("CHECK_INTERVAL_MINUTES", "15"))
    tz: str = os.getenv("TZ", "Europe/Samara")

    @property
    def db_url(self) -> str:
        return f"sqlite:///{self.db_path}"


S = Settings()
if not S.bot_token:
    raise SystemExit("Не задан BOT_TOKEN")


# --------------------------- ДОМЕН ---------------------------

@dataclass(frozen=True)
class ApplicantRow:
    position: int
    code: str
    total_score: Optional[int]
    id_score: Optional[int]
    interview_score: Optional[int]
    consent: Optional[bool]
    priority: Optional[int]
    high_priority: Optional[bool]
    status: str
    considered: Optional[bool]


class Scope(Enum):
    ALL = "all"
    FIRST_PRIORITY = "first_priority"
    FIRST_PRIORITY_WITH_CONSENT = "first_priority_consent"


@dataclass(frozen=True)
class RankRecord:
    code: str
    rank_all: Optional[int]
    rank_first_priority: Optional[int]
    rank_first_priority_consent: Optional[int]


# --------------------------- ORM ---------------------------

class Base(DeclarativeBase):
    pass


class Applicant(Base):
    __tablename__ = "applicants"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    position: Mapped[int] = mapped_column(Integer, nullable=False)
    code: Mapped[str] = mapped_column(String(32), nullable=False, unique=True, index=True)

    total_score: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    id_score: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    interview_score: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    consent: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    priority: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    high_priority: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)

    status: Mapped[str] = mapped_column(String(128), nullable=False)
    considered: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)


class RankIndex(Base):
    __tablename__ = "rank_index"

    code: Mapped[str] = mapped_column(String(32), primary_key=True)
    rank_all: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    rank_first_priority: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    rank_first_priority_consent: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)


class Subscription(Base):
    """
    Подписка пользователя TG на определённый код.
    notify_* — какие изменения слать.
    last_* — последние зафиксированные ранги (для сравнения при рассылке).
    """
    __tablename__ = "subscriptions"
    __table_args__ = (UniqueConstraint("user_id", "code", name="uq_user_code"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    code: Mapped[str] = mapped_column(String(32), nullable=False, index=True)

    notify_all: Mapped[bool] = mapped_column(Boolean, default=True)
    notify_fp: Mapped[bool] = mapped_column(Boolean, default=True)
    notify_fpc: Mapped[bool] = mapped_column(Boolean, default=True)

    last_rank_all: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    last_rank_fp: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    last_rank_fpc: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)


# --------------------------- ИНФРА / ПАРСЕР ---------------------------

class HtmlFetcher:
    def __init__(self, timeout: float = 20.0, user_agent: Optional[str] = None) -> None:
        self.timeout = timeout
        self.headers = {
            "User-Agent": user_agent or (
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
            )
        }

    def get(self, url: str) -> str:
        resp = requests.get(url, headers=self.headers, timeout=self.timeout)
        resp.raise_for_status()
        if not resp.encoding:
            resp.encoding = "utf-8"
        return resp.text


class PriemSamaraTableParser:
    """
    Парсит /ratings/?pk=...&pay=budget. Строки-данные — <tr> с 10 <td>.
    Код: input[name=superServiceCode] -> button -> текст.
    """
    def parse(self, html: str) -> List[ApplicantRow]:
        soup = BeautifulSoup(html, "html.parser")
        table = soup.find("table", id="mag_table_id2")
        if not table:
            for t in soup.find_all("table", class_="mag-table"):
                if t.find("td"):
                    table = t
                    break
        if not table:
            return []

        out: List[ApplicantRow] = []
        for tr in table.find_all("tr"):
            tds = tr.find_all("td")
            if len(tds) != 10:
                continue

            position = self._to_int(self._text(tds[0]))
            code = self._extract_code(tds[1])
            total_score = self._to_int(self._text(tds[2]))
            id_score = self._to_int(self._text(tds[3]))
            interview_score = self._to_int(self._text(tds[4]))
            consent = self._to_bool(self._text(tds[5]))
            priority = self._to_int(self._text(tds[6]))
            high_priority = self._to_bool(self._text(tds[7]))
            status = self._text(tds[8])
            considered = self._to_bool(self._text(tds[9]))

            if position is None or not code:
                continue

            out.append(
                ApplicantRow(
                    position=position,
                    code=self._digits(code),
                    total_score=total_score,
                    id_score=id_score,
                    interview_score=interview_score,
                    consent=consent,
                    priority=priority,
                    high_priority=high_priority,
                    status=status,
                    considered=considered,
                )
            )
        return out

    # helpers
    @staticmethod
    def _text(tag: Tag) -> str:
        txt = tag.get_text(separator=" ", strip=True)
        return txt.replace("\xa0", " ").strip()

    @staticmethod
    def _digits(s: str) -> str:
        return re.sub(r"\D+", "", s or "")

    @staticmethod
    def _to_int(s: Optional[str]) -> Optional[int]:
        if not s:
            return None
        m = re.search(r"-?\d+", s)
        if not m:
            return None
        try:
            return int(m.group(0))
        except ValueError:
            return None

    @staticmethod
    def _to_bool(s: Optional[str]) -> Optional[bool]:
        if not s:
            return None
        s = s.strip().lower()
        if s.startswith("да"):
            return True
        if s.startswith("нет"):
            return False
        return None

    def _extract_code(self, td: Tag) -> str:
        inp = td.find("input", attrs={"name": "superServiceCode"})
        if inp and inp.has_attr("value"):
            return str(inp["value"]).strip()
        btn = td.find("button")
        if btn:
            return btn.get_text(strip=True)
        return self._text(td)


# --------------------------- РЕПОЗИТОРИИ ---------------------------

class RatingsRepository:
    def __init__(self, engine) -> None:
        self.engine = engine

    # applicants
    def replace_all(self, rows: Iterable[ApplicantRow]) -> int:
        with Session(self.engine) as session:
            session.execute(delete(Applicant))
            session.bulk_save_objects([self._to_entity(r) for r in rows])
            session.commit()
            return len(rows)

    # rank_index
    def rebuild_rank_index(self) -> int:
        with Session(self.engine) as session:
            apps: List[Applicant] = (
                session.execute(select(Applicant).order_by(Applicant.position.asc()))
                .scalars()
                .all()
            )
            rank_all = {a.code: i for i, a in enumerate(apps, start=1)}
            fp = [a for a in apps if a.priority == 1]
            rank_fp = {a.code: i for i, a in enumerate(fp, start=1)}
            fpc = [a for a in apps if a.priority == 1 and a.consent is True]
            rank_fpc = {a.code: i for i, a in enumerate(fpc, start=1)}

            session.execute(delete(RankIndex))
            session.bulk_save_objects(
                [
                    RankIndex(
                        code=a.code,
                        rank_all=rank_all.get(a.code),
                        rank_first_priority=rank_fp.get(a.code),
                        rank_first_priority_consent=rank_fpc.get(a.code),
                    )
                    for a in apps
                ]
            )
            session.commit()
            return len(apps)

    def get_rank_index_by_code(self, code: str | int) -> Optional[RankRecord]:
        code_digits = re.sub(r"\D+", "", str(code))
        with Session(self.engine) as session:
            row = session.get(RankIndex, code_digits)
            if not row:
                return None
            return RankRecord(
                code=row.code,
                rank_all=row.rank_all,
                rank_first_priority=row.rank_first_priority,
                rank_first_priority_consent=row.rank_first_priority_consent,
            )

    @staticmethod
    def _to_entity(r: ApplicantRow) -> Applicant:
        return Applicant(
            position=r.position,
            code=r.code,
            total_score=r.total_score,
            id_score=r.id_score,
            interview_score=r.interview_score,
            consent=r.consent,
            priority=r.priority,
            high_priority=r.high_priority,
            status=r.status,
            considered=r.considered,
        )


class SubscriptionRepository:
    def __init__(self, engine) -> None:
        self.engine = engine

    def upsert_subscription(
        self, user_id: int, code: str,
        notify_all: bool, notify_fp: bool, notify_fpc: bool,
        init_ranks: RankRecord | None
    ) -> None:
        with Session(self.engine) as session:
            code = re.sub(r"\D+", "", code)
            sub = session.execute(
                select(Subscription).where(Subscription.user_id == user_id, Subscription.code == code)
            ).scalar_one_or_none()
            if sub is None:
                sub = Subscription(
                    user_id=user_id, code=code,
                    notify_all=notify_all, notify_fp=notify_fp, notify_fpc=notify_fpc
                )
                session.add(sub)
            else:
                sub.notify_all = notify_all
                sub.notify_fp = notify_fp
                sub.notify_fpc = notify_fpc

            if init_ranks:
                sub.last_rank_all = init_ranks.rank_all
                sub.last_rank_fp = init_ranks.rank_first_priority
                sub.last_rank_fpc = init_ranks.rank_first_priority_consent

            session.commit()

    def remove_subscription(self, user_id: int, code: str) -> bool:
        with Session(self.engine) as session:
            code = re.sub(r"\D+", "", code)
            sub = session.execute(
                select(Subscription).where(Subscription.user_id == user_id, Subscription.code == code)
            ).scalar_one_or_none()
            if not sub:
                return False
            session.delete(sub)
            session.commit()
            return True

    def list_user_subscriptions(self, user_id: int) -> List[Subscription]:
        with Session(self.engine) as session:
            return (
                session.execute(select(Subscription).where(Subscription.user_id == user_id).order_by(Subscription.code))
                .scalars()
                .all()
            )

    def iter_all_subscriptions(self, chunk: int = 1000):
        with Session(self.engine) as session:
            offset = 0
            while True:
                subs = (
                    session.execute(
                        select(Subscription).order_by(Subscription.user_id, Subscription.code).offset(offset).limit(chunk)
                    )
                    .scalars()
                    .all()
                )
                if not subs:
                    break
                for s in subs:
                    yield s
                offset += len(subs)

    def update_last_ranks(self, sub_id: int, ranks: RankRecord) -> None:
        with Session(self.engine) as session:
            sub = session.get(Subscription, sub_id)
            if not sub:
                return
            sub.last_rank_all = ranks.rank_all
            sub.last_rank_fp = ranks.rank_first_priority
            sub.last_rank_fpc = ranks.rank_first_priority_consent
            session.commit()


# --------------------------- СЕРВИСЫ ---------------------------

class RatingsService:
    def __init__(self, engine) -> None:
        self.fetcher = HtmlFetcher()
        self.parser = PriemSamaraTableParser()
        self.repo = RatingsRepository(engine)

    def refresh_from_url(self, url: str) -> Tuple[int, int]:
        html = self.fetcher.get(url)
        rows = self.parser.parse(html)
        n = self.repo.replace_all(rows)
        m = self.repo.rebuild_rank_index()
        return n, m

    def get_ranks(self, code: str | int) -> Optional[RankRecord]:
        return self.repo.get_rank_index_by_code(code)


class NotificationService:
    """
    Сравнивает текущие ранги (rank_index) с last_* в подписке.
    Возвращает текст уведомления, если есть изменения.
    """
    @staticmethod
    def diff_message(code: str, sub: Subscription, now: RankRecord) -> Optional[str]:
        parts: List[str] = []

        def fmt_pair(name: str, prev: Optional[int], cur: Optional[int]) -> Optional[str]:
            if prev == cur:
                return None
            return f"{name}: было {prev if prev is not None else '—'}, стало {cur if cur is not None else '—'}"

        if sub.notify_all:
            s = fmt_pair("all", sub.last_rank_all, now.rank_all)
            if s: parts.append(s)
        if sub.notify_fp:
            s = fmt_pair("first_priority", sub.last_rank_fp, now.rank_first_priority)
            if s: parts.append(s)
        if sub.notify_fpc:
            s = fmt_pair("first_priority_consent", sub.last_rank_fpc, now.rank_first_priority_consent)
            if s: parts.append(s)

        if not parts:
            return None
        txt = "\n".join(parts)
        return f"Код {code}\n{txt}"


# --------------------------- BOT / DI ---------------------------

def build_engine():
    # SQLite: разрешим использование из разных потоков (на случай планировщика)
    return create_engine(
        S.db_url, future=True, pool_pre_ping=True,
        connect_args={"check_same_thread": False}
    )


engine = build_engine()
Base.metadata.create_all(engine)
ratings = RatingsService(engine)
subs_repo = SubscriptionRepository(engine)
notifier = NotificationService()

bot = Bot(token=S.bot_token, parse_mode=None)
dp = Dispatcher()


# --------------------------- ХЕЛПЕРЫ ---------------------------

def norm_code(s: str) -> str:
    return re.sub(r"\D+", "", s or "")

def parse_scopes(args: List[str]) -> Tuple[bool, bool, bool]:
    """
    Возвращает (notify_all, notify_fp, notify_fpc)
    Если список пуст — все True.
    """
    if not args:
        return True, True, True
    flags = {"all": False, "fp": False, "fpc": False}
    for a in args:
        a = a.strip().lower()
        if a in flags:
            flags[a] = True
    return flags["all"], flags["fp"], flags["fpc"]


# --------------------------- ХЕНДЛЕРЫ ---------------------------

@dp.message(Command("start"))
async def cmd_start(m: Message):
    await m.answer(
        "Команды:\n"
        "/check <код>\n"
        "/subscribe <код> [all|fp|fpc]\n"
        "/unsubscribe <код>\n"
        "/list\n"
        "/help"
    )

@dp.message(Command("help"))
async def cmd_help(m: Message):
    await cmd_start(m)

@dp.message(Command("check"))
async def cmd_check(m: Message, command: Command):
    args = (m.text or "").split()
    if len(args) < 2:
        await m.answer("Укажите код: /check 4745955")
        return
    code = norm_code(args[1])
    # Актуализируем БД перед ответом
    try:
        await asyncio.to_thread(ratings.refresh_from_url, S.rating_url)
    except Exception as e:
        await m.answer(f"Ошибка обновления данных: {e}")
        return

    rec = ratings.get_ranks(code)
    if not rec:
        await m.answer(f"Код {code} не найден")
        return

    await m.answer(
        f"Код {code}\n"
        f"all: {rec.rank_all}\n"
        f"first_priority: {rec.rank_first_priority}\n"
        f"first_priority_consent: {rec.rank_first_priority_consent}"
    )

@dp.message(Command("subscribe"))
async def cmd_subscribe(m: Message, command: Command):
    args = (m.text or "").split()
    if len(args) < 2:
        await m.answer("Укажите: /subscribe <код> [all|fp|fpc]")
        return
    code = norm_code(args[1])
    flags = parse_scopes(args[2:])

    # Обновим таблицу и возьмём текущие ранги как стартовые
    try:
        await asyncio.to_thread(ratings.refresh_from_url, S.rating_url)
    except Exception as e:
        await m.answer(f"Ошибка обновления данных: {e}")
        return

    rec = ratings.get_ranks(code)
    if not rec:
        await m.answer(f"Код {code} не найден, подписка не создана")
        return

    try:
        await asyncio.to_thread(subs_repo.upsert_subscription, m.from_user.id, code, *flags, rec)
    except Exception as e:
        await m.answer(f"Ошибка сохранения подписки: {e}")
        return

    await m.answer(
        f"Подписка оформлена для кода {code}\n"
        f"Флаги: all={flags[0]}, fp={flags[1]}, fpc={flags[2]}\n"
        f"Текущие значения зафиксированы как базовые."
    )

@dp.message(Command("unsubscribe"))
async def cmd_unsubscribe(m: Message, command: Command):
    args = (m.text or "").split()
    if len(args) < 2:
        await m.answer("Укажите: /unsubscribe <код>")
        return
    code = norm_code(args[1])
    ok = await asyncio.to_thread(subs_repo.remove_subscription, m.from_user.id, code)
    if ok:
        await m.answer(f"Подписка для кода {code} удалена")
    else:
        await m.answer(f"Подписка для кода {code} не найдена")

@dp.message(Command("list"))
async def cmd_list(m: Message):
    subs = await asyncio.to_thread(subs_repo.list_user_subscriptions, m.from_user.id)
    if not subs:
        await m.answer("Подписок нет")
        return
    lines = []
    for s in subs:
        lines.append(
            f"{s.code}: all={s.last_rank_all} (n={s.notify_all}), "
            f"fp={s.last_rank_fp} (n={s.notify_fp}), "
            f"fpc={s.last_rank_fpc} (n={s.notify_fpc})"
        )
    await m.answer("Ваши подписки:\n" + "\n".join(lines))


# --------------------------- ПЛАНИРОВЩИК ---------------------------

async def scheduled_job(bot: Bot):
    """
    1) Обновляем applicants + rank_index
    2) Для каждой подписки сравниваем last_* с текущими значениями rank_index
    3) Отправляем уведомления, обновляем last_*
    """
    try:
        await asyncio.to_thread(ratings.refresh_from_url, S.rating_url)
    except Exception as e:
        # Не шлём в чат — просто логируем в консоль
        print(f"[scheduler] refresh error: {e}")
        return

    for sub in subs_repo.iter_all_subscriptions():
        rec = ratings.get_ranks(sub.code)
        if not rec:
            # Код исчез из таблицы — считаем все None
            rec = RankRecord(code=sub.code, rank_all=None, rank_first_priority=None, rank_first_priority_consent=None)

        msg = notifier.diff_message(sub.code, sub, rec)
        if not msg:
            continue

        try:
            await bot.send_message(sub.user_id, msg)
            await asyncio.to_thread(subs_repo.update_last_ranks, sub.id, rec)
        except Exception as e:
            print(f"[scheduler] notify error uid={sub.user_id} code={sub.code}: {e}")


# --------------------------- MAIN ---------------------------

async def main():
    # Инициализация БД/таблиц
    # (уже создано в глобальной секции Base.metadata.create_all(engine))

    # Планировщик
    scheduler = AsyncIOScheduler(timezone=S.tz)
    scheduler.add_job(scheduled_job, "interval", minutes=S.check_interval_minutes, args=[bot])
    scheduler.start()

    # Старт бота
    await dp.start_polling(bot)

if __name__ == "__main__":
    # Настройка движка (для уверенности ещё раз)
    engine = build_engine()
    Base.metadata.create_all(engine)
    asyncio.run(main())
