from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, time
from enum import Enum, StrEnum, auto
from functools import cache
from hmac import compare_digest, digest
from secrets import token_bytes
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError, available_timezones

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.database.models import SummaryScheduleKind, UserSettings
from app.repositories.processed_updates import record_update
from app.repositories.users import UserRepository
from app.services.summary_scheduling import apply_schedule_settings
from app.services.task_creation import utc_now


PRESET_ZONES = ("Asia/Bishkek", "Asia/Tashkent", "Asia/Almaty", "Europe/Moscow", "UTC")


class ZoneResult(Enum):
    DUPLICATE = auto()
    UNREGISTERED = auto()
    BUSY = auto()
    STALE = auto()
    INVALID = auto()
    UNCHANGED = auto()
    SAVED = auto()


@dataclass(frozen=True, slots=True)
class ZoneSnapshot:
    timezone: str
    updated_at: datetime

    @classmethod
    def from_settings(cls, settings: UserSettings) -> "ZoneSnapshot":
        return cls(settings.timezone, settings.updated_at)


class ReminderAction(StrEnum):
    MAIN_ON = "m1"
    MAIN_OFF = "m0"
    EARLY_OFF = "e0"
    INTERVAL = "i"
    BACK = "b"


class ReminderResult(Enum):
    DUPLICATE = auto()
    UNREGISTERED = auto()
    BUSY = auto()
    STALE = auto()
    INVALID = auto()
    CHOOSE_INTERVAL = auto()
    UNCHANGED = auto()
    SAVED = auto()


@dataclass(frozen=True, slots=True)
class ReminderSnapshot:
    main_enabled: bool
    before_minutes: int | None
    updated_at: datetime

    @classmethod
    def from_settings(cls, settings: UserSettings) -> "ReminderSnapshot":
        return cls(
            settings.default_reminder_enabled,
            settings.default_reminder_before_minutes,
            settings.updated_at,
        )


@dataclass(frozen=True, slots=True)
class ReminderChange:
    result: ReminderResult
    snapshot: ReminderSnapshot | None = None


class SummaryKind(StrEnum):
    MORNING = "m"
    WEEKLY = "w"


class SummaryAction(StrEnum):
    ENABLE = "1"
    DISABLE = "0"
    TIME = "t"
    DAYS = "d"
    BACK = "b"


class SummaryResult(Enum):
    DUPLICATE = auto()
    UNREGISTERED = auto()
    BUSY = auto()
    STALE = auto()
    INVALID = auto()
    EDIT = auto()
    UNCHANGED = auto()
    SAVED = auto()


@dataclass(frozen=True, slots=True)
class SummarySnapshot:
    kind: SummaryKind
    enabled: bool
    local_time: time
    days: tuple[int, ...]
    updated_at: datetime

    @classmethod
    def from_settings(cls, settings: UserSettings, kind: SummaryKind) -> "SummarySnapshot":
        if kind is SummaryKind.MORNING:
            return cls(
                kind, settings.morning_enabled, settings.morning_time,
                tuple(sorted(settings.morning_days)), settings.updated_at,
            )
        return cls(kind, settings.weekly_enabled, settings.weekly_time, (settings.weekly_day,), settings.updated_at)


@dataclass(frozen=True, slots=True)
class SummaryChange:
    result: SummaryResult
    snapshot: SummarySnapshot | None = None


@cache
def known_zones() -> frozenset[str]:
    return frozenset(available_timezones())


def validate_zone(value: str) -> ZoneInfo | None:
    if (
        value not in known_zones()
        or value.startswith(("Etc/GMT+", "Etc/GMT-", "posix/", "right/"))
        or value in {"Factory", "localtime", "posixrules"}
    ):
        return None
    try:
        return ZoneInfo(value)
    except (ValueError, ZoneInfoNotFoundError):
        return None


class UserSettingsService:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.sessions = sessions
        self.clock = clock
        self._settings_key = token_bytes(32)

    def reminder_signature(
        self, *, bot_id: int, telegram_id: int, action: ReminderAction, snapshot: ReminderSnapshot,
    ) -> str:
        message = (
            f"{bot_id}:{telegram_id}:{action}:{snapshot.updated_at.isoformat()}:"
            f"{snapshot.main_enabled}:{snapshot.before_minutes}"
        )
        return self._sign(message)

    def summary_signature(
        self, *, bot_id: int, telegram_id: int, action: SummaryAction, snapshot: SummarySnapshot,
    ) -> str:
        return self._sign(
            f"summary:{bot_id}:{telegram_id}:{snapshot.kind}:{action}:{snapshot.updated_at.isoformat()}:"
            f"{snapshot.enabled}:{snapshot.local_time.isoformat()}:{snapshot.days}"
        )

    def _sign(self, message: str) -> str:
        return digest(self._settings_key, message.encode("ascii"), "sha256").hex()[:24]

    async def get(self, telegram_id: int) -> UserSettings | None:
        async with self.sessions() as session:
            return await UserRepository(session).get_settings_by_telegram_id(telegram_id)

    async def begin(
        self, *, telegram_id: int, bot_id: int, update_id: int, busy: bool = False,
    ) -> ZoneSnapshot | ZoneResult:
        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return ZoneResult.DUPLICATE
            if busy:
                return ZoneResult.BUSY
            settings = await UserRepository(session).get_settings_by_telegram_id(telegram_id)
            return ZoneSnapshot.from_settings(settings) if settings else ZoneResult.UNREGISTERED

    async def change_timezone(
        self, *, telegram_id: int, bot_id: int, update_id: int,
        expected: ZoneSnapshot, value: str,
    ) -> ZoneResult:
        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return ZoneResult.DUPLICATE
            settings = await UserRepository(session).get_settings_by_telegram_id(
                telegram_id, for_update=True
            )
            if settings is None:
                return ZoneResult.UNREGISTERED
            if ZoneSnapshot.from_settings(settings) != expected:
                return ZoneResult.STALE
            if validate_zone(value) is None:
                return ZoneResult.INVALID
            if settings.timezone == value:
                return ZoneResult.UNCHANGED
            settings.timezone = value
            await apply_schedule_settings(session, settings, tuple(SummaryScheduleKind), now=self.clock())
            return ZoneResult.SAVED

    async def change_reminder(
        self, *, telegram_id: int, bot_id: int, update_id: int,
        action: ReminderAction, signature: str, busy: bool,
    ) -> ReminderChange:
        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return ReminderChange(ReminderResult.DUPLICATE)
            settings = await UserRepository(session).get_settings_by_telegram_id(
                telegram_id, for_update=True
            )
            if settings is None:
                return ReminderChange(ReminderResult.UNREGISTERED)
            snapshot = ReminderSnapshot.from_settings(settings)
            expected = self.reminder_signature(
                bot_id=bot_id, telegram_id=telegram_id, action=action, snapshot=snapshot
            )
            if not signature.isascii() or not compare_digest(signature, expected):
                return ReminderChange(ReminderResult.STALE)
            if busy:
                return ReminderChange(ReminderResult.BUSY)

            if action is ReminderAction.INTERVAL:
                return ReminderChange(ReminderResult.CHOOSE_INTERVAL, snapshot)
            if action in {ReminderAction.MAIN_ON, ReminderAction.MAIN_OFF}:
                target = action is ReminderAction.MAIN_ON
                if settings.default_reminder_enabled == target:
                    return ReminderChange(ReminderResult.UNCHANGED, snapshot)
                settings.default_reminder_enabled = target
            elif action is ReminderAction.EARLY_OFF:
                if settings.default_reminder_before_minutes is None:
                    return ReminderChange(ReminderResult.UNCHANGED, snapshot)
                settings.default_reminder_before_minutes = None
            else:
                return ReminderChange(ReminderResult.STALE)
            return await self._saved_reminders(session, settings)

    async def change_reminder_interval(
        self, *, telegram_id: int, bot_id: int, update_id: int,
        expected: ReminderSnapshot, minutes: int | None,
    ) -> ReminderChange:
        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return ReminderChange(ReminderResult.DUPLICATE)
            settings = await UserRepository(session).get_settings_by_telegram_id(
                telegram_id, for_update=True
            )
            if settings is None:
                return ReminderChange(ReminderResult.UNREGISTERED)
            snapshot = ReminderSnapshot.from_settings(settings)
            if snapshot != expected:
                return ReminderChange(ReminderResult.STALE, snapshot)
            if minutes is None or not 1 <= minutes <= 1440:
                return ReminderChange(ReminderResult.INVALID)
            if snapshot.before_minutes == minutes:
                return ReminderChange(ReminderResult.UNCHANGED, snapshot)
            settings.default_reminder_before_minutes = minutes
            return await self._saved_reminders(session, settings)

    @staticmethod
    async def _saved_reminders(session: AsyncSession, settings: UserSettings) -> ReminderChange:
        await session.flush()
        await session.refresh(settings, ["updated_at"])
        return ReminderChange(ReminderResult.SAVED, ReminderSnapshot.from_settings(settings))

    async def change_summary(
        self, *, telegram_id: int, bot_id: int, update_id: int, kind: SummaryKind,
        action: SummaryAction, signature: str, busy: bool,
    ) -> SummaryChange:
        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return SummaryChange(SummaryResult.DUPLICATE)
            settings = await UserRepository(session).get_settings_by_telegram_id(
                telegram_id, for_update=True
            )
            if settings is None:
                return SummaryChange(SummaryResult.UNREGISTERED)
            snapshot = SummarySnapshot.from_settings(settings, kind)
            expected = self.summary_signature(
                bot_id=bot_id, telegram_id=telegram_id, action=action, snapshot=snapshot,
            )
            if not signature.isascii() or not compare_digest(signature, expected):
                return SummaryChange(SummaryResult.STALE, snapshot)
            if busy:
                return SummaryChange(SummaryResult.BUSY)
            if action in {SummaryAction.TIME, SummaryAction.DAYS}:
                return SummaryChange(SummaryResult.EDIT, snapshot)
            if action not in {SummaryAction.ENABLE, SummaryAction.DISABLE}:
                return SummaryChange(SummaryResult.INVALID, snapshot)
            enabled = action is SummaryAction.ENABLE
            if enabled and not snapshot.days:
                return SummaryChange(SummaryResult.INVALID, snapshot)
            if enabled == snapshot.enabled:
                return SummaryChange(SummaryResult.UNCHANGED, snapshot)
            if kind is SummaryKind.MORNING:
                settings.morning_enabled = enabled
            else:
                settings.weekly_enabled = enabled
            return await self._saved_summary(session, settings, kind)

    async def save_summary(
        self, *, telegram_id: int, bot_id: int, update_id: int,
        expected: SummarySnapshot, action: SummaryAction,
        local_time: time | None = None, days: tuple[int, ...] = (),
    ) -> SummaryChange:
        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return SummaryChange(SummaryResult.DUPLICATE)
            settings = await UserRepository(session).get_settings_by_telegram_id(
                telegram_id, for_update=True
            )
            if settings is None:
                return SummaryChange(SummaryResult.UNREGISTERED)
            kind = expected.kind
            current = SummarySnapshot.from_settings(settings, kind)
            if current != expected:
                return SummaryChange(SummaryResult.STALE, current)

            if action is SummaryAction.TIME:
                if local_time is None or local_time.tzinfo is not None or local_time.second or local_time.microsecond:
                    return SummaryChange(SummaryResult.INVALID)
                if local_time == current.local_time:
                    return SummaryChange(SummaryResult.UNCHANGED, current)
                if kind is SummaryKind.MORNING:
                    settings.morning_time = local_time
                else:
                    settings.weekly_time = local_time
            elif action is SummaryAction.DAYS:
                valid = bool(days) and len(set(days)) == len(days) and all(1 <= day <= 7 for day in days)
                if not valid or (kind is SummaryKind.WEEKLY and len(days) != 1):
                    return SummaryChange(SummaryResult.INVALID)
                ordered = tuple(sorted(days))
                if ordered == current.days:
                    return SummaryChange(SummaryResult.UNCHANGED, current)
                if kind is SummaryKind.MORNING:
                    settings.morning_days = list(ordered)
                else:
                    settings.weekly_day = ordered[0]
            else:
                return SummaryChange(SummaryResult.INVALID)
            return await self._saved_summary(session, settings, kind)

    async def _saved_summary(
        self, session: AsyncSession, settings: UserSettings, kind: SummaryKind,
    ) -> SummaryChange:
        schedule_kind = SummaryScheduleKind.MORNING if kind is SummaryKind.MORNING else SummaryScheduleKind.WEEKLY
        await apply_schedule_settings(session, settings, (schedule_kind,), now=self.clock())
        await session.flush()
        await session.refresh(settings, ["updated_at"])
        return SummaryChange(SummaryResult.SAVED, SummarySnapshot.from_settings(settings, kind))
