import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum, auto
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.database.models import TaskRescheduleHistory, TaskStatus
from app.repositories.processed_updates import record_update
from app.repositories.tasks import TaskRepository
from app.repositories.users import UserRepository
from app.services.task_actions import MAX_TASK_ID
from app.services.task_creation import utc_now
from app.services.task_parser import TaskDraft, TaskParseResult, parse_task
from app.services.reminder_queue import ReminderQueue


class MoveRejected(Enum):
    DUPLICATE = auto()
    UNAVAILABLE = auto()
    STALE = auto()


@dataclass(frozen=True, slots=True)
class MoveDraft:
    task_id: int
    version: int
    timezone: str
    updated_at: datetime
    parts: TaskDraft


@dataclass(frozen=True, slots=True)
class MovePrompt:
    draft: MoveDraft
    current_due: datetime
    parsed: TaskParseResult | None = None


@dataclass(frozen=True, slots=True)
class MoveFinished:
    task_id: int
    old_due: datetime
    new_due: datetime
    changed: bool


_MOVE_VERB = re.compile(r"^(?:перенеси(?:те)?|перенести|отложи(?:те)?|отложить)\s+", re.I)
_DELAY = re.compile(r"^на\s+([0-9]+\s+(?:минут\w*|час\w*|день|дня|дней))$", re.I)


class TaskMoveService:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.sessions = sessions
        self.clock = clock

    async def record_blocked(self, *, bot_id: int, update_id: int) -> bool:
        async with self.sessions.begin() as session:
            return await record_update(session, bot_id=bot_id, update_id=update_id)

    async def move(
        self, *, bot_id: int, update_id: int, telegram_id: int, task_id: int,
        deadline: str | None = None, draft: MoveDraft | None = None,
        expected_version: int | None = None,
    ) -> MoveRejected | MovePrompt | MoveFinished:
        if not 1 <= task_id <= MAX_TASK_ID:
            return MoveRejected.UNAVAILABLE
        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return MoveRejected.DUPLICATE
            settings = await UserRepository(session).get_settings_by_telegram_id(telegram_id)
            if settings is None:
                return MoveRejected.UNAVAILABLE
            task = await TaskRepository(session).get_for_update(user_id=settings.user_id, task_id=task_id)
            if task is None:
                return MoveRejected.UNAVAILABLE
            version = draft.version if draft else expected_version
            if version is not None and task.schedule_version != version:
                return MoveRejected.STALE
            if draft and (
                task.id != draft.task_id
                or settings.timezone != draft.timezone
                or task.updated_at != draft.updated_at
            ):
                return MoveRejected.STALE
            if task.status != TaskStatus.PENDING:
                return MoveRejected.UNAVAILABLE

            zone = ZoneInfo(settings.timezone)
            old_due = task.due_at.astimezone(zone)
            parts = draft.parts if draft else TaskDraft(task.title)
            current = MoveDraft(task.id, task.schedule_version, settings.timezone, task.updated_at, parts)
            if deadline is None:
                return MovePrompt(current, old_due)

            deadline = _MOVE_VERB.sub("", deadline.strip())
            deadline = _DELAY.sub(r"через \1", deadline)
            now = self.clock()
            parsed = parse_task(
                deadline, now=now, timezone=settings.timezone, draft=parts, allow_time_only=True,
            )
            if parsed.due_at is None:
                partial = TaskDraft(
                    task.title,
                    None if parsed.needs_date else parsed.local_date,
                    None if parsed.needs_time else parsed.local_time,
                )
                return MovePrompt(
                    MoveDraft(task.id, task.schedule_version, settings.timezone, task.updated_at, partial),
                    old_due, parsed,
                )

            deadline_utc = parsed.due_at.astimezone(UTC)
            if deadline_utc == task.due_at:
                return MoveFinished(task.id, old_due, parsed.due_at, changed=False)

            changed_at = now.astimezone(UTC)
            session.add(TaskRescheduleHistory(
                task_id=task.id, user_id=task.user_id,
                old_due_at=task.due_at, new_due_at=deadline_utc,
                old_timezone=task.timezone, new_timezone=settings.timezone,
                old_schedule_version=task.schedule_version,
                new_schedule_version=task.schedule_version + 1, changed_at=changed_at,
            ))
            task.due_at = deadline_utc
            task.timezone = settings.timezone
            task.updated_at = changed_at
            task.schedule_version += 1
            queue = ReminderQueue(session)
            await queue.cancel(task, now=changed_at, reason="task_rescheduled", older_versions_only=True)
            await queue.schedule(task, now=changed_at)
            return MoveFinished(task.id, old_due, parsed.due_at, changed=True)
