from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum, auto
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.processed_updates import record_update
from app.repositories.tasks import TaskRepository
from app.repositories.users import UserRepository
from app.services.reminder_queue import ReminderQueue
from app.services.task_parser import TaskDraft, TaskParseResult, parse_task


class SkippedTaskInput(Enum):
    DUPLICATE = auto()
    UNREGISTERED = auto()


@dataclass(frozen=True, slots=True)
class CreatedTask:
    id: int
    title: str
    due_at: datetime


def utc_now() -> datetime:
    return datetime.now(UTC)


class TaskCreationService:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.session_factory = session_factory
        self.clock = clock

    async def handle_text(
        self,
        *,
        bot_id: int,
        update_id: int,
        telegram_id: int,
        text: str,
        draft: TaskDraft | None,
    ) -> CreatedTask | TaskParseResult | SkippedTaskInput:
        async with self.session_factory.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return SkippedTaskInput.DUPLICATE

            settings = await UserRepository(session).get_settings_by_telegram_id(telegram_id)
            if settings is None:
                return SkippedTaskInput.UNREGISTERED

            local_now = self.clock().astimezone(ZoneInfo(settings.timezone))
            parsed = parse_task(text, now=local_now, timezone=settings.timezone, draft=draft)
            if parsed.due_at is None:
                return parsed

            task = await TaskRepository(session).create(
                user_id=settings.user_id,
                title=parsed.title,
                due_at=parsed.due_at,
                timezone=settings.timezone,
                main_reminder_enabled=settings.default_reminder_enabled,
                before_reminder_minutes=settings.default_reminder_before_minutes,
            )
            await ReminderQueue(session).schedule(task, now=local_now)
            return CreatedTask(task.id, task.title, parsed.due_at)

    async def cancel(self, *, bot_id: int, update_id: int) -> bool:
        async with self.session_factory.begin() as session:
            return await record_update(session, bot_id=bot_id, update_id=update_id)
