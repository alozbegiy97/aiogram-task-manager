from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum, auto
from secrets import token_urlsafe
from time import monotonic

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.database.models import Task, TaskStatus
from app.repositories.processed_updates import record_update
from app.repositories.tasks import TaskRepository
from app.repositories.users import UserRepository
from app.services.reminder_queue import ReminderQueue
from app.services.task_creation import utc_now


MAX_TASK_ID = 2**63 - 1
CONFIRMATION_TTL_SECONDS = 600
MAX_CONFIRMATIONS = 1024


class TaskActionResult(Enum):
    COMPLETED = auto()
    ALREADY_COMPLETED = auto()
    DELETED = auto()
    NOT_FOUND = auto()
    STALE = auto()
    DUPLICATE = auto()


@dataclass(frozen=True, slots=True)
class TaskSnapshot:
    id: int
    title: str
    status: TaskStatus
    schedule_version: int
    due_at: datetime
    updated_at: datetime

    @classmethod
    def from_task(cls, task: Task) -> "TaskSnapshot":
        return cls(task.id, task.title, task.status, task.schedule_version, task.due_at, task.updated_at)


@dataclass(frozen=True, slots=True)
class DeleteConfirmation:
    bot_id: int
    telegram_id: int
    task: TaskSnapshot
    expires_at: float


class TaskActionService:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.sessions = sessions
        self.clock = clock
        self.confirmations: dict[str, DeleteConfirmation] = {}

    async def prepare_delete(
        self, *, bot_id: int, telegram_id: int, task_id: int,
    ) -> tuple[str, TaskSnapshot] | None:
        if not 1 <= task_id <= MAX_TASK_ID:
            return None
        async with self.sessions() as session:
            settings = await UserRepository(session).get_settings_by_telegram_id(telegram_id)
            if settings is None:
                return None
            task = await TaskRepository(session).get(user_id=settings.user_id, task_id=task_id)
            if task is None:
                return None
            snapshot = TaskSnapshot.from_task(task)

        now = monotonic()
        for token in [key for key, item in self.confirmations.items() if item.expires_at <= now]:
            del self.confirmations[token]
        if len(self.confirmations) >= MAX_CONFIRMATIONS:
            del self.confirmations[next(iter(self.confirmations))]
        token = token_urlsafe(16)
        self.confirmations[token] = DeleteConfirmation(
            bot_id, telegram_id, snapshot, now + CONFIRMATION_TTL_SECONDS
        )
        return token, snapshot

    def cancel_delete(self, *, bot_id: int, telegram_id: int, token: str) -> bool:
        if self._confirmation(bot_id, telegram_id, token) is None:
            return False
        self.confirmations.pop(token, None)
        return True

    def _confirmation(self, bot_id: int, telegram_id: int, token: str) -> DeleteConfirmation | None:
        item = self.confirmations.get(token)
        if item is None or (item.bot_id, item.telegram_id) != (bot_id, telegram_id):
            return None
        if item.expires_at <= monotonic():
            self.confirmations.pop(token, None)
            return None
        return item

    async def confirm_delete(
        self, *, bot_id: int, update_id: int, telegram_id: int, token: str,
    ) -> tuple[TaskActionResult, int | None]:
        confirmation = self._confirmation(bot_id, telegram_id, token)
        if confirmation is None:
            return TaskActionResult.STALE, None
        task_id = confirmation.task.id
        result = await self._change(
            bot_id=bot_id, update_id=update_id, telegram_id=telegram_id,
            task_id=task_id, token=token,
        )
        self.confirmations.pop(token, None)
        return result, task_id

    async def complete(
        self, *, bot_id: int, update_id: int, telegram_id: int, task_id: int,
    ) -> TaskActionResult:
        return await self._change(
            bot_id=bot_id, update_id=update_id, telegram_id=telegram_id, task_id=task_id
        )

    async def _change(
        self, *, bot_id: int, update_id: int, telegram_id: int, task_id: int,
        token: str | None = None,
    ) -> TaskActionResult:
        if not 1 <= task_id <= MAX_TASK_ID:
            return TaskActionResult.NOT_FOUND

        async with self.sessions.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return TaskActionResult.DUPLICATE
            settings = await UserRepository(session).get_settings_by_telegram_id(telegram_id)
            task = None
            if settings is not None:
                task = await TaskRepository(session).get_for_update(user_id=settings.user_id, task_id=task_id)
            if task is None:
                return TaskActionResult.NOT_FOUND

            if token is not None:
                confirmation = self._confirmation(bot_id, telegram_id, token)
                if confirmation is None or confirmation.task != TaskSnapshot.from_task(task):
                    return TaskActionResult.STALE
            elif task.status == TaskStatus.COMPLETED:
                return TaskActionResult.ALREADY_COMPLETED

            now = self.clock().astimezone(UTC)
            task.updated_at = now
            task.schedule_version += 1
            if token is None:
                task.status = TaskStatus.COMPLETED
                task.completed_at = now
                await ReminderQueue(session).cancel(task, now=now, reason="task_completed")
                return TaskActionResult.COMPLETED
            task.status = TaskStatus.DELETED
            task.deleted_at = now
            await ReminderQueue(session).cancel(task, now=now, reason="task_deleted")
            return TaskActionResult.DELETED
