from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import ReminderJobStatus, ReminderType, Task, TaskStatus
from app.repositories.reminder_jobs import ReminderJobRepository


MAIN_CATCH_UP = timedelta(minutes=60)


@dataclass(frozen=True, slots=True)
class EnqueueCounts:
    created: int
    existing: int
    expired: int


def as_utc(value: datetime) -> datetime:
    if value.utcoffset() is None:
        raise ValueError("Reminder times must include a time zone")
    return value.astimezone(UTC)


def reminder_window(task: Task, kind: ReminderType) -> tuple[datetime, datetime] | None:
    due = as_utc(task.due_at)
    if kind is ReminderType.MAIN and task.main_reminder_enabled:
        return due, due + MAIN_CATCH_UP
    if kind is ReminderType.BEFORE and task.before_reminder_minutes is not None:
        return due - timedelta(minutes=task.before_reminder_minutes), due
    return None


class ReminderQueue:
    def __init__(self, session: AsyncSession) -> None:
        self.repository = ReminderJobRepository(session)

    async def schedule(
        self, task: Task, *, now: datetime, catch_up_early: bool = False,
    ) -> EnqueueCounts:
        if task.status is not TaskStatus.PENDING:
            return EnqueueCounts(0, 0, 0)
        now = as_utc(now)

        rows: list[dict[str, object]] = []
        for kind in ReminderType:
            window = reminder_window(task, kind)
            if window is None:
                continue
            scheduled, expires = window
            status = ReminderJobStatus.PENDING
            reason = None
            if now >= expires:
                status, reason = ReminderJobStatus.FAILED, "expired"
            elif kind is ReminderType.BEFORE and scheduled < now and not catch_up_early:
                status, reason = ReminderJobStatus.CANCELLED, "before_already_elapsed"
            pending = status is ReminderJobStatus.PENDING
            rows.append({
                "task_id": task.id,
                "user_id": task.user_id,
                "reminder_type": kind,
                "schedule_version": task.schedule_version,
                "scheduled_at": scheduled,
                "status": status,
                "next_attempt_at": max(scheduled, now) if pending else None,
                "finished_at": None if pending else now,
                "last_error": reason,
            })

        inserted = await self.repository.insert_missing(rows)
        return EnqueueCounts(
            len(inserted), len(rows) - len(inserted),
            sum(status is ReminderJobStatus.FAILED for status in inserted),
        )

    async def cancel(
        self, task: Task, *, now: datetime, reason: str, older_versions_only: bool = False,
    ) -> None:
        await self.repository.cancel_waiting(
            task_id=task.id, user_id=task.user_id, now=as_utc(now), reason=reason,
            before_version=task.schedule_version if older_versions_only else None,
        )
