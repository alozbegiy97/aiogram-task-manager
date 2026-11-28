from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from asyncpg import PostgresError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.tasks import TaskRepository
from app.services.reminder_queue import ReminderQueue
from app.services.task_creation import utc_now


DEFAULT_BATCH_SIZE = 100
MAX_BATCH_SIZE = 1000


@dataclass(slots=True)
class BackfillStats:
    processed_tasks: int = 0
    created_jobs: int = 0
    existing_jobs: int = 0
    expired_jobs: int = 0
    errors: int = 0
    error_type: str | None = None


async def backfill_reminders(
    sessions: async_sessionmaker[AsyncSession], *,
    batch_size: int = DEFAULT_BATCH_SIZE, clock: Callable[[], datetime] = utc_now,
) -> BackfillStats:
    if not 1 <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError(f"batch_size must be between 1 and {MAX_BATCH_SIZE}")
    stats = BackfillStats()
    after_id = 0
    try:
        async with sessions() as session:
            through_id = await TaskRepository(session).highest_task_id()
        while after_id < through_id:
            async with sessions.begin() as session:
                tasks = await TaskRepository(session).pending_batch_for_update(
                    after_id=after_id, through_id=through_id, limit=batch_size,
                )
                if not tasks:
                    break
                now = clock()
                queue = ReminderQueue(session)
                batch = BackfillStats(processed_tasks=len(tasks))
                for task in tasks:
                    counts = await queue.schedule(task, now=now, catch_up_early=True)
                    batch.created_jobs += counts.created
                    batch.existing_jobs += counts.existing
                    batch.expired_jobs += counts.expired
                last_id = tasks[-1].id
            # Only count rows after the batch has committed.
            after_id = last_id
            stats.processed_tasks += batch.processed_tasks
            stats.created_jobs += batch.created_jobs
            stats.existing_jobs += batch.existing_jobs
            stats.expired_jobs += batch.expired_jobs
    except (SQLAlchemyError, PostgresError, OSError) as error:
        stats.errors = 1
        stats.error_type = type(error).__name__
    return stats
