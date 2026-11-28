from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import ReminderJob, ReminderJobStatus


@dataclass(frozen=True, slots=True)
class ReminderClaim:
    job_id: int
    task_id: int
    user_id: int
    token: UUID


class ReminderJobRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def ready_for_update(self, *, now: datetime, limit: int) -> Sequence[ReminderJob]:
        statement = (
            select(ReminderJob)
            .where(
                ReminderJob.status == ReminderJobStatus.PENDING,
                ReminderJob.next_attempt_at <= now,
            )
            .order_by(ReminderJob.next_attempt_at, ReminderJob.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return (await self.session.scalars(statement)).all()

    async def get_for_update(self, claim: ReminderClaim) -> ReminderJob | None:
        statement = (
            select(ReminderJob)
            .where(
                ReminderJob.id == claim.job_id,
                ReminderJob.task_id == claim.task_id,
                ReminderJob.user_id == claim.user_id,
            )
            .with_for_update()
        )
        return await self.session.scalar(statement)

    async def expired_claims(self, *, now: datetime, limit: int) -> list[ReminderClaim]:
        # Snapshot only. Recovery takes the task lock before locking any job.
        statement = (
            select(ReminderJob.id, ReminderJob.task_id, ReminderJob.user_id, ReminderJob.claim_token)
            .where(
                ReminderJob.status == ReminderJobStatus.CLAIMED,
                ReminderJob.claim_expires_at <= now,
            )
            .order_by(ReminderJob.claim_expires_at, ReminderJob.id)
            .limit(limit)
        )
        return [ReminderClaim(*row) for row in (await self.session.execute(statement))]

    async def expired_sending_for_update(
        self, *, now: datetime, limit: int,
    ) -> Sequence[ReminderJob]:
        statement = (
            select(ReminderJob)
            .where(
                ReminderJob.status == ReminderJobStatus.SENDING,
                ReminderJob.claim_expires_at <= now,
            )
            .order_by(ReminderJob.claim_expires_at, ReminderJob.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return (await self.session.scalars(statement)).all()

    async def insert_missing(self, rows: list[dict[str, object]]) -> Sequence[ReminderJobStatus]:
        if not rows:
            return ()
        jobs = ReminderJob.__table__
        statement = (
            insert(jobs)
            .values(rows)
            .on_conflict_do_nothing(constraint="uq_reminder_jobs_task_version_type")
            .returning(jobs.c.status)
        )
        return (await self.session.scalars(statement)).all()

    async def cancel_waiting(
        self, *, task_id: int, user_id: int, now: datetime, reason: str,
        before_version: int | None = None,
    ) -> None:
        jobs = ReminderJob.__table__
        statement = update(jobs).where(
            jobs.c.task_id == task_id,
            jobs.c.user_id == user_id,
            jobs.c.status.in_((ReminderJobStatus.PENDING, ReminderJobStatus.CLAIMED)),
        )
        if before_version is not None:
            statement = statement.where(jobs.c.schedule_version < before_version)
        await self.session.execute(statement.values(
            status=ReminderJobStatus.CANCELLED,
            next_attempt_at=None,
            claim_token=None,
            claimed_at=None,
            claim_expires_at=None,
            sending_started_at=None,
            finished_at=now,
            last_error=reason,
            updated_at=now,
        ))
