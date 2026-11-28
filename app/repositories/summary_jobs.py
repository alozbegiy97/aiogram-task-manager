from collections.abc import Collection, Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import Row, func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.selectable import Exists

from app.config.reminders import MAX_ATTEMPTS
from app.database.models import (
    ReminderJobStatus, SummaryJob, SummaryJobPart, SummaryPartStatus, SummarySchedule, SummaryScheduleKind,
)
from app.services.summary_calendar import SummarySlot


def _has_recoverable_sending_parts() -> Exists:
    current_number = SummaryJob.next_part_number
    current_part = func.count().filter(
        SummaryJobPart.part_number == current_number,
        SummaryJobPart.status == SummaryPartStatus.SENDING,
        SummaryJobPart.attempt_count.between(1, MAX_ATTEMPTS),
        SummaryJobPart.sending_started_at == SummaryJob.sending_started_at,
    )
    # Part numbers are unique within a job. The pointer must also match the position in that order.
    earlier_parts = func.count().filter(SummaryJobPart.part_number < current_number)
    return (
        select(SummaryJobPart.summary_job_id)
        .where(SummaryJobPart.summary_job_id == SummaryJob.id)
        .group_by(SummaryJobPart.summary_job_id)
        .having(
            func.count() == SummaryJob.part_count,
            func.sum(SummaryJobPart.attempt_count) == SummaryJob.attempt_count,
            earlier_parts == current_number - 1,
            current_part == 1,
        )
        .correlate(SummaryJob)
        .exists()
    )


class SummaryJobRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def ready_for_update(self, *, now: datetime, limit: int) -> Sequence[SummaryJob]:
        statement = (
            select(SummaryJob)
            .where(SummaryJob.status == ReminderJobStatus.PENDING, SummaryJob.next_attempt_at <= now)
            .order_by(SummaryJob.next_attempt_at, SummaryJob.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return (await self.session.scalars(statement)).all()

    async def expired_candidates(
        self, *, status: ReminderJobStatus, now: datetime, limit: int,
    ) -> Sequence[Row[tuple[int, int, UUID | None, int, int | None, datetime | None]]]:
        statement = (
            select(
                SummaryJob.id, SummaryJob.user_id, SummaryJob.claim_token, SummaryJob.attempt_count,
                SummaryJob.next_part_number, SummaryJob.sending_started_at,
            )
            .where(SummaryJob.status == status, SummaryJob.claim_expires_at <= now)
            .order_by(SummaryJob.claim_expires_at, SummaryJob.id)
            .limit(limit)
        )
        if status is ReminderJobStatus.SENDING:
            # Filter persisted inconsistencies before LIMIT. Recovery rechecks after taking the row locks.
            statement = statement.where(SummaryJob.snapshot_at.is_not(None), _has_recoverable_sending_parts())
        return (await self.session.execute(statement)).all()


    async def insert_period(self, schedule: SummarySchedule, slot: SummarySlot, *, now: datetime) -> bool:
        statement = (
            insert(SummaryJob)
            .values(
                schedule_id=schedule.id, user_id=schedule.user_id, kind=schedule.kind,
                schedule_version=schedule.schedule_version, period_key=slot.period_key,
                period_start_date=slot.period_start_date, timezone=slot.timezone,
                scheduled_at=slot.scheduled_at, expires_at=slot.expires_at,
                status=ReminderJobStatus.PENDING, attempt_count=0,
                next_attempt_at=max(now, slot.scheduled_at),
            )
            .on_conflict_do_nothing(constraint="uq_summary_jobs_period")
            .returning(SummaryJob.id)
        )
        return await self.session.scalar(statement) is not None

    async def lock_open(
        self, *, user_id: int, schedule_ids: Collection[int],
    ) -> Sequence[SummaryJob]:
        statement = (
            select(SummaryJob)
            .where(
                SummaryJob.user_id == user_id,
                SummaryJob.schedule_id.in_(schedule_ids),
                SummaryJob.status.in_((ReminderJobStatus.PENDING, ReminderJobStatus.CLAIMED, ReminderJobStatus.SENDING)),
            )
            .order_by(SummaryJob.id)
            .with_for_update()
        )
        return (await self.session.scalars(statement)).all()

    async def locate(self, *, user_id: int, job_id: int) -> Row[tuple[int, SummaryScheduleKind]] | None:
        statement = select(SummaryJob.schedule_id, SummaryJob.kind).where(
            SummaryJob.user_id == user_id, SummaryJob.id == job_id,
        )
        return (await self.session.execute(statement)).one_or_none()

    async def lock(self, *, user_id: int, job_id: int, schedule_id: int) -> SummaryJob | None:
        return await self.session.scalar(select(SummaryJob).where(
            SummaryJob.user_id == user_id, SummaryJob.id == job_id, SummaryJob.schedule_id == schedule_id,
        ).with_for_update())
