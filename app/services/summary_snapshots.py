from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config.reminders import MAX_ATTEMPTS
from app.database.models import (
    ReminderJobStatus, SummaryJob, SummaryJobPart, SummaryPartStatus, SummarySchedule, SummaryScheduleKind, UserSettings,
)
from app.repositories.summary_job_parts import SummaryJobPartRepository
from app.repositories.summary_jobs import SummaryJobRepository
from app.repositories.summary_schedules import SummaryScheduleRepository
from app.repositories.tasks import TaskRepository
from app.services.morning_summary import format_morning_summary
from app.services.summary_calendar import WEEKLY_PERIOD_DAYS, is_within_window, local_date_range_utc
from app.services.summary_formatting import SummaryTask
from app.services.summary_messages import MESSAGE_LIMIT, MessagePart, split_summary, utf16_units
from app.services.weekly_summary import format_weekly_summary


@dataclass(frozen=True, slots=True)
class SummarySnapshot:
    snapshot_at: datetime
    parts: tuple[MessagePart, ...]


class SnapshotRejection(StrEnum):
    NOT_FOUND = "not_found"
    UNSUPPORTED_KIND = "unsupported_kind"
    INACTIVE_SCHEDULE = "inactive_schedule"
    INACTIVE_JOB = "inactive_job"
    INVALID_CLAIM = "invalid_claim"
    OUTSIDE_WINDOW = "outside_window"
    INCONSISTENT_SNAPSHOT = "inconsistent_snapshot"


async def lock_summary_job(
    session: AsyncSession, *, user_id: int, job_id: int,
) -> tuple[UserSettings, SummarySchedule, SummaryJob] | None:
    """Lock the owner settings, schedule and release in that order."""
    jobs = SummaryJobRepository(session)
    location = await jobs.locate(user_id=user_id, job_id=job_id)
    if location is None:
        return None
    schedule_id, kind = location
    schedules = SummaryScheduleRepository(session)
    settings = await schedules.lock_settings(user_id)
    if settings is None:
        return None
    schedule = await schedules.lock(schedule_id=schedule_id, user_id=user_id)
    if schedule is None or schedule.kind is not kind:
        return None
    job = await jobs.lock(user_id=user_id, job_id=job_id, schedule_id=schedule_id)
    if job is None or job.kind is not kind:
        return None
    return settings, schedule, job


def current_snapshot_part(job: SummaryJob, parts: Sequence[SummaryJobPart]) -> SummaryJobPart | None:
    """Return the current pending part if the snapshot in part-number order is consistent."""
    next_number = job.next_part_number
    if (
        job.snapshot_at is None or not job.scheduled_at <= job.snapshot_at < job.expires_at
        or job.part_count != len(parts) or next_number is None or not 1 <= next_number <= len(parts)
        or sum(part.attempt_count for part in parts) != job.attempt_count
    ):
        return None
    for number, part in enumerate(parts, 1):
        expected = SummaryPartStatus.SENT if number < next_number else SummaryPartStatus.PENDING
        if (
            part.summary_job_id != job.id or part.part_number != number or part.status is not expected
            or not 0 <= part.attempt_count <= MAX_ATTEMPTS
            or (number < next_number and not part.attempt_count)
            or (number > next_number and part.attempt_count)
            or not part.body.strip() or utf16_units(part.body) > MESSAGE_LIMIT
        ):
            return None
    return parts[next_number - 1]


class SummarySnapshotService:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions

    async def prepare(
        self, *, user_id: int, job_id: int, snapshot_at: datetime, claim_token: UUID | None = None,
    ) -> SummarySnapshot | SnapshotRejection:
        """Prepare or reuse a snapshot and return it after committing the transaction."""
        if snapshot_at.utcoffset() is None:
            raise ValueError("snapshot_at must include a time zone")
        snapshot_at = snapshot_at.astimezone(UTC)
        async with self.sessions() as session, session.begin():
            locked = await lock_summary_job(session, user_id=user_id, job_id=job_id)
            if locked is None:
                return SnapshotRejection.NOT_FOUND
            settings, schedule, job = locked
            kind = job.kind
            if kind not in (SummaryScheduleKind.MORNING, SummaryScheduleKind.WEEKLY):
                return SnapshotRejection.UNSUPPORTED_KIND
            enabled = settings.morning_enabled if kind is SummaryScheduleKind.MORNING else settings.weekly_enabled
            if (
                not enabled or schedule.initialized_at is None
                or schedule.schedule_version != job.schedule_version
            ):
                return SnapshotRejection.INACTIVE_SCHEDULE
            if job.status not in (ReminderJobStatus.PENDING, ReminderJobStatus.CLAIMED):
                return SnapshotRejection.INACTIVE_JOB
            if job.status is ReminderJobStatus.CLAIMED:
                if (
                    claim_token is None or job.claim_token != claim_token
                    or job.claimed_at is None or job.claim_expires_at is None
                    or not job.claimed_at <= snapshot_at < job.claim_expires_at
                ):
                    return SnapshotRejection.INVALID_CLAIM
            elif claim_token is not None:
                return SnapshotRejection.INVALID_CLAIM
            if not is_within_window(scheduled_at=job.scheduled_at, expires_at=job.expires_at, now=snapshot_at):
                return SnapshotRejection.OUTSIDE_WINDOW

            repository = SummaryJobPartRepository(session)
            stored = sorted(await repository.lock_for_jobs([job.id]), key=lambda part: part.part_number)
            if job.snapshot_at is not None:
                if current_snapshot_part(job, stored) is None:
                    return SnapshotRejection.INCONSISTENT_SNAPSHOT
                return SummarySnapshot(job.snapshot_at, tuple(MessagePart(part.part_number, part.body) for part in stored))
            if stored or job.attempt_count or job.part_count is not None or job.next_part_number is not None:
                return SnapshotRejection.INCONSISTENT_SNAPSHOT

            parts = split_summary(await _build_summary_text(session, job, snapshot_at))
            job.snapshot_at = snapshot_at
            job.part_count = len(parts)
            job.next_part_number = 1
            repository.add_pending(job.id, parts)
            return SummarySnapshot(snapshot_at, parts)


async def _build_summary_text(session: AsyncSession, job: SummaryJob, snapshot_at: datetime) -> str:
    weekly = job.kind is SummaryScheduleKind.WEEKLY
    selection = local_date_range_utc(
        timezone=job.timezone, start_date=job.period_start_date,
        end_date=job.period_start_date + timedelta(days=WEEKLY_PERIOD_DAYS if weekly else 1),
    )
    tasks = TaskRepository(session)
    if weekly:
        rows = await tasks.weekly_summary_tasks(user_id=job.user_id, start=selection.start, end=selection.end)
        return format_weekly_summary(
            (SummaryTask(*row) for row in rows), period_start_date=job.period_start_date, timezone=job.timezone,
        ).text
    rows = await tasks.morning_summary_tasks(
        user_id=job.user_id, day_start=selection.start, day_end=selection.end, snapshot_at=snapshot_at,
    )
    return format_morning_summary(
        (SummaryTask(*row) for row in rows),
        period_start_date=job.period_start_date, timezone=job.timezone, day=selection, snapshot_at=snapshot_at,
    ).text
