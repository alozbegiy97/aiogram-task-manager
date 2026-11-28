from collections import defaultdict
from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.database.models import (
    ReminderJobStatus, SummaryJob, SummaryPartStatus, SummarySchedule, SummaryScheduleKind, UserSettings,
)
from app.repositories.summary_job_parts import SummaryJobPartRepository
from app.repositories.summary_jobs import SummaryJobRepository
from app.repositories.summary_schedules import SummaryScheduleRepository
from app.services.summary_calendar import SummarySlot, is_within_window, next_morning_slot, next_weekly_slot


DEFAULT_BATCH_SIZE = 20
MAX_BATCH_SIZE = 100
MAX_SLOT_ADVANCES = 32


@dataclass(slots=True)
class EnqueueResult:
    schedules: int = 0
    created: int = 0
    expired: int = 0
    occupied: int = 0


def _batch_time(now: datetime, limit: int) -> datetime:
    if type(limit) is not int or not 1 <= limit <= MAX_BATCH_SIZE:
        raise ValueError(f"limit must be between 1 and {MAX_BATCH_SIZE}")
    if now.utcoffset() is None:
        raise ValueError("now must include a time zone")
    return now.astimezone(UTC)


def _next(
    settings: UserSettings, kind: SummaryScheduleKind, start: datetime, *, inclusive: bool = True,
) -> SummarySlot | None:
    if kind is SummaryScheduleKind.MORNING:
        if not settings.morning_enabled:
            return None
        return next_morning_slot(
            timezone=settings.timezone, weekdays=settings.morning_days,
            local_time=settings.morning_time, start_at=start, inclusive=inclusive,
        )
    if kind is SummaryScheduleKind.WEEKLY:
        if not settings.weekly_enabled:
            return None
        return next_weekly_slot(
            timezone=settings.timezone, weekday=settings.weekly_day,
            local_time=settings.weekly_time, start_at=start, inclusive=inclusive,
        )
    raise ValueError("unknown summary schedule kind")


def _set_cursor(schedule: SummarySchedule, slot: SummarySlot | None) -> None:
    schedule.next_run_at = slot.scheduled_at if slot else None
    schedule.next_local_date = slot.period_start_date if slot else None


def _clear_claim(job: SummaryJob) -> None:
    job.claim_token = None
    job.claimed_at = None
    job.claim_expires_at = None
    job.sending_started_at = None


def _replan(job: SummaryJob, schedule: SummarySchedule, slot: SummarySlot) -> None:
    _clear_claim(job)
    job.schedule_version = schedule.schedule_version
    job.timezone = slot.timezone
    job.period_start_date = slot.period_start_date
    job.scheduled_at = slot.scheduled_at
    job.expires_at = slot.expires_at
    job.status = ReminderJobStatus.PENDING
    job.next_attempt_at = slot.scheduled_at
    job.snapshot_at = None
    job.part_count = None
    job.next_part_number = None
    job.last_error = None


async def apply_schedule_settings(
    session: AsyncSession, settings: UserSettings, kinds: Collection[SummaryScheduleKind], *, now: datetime,
) -> None:
    """Apply an effective change within the transaction already holding the settings row."""
    with session.no_autoflush:
        schedules = await SummaryScheduleRepository(session).lock_for_kinds(user_id=settings.user_id, kinds=kinds)
        if {schedule.kind for schedule in schedules} != set(kinds):
            raise RuntimeError("missing summary schedule for user settings")
        by_id = {schedule.id: schedule for schedule in schedules}
        repository = SummaryJobRepository(session)
        jobs = await repository.lock_open(user_id=settings.user_id, schedule_ids=list(by_id))
        locked_parts = await SummaryJobPartRepository(session).lock_for_jobs([job.id for job in jobs])

    slots = {}
    for schedule in schedules:
        schedule.schedule_version += 1
        if schedule.initialized_at is None:
            schedule.initialized_at = now
        slot = _next(settings, schedule.kind, now)
        slots[schedule.id] = slot
        _set_cursor(schedule, slot)

    parts_by_job = defaultdict(list)
    for part in locked_parts:
        parts_by_job[part.summary_job_id].append(part)

    for job in jobs:
        schedule = by_id[job.schedule_id]
        slot = slots[schedule.id]
        parts = parts_by_job[job.id]
        if job.attempt_count == 0 and slot is not None and job.period_key == slot.period_key:
            if any(part.attempt_count for part in parts):
                raise RuntimeError("summary attempt counters disagree")
            for part in parts:
                await session.delete(part)
            _replan(job, schedule, slot)
            _set_cursor(schedule, _next(settings, schedule.kind, slot.scheduled_at, inclusive=False))
            continue

        reason = "summary_disabled" if slot is None else "summary_schedule_changed"
        sending = job.status is ReminderJobStatus.SENDING
        for part in parts:
            if part.status is SummaryPartStatus.PENDING and (not sending or part.part_number != job.next_part_number):
                part.status = SummaryPartStatus.CANCELLED
                part.finished_at = now
                part.last_error = reason
        if not sending:
            _clear_claim(job)
            job.status = ReminderJobStatus.CANCELLED
            job.next_attempt_at = None
            job.next_part_number = None
            job.finished_at = now
            job.last_error = reason


class SummarySchedulingService:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.sessions = sessions

    async def initialize_batch(self, *, now: datetime, limit: int = DEFAULT_BATCH_SIZE) -> int:
        now = _batch_time(now, limit)
        async with self.sessions() as session:
            candidates = await SummaryScheduleRepository(session).uninitialized(limit=limit)

        initialized = 0
        for schedule_id, user_id in candidates:
            async with self.sessions.begin() as session:
                repository = SummaryScheduleRepository(session)
                settings = await repository.lock_settings(user_id)
                if settings is None:
                    continue
                schedule = await repository.lock(schedule_id=schedule_id, user_id=user_id)
                if schedule is None or schedule.initialized_at is not None:
                    continue
                _set_cursor(schedule, _next(settings, schedule.kind, now))
                schedule.initialized_at = now
            initialized += 1
        return initialized

    async def enqueue_due_batch(self, *, now: datetime, limit: int = DEFAULT_BATCH_SIZE) -> EnqueueResult:
        now = _batch_time(now, limit)
        async with self.sessions() as session:
            candidates = await SummaryScheduleRepository(session).due(now=now, limit=limit)

        result = EnqueueResult()
        for schedule_id, user_id, version in candidates:
            async with self.sessions.begin() as session:
                repository = SummaryScheduleRepository(session)
                settings = await repository.lock_settings(user_id)
                if settings is None:
                    continue
                schedule = await repository.lock(schedule_id=schedule_id, user_id=user_id)
                if (
                    schedule is None or schedule.schedule_version != version or schedule.initialized_at is None
                    or schedule.next_run_at is None or schedule.next_run_at > now
                ):
                    continue
                await self._advance(session, settings, schedule, now, result)
            result.schedules += 1
        return result

    @staticmethod
    async def _advance(
        session: AsyncSession, settings: UserSettings, schedule: SummarySchedule, now: datetime,
        result: EnqueueResult,
    ) -> None:
        assert schedule.next_run_at is not None and schedule.initialized_at is not None
        slot = _next(settings, schedule.kind, schedule.next_run_at)
        if slot is None:
            _set_cursor(schedule, None)
            return
        if (
            slot.scheduled_at < schedule.initialized_at or slot.scheduled_at != schedule.next_run_at
            or slot.period_start_date != schedule.next_local_date
        ):
            # Do not manufacture a historical occurrence from a cursor inconsistent with current preferences.
            _set_cursor(schedule, _next(settings, schedule.kind, max(now, schedule.initialized_at)))
            return

        jobs = SummaryJobRepository(session)
        for _ in range(MAX_SLOT_ADVANCES):
            if slot.scheduled_at > now:
                break
            if not is_within_window(scheduled_at=slot.scheduled_at, expires_at=slot.expires_at, now=now):
                result.expired += 1
            elif await jobs.insert_period(schedule, slot, now=now):
                result.created += 1
            else:
                result.occupied += 1
            following = _next(settings, schedule.kind, slot.scheduled_at, inclusive=False)
            assert following is not None
            slot = following
        _set_cursor(schedule, slot)
