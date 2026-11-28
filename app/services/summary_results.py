from collections.abc import Callable, Sequence
from datetime import datetime
from enum import StrEnum

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config.reminders import MAX_ATTEMPTS, MINIMUM_SENDING_LEASE
from app.database.models import (
    NotificationResult, ReminderJobStatus as JobStatus, SummaryJob, SummaryJobPart,
    SummaryPartStatus as PartStatus, SummarySchedule, SummaryScheduleKind, User, UserSettings,
)
from app.repositories.notification_logs import AttemptOutcome, DeliveryError, NotificationLogRepository
from app.repositories.summary_job_parts import SummaryJobPartRepository
from app.services.reminder_dispatch import SaveResult
from app.services.reminder_queue import as_utc
from app.services.summary_dispatch import SummarySendPermit, _stamp
from app.services.summary_snapshots import lock_summary_job
from app.services.task_creation import utc_now


class ReservationResult(StrEnum):
    RESERVED = "reserved"
    ALREADY_RESERVED = "already_reserved"
    STALE_PERMIT = "stale_permit"
    NOT_READY = "not_ready"


def preflight_outcome(permit: SummarySendPermit, now: datetime) -> AttemptOutcome | None:
    if permit.claim_expires_at - now < MINIMUM_SENDING_LEASE:
        return AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, DeliveryError.INSUFFICIENT_LEASE)
    if now < permit.sending_started_at:
        return AttemptOutcome(NotificationResult.FAILED, DeliveryError.WINDOW_NOT_READY)
    if now >= permit.expires_at:
        return AttemptOutcome(NotificationResult.FAILED, DeliveryError.WINDOW_EXPIRED)
    return None


def _active_part(
    job: SummaryJob, parts: Sequence[SummaryJobPart], permit: SummarySendPermit,
) -> SummaryJobPart | None:
    if (
        job.status is not JobStatus.SENDING or job.kind is not permit.kind
        or job.claim_token != permit.claim_token or job.next_part_number != permit.part_number
        or job.part_count != permit.part_count or job.sending_started_at != permit.sending_started_at
        or job.claim_expires_at != permit.claim_expires_at or job.expires_at != permit.expires_at
    ):
        return None
    for part in parts:
        if (
            part.id == permit.part_id and part.summary_job_id == job.id and part.part_number == permit.part_number
            and part.status is PartStatus.SENDING and part.attempt_count == permit.attempt_number
            and part.sending_started_at == permit.sending_started_at and part.body == permit.body
        ):
            return part
    return None


def _schedule_stop(
    job: SummaryJob, settings: UserSettings, schedule: SummarySchedule, parts: Sequence[SummaryJobPart],
) -> str | None:
    enabled = settings.morning_enabled if job.kind is SummaryScheduleKind.MORNING else settings.weekly_enabled
    if not enabled:
        return "summary_disabled"
    if (
        schedule.initialized_at is None or schedule.schedule_version != job.schedule_version
        or settings.timezone != job.timezone or any(part.status is PartStatus.CANCELLED for part in parts)
    ):
        return "summary_schedule_changed"
    return None


def _finish_part(part: SummaryJobPart, status: PartStatus, error: str | None, at: datetime) -> None:
    part.status = status
    part.last_error = error
    part.finished_at = at
    if status is PartStatus.SENT:
        part.sent_at = at


def _finish_job(
    job: SummaryJob, parts: Sequence[SummaryJobPart], status: JobStatus, error: str | None, at: datetime,
) -> None:
    job.status = status
    job.finished_at = at
    job.last_error = error
    job.next_part_number = None
    if status is JobStatus.SENT:
        job.sent_at = at
    for part in parts:
        if part.status is PartStatus.PENDING:
            _finish_part(part, PartStatus.CANCELLED, error, at)
            _stamp(part, at)


class SummaryResults:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.sessions = sessions
        self.clock = clock

    async def reserve_request(self, permit: SummarySendPermit) -> ReservationResult | AttemptOutcome:
        async with self.sessions() as session, session.begin():
            locked = await lock_summary_job(session, user_id=permit.user_id, job_id=permit.job_id)
            if locked is None:
                return ReservationResult.STALE_PERMIT
            settings, schedule, job = locked
            parts = await SummaryJobPartRepository(session).lock_for_jobs([job.id])
            part = _active_part(job, parts, permit)
            if part is None:
                return ReservationResult.STALE_PERMIT
            if part.request_reserved_at is not None:
                return ReservationResult.ALREADY_RESERVED
            chat_id = await session.scalar(select(User.telegram_id).where(User.id == job.user_id))
            if chat_id != permit.chat_id:
                return ReservationResult.STALE_PERMIT
            now = as_utc(self.clock())
            if now < max(job.scheduled_at, permit.sending_started_at):
                return ReservationResult.NOT_READY
            outcome = preflight_outcome(permit, now)
            if outcome is not None:
                self.record_locked(session, job, part, parts, settings, schedule, outcome, now, now)
                return outcome
            part.request_reserved_at = now
            _stamp(part, now)
        return ReservationResult.RESERVED

    async def finish_send(
        self, permit: SummarySendPermit, outcome: AttemptOutcome, *, observed_at: datetime,
    ) -> SaveResult:
        observed_at = as_utc(observed_at)
        async with self.sessions() as session, session.begin():
            locked = await lock_summary_job(session, user_id=permit.user_id, job_id=permit.job_id)
            if locked is None:
                return SaveResult.SUPERSEDED
            settings, schedule, job = locked
            parts = await SummaryJobPartRepository(session).lock_for_jobs([job.id])
            part = _active_part(job, parts, permit)
            if part is None or part.request_reserved_at is None:
                recorded = await NotificationLogRepository(session).get_summary(
                    user_id=permit.user_id, job_id=permit.job_id, part_id=permit.part_id,
                    kind=permit.kind, attempt_number=permit.attempt_number,
                )
                if recorded and (
                    recorded.started_at, recorded.result, recorded.telegram_message_id, recorded.error_code
                ) == (permit.sending_started_at, outcome.result, outcome.message_id, outcome.error):
                    return SaveResult.ALREADY_SAVED
                return SaveResult.SUPERSEDED
            finished_at = max(observed_at, part.request_reserved_at, permit.sending_started_at)
            self.record_locked(
                session, job, part, parts, settings, schedule, outcome,
                finished_at, max(as_utc(self.clock()), finished_at),
            )
        return SaveResult.SAVED

    @staticmethod
    def record_locked(
        session: AsyncSession, job: SummaryJob, part: SummaryJobPart, parts: Sequence[SummaryJobPart],
        settings: UserSettings, schedule: SummarySchedule, outcome: AttemptOutcome,
        finished_at: datetime, now: datetime,
    ) -> None:
        NotificationLogRepository(session).add_summary(job, part, outcome, now=finished_at)
        job.claim_token = job.claimed_at = job.claim_expires_at = job.sending_started_at = None
        _stamp(job, now)
        _stamp(part, now)

        if outcome.result is NotificationResult.SENT:
            _finish_part(part, PartStatus.SENT, None, finished_at)
            if part.part_number == job.part_count:
                _finish_job(job, parts, JobStatus.SENT, None, finished_at)
                return
            stop = _schedule_stop(job, settings, schedule, parts)
            if stop:
                _finish_job(job, parts, JobStatus.CANCELLED, stop, now)
            elif now >= job.expires_at:
                _finish_job(job, parts, JobStatus.FAILED, "summary_window_expired", now)
            else:
                job.status = JobStatus.PENDING
                job.next_part_number = part.part_number + 1
                job.next_attempt_at = now
                job.last_error = None
            return

        if outcome.result is NotificationResult.RETRY_AFTER:
            assert outcome.retry_after is not None and outcome.retry_after.total_seconds() > 0
            stop = _schedule_stop(job, settings, schedule, parts)
            status = JobStatus.CANCELLED if stop else JobStatus.FAILED
            if not stop and part.attempt_count >= MAX_ATTEMPTS:
                stop = "attempts_exhausted"
            if not stop and (now >= job.expires_at or outcome.retry_after >= job.expires_at - finished_at):
                stop = "summary_window_expired"
            if stop:
                _finish_part(part, PartStatus.FAILED, stop, finished_at)
                _finish_job(job, parts, status, stop, now)
            else:
                job.status = JobStatus.PENDING
                job.next_attempt_at = max(job.scheduled_at, now, finished_at + outcome.retry_after)
                job.last_error = part.last_error = outcome.error
                part.status = PartStatus.PENDING
                part.request_reserved_at = None
            return

        unknown = outcome.result is NotificationResult.DELIVERY_UNKNOWN
        _finish_part(part, PartStatus.DELIVERY_UNKNOWN if unknown else PartStatus.FAILED, outcome.error, finished_at)
        _finish_job(job, parts, JobStatus.DELIVERY_UNKNOWN if unknown else JobStatus.FAILED, outcome.error, now)
