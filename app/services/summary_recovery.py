import logging
from collections.abc import Callable, Sequence
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config.reminders import DEFAULT_BATCH_SIZE, MAX_ATTEMPTS, MAX_BATCH_SIZE
from app.database.models import (
    NotificationResult, ReminderJobStatus as JobStatus, SummaryJob, SummaryJobPart, SummaryPartStatus as PartStatus,
)
from app.repositories.notification_logs import AttemptOutcome, DeliveryError
from app.repositories.summary_job_parts import SummaryJobPartRepository
from app.repositories.summary_jobs import SummaryJobRepository
from app.services.reminder_queue import as_utc
from app.services.summary_dispatch import SummaryPreparationReason, _stamp, _stop_waiting
from app.services.summary_results import SummaryResults, _schedule_stop
from app.services.summary_snapshots import current_snapshot_part, lock_summary_job
from app.services.task_creation import utc_now


logger = logging.getLogger(__name__)


def _sending_part(job: SummaryJob, parts: Sequence[SummaryJobPart]) -> SummaryJobPart | None:
    number = job.next_part_number
    started_at = job.sending_started_at
    if (
        number is None or not 1 <= number <= len(parts) or job.part_count != len(parts)
        or started_at is None or job.snapshot_at is None
        or sum(part.attempt_count for part in parts) != job.attempt_count
    ):
        return None
    part = parts[number - 1]
    if (
        part.summary_job_id != job.id or part.part_number != number or part.status is not PartStatus.SENDING
        or not 1 <= part.attempt_count <= MAX_ATTEMPTS or part.sending_started_at != started_at
    ):
        return None
    return part


def _valid_claimed_snapshot(job: SummaryJob, parts: Sequence[SummaryJobPart]) -> bool:
    if job.snapshot_at is None:
        return not parts and not job.attempt_count and job.part_count is None and job.next_part_number is None
    return current_snapshot_part(job, parts) is not None


class SummaryRecovery:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.sessions = sessions
        self.clock = clock

    async def recover_claimed(self, *, limit: int = DEFAULT_BATCH_SIZE) -> int:
        return await self._recover(JobStatus.CLAIMED, limit=limit)

    async def recover_sending(self, *, limit: int = DEFAULT_BATCH_SIZE) -> int:
        return await self._recover(JobStatus.SENDING, limit=limit)

    async def _recover(self, status: JobStatus, *, limit: int) -> int:
        if not 1 <= limit <= MAX_BATCH_SIZE:
            raise ValueError(f"limit must be between 1 and {MAX_BATCH_SIZE}")
        async with self.sessions() as session:
            candidates = await SummaryJobRepository(session).expired_candidates(
                status=status, now=as_utc(self.clock()), limit=limit,
            )

        recovered = 0
        for job_id, user_id, token, attempts, part_number, started_at in candidates:
            async with self.sessions() as session, session.begin():
                locked = await lock_summary_job(session, user_id=user_id, job_id=job_id)
                if locked is None:
                    continue
                settings, schedule, job = locked
                if (
                    job.status is not status or job.claim_token != token or job.attempt_count != attempts
                    or job.next_part_number != part_number or job.sending_started_at != started_at
                ):
                    continue
                parts = sorted(
                    await SummaryJobPartRepository(session).lock_for_jobs([job.id]), key=lambda part: part.part_number,
                )
                now = as_utc(self.clock())
                if job.claim_expires_at is None or now < job.claim_expires_at:
                    continue

                if status is JobStatus.SENDING:
                    part = _sending_part(job, parts)
                    if part is None:
                        logger.warning("summary_recovery_inconsistent_sending job_id=%d", job.id)
                        continue
                    assert started_at is not None
                    finished_at = max(now, started_at, part.request_reserved_at or started_at)
                    SummaryResults.record_locked(
                        session, job, part, parts, settings, schedule,
                        AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, DeliveryError.LEASE_EXPIRED),
                        finished_at, finished_at,
                    )
                else:
                    self._recover_claimed(job, parts, _schedule_stop(job, settings, schedule, parts), now)
            recovered += 1
        return recovered

    @staticmethod
    def _recover_claimed(
        job: SummaryJob, parts: Sequence[SummaryJobPart], blocked_by: str | None, now: datetime,
    ) -> None:
        reason = SummaryPreparationReason
        if blocked_by:
            rejection = reason.DISABLED if blocked_by == "summary_disabled" else reason.SCHEDULE_CHANGED
            _stop_waiting(job, parts, status=JobStatus.CANCELLED, reason=rejection, now=now)
        elif now >= job.expires_at:
            _stop_waiting(job, parts, status=JobStatus.FAILED, reason=reason.EXPIRED, now=now)
        elif not _valid_claimed_snapshot(job, parts):
            _stop_waiting(job, parts, status=JobStatus.FAILED, reason=reason.INCONSISTENT_SNAPSHOT, now=now)
        else:
            job.status = JobStatus.PENDING
            job.claim_token = job.claimed_at = job.claim_expires_at = None
            job.next_attempt_at = max(job.scheduled_at, now)
            _stamp(job, now)
