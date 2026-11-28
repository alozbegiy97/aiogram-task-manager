from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm.attributes import flag_modified

from app.config.reminders import CLAIM_LEASE, DEFAULT_BATCH_SIZE, MAX_ATTEMPTS, MAX_BATCH_SIZE, SENDING_LEASE
from app.database.models import ReminderJobStatus, SummaryJob, SummaryJobPart, SummaryPartStatus, SummaryScheduleKind, User
from app.repositories.summary_job_parts import SummaryJobPartRepository
from app.repositories.summary_jobs import SummaryJobRepository
from app.services.reminder_queue import as_utc
from app.services.summary_snapshots import SummarySnapshotService, current_snapshot_part, lock_summary_job
from app.services.task_creation import utc_now


class SummaryPreparationReason(StrEnum):
    JOB_NOT_FOUND = "job_not_found"
    UNSUPPORTED_KIND = "unsupported_kind"
    NOT_CLAIMED = "not_claimed"
    STALE_TOKEN = "stale_token"
    LEASE_EXPIRED = "lease_expired"
    NOT_READY = "not_ready"
    SCHEDULE_CHANGED = "summary_schedule_changed"
    DISABLED = "summary_disabled"
    EXPIRED = "expired"
    SNAPSHOT_UNAVAILABLE = "snapshot_unavailable"
    INCONSISTENT_SNAPSHOT = "inconsistent_snapshot"
    ATTEMPTS_EXHAUSTED = "attempts_exhausted"


@dataclass(frozen=True, slots=True)
class SummaryClaim:
    job_id: int
    user_id: int
    claim_token: UUID


@dataclass(frozen=True, slots=True)
class SummarySendPermit:
    job_id: int
    user_id: int
    kind: SummaryScheduleKind
    part_id: int
    part_number: int
    part_count: int
    attempt_number: int
    claim_token: UUID
    chat_id: int
    body: str
    sending_started_at: datetime
    claim_expires_at: datetime
    expires_at: datetime


def _stamp(row: SummaryJob | SummaryJobPart, now: datetime) -> None:
    row.updated_at = now
    flag_modified(row, "updated_at")


def _stop_waiting(
    job: SummaryJob, parts: Sequence[SummaryJobPart], *,
    status: ReminderJobStatus, reason: SummaryPreparationReason, now: datetime,
) -> SummaryPreparationReason:
    for part in parts:
        if part.status is SummaryPartStatus.PENDING:
            part.status = SummaryPartStatus.CANCELLED
            part.finished_at = now
            part.last_error = reason
            _stamp(part, now)
    job.status = status
    job.finished_at = now
    job.last_error = reason
    job.claim_token = None
    job.claimed_at = None
    job.claim_expires_at = None
    job.next_part_number = None
    _stamp(job, now)
    return reason


class SummaryDispatch:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.sessions = sessions
        self.clock = clock
        self.snapshots = SummarySnapshotService(sessions)

    def _now(self) -> datetime:
        return as_utc(self.clock())

    async def claim_ready(self, *, limit: int = DEFAULT_BATCH_SIZE) -> list[SummaryClaim]:
        if not 1 <= limit <= MAX_BATCH_SIZE:
            raise ValueError(f"limit must be between 1 and {MAX_BATCH_SIZE}")
        claims = []
        async with self.sessions() as session, session.begin():
            jobs = await SummaryJobRepository(session).ready_for_update(now=self._now(), limit=limit)
            now = self._now()
            for job in jobs:
                token = uuid4()
                job.status = ReminderJobStatus.CLAIMED
                job.claim_token = token
                job.claimed_at = now
                job.claim_expires_at = now + CLAIM_LEASE
                job.next_attempt_at = None
                _stamp(job, now)
                claims.append(SummaryClaim(job.id, job.user_id, token))
        return claims

    async def prepare_send(self, claim: SummaryClaim) -> SummarySendPermit | SummaryPreparationReason:
        # The snapshot commits separately. A settings edit can invalidate it before authorization.
        await self.snapshots.prepare(
            user_id=claim.user_id, job_id=claim.job_id, claim_token=claim.claim_token, snapshot_at=self._now(),
        )
        async with self.sessions() as session, session.begin():
            result = await self._authorize(session, claim)
        return result

    async def _authorize(
        self, session: AsyncSession, claim: SummaryClaim,
    ) -> SummarySendPermit | SummaryPreparationReason:
        reason = SummaryPreparationReason
        locked = await lock_summary_job(session, user_id=claim.user_id, job_id=claim.job_id)
        if locked is None:
            return reason.JOB_NOT_FOUND
        settings, schedule, job = locked
        if job.kind not in (SummaryScheduleKind.MORNING, SummaryScheduleKind.WEEKLY):
            return reason.UNSUPPORTED_KIND
        if job.status is not ReminderJobStatus.CLAIMED:
            return reason.NOT_CLAIMED
        if job.claim_token != claim.claim_token:
            return reason.STALE_TOKEN

        parts = sorted(
            await SummaryJobPartRepository(session).lock_for_jobs([job.id]), key=lambda part: part.part_number,
        )
        chat_id = (await session.execute(select(User.telegram_id).where(User.id == job.user_id))).scalar_one()
        now = self._now()
        assert job.claimed_at is not None and job.claim_expires_at is not None
        if now >= job.claim_expires_at:
            return reason.LEASE_EXPIRED
        if now < max(job.claimed_at, job.scheduled_at):
            return reason.NOT_READY
        enabled = settings.morning_enabled if job.kind is SummaryScheduleKind.MORNING else settings.weekly_enabled
        if not enabled:
            return _stop_waiting(job, parts, status=ReminderJobStatus.CANCELLED, reason=reason.DISABLED, now=now)
        if (
            schedule.initialized_at is None or schedule.schedule_version != job.schedule_version
            or settings.timezone != job.timezone
        ):
            return _stop_waiting(job, parts, status=ReminderJobStatus.CANCELLED, reason=reason.SCHEDULE_CHANGED, now=now)
        if now >= job.expires_at:
            return _stop_waiting(job, parts, status=ReminderJobStatus.FAILED, reason=reason.EXPIRED, now=now)
        if job.snapshot_at is None and not parts and not job.attempt_count:
            return reason.SNAPSHOT_UNAVAILABLE
        part = current_snapshot_part(job, parts)
        if part is None:
            return _stop_waiting(job, parts, status=ReminderJobStatus.FAILED, reason=reason.INCONSISTENT_SNAPSHOT, now=now)
        if part.attempt_count >= MAX_ATTEMPTS:
            return _stop_waiting(job, parts, status=ReminderJobStatus.FAILED, reason=reason.ATTEMPTS_EXHAUSTED, now=now)

        job.status = ReminderJobStatus.SENDING
        job.sending_started_at = now
        job.claim_expires_at = now + SENDING_LEASE
        job.attempt_count += 1
        job.last_error = None
        _stamp(job, now)
        part.status = SummaryPartStatus.SENDING
        part.sending_started_at = now
        part.attempt_count += 1
        part.last_error = None
        _stamp(part, now)
        assert job.part_count is not None
        return SummarySendPermit(
            job_id=job.id, user_id=job.user_id, kind=job.kind, part_id=part.id,
            part_number=part.part_number, part_count=job.part_count, attempt_number=part.attempt_count,
            claim_token=claim.claim_token, chat_id=chat_id, body=part.body, sending_started_at=now,
            claim_expires_at=job.claim_expires_at, expires_at=job.expires_at,
        )
