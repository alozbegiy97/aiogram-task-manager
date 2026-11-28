from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm.attributes import flag_modified

from app.config.reminders import CLAIM_LEASE, DEFAULT_BATCH_SIZE, MAX_ATTEMPTS, MAX_BATCH_SIZE, SENDING_LEASE
from app.database.models import (
    NotificationResult, ReminderJob, ReminderJobStatus, ReminderType, Task, TaskStatus, User, UserSettings,
)
from app.repositories.notification_logs import AttemptOutcome, DeliveryError, NotificationLogRepository
from app.repositories.reminder_jobs import ReminderClaim, ReminderJobRepository
from app.repositories.tasks import TaskRepository
from app.services.reminder_queue import as_utc, reminder_window
from app.services.task_creation import utc_now


class PreparationReason(StrEnum):
    JOB_NOT_FOUND = "job_not_found"
    NOT_CLAIMED = "not_claimed"
    STALE_TOKEN = "stale_token"
    LEASE_EXPIRED = "lease_expired"
    NOT_READY = "not_ready"
    TASK_UNAVAILABLE = "task_unavailable"
    TASK_COMPLETED = "task_completed"
    TASK_DELETED = "task_deleted"
    TASK_RESCHEDULED = "task_rescheduled"
    REMINDER_DISABLED = "reminder_disabled"
    SCHEDULE_MISMATCH = "schedule_mismatch"
    EXPIRED = "expired"
    ATTEMPTS_EXHAUSTED = "attempts_exhausted"


@dataclass(frozen=True, slots=True)
class ReminderMessage:
    chat_id: int
    task_title: str
    due_at: datetime
    timezone: str
    kind: ReminderType


@dataclass(frozen=True, slots=True)
class SendPermit:
    claim: ReminderClaim
    attempt_count: int
    expires_at: datetime
    message: ReminderMessage


class SaveResult(StrEnum):
    SAVED = "saved"
    ALREADY_SAVED = "already_saved"
    SUPERSEDED = "superseded"
    DEFERRED = "deferred"


def _validate_batch_size(limit: int) -> None:
    if not 1 <= limit <= MAX_BATCH_SIZE:
        raise ValueError(f"limit must be between 1 and {MAX_BATCH_SIZE}")


def _task_rejection(task: Task | None, job: ReminderJob) -> PreparationReason | None:
    if task is None or task.user_id != job.user_id:
        return PreparationReason.TASK_UNAVAILABLE
    if task.status is TaskStatus.DELETED:
        return PreparationReason.TASK_DELETED
    if task.status is TaskStatus.COMPLETED:
        return PreparationReason.TASK_COMPLETED
    if task.schedule_version != job.schedule_version:
        return PreparationReason.TASK_RESCHEDULED
    return None


def _clear_claim(job: ReminderJob) -> None:
    job.claim_token = None
    job.claimed_at = None
    job.claim_expires_at = None


def _stamp(job: ReminderJob, now: datetime) -> None:
    job.updated_at = now
    # Keep the supplied clock when two transitions share the same timestamp.
    flag_modified(job, "updated_at")


def _finish(job: ReminderJob, status: ReminderJobStatus, reason: str | None, now: datetime) -> None:
    _clear_claim(job)
    job.status = status
    job.finished_at = now
    _stamp(job, now)
    job.last_error = reason


def _job_window(task: Task | None, job: ReminderJob) -> tuple[datetime, datetime] | PreparationReason:
    reason = _task_rejection(task, job)
    if reason is not None:
        return reason
    assert task is not None
    window = reminder_window(task, job.reminder_type)
    if window is None:
        return PreparationReason.REMINDER_DISABLED
    if job.scheduled_at != window[0]:
        return PreparationReason.SCHEDULE_MISMATCH
    return window


def _active_window(task: Task | None, job: ReminderJob, now: datetime) -> datetime | PreparationReason:
    window = _job_window(task, job)
    if isinstance(window, PreparationReason):
        _finish(job, ReminderJobStatus.CANCELLED, window, now)
        return window
    scheduled_at, expires_at = window
    if now >= expires_at:
        _finish(job, ReminderJobStatus.FAILED, PreparationReason.EXPIRED, now)
        return PreparationReason.EXPIRED
    return scheduled_at


def _retry_after(
    job: ReminderJob, task: Task | None, outcome: AttemptOutcome, *, observed_at: datetime, now: datetime,
) -> None:
    window = _job_window(task, job)
    if isinstance(window, PreparationReason):
        _finish(job, ReminderJobStatus.FAILED, window, now)
        return
    if job.attempt_count >= MAX_ATTEMPTS:
        _finish(job, ReminderJobStatus.FAILED, PreparationReason.ATTEMPTS_EXHAUSTED, now)
        return
    scheduled_at, expires_at = window
    assert outcome.retry_after is not None
    next_attempt = max(scheduled_at, now, observed_at + outcome.retry_after)
    if next_attempt >= expires_at:
        _finish(job, ReminderJobStatus.FAILED, PreparationReason.EXPIRED, now)
        return
    _clear_claim(job)
    job.status = ReminderJobStatus.PENDING
    job.next_attempt_at = next_attempt
    job.sending_started_at = None
    job.last_error = DeliveryError.RETRY_AFTER
    _stamp(job, now)


class ReminderDispatch:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.sessions = sessions
        self.clock = clock

    def _now(self) -> datetime:
        return as_utc(self.clock())

    async def claim_ready(self, *, limit: int = DEFAULT_BATCH_SIZE) -> list[ReminderClaim]:
        _validate_batch_size(limit)
        async with self.sessions.begin() as session:
            jobs = await ReminderJobRepository(session).ready_for_update(now=self._now(), limit=limit)
            now = self._now()
            claims = []
            for job in jobs:
                token = uuid4()
                job.status = ReminderJobStatus.CLAIMED
                job.claim_token = token
                job.claimed_at = now
                job.claim_expires_at = now + CLAIM_LEASE
                job.next_attempt_at = None
                _stamp(job, now)
                claims.append(ReminderClaim(job.id, job.task_id, job.user_id, token))
            return claims

    async def prepare_send(self, claim: ReminderClaim) -> SendPermit | PreparationReason:
        async with self.sessions.begin() as session:
            task = await TaskRepository(session).get_for_update(
                user_id=claim.user_id, task_id=claim.task_id, include_deleted=True,
            )
            job = await ReminderJobRepository(session).get_for_update(claim)
            if job is None:
                return PreparationReason.JOB_NOT_FOUND
            if job.status is not ReminderJobStatus.CLAIMED:
                return PreparationReason.NOT_CLAIMED
            if job.claim_token != claim.token:
                return PreparationReason.STALE_TOKEN

            now = self._now()
            assert job.claimed_at is not None and job.claim_expires_at is not None
            if now >= job.claim_expires_at:
                return PreparationReason.LEASE_EXPIRED
            scheduled_at = _active_window(task, job, now)
            if isinstance(scheduled_at, PreparationReason):
                return scheduled_at
            if now < max(scheduled_at, job.claimed_at):
                return PreparationReason.NOT_READY
            if job.attempt_count >= MAX_ATTEMPTS:
                reason = PreparationReason.ATTEMPTS_EXHAUSTED
                _finish(job, ReminderJobStatus.FAILED, reason, now)
                return reason

            assert task is not None
            recipient = (await session.execute(
                select(User.telegram_id, UserSettings.timezone)
                .outerjoin(UserSettings, UserSettings.user_id == User.id)
                .where(User.id == job.user_id)
            )).one()
            message = ReminderMessage(
                recipient.telegram_id, task.title, task.due_at,
                recipient.timezone or task.timezone, job.reminder_type,
            )
            job.status = ReminderJobStatus.SENDING
            job.sending_started_at = now
            job.claim_expires_at = now + SENDING_LEASE
            job.attempt_count += 1
            _stamp(job, now)
            return SendPermit(claim, job.attempt_count, job.claim_expires_at, message)

    async def finish_send(
        self, permit: SendPermit, outcome: AttemptOutcome, *, observed_at: datetime,
    ) -> SaveResult:
        claim = permit.claim
        async with self.sessions.begin() as session:
            task = None
            if outcome.result is NotificationResult.RETRY_AFTER:
                task = await TaskRepository(session).get_for_update(
                    user_id=claim.user_id, task_id=claim.task_id, include_deleted=True,
                )
            job = await ReminderJobRepository(session).get_for_update(claim)
            logs = NotificationLogRepository(session)
            if (
                job is None or job.status is not ReminderJobStatus.SENDING
                or job.claim_token != claim.token or job.attempt_count != permit.attempt_count
            ):
                recorded = await logs.get(claim, permit.attempt_count)
                if recorded is not None and (
                    recorded.result, recorded.telegram_message_id, recorded.error_code
                ) == (outcome.result, outcome.message_id, outcome.error):
                    return SaveResult.ALREADY_SAVED
                return SaveResult.SUPERSEDED

            assert job.sending_started_at is not None
            finished_at = max(as_utc(observed_at), job.sending_started_at)
            now = max(self._now(), finished_at)
            logs.add(job, outcome, now=finished_at)
            if outcome.result is NotificationResult.RETRY_AFTER:
                _retry_after(job, task, outcome, observed_at=as_utc(observed_at), now=now)
            elif outcome.result is NotificationResult.SENT:
                job.sent_at = finished_at
                _finish(job, ReminderJobStatus.SENT, None, now)
            elif outcome.result is NotificationResult.FAILED:
                _finish(job, ReminderJobStatus.FAILED, outcome.error, now)
            else:
                _finish(job, ReminderJobStatus.DELIVERY_UNKNOWN, outcome.error, now)
            return SaveResult.SAVED

    async def recover_claimed(self, *, limit: int = DEFAULT_BATCH_SIZE) -> int:
        _validate_batch_size(limit)
        async with self.sessions.begin() as session:
            repository = ReminderJobRepository(session)
            claims = await repository.expired_claims(now=self._now(), limit=limit)
            tasks = await TaskRepository(session).lock_owned_batch({
                (claim.task_id, claim.user_id) for claim in claims
            })
            owned_tasks = {(task.id, task.user_id): task for task in tasks}
            recovered = 0
            for claim in claims:
                job = await repository.get_for_update(claim)
                if job is None or job.status is not ReminderJobStatus.CLAIMED or job.claim_token != claim.token:
                    continue
                now = self._now()
                assert job.claim_expires_at is not None
                if now < job.claim_expires_at:
                    continue
                task = owned_tasks.get((claim.task_id, claim.user_id))
                scheduled_at = _active_window(task, job, now)
                if isinstance(scheduled_at, datetime):
                    _clear_claim(job)
                    job.status = ReminderJobStatus.PENDING
                    job.next_attempt_at = max(scheduled_at, now)
                    _stamp(job, now)
                recovered += 1
            return recovered

    async def recover_sending(self, *, limit: int = DEFAULT_BATCH_SIZE) -> int:
        _validate_batch_size(limit)
        async with self.sessions.begin() as session:
            now = self._now()
            jobs = await ReminderJobRepository(session).expired_sending_for_update(now=now, limit=limit)
            logs = NotificationLogRepository(session)
            outcome = AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, DeliveryError.LEASE_EXPIRED)
            for job in jobs:
                logs.add(job, outcome, now=now)
                _finish(job, ReminderJobStatus.DELIVERY_UNKNOWN, DeliveryError.LEASE_EXPIRED, now)
            return len(jobs)
