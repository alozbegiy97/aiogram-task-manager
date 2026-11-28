from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import (
    NotificationLog, NotificationResult, NotificationType, ReminderJob, SummaryJob, SummaryJobPart, SummaryScheduleKind,
)
from app.repositories.reminder_jobs import ReminderClaim


class DeliveryError(StrEnum):
    RETRY_AFTER = "telegram_retry_after"
    BAD_REQUEST = "telegram_bad_request"
    FORBIDDEN = "telegram_forbidden"
    NOT_FOUND = "telegram_not_found"
    UNAUTHORIZED = "telegram_unauthorized"
    CONFLICT = "telegram_conflict"
    MIGRATED_CHAT = "telegram_migrated_chat"
    ENTITY_TOO_LARGE = "telegram_entity_too_large"
    TIMEOUT = "telegram_timeout"
    NETWORK = "telegram_network_error"
    SERVER = "telegram_server_error"
    INVALID_RESPONSE = "telegram_invalid_response"
    API_ERROR = "telegram_api_error"
    TRANSPORT_ERROR = "unexpected_transport_error"
    WINDOW_EXPIRED = "window_expired_before_request"
    WINDOW_NOT_READY = "window_not_ready_before_request"
    INSUFFICIENT_LEASE = "insufficient_sending_lease"
    LEASE_EXPIRED = "sending_lease_expired"


ERROR_MESSAGES = {
    DeliveryError.RETRY_AFTER: "Telegram requested a delay before the next attempt.",
    DeliveryError.BAD_REQUEST: "Telegram rejected the request as invalid.",
    DeliveryError.FORBIDDEN: "Telegram denied access to the chat.",
    DeliveryError.NOT_FOUND: "Telegram could not find the chat or resource.",
    DeliveryError.UNAUTHORIZED: "Telegram rejected the bot credentials.",
    DeliveryError.CONFLICT: "Telegram returned a conflict.",
    DeliveryError.MIGRATED_CHAT: "Telegram reported a migrated chat.",
    DeliveryError.ENTITY_TOO_LARGE: "Telegram rejected the request size.",
    DeliveryError.TIMEOUT: "The response did not arrive within the request timeout.",
    DeliveryError.NETWORK: "A network error left delivery unconfirmed.",
    DeliveryError.SERVER: "A server error left delivery unconfirmed.",
    DeliveryError.INVALID_RESPONSE: "Telegram returned an unusable response.",
    DeliveryError.API_ERROR: "Telegram returned an unclassified API error.",
    DeliveryError.TRANSPORT_ERROR: "The transport did not confirm delivery.",
    DeliveryError.WINDOW_EXPIRED: "The reminder window closed before the request started.",
    DeliveryError.WINDOW_NOT_READY: "The clock moved before the start of the sending attempt.",
    DeliveryError.INSUFFICIENT_LEASE: "The remaining lease was too short to start the request.",
    DeliveryError.LEASE_EXPIRED: "The sending lease expired before a result was recorded.",
}


@dataclass(frozen=True, slots=True)
class AttemptOutcome:
    result: NotificationResult
    error: DeliveryError | None = None
    message_id: int | None = None
    retry_after: timedelta | None = None


class NotificationLogRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    def add(self, job: ReminderJob, outcome: AttemptOutcome, *, now: datetime) -> None:
        assert job.sending_started_at is not None
        self.session.add(NotificationLog(
            user_id=job.user_id,
            reminder_job_id=job.id,
            notification_type=NotificationType(job.reminder_type.value),
            attempt_number=job.attempt_count,
            result=outcome.result,
            started_at=job.sending_started_at,
            finished_at=now,
            telegram_message_id=outcome.message_id,
            error_code=outcome.error,
            error_message=ERROR_MESSAGES[outcome.error] if outcome.error is not None else None,
        ))

    async def get(self, claim: ReminderClaim, attempt_number: int) -> NotificationLog | None:
        return await self.session.scalar(select(NotificationLog).where(
            NotificationLog.user_id == claim.user_id,
            NotificationLog.reminder_job_id == claim.job_id,
            NotificationLog.attempt_number == attempt_number,
        ))

    def add_summary(
        self, job: SummaryJob, part: SummaryJobPart, outcome: AttemptOutcome, *, now: datetime,
    ) -> None:
        assert part.sending_started_at is not None
        self.session.add(NotificationLog(
            user_id=job.user_id, summary_job_id=job.id, summary_job_part_id=part.id,
            notification_type=NotificationType(job.kind.value), attempt_number=part.attempt_count,
            result=outcome.result, started_at=part.sending_started_at, finished_at=now,
            telegram_message_id=outcome.message_id, error_code=outcome.error,
            error_message=ERROR_MESSAGES[outcome.error] if outcome.error is not None else None,
        ))

    async def get_summary(
        self, *, user_id: int, job_id: int, part_id: int, kind: SummaryScheduleKind, attempt_number: int,
    ) -> NotificationLog | None:
        return await self.session.scalar(select(NotificationLog).where(
            NotificationLog.user_id == user_id, NotificationLog.summary_job_id == job_id,
            NotificationLog.summary_job_part_id == part_id, NotificationLog.notification_type == NotificationType(kind.value),
            NotificationLog.attempt_number == attempt_number,
        ).with_for_update())
