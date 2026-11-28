import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol
from zoneinfo import ZoneInfo

from aiogram.exceptions import (
    ClientDecodeError,
    TelegramAPIError,
    TelegramBadRequest,
    TelegramConflictError,
    TelegramEntityTooLarge,
    TelegramForbiddenError,
    TelegramMigrateToChat,
    TelegramNetworkError,
    TelegramNotFound,
    TelegramRetryAfter,
    TelegramServerError,
    TelegramUnauthorizedError,
)
from aiogram.methods import SendMessage
from aiogram.types import Message
from aiohttp import ClientError
from asyncpg import PostgresError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as DatabaseTimeoutError

from app.config.reminders import MINIMUM_SENDING_LEASE, REQUEST_TIMEOUT_SECONDS
from app.database.models import NotificationResult, ReminderType
from app.polling import is_retryable_database_error
from app.repositories.notification_logs import AttemptOutcome, DeliveryError
from app.repositories.reminder_jobs import ReminderClaim
from app.services.reminder_dispatch import (
    PreparationReason, ReminderDispatch, ReminderMessage, SaveResult, SendPermit,
)
from app.services.reminder_queue import MAIN_CATCH_UP, as_utc
from app.services.task_creation import utc_now


MAX_MESSAGE_UNITS = 4096

PERMANENT_ERRORS = {
    TelegramBadRequest: DeliveryError.BAD_REQUEST,
    TelegramForbiddenError: DeliveryError.FORBIDDEN,
    TelegramNotFound: DeliveryError.NOT_FOUND,
    TelegramUnauthorizedError: DeliveryError.UNAUTHORIZED,
    TelegramConflictError: DeliveryError.CONFLICT,
    TelegramMigrateToChat: DeliveryError.MIGRATED_CHAT,
    TelegramEntityTooLarge: DeliveryError.ENTITY_TOO_LARGE,
}


class TelegramSender(Protocol):
    async def __call__(self, method: SendMessage, *, request_timeout: int) -> Message: ...


@dataclass(frozen=True, slots=True)
class DeliveryReport:
    result: NotificationResult
    save_result: SaveResult


def format_reminder(task_id: int, message: ReminderMessage) -> str:
    local = message.due_at.astimezone(ZoneInfo(message.timezone))
    heading = "⏰ Наступил срок задачи" if message.kind is ReminderType.MAIN else "🔔 Приближается срок задачи"
    header = f"{heading} #{task_id}\n"
    footer = f"\nСрок: {local:%d.%m.%Y в %H:%M} ({message.timezone})"
    budget = MAX_MESSAGE_UNITS - len((header + footer).encode("utf-16-le")) // 2
    title_bytes = message.task_title.encode("utf-16-le")
    title = message.task_title
    if len(title_bytes) > budget * 2:
        title = title_bytes[:(budget - 1) * 2].decode("utf-16-le", errors="ignore") + "…"
    return header + title + footer


def _classify_error(error: Exception) -> AttemptOutcome:
    if isinstance(error, TelegramRetryAfter) and error.retry_after > 0:
        # A larger delay is already outside either reminder window.
        delay = min(error.retry_after, int(MAIN_CATCH_UP.total_seconds()))
        return AttemptOutcome(
            NotificationResult.RETRY_AFTER, DeliveryError.RETRY_AFTER, retry_after=timedelta(seconds=delay),
        )
    for error_type, reason in PERMANENT_ERRORS.items():
        if isinstance(error, error_type):
            return AttemptOutcome(NotificationResult.FAILED, reason)
    if isinstance(error, TimeoutError):
        reason = DeliveryError.TIMEOUT
    elif isinstance(error, TelegramNetworkError) and isinstance(getattr(error, "original", None), TimeoutError):
        reason = DeliveryError.TIMEOUT
    elif isinstance(error, (TelegramNetworkError, ClientError, OSError)):
        reason = DeliveryError.NETWORK
    elif isinstance(error, TelegramServerError):
        reason = DeliveryError.SERVER
    elif isinstance(error, ClientDecodeError):
        reason = DeliveryError.INVALID_RESPONSE
    elif isinstance(error, TelegramAPIError):
        reason = DeliveryError.API_ERROR
    else:
        reason = DeliveryError.TRANSPORT_ERROR
    return AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, reason)


class ReminderDelivery:
    def __init__(
        self, dispatch: ReminderDispatch, sender: TelegramSender, *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.dispatch = dispatch
        self.sender = sender
        self.clock = clock

    async def deliver(self, claim: ReminderClaim) -> DeliveryReport | PreparationReason:
        permit = await self.dispatch.prepare_send(claim)
        if isinstance(permit, PreparationReason):
            return permit
        method = SendMessage(
            chat_id=permit.message.chat_id,
            text=format_reminder(claim.task_id, permit.message),
            parse_mode=None,
        )
        now = as_utc(self.clock())
        window_end = as_utc(permit.message.due_at)
        if permit.message.kind is ReminderType.MAIN:
            window_end += MAIN_CATCH_UP
        if permit.expires_at - now < MINIMUM_SENDING_LEASE:
            outcome = AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, DeliveryError.INSUFFICIENT_LEASE)
        elif now >= window_end:
            outcome = AttemptOutcome(NotificationResult.FAILED, DeliveryError.WINDOW_EXPIRED)
        else:
            try:
                async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
                    response = await self.sender(method, request_timeout=REQUEST_TIMEOUT_SECONDS)
                if response.message_id > 0:
                    outcome = AttemptOutcome(NotificationResult.SENT, message_id=response.message_id)
                else:
                    outcome = AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE)
            except Exception as error:
                # Once the transport is invoked, an unclassified error cannot prove non-delivery.
                outcome = _classify_error(error)
        saved = await self._save(permit, outcome, observed_at=as_utc(self.clock()))
        return DeliveryReport(outcome.result, saved)

    async def _save(
        self, permit: SendPermit, outcome: AttemptOutcome, *, observed_at: datetime,
    ) -> SaveResult:
        for _ in range(2):
            try:
                return await self.dispatch.finish_send(permit, outcome, observed_at=observed_at)
            except (DBAPIError, PostgresError) as error:
                if not is_retryable_database_error(error):
                    raise
            except (DatabaseTimeoutError, OSError):
                continue
        return SaveResult.DEFERRED
