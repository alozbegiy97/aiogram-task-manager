import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta

from aiogram.exceptions import TelegramRetryAfter
from aiogram.methods import SendMessage
from asyncpg import PostgresError
from sqlalchemy.exc import DBAPIError, TimeoutError as DatabaseTimeoutError

from app.config.reminders import REQUEST_TIMEOUT_SECONDS
from app.database.models import NotificationResult
from app.polling import is_retryable_database_error
from app.repositories.notification_logs import AttemptOutcome, DeliveryError
from app.services.reminder_delivery import DeliveryReport, TelegramSender, _classify_error
from app.services.reminder_dispatch import SaveResult
from app.services.reminder_queue import as_utc
from app.services.summary_dispatch import SummarySendPermit
from app.services.summary_results import ReservationResult, SummaryResults, preflight_outcome
from app.services.task_creation import utc_now


class SummaryDelivery:
    def __init__(
        self, results: SummaryResults, sender: TelegramSender, *, clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.results = results
        self.sender = sender
        self.clock = clock

    async def deliver(self, permit: SummarySendPermit) -> DeliveryReport | ReservationResult:
        reservation = await self.results.reserve_request(permit)
        if isinstance(reservation, AttemptOutcome):
            return DeliveryReport(reservation.result, SaveResult.SAVED)
        if reservation is not ReservationResult.RESERVED:
            return reservation

        method = SendMessage(chat_id=permit.chat_id, text=permit.body, parse_mode=None)
        now = as_utc(self.clock())
        outcome = preflight_outcome(permit, now)
        if outcome is None:
            try:
                async with asyncio.timeout(REQUEST_TIMEOUT_SECONDS):
                    response = await self.sender(method, request_timeout=REQUEST_TIMEOUT_SECONDS)
                message_id = getattr(response, "message_id", None)
                if type(message_id) is int and 0 < message_id <= (1 << 63) - 1:
                    outcome = AttemptOutcome(NotificationResult.SENT, message_id=message_id)
                else:
                    outcome = AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE)
            except TelegramRetryAfter as error:
                if type(error.retry_after) is int and error.retry_after > 0:
                    try:
                        delay = timedelta(seconds=error.retry_after)
                    except OverflowError:
                        delay = timedelta.max
                    outcome = AttemptOutcome(
                        NotificationResult.RETRY_AFTER, DeliveryError.RETRY_AFTER, retry_after=delay,
                    )
                else:
                    outcome = AttemptOutcome(NotificationResult.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE)
            except Exception as error:
                outcome = _classify_error(error)
        saved = await self._save(permit, outcome, observed_at=as_utc(self.clock()))
        return DeliveryReport(outcome.result, saved)

    async def _save(
        self, permit: SummarySendPermit, outcome: AttemptOutcome, *, observed_at: datetime,
    ) -> SaveResult:
        for attempt in range(2):
            try:
                return await self.results.finish_send(permit, outcome, observed_at=observed_at)
            except (DBAPIError, PostgresError) as error:
                if attempt or not is_retryable_database_error(error):
                    raise
            except (DatabaseTimeoutError, OSError):
                if attempt:
                    raise
        raise AssertionError("Result save loop exhausted")
