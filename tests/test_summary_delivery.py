import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter, TelegramServerError

from app.database.models import NotificationResult as Result, SummaryScheduleKind
from app.repositories.notification_logs import DeliveryError
from app.services.reminder_dispatch import SaveResult
from app.services.summary_delivery import SummaryDelivery
from app.services.summary_dispatch import SummarySendPermit
from app.services.summary_results import ReservationResult


NOW = datetime(2026, 11, 23, tzinfo=UTC)


@pytest.mark.parametrize(("reply", "expected", "code"), [
    (1, Result.SENT, None),
    (0, Result.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE),
    (True, Result.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE),
    (None, Result.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE),
    (1 << 63, Result.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE),
    ("retry", Result.RETRY_AFTER, DeliveryError.RETRY_AFTER),
    ("bad_retry", Result.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE),
    ("blocked", Result.FAILED, DeliveryError.FORBIDDEN),
    ("timeout", Result.DELIVERY_UNKNOWN, DeliveryError.TIMEOUT),
    ("network", Result.DELIVERY_UNKNOWN, DeliveryError.NETWORK),
    ("server", Result.DELIVERY_UNKNOWN, DeliveryError.SERVER),
    ("unclassified", Result.DELIVERY_UNKNOWN, DeliveryError.TRANSPORT_ERROR),
])
def test_outcome_classification_and_unchanged_plain_text(reply, expected, code, caplog):
    async def exercise():
        snapshot = "<body>&_* secret"
        permit = SummarySendPermit(
            1, 2, SummaryScheduleKind.WEEKLY, 3, 1, 1, 1, uuid4(), 42, snapshot,
            NOW, NOW + timedelta(minutes=1), NOW + timedelta(days=1),
        )
        results = SimpleNamespace(
            reserve_request=AsyncMock(return_value=ReservationResult.RESERVED),
            finish_send=AsyncMock(return_value=SaveResult.SAVED),
        )

        async def respond(method, *, request_timeout):
            assert (method.chat_id, method.text, method.parse_mode, request_timeout) == (42, snapshot, None, 12)
            if reply in ("retry", "bad_retry"):
                raise TelegramRetryAfter(method, snapshot, 3720 if reply == "retry" else 0)
            if reply == "blocked":
                raise TelegramForbiddenError(method, snapshot)
            if reply == "timeout":
                raise TimeoutError(snapshot)
            if reply == "network":
                raise ConnectionResetError(snapshot)
            if reply == "server":
                raise TelegramServerError(method, snapshot)
            if reply == "unclassified":
                raise ValueError(snapshot)
            return SimpleNamespace(message_id=reply)

        sender = AsyncMock(side_effect=respond)
        report = await SummaryDelivery(results, sender, clock=lambda: NOW).deliver(permit)
        assert report.result is expected and report.save_result is SaveResult.SAVED
        sender.assert_awaited_once()
        results.reserve_request.assert_awaited_once_with(permit)
        results.finish_send.assert_awaited_once()
        outcome = results.finish_send.await_args.args[1]
        assert outcome.error is code
        if expected is Result.RETRY_AFTER:
            assert outcome.retry_after == timedelta(seconds=3720)
        assert snapshot not in caplog.text

    asyncio.run(exercise())
