import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from aiogram import Bot
from aiogram.dispatcher.event.bases import UNHANDLED
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import GetMe, GetUpdates, SendMessage
from aiogram.types import Update
from asyncpg import CannotConnectNowError
from sqlalchemy.exc import OperationalError

from app import polling
from app.main import create_dispatcher
from app.services.registration import RegistrationResult


@pytest.fixture(autouse=True)
def sleep(monkeypatch):
    delay = AsyncMock()
    monkeypatch.setattr(polling.asyncio, "sleep", delay)
    return delay


class TelegramQueue:
    """Apply the Bot API offset rule to the same queue across requests and restarts."""

    def __init__(self, *update_ids):
        self.pending = list(update_ids)
        self.requests = []
        self.before = {}
        self.after = {}

    async def get_updates(self, *, offset, timeout, **kwargs):
        self.requests.append((offset, timeout))
        request = len(self.requests)
        if action := self.before.get(request):
            action()
        if offset is not None:
            self.pending = [update_id for update_id in self.pending if update_id >= offset]
        if action := self.after.get(request):
            action()
        return [Update(update_id=update_id) for update_id in self.pending]


def interrupt():
    raise asyncio.CancelledError


def poll_fake_queue(queue, handle):
    bot = Mock(get_updates=queue.get_updates)
    dispatcher = Mock(feed_update=handle)
    dispatcher.resolve_used_update_types.return_value = ["message"]
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(polling.poll_updates(bot, dispatcher))


def run_polling(batches, outcomes=()):
    bot = Mock()
    bot.get_updates = AsyncMock(side_effect=[*batches, asyncio.CancelledError()])
    dispatcher = Mock()
    dispatcher.resolve_used_update_types.return_value = ["message"]
    dispatcher.feed_update = AsyncMock(side_effect=list(outcomes) if outcomes else None)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(polling.poll_updates(bot, dispatcher))

    calls = bot.get_updates.await_args_list
    return (
        [(call.kwargs["offset"], call.kwargs["timeout"]) for call in calls],
        [call.args[1].update_id for call in dispatcher.feed_update.await_args_list],
    )


@pytest.mark.parametrize(
    "error",
    [
        OperationalError(None, None, OSError("connection unavailable")),
        CannotConnectNowError("server starting"),
    ],
)
def test_database_failure_does_not_confirm_failed_update_or_skip_following(error, sleep):
    first, later = Update(update_id=12), Update(update_id=13)
    requests, handled = run_polling([[first, later], [first, later]], [error, None, None])

    assert requests == [(None, 30), (None, 30), (14, 0)]
    assert handled == [12, 12, 13]
    assert sleep.await_args_list[0].args == (polling.RETRY_DELAY_SECONDS,)


def test_empty_ack_retires_updates_before_offset_is_cleared():
    queue = TelegramQueue(11, 10)
    queue.before[4] = interrupt
    handle = AsyncMock(side_effect=[None, UNHANDLED])

    poll_fake_queue(queue, handle)

    assert queue.requests == [(None, 30), (12, 0), (None, 30), (None, 30)]
    assert [call.args[1].update_id for call in handle.await_args_list] == [10, 11]
    assert queue.pending == []


def test_db_failure_acks_only_the_completed_prefix(sleep):
    queue = TelegramQueue(12, 13, 14)
    queue.before[4] = interrupt
    error = CannotConnectNowError("server starting")
    handle = AsyncMock(side_effect=[None, error, None, None])

    poll_fake_queue(queue, handle)

    assert queue.requests == [(None, 30), (13, 0), (15, 0), (None, 30)]
    assert [call.args[1].update_id for call in handle.await_args_list] == [12, 13, 13, 14]
    assert queue.pending == []
    assert sleep.await_args_list[0].args == (polling.RETRY_DELAY_SECONDS,)


@pytest.mark.parametrize("ack_reached_telegram", [False, True])
def test_restart_uses_same_queue_and_replayed_id_has_no_second_effect(ack_reached_telegram):
    queue = TelegramQueue(10)
    cut = queue.after if ack_reached_telegram else queue.before
    cut[2] = interrupt
    committed = set()
    business_operations = []

    async def handle(bot, event):
        if event.update_id not in committed:
            committed.add(event.update_id)
            business_operations.append(event.update_id)

    delivery = AsyncMock(side_effect=handle)
    poll_fake_queue(queue, delivery)

    assert queue.pending == ([] if ack_reached_telegram else [10])
    queue.before[4 if ack_reached_telegram else 5] = interrupt
    poll_fake_queue(queue, delivery)

    assert queue.requests == (
        [(None, 30), (11, 0), (None, 30), (None, 30)]
        if ack_reached_telegram
        else [(None, 30), (11, 0), (None, 30), (11, 0), (None, 30)]
    )
    assert delivery.await_count == (1 if ack_reached_telegram else 2)
    assert business_operations == [10]
    assert queue.pending == []


def test_idle_polling_accepts_a_lower_update_id_after_ack():
    queue = TelegramQueue(10_000)
    queue.before[3] = lambda: queue.pending.append(42)
    queue.before[5] = interrupt
    handle = AsyncMock()

    poll_fake_queue(queue, handle)

    assert queue.requests == [(None, 30), (10_001, 0), (None, 30), (43, 0), (None, 30)]
    assert [call.args[1].update_id for call in handle.await_args_list] == [10_000, 42]


def test_lost_ack_response_retries_same_offset_without_redelivering(sleep):
    queue = TelegramQueue(10)
    queue.before[5] = interrupt

    def lose_response():
        raise TelegramNetworkError(method=GetUpdates(offset=11), message="response lost")

    queue.after[2] = lose_response
    handle = AsyncMock()

    poll_fake_queue(queue, handle)

    assert queue.requests == [(None, 30), (11, 0), (11, 0), (None, 30), (None, 30)]
    handle.assert_awaited_once()
    assert queue.pending == []
    assert sleep.await_args_list[0].args == (polling.RETRY_DELAY_SECONDS,)


def test_stale_unconfirmed_offset_is_dropped(monkeypatch):
    now = 0
    monkeypatch.setattr(polling, "monotonic", lambda: now)
    queue = TelegramQueue(10_000)
    queue.before[2] = lambda: queue.pending.clear()
    queue.before[3] = interrupt

    async def handle(bot, event):
        nonlocal now
        now = polling.MAX_OFFSET_AGE_SECONDS

    poll_fake_queue(queue, handle)

    assert queue.requests == [(None, 30), (None, 30), (None, 30)]


def test_fast_empty_long_polls_are_throttled_but_empty_ack_is_not(monkeypatch, sleep):
    monkeypatch.setattr(polling, "monotonic", lambda: 0)
    requests, handled = run_polling([[Update(update_id=10)], [], [], []])

    assert requests == [(None, 30), (11, 0), (None, 30), (None, 30), (None, 30)]
    assert handled == [10]
    assert [call.args for call in sleep.await_args_list] == [(1,), (1,)]


def test_normal_empty_long_poll_needs_no_local_delay(monkeypatch, sleep):
    now = 0
    monkeypatch.setattr(polling, "monotonic", lambda: now)
    queue = TelegramQueue()

    def advance_clock():
        nonlocal now
        now += polling.POLL_TIMEOUT_SECONDS

    queue.before.update({1: advance_clock, 2: advance_clock, 3: interrupt})

    poll_fake_queue(queue, AsyncMock())

    assert queue.requests == [(None, 30), (None, 30), (None, 30)]
    sleep.assert_not_awaited()


@pytest.mark.parametrize("retry_after", [None, 7])
def test_transient_get_me_error_retries_mentioned_start_before_confirming(
    monkeypatch, sleep, retry_after
):
    event = Update.model_validate({
        "update_id": 10,
        "message": {
            "message_id": 1,
            "date": 1_700_000_000,
            "chat": {"id": 42, "type": "private"},
            "from": {"id": 42, "first_name": "Ирина", "is_bot": False},
            "text": "/start@audit_test_bot",
        },
    })
    offsets = []
    register = AsyncMock(return_value=RegistrationResult.CREATED)
    # The command filter only reads the bot's username and its optional aliases.
    bot_user = GetMe.__returning__.model_construct(
        id=123456, is_bot=True, first_name="Audit", username="audit_test_bot",
    )

    async def fake_api(bot, method, **kwargs):
        if isinstance(method, GetMe):
            if len(offsets) == 1:
                if retry_after is not None:
                    raise TelegramRetryAfter(
                        method=method, message="test rate limit", retry_after=retry_after
                    )
                raise TelegramNetworkError(method=method, message="test network failure")
            return bot_user
        if isinstance(method, SendMessage):
            return None
        assert isinstance(method, GetUpdates)
        offsets.append(method.offset)
        if len(offsets) == 3:
            interrupt()
        return [event]

    async def exercise():
        async with Bot("123456:unit-test-only") as bot:
            monkeypatch.setattr(bot.session, "make_request", fake_api)
            dispatcher = create_dispatcher(Mock())
            dispatcher["registration_service"] = Mock(register=register)
            with pytest.raises(asyncio.CancelledError):
                await polling.poll_updates(bot, dispatcher)

    asyncio.run(exercise())

    assert offsets == [None, None, 11]
    register.assert_awaited_once()
    sleep.assert_awaited_once_with(retry_after or polling.RETRY_DELAY_SECONDS)
