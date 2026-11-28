import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from aiogram.exceptions import TelegramAPIError, TelegramRetryAfter, TelegramServerError
from aiogram.methods import SendMessage

from app.reminder_telegram import ReminderTelegramTransport


@pytest.mark.parametrize(("status", "error"), [
    (200, None),
    (307, TelegramAPIError),
    (429, TelegramRetryAfter),
    (503, TelegramServerError),
])
def test_transport_uses_one_post_without_redirects_or_middleware(monkeypatch, status, error):
    async def exercise():
        transport = ReminderTelegramTransport("123456:TEST_PLACEHOLDER")
        requests = []

        async def response_text():
            if status == 200:
                return json.dumps({"ok": True, "result": {
                    "message_id": 123, "date": 1, "chat": {"id": 42, "type": "private"},
                }})
            return json.dumps({"ok": False, "description": "simulated", "parameters": {"retry_after": 8}})

        @asynccontextmanager
        async def fake_post(url, *, data, allow_redirects, timeout):
            requests.append((allow_redirects, timeout.total))
            yield SimpleNamespace(status=status, text=response_text)

        async def create_session():
            return SimpleNamespace(post=fake_post)

        async def forbidden_middleware(*args, **kwargs):
            pytest.fail("A single reminder POST must bypass request middleware")

        transport.session.middleware.register(forbidden_middleware)
        monkeypatch.setattr(transport.session, "create_session", create_session)
        method = SendMessage(chat_id=42, text="Напоминание", parse_mode=None)
        if error is None:
            assert (await transport(method, request_timeout=12)).message_id == 123
        else:
            with pytest.raises(error) as caught:
                await transport(method, request_timeout=12)
            assert type(caught.value) is error
        assert requests == [(False, 12)]

    asyncio.run(exercise())
