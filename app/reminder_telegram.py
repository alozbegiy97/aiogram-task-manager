import asyncio

from aiogram import Bot
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.exceptions import TelegramAPIError, TelegramRetryAfter, TelegramServerError
from aiogram.methods import SendMessage
from aiogram.types import Message
from aiohttp import ClientTimeout


class ReminderTelegramTransport:
    """A dedicated sendMessage transport with one HTTP POST per invocation."""

    def __init__(self, token: str) -> None:
        self.stopping: asyncio.Event | None = None
        self.session = AiohttpSession()
        self.bot = Bot(token=token, session=self.session)

    async def close(self) -> None:
        await self.session.close()

    async def __call__(self, method: SendMessage, *, request_timeout: int) -> Message:
        # Call the HTTP transport directly, outside Aiogram's request middleware chain.
        client = await self.session.create_session()
        url = self.session.api.api_url(token=self.bot.token, method=method.__api_method__)
        if self.stopping is not None and self.stopping.is_set():
            raise asyncio.CancelledError()
        async with client.post(
            url,
            data=self.session.build_form_data(bot=self.bot, method=method),
            allow_redirects=False,
            timeout=ClientTimeout(total=request_timeout),
        ) as response:
            if 300 <= response.status < 400:
                raise TelegramAPIError(method=method, message="Unexpected HTTP redirect")
            if response.status >= 500:
                raise TelegramServerError(method=method, message="Telegram returned HTTP 5xx")
            body = await response.text()
        try:
            parsed = self.session.check_response(self.bot, method, response.status, body)
        except TelegramRetryAfter:
            if response.status != 429:
                raise TelegramAPIError(method=method, message="Retry parameter without HTTP 429") from None
            raise
        assert parsed.result is not None
        return parsed.result
