import asyncio
import logging
from time import monotonic

from aiogram import Bot, Dispatcher
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter, TelegramServerError
from asyncpg import PostgresError
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as DatabaseTimeoutError


logger = logging.getLogger(__name__)

POLL_TIMEOUT_SECONDS = 30
MIN_IDLE_POLL_INTERVAL_SECONDS = 1
RETRY_DELAY_SECONDS = 2
MAX_OFFSET_AGE_SECONDS = 3600


def is_retryable_database_error(error: DBAPIError | PostgresError) -> bool:
    if isinstance(error, DBAPIError):
        if error.connection_invalidated:
            return True
        sqlstate = getattr(error.orig, "sqlstate", None)
        if sqlstate is None:
            return isinstance(error, (OperationalError, InterfaceError))
    else:
        sqlstate = error.sqlstate

    return bool(sqlstate) and (
        sqlstate.startswith("08")
        or sqlstate in {"40001", "40P01", "53300", "55P03", "57P01", "57P02", "57P03", "57P05"}
    )


async def poll_updates(bot: Bot, dispatcher: Dispatcher) -> None:
    allowed_updates = dispatcher.resolve_used_update_types()
    offset = None
    offset_deadline = 0.0

    while True:
        request_started = monotonic()
        if offset is not None and request_started >= offset_deadline:
            offset = None

        try:
            updates = await bot.get_updates(
                offset=offset,
                # Confirm the handled batch without keeping a high offset during idle polling.
                timeout=POLL_TIMEOUT_SECONDS if offset is None else 0,
                allowed_updates=allowed_updates,
                request_timeout=POLL_TIMEOUT_SECONDS + 10,
            )
        except TelegramRetryAfter as error:
            await asyncio.sleep(max(error.retry_after, RETRY_DELAY_SECONDS))
            continue
        except (TelegramNetworkError, TelegramServerError, OSError) as error:
            logger.warning("getUpdates failed (%s); retrying", type(error).__name__)
            await asyncio.sleep(RETRY_DELAY_SECONDS)
            continue

        received_at = monotonic()
        if offset is None and not updates:
            remaining = MIN_IDLE_POLL_INTERVAL_SECONDS - (received_at - request_started)
            if remaining > 0:
                await asyncio.sleep(remaining)

        offset = None
        offset_deadline = received_at + MAX_OFFSET_AGE_SECONDS
        for update in sorted(updates, key=lambda item: item.update_id):
            try:
                # An unhandled update is a final rejection. A failed commit raises.
                await dispatcher.feed_update(bot, update)
            except TelegramRetryAfter as error:
                await asyncio.sleep(max(error.retry_after, RETRY_DELAY_SECONDS))
                break
            except (
                DBAPIError,
                PostgresError,
                DatabaseTimeoutError,
                TelegramNetworkError,
                TelegramServerError,
                OSError,
            ) as error:
                if isinstance(error, (DBAPIError, PostgresError)):
                    if not is_retryable_database_error(error):
                        raise
                logger.warning(
                    "Temporary failure while handling update %s (%s); retrying",
                    update.update_id,
                    type(error).__name__,
                )
                await asyncio.sleep(RETRY_DELAY_SECONDS)
                break
            offset = update.update_id + 1
