import logging

from aiogram.enums import ChatType
from aiogram.exceptions import TelegramAPIError
from aiogram.types import CallbackQuery, InlineKeyboardMarkup, Message


logger = logging.getLogger(__name__)


def private_callback_message(query: CallbackQuery) -> Message | None:
    message = query.message
    sender = query.from_user
    if (
        isinstance(message, Message) and message.chat.type == ChatType.PRIVATE
        and message.chat.id == sender.id and not sender.is_bot
    ):
        return message
    return None


async def answer_button(query: CallbackQuery, text: str | None = None) -> None:
    try:
        await query.answer(text=text, show_alert=bool(text))
    except (TelegramAPIError, OSError) as error:
        logger.warning("Callback answer failed (%s)", type(error).__name__)


async def send_reply(
    message: Message, text: str, *, update_id: int,
    reply_markup: InlineKeyboardMarkup | None = None,
) -> None:
    try:
        await message.answer(text, parse_mode=None, reply_markup=reply_markup)
    except (TelegramAPIError, OSError) as error:
        logger.warning("Reply failed for handled update %s (%s)", update_id, type(error).__name__)
