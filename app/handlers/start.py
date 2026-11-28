import logging

from aiogram import F, Bot, Router
from aiogram.enums import ChatType
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.types import Message, Update

from app.handlers.replies import send_reply
from app.services.registration import RegistrationResult, RegistrationService


logger = logging.getLogger(__name__)

WELCOME_TEXT = (
    "Привет! Я твой личный помощник по делам. Регистрация завершена.\n\n"
    "Добавляй задачи обычным текстом, "
    "например «Позвонить клиенту завтра в 15:00».\n\n"
    "Доступные команды: /start и /cancel."
)
RETURNING_USER_TEXT = "С возвращением! Напиши задачу обычным текстом. Доступны /start и /cancel."


def create_start_router() -> Router:
    router = Router(name="start")
    router.message.register(handle_start, F.chat.type == ChatType.PRIVATE, CommandStart())
    return router


async def handle_start(
    message: Message,
    bot: Bot,
    event_update: Update,
    state: FSMContext,
    registration_service: RegistrationService,
) -> None:
    sender = message.from_user
    if sender is None or sender.is_bot:
        return

    result = await registration_service.register(
        bot_id=bot.id,
        update_id=event_update.update_id,
        telegram_id=sender.id,
        username=sender.username,
        first_name=sender.first_name,
    )
    if result is RegistrationResult.DUPLICATE_UPDATE:
        return

    await state.clear()
    reply = RETURNING_USER_TEXT
    if result is RegistrationResult.CREATED:
        logger.info("Registered Telegram user for update %s", event_update.update_id)
        reply = WELCOME_TEXT

    await send_reply(message, reply, update_id=event_update.update_id)
