import logging

from aiogram import Bot, Dispatcher
from aiogram.fsm.storage.memory import SimpleEventIsolation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config.settings import Settings
from app.database.connection import create_database
from app.handlers.reminder_settings import create_reminder_settings_router
from app.handlers.start import create_start_router
from app.handlers.summary_settings import create_summary_settings_router
from app.handlers.task_actions import create_task_actions_router
from app.handlers.task_move import create_task_move_router
from app.handlers.task_views import create_task_views_router
from app.handlers.tasks import create_tasks_router
from app.handlers.user_settings import create_settings_router
from app.polling import poll_updates
from app.services.registration import RegistrationService
from app.services.task_actions import TaskActionService
from app.services.task_creation import TaskCreationService
from app.services.task_move import TaskMoveService
from app.services.task_views import TaskViewService
from app.services.user_settings import UserSettingsService


def create_bot(settings: Settings) -> Bot:
    return Bot(token=settings.telegram_bot_token.get_secret_value())


def create_dispatcher(
    session_factory: async_sessionmaker[AsyncSession], *, default_timezone: str = "Asia/Bishkek"
) -> Dispatcher:
    dispatcher = Dispatcher(
        events_isolation=SimpleEventIsolation(),
        session_factory=session_factory,
        registration_service=RegistrationService(session_factory, default_timezone),
        task_creation_service=TaskCreationService(session_factory),
        task_move_service=TaskMoveService(session_factory),
        task_action_service=TaskActionService(session_factory),
        task_view_service=TaskViewService(session_factory),
        user_settings_service=UserSettingsService(session_factory),
    )
    dispatcher.include_router(create_start_router())
    dispatcher.include_router(create_task_actions_router())
    dispatcher.include_router(create_task_views_router())
    dispatcher.include_router(create_reminder_settings_router())
    dispatcher.include_router(create_summary_settings_router())
    dispatcher.include_router(create_settings_router())
    dispatcher.include_router(create_task_move_router())
    dispatcher.include_router(create_tasks_router())
    return dispatcher


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    database = create_database(settings)
    try:
        async with create_bot(settings) as bot:
            dispatcher = create_dispatcher(
                database.session_factory, default_timezone=settings.default_timezone
            )
            logging.getLogger(__name__).info("Starting Telegram long polling")
            try:
                await poll_updates(bot, dispatcher)
            finally:
                await dispatcher.emit_shutdown(bot=bot)
    finally:
        await database.engine.dispose()
