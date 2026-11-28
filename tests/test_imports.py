from importlib import import_module

from aiogram import Bot, Dispatcher
from sqlalchemy.ext.asyncio import AsyncSession

from app.config.settings import Settings
from app.database.connection import create_database
from app.main import create_bot, create_dispatcher


def test_entry_point_is_importable():
    entry_point = import_module("app.__main__")

    assert callable(entry_point.main)


def test_assemble_dependencies_offline():
    settings = Settings(
        telegram_bot_token="123456:unit-test-only",
        database_url="postgresql+asyncpg://tester@localhost/test_db",
        default_timezone="Asia/Bishkek",
        _env_file=None,
    )
    database = create_database(settings)
    bot = create_bot(settings)
    dispatcher = create_dispatcher(database.session_factory)

    assert database.engine.url.drivername == "postgresql+asyncpg"
    assert isinstance(database.session_factory(), AsyncSession)
    assert isinstance(bot, Bot)
    assert isinstance(dispatcher, Dispatcher)
    assert dispatcher["session_factory"] is database.session_factory
