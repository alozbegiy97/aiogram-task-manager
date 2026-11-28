import asyncio
import os
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool


@pytest.fixture
def disposable_postgresql_url():
    raw_url = os.environ.get("DEV_1B_TEST_DATABASE_URL")
    if not raw_url:
        pytest.skip("DEV_1B_TEST_DATABASE_URL must point to a disposable PostgreSQL database")
    url = make_url(raw_url)
    assert url.drivername == "postgresql+asyncpg"
    assert url.host == "127.0.0.1"
    assert url.port and url.database == "aiogram_bot_dev1b_test"
    assert not url.query
    return url


@pytest.fixture
def run_on_postgresql(disposable_postgresql_url):
    def run(case: Callable[[async_sessionmaker[AsyncSession]], Awaitable[None]]) -> None:
        async def exercise():
            engine = create_async_engine(disposable_postgresql_url, poolclass=NullPool)
            try:
                config = Config(Path(__file__).resolve().parents[1] / "alembic.ini")
                async with engine.begin() as connection:
                    assert await connection.run_sync(
                        lambda conn: inspect(conn).get_table_names() == []
                    ), "Test database must be empty"
                    config.attributes["connection"] = connection.sync_connection
                    await connection.run_sync(lambda _: command.upgrade(config, "head"))
                try:
                    await case(async_sessionmaker(engine))
                finally:
                    async with engine.begin() as connection:
                        config.attributes["connection"] = connection.sync_connection
                        await connection.run_sync(lambda _: command.downgrade(config, "base"))
                        await connection.execute(text("DROP TABLE alembic_version"))
            finally:
                await engine.dispose()

        asyncio.run(exercise())

    return run
