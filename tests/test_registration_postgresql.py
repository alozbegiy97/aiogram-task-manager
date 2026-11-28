import asyncio
from unittest.mock import AsyncMock

import pytest
from aiogram import Bot
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import GetUpdates, SendMessage
from aiogram.types import Update
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.exc import IntegrityError

from app.database.models import ProcessedTelegramUpdate, SummarySchedule, SummaryScheduleKind, User, UserSettings
from app.main import create_dispatcher
from app.polling import poll_updates
from app.repositories.users import UserRepository
from app.services.registration import RegistrationResult, RegistrationService


BOT_ID = 123456
TELEGRAM_ID = 2**40


def start_update(update_id: int, *, chat_type: str = "private") -> Update:
    return Update.model_validate(
        {
            "update_id": update_id,
            "message": {
                "message_id": update_id,
                "date": 1_700_000_000,
                "chat": {"id": TELEGRAM_ID, "type": chat_type},
                "from": {
                    "id": TELEGRAM_ID, "is_bot": False, "first_name": "Ирина", "username": "ira"
                },
                "text": "/start 777",
            },
        }
    )


def test_private_start_repeated_start_and_duplicate_update(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        async with Bot(f"{BOT_ID}:unit-test-only") as bot:
            dispatcher = create_dispatcher(sessions)

            async def telegram_reply(client, method, *args, **kwargs):
                assert isinstance(method, SendMessage)
                assert method.chat_id == TELEGRAM_ID
                # This separate session sees the data only after COMMIT.
                async with sessions() as session:
                    user = (await session.scalars(select(User))).one()
                    assert (user.telegram_id, user.username, user.first_name) == (
                        TELEGRAM_ID, "ira", "Ирина"
                    )
                    assert await session.scalar(select(UserSettings.user_id)) == user.id
                    await assert_schedules(session, user.id)

            reply = AsyncMock(side_effect=telegram_reply)
            monkeypatch.setattr(bot.session, "make_request", reply)
            await dispatcher.feed_update(bot, start_update(9, chat_type="group"))
            reply.assert_not_awaited()
            await dispatcher.feed_update(bot, start_update(10))
            async with sessions.begin() as session:
                settings = (await session.scalars(select(UserSettings))).one()
                assert settings.timezone == "Asia/Bishkek"
                assert settings.default_reminder_enabled is True
                assert settings.default_reminder_before_minutes is None
                assert not settings.morning_enabled and not settings.weekly_enabled
                settings.timezone = "Europe/Berlin"
                settings.weekly_enabled = True

            await dispatcher.feed_update(bot, start_update(11))
            await dispatcher.feed_update(bot, start_update(11))

            assert reply.await_count == 2
            assert "Регистрация завершена" in reply.await_args_list[0].args[1].text
            assert "С возвращением" in reply.await_args_list[1].args[1].text
            async with sessions() as session:
                settings = (await session.scalars(select(UserSettings))).one()
                assert settings.timezone == "Europe/Berlin" and settings.weekly_enabled
                keys = set(
                    (await session.execute(
                        select(ProcessedTelegramUpdate.bot_id, ProcessedTelegramUpdate.update_id)
                    )).all()
                )
                assert keys == {(BOT_ID, 10), (BOT_ID, 11)}

    run_on_postgresql(exercise)


def test_concurrent_registration_of_one_user(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        ready = 0
        both_ready = asyncio.Event()
        insert_user = UserRepository.insert_user

        async def insert_concurrently(repository, **profile):
            nonlocal ready
            ready += 1
            if ready == 2:
                both_ready.set()
            await both_ready.wait()
            return await insert_user(repository, **profile)

        monkeypatch.setattr(UserRepository, "insert_user", insert_concurrently)
        service = RegistrationService(sessions, "Asia/Bishkek")
        results = await asyncio.wait_for(
            asyncio.gather(
                register(service, update_id=20),
                register(service, update_id=21),
            ),
            timeout=10,
        )
        assert set(results) == {RegistrationResult.CREATED, RegistrationResult.EXISTING_USER}
        assert await counts(sessions) == (1, 1, 2)
        async with sessions() as session:
            await assert_schedules(session, await session.scalar(select(User.id)))

    run_on_postgresql(exercise)


def test_failed_commit_rolls_back_registration_and_update_key(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        service = RegistrationService(sessions, "Asia/Bishkek")

        def insert_invalid_settings(repository, user_id, timezone):
            repository.session.add(
                UserSettings(user_id=user_id, timezone=timezone, default_reminder_before_minutes=0)
            )

        with monkeypatch.context() as patch:
            patch.setattr(UserRepository, "add_default_settings", insert_invalid_settings)
            with pytest.raises(IntegrityError):
                await register(service, update_id=30)

        assert await counts(sessions) == (0, 0, 0)
        assert await register(service, update_id=30) is RegistrationResult.CREATED
        assert await counts(sessions) == (1, 1, 1)

    run_on_postgresql(exercise)


def test_old_update_key_can_be_reused_after_long_idle_period(run_on_postgresql):
    async def exercise(sessions):
        service = RegistrationService(sessions, "Asia/Bishkek")
        assert await register(service, update_id=40) is RegistrationResult.CREATED
        async with sessions.begin() as session:
            await session.execute(
                update(ProcessedTelegramUpdate).values(
                    processed_at=func.now() - text("INTERVAL '8 days'")
                )
            )
            await session.execute(delete(SummarySchedule))
            await session.execute(delete(User))
        assert await register(service, update_id=40) is RegistrationResult.CREATED
        assert await register(service, update_id=40) is RegistrationResult.DUPLICATE_UPDATE
        assert await counts(sessions) == (1, 1, 1)

    run_on_postgresql(exercise)


def test_schedule_insert_failure_rolls_back_registration_and_update_key(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        service = RegistrationService(sessions, "Asia/Bishkek")
        original = UserRepository.add_default_settings

        def duplicate_schedule(repository, user_id, timezone):
            original(repository, user_id, timezone)
            settings = next(item for item in repository.session.new if isinstance(item, UserSettings))
            settings.summary_schedules.append(SummarySchedule(kind=SummaryScheduleKind.MORNING))

        with monkeypatch.context() as patch:
            patch.setattr(UserRepository, "add_default_settings", duplicate_schedule)
            with pytest.raises(IntegrityError, match="uq_summary_schedules_user_kind"):
                await register(service, update_id=31)
        assert await counts(sessions) == (0, 0, 0)
        async with sessions() as session:
            assert not (await session.scalars(select(SummarySchedule))).all()
        assert await register(service, update_id=31) is RegistrationResult.CREATED
        async with sessions() as session:
            await assert_schedules(session, await session.scalar(select(User.id)))

    run_on_postgresql(exercise)


def test_polling_confirms_committed_update_even_if_reply_fails(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        async with Bot(f"{BOT_ID}:unit-test-only") as bot:
            dispatcher = create_dispatcher(sessions)
            offsets = []

            async def fake_api(client, method, *args, **kwargs):
                if isinstance(method, SendMessage):
                    assert await counts(sessions) == (1, 1, 1)
                    raise TelegramNetworkError(method=method, message="test transport failure")
                assert isinstance(method, GetUpdates)
                offsets.append(method.offset)
                if len(offsets) == 1:
                    assert await counts(sessions) == (0, 0, 0)
                    return [start_update(50)]
                assert await counts(sessions) == (1, 1, 1)
                raise asyncio.CancelledError

            api = AsyncMock(side_effect=fake_api)
            monkeypatch.setattr(bot.session, "make_request", api)
            with pytest.raises(asyncio.CancelledError):
                await poll_updates(bot, dispatcher)

            assert offsets == [None, 51]
            assert sum(isinstance(call.args[1], SendMessage) for call in api.await_args_list) == 1

    run_on_postgresql(exercise)


async def register(service, *, update_id):
    return await service.register(
        bot_id=BOT_ID,
        update_id=update_id,
        telegram_id=TELEGRAM_ID,
        username="ira",
        first_name="Ирина",
    )


async def counts(sessions):
    async with sessions() as session:
        return tuple([
            await session.scalar(select(func.count()).select_from(model))
            for model in (User, UserSettings, ProcessedTelegramUpdate)
        ])


async def assert_schedules(session, user_id):
    schedules = (await session.scalars(select(SummarySchedule))).all()
    assert {item.kind for item in schedules} == set(SummaryScheduleKind) and len(schedules) == 2
    assert all(item.user_id == user_id and item.schedule_version == 1 for item in schedules)
    assert all(item.initialized_at is item.next_run_at is item.next_local_date is None for item in schedules)
