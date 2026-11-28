import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from aiogram import Bot
from aiogram.dispatcher.event.bases import UNHANDLED
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import GetUpdates, SendMessage
from aiogram.types import Update
from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from app import polling
from app.database.models import ProcessedTelegramUpdate, Task, User, UserSettings
from app.handlers.tasks import TaskCreation
from app.main import create_dispatcher
from app.repositories.tasks import TaskRepository
from app.services.task_creation import TaskCreationService


BOT_ID = 123456
USER = 2**40
OTHER = USER + 1
NOW = datetime(2026, 11, 23, 10, tzinfo=UTC)


def message_update(update_id, body, *, user=USER, chat_type="private", is_bot=False):
    return Update.model_validate({
        "update_id": update_id,
        "message": {
            "message_id": update_id,
            "date": 1_700_000_000,
            "chat": {"id": user, "type": chat_type},
            "from": {"id": user, "first_name": "Ирина", "is_bot": is_bot},
            **body,
        },
    })


class Chat:
    def __init__(self, sessions, monkeypatch):
        self.bot = Bot(f"{BOT_ID}:unit-test-only")
        self.dispatcher = create_dispatcher(sessions)
        self.dispatcher["task_creation_service"] = TaskCreationService(sessions, clock=lambda: NOW)
        self.send = AsyncMock()
        monkeypatch.setattr(self.bot.session, "make_request", self.send)

    async def feed(self, update_id, value, **options):
        body = {"text": value} if isinstance(value, str) else value
        event = message_update(update_id, body, **options)
        return await self.dispatcher.feed_update(self.bot, event)

    async def state(self, user=USER):
        context = self.dispatcher.fsm.get_context(bot=self.bot, chat_id=user, user_id=user)
        return await context.get_state()

    def reply(self):
        return self.send.await_args.args[1].text


async def tasks_in(sessions):
    async with sessions() as session:
        return (await session.scalars(select(Task).order_by(Task.id))).all()


async def processed(sessions, update_id):
    async with sessions() as session:
        return await session.get(ProcessedTelegramUpdate, (BOT_ID, update_id)) is not None


@pytest.mark.parametrize(
    ("messages", "questions", "expected"),
    [
        (["Позвонить завтра в 15:00"], [], "2026-11-24T09:00Z"),
        (["Позвонить завтра", "15:00"], ["На какое время"], "2026-11-24T09:00Z"),
        (["Позвонить в 08:00", "завтра"], ["На какую дату"], "2026-11-24T02:00Z"),
        (["Позвонить", "завтра", "15:00"], ["На какую дату", "На какое время"], "2026-11-24T09:00Z"),
        (["Позвонить завтра в 15:00 или в 16:00", "15:00"], ["На какое время"], "2026-11-24T09:00Z"),
        (["Позвонить завтра или послезавтра в 15:00", "завтра"], ["На какую дату"], "2026-11-24T09:00Z"),
        (["Позвонить завтра в 25:00", "15:00"], ["На какое время"], "2026-11-24T09:00Z"),
        (["Позвонить 31 февраля в 15:00", "завтра"], ["На какую дату"], "2026-11-24T09:00Z"),
        (["Позвонить 2026-11-20 в 15:00", "завтра"], ["На какую дату"], "2026-11-24T09:00Z"),
    ],
)
def test_full_task_and_clarifications(run_on_postgresql, monkeypatch, messages, questions, expected):
    async def exercise(sessions):
        chat = Chat(sessions, monkeypatch)
        await chat.feed(1, "/start")
        for update_id, (message, question) in enumerate(zip(messages, questions), start=2):
            await chat.feed(update_id, message)
            assert question in chat.reply()
            assert await processed(sessions, update_id)
            assert not await tasks_in(sessions)
        final_id = len(messages) + 1
        await chat.feed(final_id, messages[-1])
        task, = await tasks_in(sessions)
        assert task.title == "Позвонить" and task.due_at == datetime.fromisoformat(expected)
        assert f"Дело создано #{task.id}" in chat.reply()
        assert "Asia/Bishkek" in chat.reply()
        assert await chat.state() is None
        before = chat.send.await_count
        await chat.feed(final_id, messages[-1])
        assert chat.send.await_count == before
        assert len(await tasks_in(sessions)) == 1

    run_on_postgresql(exercise)


def test_invalid_clarification_preserves_title_and_saved_date(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = Chat(sessions, monkeypatch)
        await chat.feed(1, "/start")
        await chat.feed(2, "Встреча сегодня")
        for update_id, answer in [(3, "как-нибудь"), (4, "25:00"), (5, "08:00"), (6, "завтра")]:
            await chat.feed(update_id, answer)
            assert "На какое время" in chat.reply()
            assert await chat.state() == TaskCreation.waiting_for_time.state
            assert not await tasks_in(sessions)
        await chat.feed(7, "18:00")
        task, = await tasks_in(sessions)
        assert task.title == "Встреча" and task.due_at == datetime(2026, 11, 23, 12, tzinfo=UTC)

    run_on_postgresql(exercise)


def test_cancel_and_start_reset_draft_but_duplicate_commands_do_not(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = Chat(sessions, monkeypatch)
        await chat.feed(1, "/start")
        await chat.feed(2, "Старое дело завтра")
        await chat.feed(3, "/cancel")
        assert "отменено" in chat.reply() and await chat.state() is None
        await chat.feed(4, "/cancel")
        assert "Нет активного" in chat.reply()
        await chat.feed(5, "Другое дело")
        await chat.feed(1, "/start")
        await chat.feed(3, "/cancel")
        assert await chat.state() == TaskCreation.waiting_for_date.state
        await chat.feed(6, "/start")
        assert await chat.state() is None
        await chat.feed(7, "завтра в 15:00")
        assert "название" in chat.reply() and not await tasks_in(sessions)

    run_on_postgresql(exercise)


def test_private_human_text_only_and_unregistered_user(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = Chat(sessions, monkeypatch)
        ignored = [
            ("Позвонить завтра в 15:00", {"chat_type": "group"}),
            ("Позвонить завтра в 15:00", {"is_bot": True}),
            ({"photo": [{"file_id": "fake", "file_unique_id": "fake", "width": 1, "height": 1}]}, {}),
            ("/weekly", {}),
            ("  /unknown завтра в 15:00", {}),
        ]
        for update_id, (message, options) in enumerate(ignored, start=1):
            assert await chat.feed(update_id, message, **options) is UNHANDLED
            assert not await processed(sessions, update_id)
        chat.send.assert_not_awaited()
        await chat.feed(10, "Позвонить завтра в 15:00")
        assert "/start" in chat.reply()
        assert await processed(sessions, 10)
        await chat.feed(11, "/start")
        await chat.feed(12, "Позвонить")
        assert await chat.feed(13, "/weekly") is UNHANDLED
        assert await chat.state() == TaskCreation.waiting_for_date.state
        assert not await tasks_in(sessions)

    run_on_postgresql(exercise)


def test_interleaved_users_keep_separate_drafts_and_settings(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = Chat(sessions, monkeypatch)
        await chat.feed(1, "/start")
        await chat.feed(2, "/start", user=OTHER)
        async with sessions.begin() as session:
            owner = await session.scalar(select(User.id).where(User.telegram_id == OTHER))
            prefs = await session.scalar(select(UserSettings).where(UserSettings.user_id == owner))
            prefs.timezone = "Europe/Berlin"
            prefs.default_reminder_enabled = False
            prefs.default_reminder_before_minutes = 45
        await chat.feed(3, "Позвонить завтра")
        await chat.feed(4, "Купить книги в 08:00", user=OTHER)
        await chat.feed(5, "15:00")
        await chat.feed(6, "завтра", user=OTHER)
        first, second = await tasks_in(sessions)
        assert first.title == "Позвонить" and second.title == "Купить книги"
        assert first.user_id != second.user_id == owner
        assert second.timezone == "Europe/Berlin"
        assert second.due_at == datetime(2026, 11, 24, 7, tzinfo=UTC)
        assert not second.main_reminder_enabled and second.before_reminder_minutes == 45
        assert "Europe/Berlin" in chat.reply()

    run_on_postgresql(exercise)


def test_rollback_retries_same_update_and_preserves_fsm(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = Chat(sessions, monkeypatch)
        await chat.feed(1, "/start")
        await chat.feed(2, "Позвонить завтра")
        create = TaskRepository.create
        attempts = 0
        offsets = []

        async def fail_once(repository, **kwargs):
            nonlocal attempts
            task = await create(repository, **kwargs)
            attempts += 1
            if attempts == 1:
                raise OperationalError(None, None, OSError("test connection lost"))
            return task

        async def telegram_api(bot, method, **kwargs):
            if isinstance(method, SendMessage):
                assert await processed(sessions, 3)
                task, = await tasks_in(sessions)
                assert task.title == "Позвонить"
                return None
            assert isinstance(method, GetUpdates)
            offsets.append(method.offset)
            if len(offsets) <= 2:
                assert not await processed(sessions, 3)
                assert not await tasks_in(sessions)
                assert await chat.state() == TaskCreation.waiting_for_time.state
                return [message_update(3, {"text": "15:00"})]
            raise asyncio.CancelledError

        monkeypatch.setattr(TaskRepository, "create", fail_once)
        monkeypatch.setattr(polling, "RETRY_DELAY_SECONDS", 0)
        monkeypatch.setattr(chat.bot.session, "make_request", telegram_api)
        with pytest.raises(asyncio.CancelledError):
            await polling.poll_updates(chat.bot, chat.dispatcher)
        assert offsets == [None, None, 4] and attempts == 2
        assert await chat.state() is None

    run_on_postgresql(exercise)


def test_telegram_failure_after_commit_and_replay_after_fsm_reset(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = Chat(sessions, monkeypatch)
        await chat.feed(1, "/start")
        await chat.feed(2, "Позвонить завтра")

        async def fail_reply(bot, method, **kwargs):
            assert isinstance(method, SendMessage)
            assert await processed(sessions, 3)
            assert len(await tasks_in(sessions)) == 1
            raise TelegramNetworkError(method=method, message="test failure")

        chat.send.side_effect = fail_reply
        await chat.feed(3, "15:00")
        assert await chat.state() is None
        restarted = Chat(sessions, monkeypatch)
        await restarted.feed(3, "15:00")
        restarted.send.assert_not_awaited()
        assert len(await tasks_in(sessions)) == 1

    run_on_postgresql(exercise)
