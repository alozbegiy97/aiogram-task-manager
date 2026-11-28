import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from aiogram import Bot
from aiogram.dispatcher.event.bases import UNHANDLED
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError
from aiogram.methods import AnswerCallbackQuery, EditMessageText, GetUpdates, SendMessage
from aiogram.types import Update
from sqlalchemy import func, select, update
from sqlalchemy.exc import OperationalError

from app import polling
from app.database.models import (
    ProcessedTelegramUpdate, SummarySchedule, SummaryScheduleKind, Task, TaskStatus, User, UserSettings,
)
from app.handlers.tasks import TaskCreation
from app.handlers.task_views import TaskPageCallback
from app.main import create_dispatcher
from app.services.task_views import PageDirection, TaskView, TaskViewService


USER = 2**40
OTHER = USER + 1
NOW = datetime(2026, 11, 24, 10, tzinfo=UTC)


def telegram_update(number, *, command=None, data=None, user=USER, chat=None, chat_type="private"):
    sender = {"id": user, "first_name": "Тест", "is_bot": False}
    message = {
        "message_id": 100, "date": 1_700_000_000,
        "chat": {"id": user if chat is None else chat, "type": chat_type},
    }
    if command is not None:
        return Update.model_validate({
            "update_id": number, "message": {**message, "from": sender, "text": command},
        })
    return Update.model_validate({
        "update_id": number,
        "callback_query": {
            "id": str(number), "chat_instance": "test", "from": sender,
            "message": message, "data": data,
        },
    })


class ViewsChat:
    def __init__(self, sessions, monkeypatch):
        self.now = NOW
        self.bot = Bot("123456:unit-test-only")
        self.dispatcher = create_dispatcher(sessions)
        self.dispatcher["task_view_service"] = TaskViewService(sessions, clock=lambda: self.now)
        self.api = AsyncMock()
        monkeypatch.setattr(self.bot.session, "make_request", self.api)

    async def feed(self, number, **kwargs):
        self.api.reset_mock()
        await self.dispatcher.feed_update(self.bot, telegram_update(number, **kwargs))
        return [call.args[1] for call in self.api.await_args_list]


async def owners(sessions, timezone="Asia/Bishkek"):
    async with sessions.begin() as session:
        users = [
            User(telegram_id=telegram_id, settings=UserSettings(
                timezone=timezone,
                summary_schedules=[SummarySchedule(kind=kind) for kind in SummaryScheduleKind],
            ))
            for telegram_id in (USER, OTHER)
        ]
        session.add_all(users)
        await session.flush()
        return users[0].id, users[1].id


def task(owner, title, deadline, status=TaskStatus.PENDING):
    return Task(user_id=owner, title=title, due_at=deadline, timezone="UTC", status=status)


def navigation(method):
    return {
        TaskPageCallback.unpack(button.callback_data).direction: button.callback_data
        for button in method.reply_markup.inline_keyboard[0]
    }


def test_empty_views_registration_and_fsm(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = ViewsChat(sessions, monkeypatch)
        for number, command in enumerate(("/tasks", "/today"), 1):
            reply, = await chat.feed(number, command=command)
            assert isinstance(reply, SendMessage) and "/start" in reply.text
        await owners(sessions)
        draft = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        await draft.set_state(TaskCreation.waiting_for_time)
        await draft.set_data({"draft": "existing data"})
        for number, command, expected in (
            (3, "/tasks", "Открытых задач нет."),
            (4, "/today", "На сегодня задач нет."),
        ):
            reply, = await chat.feed(number, command=command)
            assert reply.text == expected and reply.reply_markup is None
        assert await draft.get_state() == TaskCreation.waiting_for_time.state
        assert await draft.get_data() == {"draft": "existing data"}
        assert await chat.dispatcher.feed_update(
            chat.bot, telegram_update(5, command="/tasks", chat_type="group")
        ) is UNHANDLED
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(ProcessedTelegramUpdate)) == 0

    run_on_postgresql(exercise)


def test_open_pages_ties_live_changes_and_owner_scope(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, other = await owners(sessions)
        async with sessions.begin() as session:
            rows = [task(owner, f"Дело-{index}", NOW) for index in range(8)]
            rows[0].due_at = NOW - timedelta(minutes=1)
            session.add_all(rows + [
                task(other, "ЧУЖАЯ", NOW),
                task(owner, "ЗАВЕРШЕНА", NOW, TaskStatus.COMPLETED),
                task(owner, "УДАЛЕНА", NOW, TaskStatus.DELETED),
            ])
            await session.flush()
            first_id, anchor_id = rows[0].id, rows[4].id
        chat = ViewsChat(sessions, monkeypatch)
        first, = await chat.feed(10, command="/tasks")
        assert "15:59 · 🔴 Просрочена" in first.text and "16:00 · ▫️ Открыта" in first.text
        assert all(label not in first.text for label in ("Дело-5", "ЧУЖАЯ", "ЗАВЕРШЕНА", "УДАЛЕНА"))
        assert first.text.index("Дело-1") < first.text.index("Дело-4")
        forward = navigation(first)[PageDirection.NEXT]
        async with sessions.begin() as session:
            await session.execute(
                update(Task).where(Task.id == first_id).values(status=TaskStatus.COMPLETED)
            )
            session.add(task(owner, "Новое дело", NOW + timedelta(hours=1)))
        second, answer = await chat.feed(11, data=forward)
        assert isinstance(second, EditMessageText) and isinstance(answer, AnswerCallbackQuery)
        assert "Дело-5" in second.text and "Новое дело" in second.text and "Дело-4" not in second.text
        back = navigation(second)[PageDirection.PREVIOUS]
        first_again, _ = await chat.feed(12, data=back)
        assert "Дело-1" in first_again.text and "Дело-4" in first_again.text
        assert "Дело-0" not in first_again.text and first_again.text != first.text

        other_reply, = await chat.feed(13, command="/tasks", user=OTHER)
        assert "ЧУЖАЯ" in other_reply.text and "Дело-" not in other_reply.text
        forged, = await chat.feed(14, data=forward, user=OTHER)
        wrong_chat, = await chat.feed(15, data=forward, user=OTHER, chat=USER)
        malformed, = await chat.feed(16, data="tp:o:n:wrong:0")
        oversized, = await chat.feed(17, data=f"tp:o:n:{2**63}:0")
        assert forged.text == wrong_chat.text == malformed.text == oversized.text
        async with sessions.begin() as session:
            await session.execute(
                update(Task).where(Task.id == anchor_id).values(status=TaskStatus.DELETED)
            )
        stale, = await chat.feed(18, data=forward)
        assert stale.text == forged.text and stale.show_alert

    run_on_postgresql(exercise)


@pytest.mark.parametrize(
    ("start", "end"),
    [("2026-03-08T05:00Z", "2026-03-09T04:00Z"), ("2026-11-01T04:00Z", "2026-11-02T05:00Z")],
)
def test_today_bounds_status_pagination_and_stale_after_midnight(
    run_on_postgresql, monkeypatch, start, end,
):
    async def exercise(sessions):
        lower, upper = datetime.fromisoformat(start), datetime.fromisoformat(end)
        owner, other = await owners(sessions, "America/New_York")
        async with sessions.begin() as session:
            session.add_all([
                task(owner, "Прошлая дата", lower - timedelta(microseconds=1)),
                task(owner, "Следующая дата", upper),
                task(owner, "Ровно полночь", lower),
                task(owner, "Готовая", lower + timedelta(hours=1), TaskStatus.COMPLETED),
                task(owner, "Скрытая", lower, TaskStatus.DELETED),
                task(other, "Чужая", lower),
                *[task(owner, f"Дело-{index}", upper - timedelta(minutes=index + 1)) for index in range(5)],
            ])
        chat = ViewsChat(sessions, monkeypatch)
        chat.now = lower + timedelta(hours=12)
        first, = await chat.feed(1, command="/today")
        assert "Ровно полночь" in first.text and "00:00 · 🔴 Просрочена" in first.text
        assert "Готовая" in first.text and "✅ Выполнена" in first.text and "▫️ Открыта" in first.text
        assert all(label not in first.text for label in ("Прошлая дата", "Следующая дата", "Скрытая", "Чужая"))
        forward = navigation(first)[PageDirection.NEXT]
        second, _ = await chat.feed(2, data=forward)
        assert "Дело-0" in second.text and "Дело-1" in second.text
        back = navigation(second)[PageDirection.PREVIOUS]
        first_again, _ = await chat.feed(3, data=back)
        assert first_again.text == first.text
        chat.now = upper
        stale, = await chat.feed(4, data=forward)
        assert stale.show_alert and "устарела" in stale.text
        next_day, = await chat.feed(5, command="/today")
        assert "Следующая дата" in next_day.text and "Дело-0" not in next_day.text

    run_on_postgresql(exercise)


def test_safe_long_titles_and_callback_api_errors(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        async with sessions.begin() as session:
            session.add_all([task(owner, "<b>&_* " + "🎉" * 4000, NOW) for _ in range(6)])
        chat = ViewsChat(sessions, monkeypatch)
        first, = await chat.feed(20, command="/tasks")
        assert "<b>&_*" in first.text and "…" in first.text and first.parse_mode is None
        assert len(first.text.encode("utf-16-le")) // 2 <= 4096
        forward = navigation(first)[PageDirection.NEXT]
        assert len(forward.encode("utf-8")) <= 64
        assert len(TaskPageCallback(
            view=TaskView.TODAY, direction=PageDirection.NEXT, anchor_id=2**63 - 1, day_key=3652059,
        ).pack().encode()) <= 64

        async def api(bot, method, **kwargs):
            if isinstance(method, EditMessageText):
                raise TelegramBadRequest(method=method, message="message is not modified")
        chat.api.side_effect = api
        for number in (21, 22):
            edit, answered = await chat.feed(number, data=forward)
            assert isinstance(edit, EditMessageText) and isinstance(answered, AnswerCallbackQuery)
            assert not answered.show_alert

        async def unavailable(bot, method, **kwargs):
            if isinstance(method, (EditMessageText, AnswerCallbackQuery, SendMessage)):
                raise TelegramNetworkError(method=method, message="test outage")
        chat.api.side_effect = unavailable
        _, answered = await chat.feed(23, data=forward)
        assert isinstance(answered, AnswerCallbackQuery) and answered.show_alert
        reply, = await chat.feed(24, command="/tasks")
        assert isinstance(reply, SendMessage)

    run_on_postgresql(exercise)


def test_temporary_read_failure_leaves_update_unconfirmed(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = ViewsChat(sessions, monkeypatch)
        service = chat.dispatcher["task_view_service"]
        original = service.page
        read = AsyncMock(side_effect=[
            OperationalError(None, None, OSError("test unavailable")),
            await original(USER, TaskView.OPEN),
        ])
        monkeypatch.setattr(service, "page", read)
        monkeypatch.setattr(polling, "RETRY_DELAY_SECONDS", 0)
        offsets = []

        async def api(bot, method, **kwargs):
            if isinstance(method, GetUpdates):
                offsets.append(method.offset)
                if len(offsets) == 3:
                    raise asyncio.CancelledError
                return [telegram_update(30, command="/tasks")]
            assert isinstance(method, SendMessage) and read.await_count == 2

        chat.api.side_effect = api
        with pytest.raises(asyncio.CancelledError):
            await polling.poll_updates(chat.bot, chat.dispatcher)
        assert offsets == [None, None, 31]

    run_on_postgresql(exercise)
