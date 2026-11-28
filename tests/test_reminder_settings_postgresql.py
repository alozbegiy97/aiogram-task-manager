import asyncio
from datetime import timedelta

import pytest
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import AnswerCallbackQuery, SendMessage
from sqlalchemy import event, select
from sqlalchemy.exc import OperationalError

from app.database.models import ProcessedTelegramUpdate, Task, TaskRescheduleHistory, UserSettings
from app.handlers.reminder_settings import INTERVALS, IntervalCallback, ReminderCallback, ReminderInterval
from app.handlers.task_move import TaskMove
from app.handlers.tasks import TaskCreation
from app.handlers.user_settings import TimezoneChange
from app.services.task_move import TaskMoveService
from app.services.user_settings import ReminderAction, ReminderResult, ReminderSnapshot
from test_task_views_postgresql import NOW, OTHER, USER, owners, task
from test_user_settings_postgresql import BOT, click, current, payload, setup


async def open_reminders(chat, number=2):
    screen, = await chat.feed(number - 1, command="/settings")
    reply, answer = await click(chat, number, payload(screen, "Настроить напоминания"), text=screen.text)
    assert isinstance(answer, AnswerCallbackQuery)
    assert reply.text.startswith("Настройки напоминаний\n")
    return reply


async def press(chat, number, screen, label, **kwargs):
    return await click(chat, number, payload(screen, label), text=screen.text, **kwargs)


def test_toggles_interval_presets_stale_and_isolation(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        screen = await open_reminders(chat)
        assert "Основное: включено" in screen.text and "Интервал: не задан" in screen.text
        main_off = payload(screen, "Выключить основное")
        forged, = await click(chat, 3, main_off, text=screen.text, user=OTHER)
        assert "устарела" in forged.text
        tampered = ReminderCallback(
            action=ReminderAction.MAIN_ON, signature=ReminderCallback.unpack(main_off).signature
        ).pack()
        assert "устарела" in (await click(chat, 4, tampered, text=screen.text))[0].text
        off, _ = await click(chat, 5, main_off, text=screen.text)
        assert "Основное: выключено" in off.text
        assert len(await click(chat, 5, main_off, text=screen.text)) == 1
        assert "устарела" in (await click(chat, 6, main_off, text=screen.text))[0].text
        picker, _ = await press(chat, 7, off, "Включить раннее")
        assert (await current(sessions)).default_reminder_before_minutes is None
        buttons = [button for row in picker.reply_markup.inline_keyboard for button in row]
        assert {IntervalCallback.unpack(b.callback_data).minutes for b in buttons} == {*INTERVALS, 0}
        assert all(len(b.callback_data.encode("utf-8")) <= 64 for b in buttons)
        assert all(len(b.callback_data.encode("utf-8")) <= 64 for row in off.reply_markup.inline_keyboard for b in row)
        assert "устарела" in (await press(chat, 8, picker, "30 мин.", user=OTHER))[0].text
        saved, _ = await press(chat, 9, picker, "30 мин.")
        assert "Основное: выключено" in saved.text and "Интервал: 30 мин." in saved.text
        assert "устарела" in (await press(chat, 10, picker, "30 мин."))[0].text
        on, _ = await press(chat, 11, saved, "Включить основное")
        assert "Основное: включено" in on.text and "Интервал: 30 мин." in on.text
        disabled, _ = await press(chat, 12, on, "Выключить раннее")
        assert "Интервал: не задан" in disabled.text
        assert (await current(sessions)).default_reminder_before_minutes is None
        reenable, _ = await press(chat, 13, disabled, "Включить раннее")
        assert "для включения" in reenable.text
        await press(chat, 14, reenable, "Отмена")
        assert (await current(sessions)).default_reminder_before_minutes is None
        other = await current(sessions, OTHER)
        assert other.default_reminder_enabled and other.default_reminder_before_minutes is None
        parent, _ = await press(chat, 15, disabled, "Назад")
        assert "Раннее напоминание: выключено" in parent.text

    run_on_postgresql(exercise)


def test_manual_validation_limits_noop_and_fsm(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        screen = await open_reminders(chat)
        for number, active in enumerate((
            TaskCreation.waiting_for_time, TaskMove.waiting_for_deadline, TimezoneChange.choosing,
        ), 3):
            await state.set_state(active)
            await state.set_data({"draft": "preserve"})
            rejected, = await press(chat, number, screen, "Включить раннее")
            assert "/cancel" in rejected.text
            assert await state.get_state() == active.state and await state.get_data() == {"draft": "preserve"}
        await state.clear()
        await press(chat, 6, screen, "Включить раннее")
        for number, invalid in enumerate(("0", "-1", "1.5", "1441", "текст", "9" * 300), 7):
            prompt, = await chat.feed(number, command=invalid)
            assert "от 1 до 1440" in prompt.text
            assert (await current(sessions)).default_reminder_before_minutes is None
        saved, = await chat.feed(13, command="1")
        assert "Интервал: 1 мин." in saved.text
        assert await chat.feed(13, command="1") == []
        await press(chat, 14, saved, "Изменить интервал")
        assert "отменено" in (await chat.feed(15, command="/cancel"))[0].text
        assert (await current(sessions)).default_reminder_before_minutes == 1
        await press(chat, 16, saved, "Изменить интервал")
        before = await current(sessions)
        unchanged, = await chat.feed(17, command="1")
        assert "уже установлен" in unchanged.text
        assert (await current(sessions)).updated_at == before.updated_at
        picker, _ = await press(chat, 18, unchanged, "Изменить интервал")
        upper, _ = await press(chat, 19, picker, "1440 мин.")
        assert "Интервал: 1440 мин." in upper.text
        await press(chat, 20, upper, "Изменить интервал")
        await chat.feed(21, command="/start")
        assert await state.get_state() is None
        assert (await current(sessions)).default_reminder_before_minutes == 1440

    run_on_postgresql(exercise)


def test_settings_apply_only_to_new_tasks_and_survive_move(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        async with sessions.begin() as session:
            previous = task(owner, "Старая задача", NOW + timedelta(hours=2))
            session.add(previous)
            await session.flush()
            original = (previous.id, previous.due_at, previous.schedule_version, previous.updated_at)
        chat = setup(sessions, monkeypatch)
        chat.dispatcher["task_move_service"] = TaskMoveService(sessions, clock=lambda: NOW)
        screen = await open_reminders(chat)
        off, _ = await press(chat, 3, screen, "Выключить основное")
        await press(chat, 4, off, "Включить раннее")
        await chat.feed(5, command="120")
        async with sessions() as session:
            assert (await session.scalars(select(TaskRescheduleHistory))).all() == []
            old = await session.get(Task, original[0])
            assert (old.id, old.due_at, old.schedule_version, old.updated_at) == original
            assert old.main_reminder_enabled and old.before_reminder_minutes is None
        await chat.feed(6, command="Новая задача завтра в 10:00")
        async with sessions() as session:
            new = await session.scalar(select(Task).where(Task.title == "Новая задача"))
            assert not new.main_reminder_enabled and new.before_reminder_minutes == 120
            new_id = new.id
        updated = await open_reminders(chat, 8)
        await press(chat, 9, updated, "Выключить раннее")
        await chat.feed(10, command=f"/move {new_id} послезавтра в 11:00")
        async with sessions() as session:
            moved = await session.get(Task, new_id)
            assert moved.schedule_version == 2
            assert not moved.main_reminder_enabled and moved.before_reminder_minutes == 120

    run_on_postgresql(exercise)


def test_concurrent_updates_and_stale_interval(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        service = chat.dispatcher["user_settings_service"]
        screen = await open_reminders(chat)
        await press(chat, 3, screen, "Включить раннее")
        snapshot = ReminderSnapshot.from_settings(await current(sessions))
        action = ReminderAction.MAIN_OFF
        signature = service.reminder_signature(
            telegram_id=USER, bot_id=BOT, action=action, snapshot=snapshot
        )
        first, second = await asyncio.gather(*(
            service.change_reminder(
                telegram_id=USER, bot_id=BOT, update_id=number, action=action,
                signature=signature, busy=False,
            )
            for number in (4, 5)
        ))
        assert {first.result, second.result} == {ReminderResult.SAVED, ReminderResult.STALE}
        rejected, = await chat.feed(6, command="30")
        assert "изменились" in rejected.text
        settings = await current(sessions)
        assert not settings.default_reminder_enabled and settings.default_reminder_before_minutes is None

    run_on_postgresql(exercise)


def test_rollback_and_failure_after_commit(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        screen = await open_reminders(chat)
        await press(chat, 3, screen, "Включить раннее")
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)

        def abort(session, context):
            if any(isinstance(row, UserSettings) for row in session.dirty):
                raise OperationalError(None, None, OSError("test outage"))

        event.listen(sessions.class_.sync_session_class, "after_flush", abort)
        try:
            with pytest.raises(OperationalError):
                await chat.feed(4, command="60")
            chat.api.assert_not_awaited()
        finally:
            event.remove(sessions.class_.sync_session_class, "after_flush", abort)
        assert await state.get_state() == ReminderInterval.choosing.state
        assert (await current(sessions)).default_reminder_before_minutes is None
        async with sessions() as session:
            assert await session.get(ProcessedTelegramUpdate, (BOT, 4)) is None

        async def fail_reply(bot, method, **kwargs):
            assert isinstance(method, SendMessage)
            assert (await current(sessions)).default_reminder_before_minutes == 60
            raise TelegramNetworkError(method=method, message="test outage")
        chat.api.side_effect = fail_reply
        await chat.feed(4, command="60")
        assert await state.get_state() is None
        assert await chat.feed(4, command="60") == []

    run_on_postgresql(exercise)
