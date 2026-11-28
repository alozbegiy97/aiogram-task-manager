import asyncio
from datetime import time

import pytest
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import AnswerCallbackQuery, SendMessage
from sqlalchemy import event, select, update
from sqlalchemy.exc import OperationalError

from app.database.models import ProcessedTelegramUpdate, Task, UserSettings
from app.handlers.summary_settings import SummaryCallback, SummaryDaysCallback, SummaryEdit, parse_summary_time
from app.handlers.task_move import TaskMove
from app.handlers.tasks import TaskCreation
from app.services.user_settings import SummaryAction, SummaryKind, SummaryResult, SummarySnapshot
from test_reminder_settings_postgresql import press
from test_task_views_postgresql import NOW, OTHER, USER, owners, task
from test_user_settings_postgresql import BOT, click, current, open_picker, setup


async def screen(chat, number, kind="утреннюю"):
    settings, = await chat.feed(number - 1, command="/settings")
    result, answer = await press(chat, number, settings, f"Настроить {kind} сводку")
    assert isinstance(answer, AnswerCallbackQuery)
    return result


@pytest.mark.parametrize(
    ("text", "expected"),
    [("00:00", time(0)), ("23:59", time(23, 59)), ("24:00", None), ("25:30", None),
     ("12:60", None), ("-01:30", None), ("", None), ("текст", None), ("9" * 300, None), ("1:00", None)],
)
def test_strict_local_time(text, expected):
    assert parse_summary_time(text) == expected


def test_summary_defaults_toggles_and_independence(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = setup(sessions, monkeypatch)
        assert "/start" in (await chat.feed(1, command="/settings"))[0].text
        owner, _ = await owners(sessions)
        morning = await screen(chat, 3)
        weekly = await screen(chat, 5, "недельную")
        assert "выключена" in morning.text and "08:00" in morning.text
        assert "понедельник, вторник, среда, четверг, пятница" in morning.text
        assert "выключена" in weekly.text and "09:00" in weekly.text and "понедельник" in weekly.text
        enabled, _ = await press(chat, 6, morning, "Включить")
        assert "Статус: включена" in enabled.text
        assert (await current(sessions)).weekly_enabled is False
        assert "устарела" in (await press(chat, 7, weekly, "Включить"))[0].text
        weekly = await screen(chat, 9, "недельную")
        active, _ = await press(chat, 10, weekly, "Включить")
        assert "Статус: включена" in active.text
        assert (await current(sessions)).morning_enabled
        await press(chat, 11, active, "Выключить")
        morning = await screen(chat, 13)
        await press(chat, 14, morning, "Выключить")
        async with sessions.begin() as session:
            await session.execute(update(UserSettings).where(UserSettings.user_id == owner).values(
                morning_days=[7, 2], morning_time=time(6, 10), weekly_day=5, weekly_time=time(20, 30),
            ))
        morning = await screen(chat, 16)
        weekly = await screen(chat, 18, "недельную")
        assert "06:10" in morning.text and "вторник, воскресенье" in morning.text
        assert "20:30" in weekly.text and "пятница" in weekly.text
        both = await current(sessions)
        assert not both.morning_enabled and not both.weekly_enabled
        assert (await current(sessions, OTHER)).morning_days == [1, 2, 3, 4, 5]
        parent, _ = await press(chat, 19, weekly, "Назад")
        assert parent.text.startswith("Настройки\nЧасовой пояс: ")

    run_on_postgresql(exercise)


def test_day_picker_validates_and_saves_explicit_choices(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        morning = await screen(chat, 2)
        picker, _ = await press(chat, 3, morning, "Выбрать дни")
        all_days, _ = await press(chat, 4, picker, "Все дни")
        assert "устарела" in (await press(chat, 5, picker, "Будни"))[0].text
        weekdays, _ = await press(chat, 6, all_days, "Будни")
        before = await current(sessions)
        unchanged, _ = await press(chat, 7, weekdays, "Сохранить")
        assert "уже установлены" in unchanged.text
        assert (await current(sessions)).updated_at == before.updated_at
        picker, _ = await press(chat, 8, unchanged, "Выбрать дни")
        unpack = SummaryDaysCallback.unpack(picker.reply_markup.inline_keyboard[0][0].callback_data)
        zero_mask = SummaryDaysCallback(token=unpack.token, choice=0).pack()
        empty, _ = await click(chat, 9, zero_mask, text=picker.text)
        assert "хотя бы один" in (await press(chat, 10, empty, "Сохранить"))[0].text
        assert (await current(sessions)).morning_days == [1, 2, 3, 4, 5]
        all_days, _ = await press(chat, 11, empty, "Все дни")
        await press(chat, 12, all_days, "Сохранить")
        assert (await current(sessions)).morning_days == list(range(1, 8))

        weekly = await screen(chat, 14, "недельную")
        picker, _ = await press(chat, 15, weekly, "Выбрать день")
        unpack = SummaryDaysCallback.unpack(picker.reply_markup.inline_keyboard[0][0].callback_data)
        forged = SummaryDaysCallback(token=unpack.token, choice=3).pack()
        assert "устарела" in (await click(chat, 16, forged, text=picker.text))[0].text
        sunday, _ = await press(chat, 17, picker, "Воскресенье")
        await press(chat, 18, sunday, "Сохранить")
        assert (await current(sessions)).weekly_day == 7
        service = chat.dispatcher["user_settings_service"]
        snapshot = SummarySnapshot.from_settings(await current(sessions), SummaryKind.MORNING)
        for number, invalid in enumerate(((), (1, 1), (0,), (8,)), 19):
            result = await service.save_summary(
                telegram_id=USER, bot_id=BOT, update_id=number, expected=snapshot,
                action=SummaryAction.DAYS, days=invalid,
            )
            assert result.result is SummaryResult.INVALID
        async with sessions.begin() as session:
            await session.execute(update(UserSettings).values(morning_days=[]))
        morning = await screen(chat, 24)
        assert "хотя бы один" in (await press(chat, 25, morning, "Включить"))[0].text
        assert not (await current(sessions)).morning_enabled

    run_on_postgresql(exercise)


def test_time_fsm_zone_change_and_tasks_are_independent(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        chat = setup(sessions, monkeypatch)
        async with sessions.begin() as session:
            existing = task(owner, "Срок сохранится", NOW)
            session.add(existing)
            await session.flush()
            previous = (existing.id, existing.due_at, existing.updated_at, existing.schedule_version)
        morning = await screen(chat, 2)
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        for number, active in enumerate((TaskCreation.waiting_for_date, TaskMove.waiting_for_deadline), 3):
            await state.set_state(active)
            await state.set_data({"draft": "keep"})
            assert "/cancel" in (await press(chat, number, morning, "Изменить время"))[0].text
            assert await state.get_state() == active.state and await state.get_data() == {"draft": "keep"}
        await state.clear()
        await press(chat, 5, morning, "Изменить время")
        assert "HH:MM" in (await chat.feed(6, command="24:00"))[0].text
        assert await state.get_state() == SummaryEdit.time.state
        assert "отменено" in (await chat.feed(7, command="/cancel"))[0].text
        assert (await current(sessions)).morning_time == time(8)
        await press(chat, 8, morning, "Изменить время")
        assert "23:59" in (await chat.feed(9, command="23:59"))[0].text
        assert await chat.feed(9, command="23:59") == []
        weekly = await screen(chat, 11, "недельную")
        await press(chat, 12, weekly, "Изменить время")
        assert "00:00" in (await chat.feed(13, command="00:00"))[0].text
        await open_picker(chat, 15)
        await chat.feed(16, command="America/New_York")
        values = await current(sessions)
        assert values.timezone == "America/New_York"
        assert (values.morning_time, values.weekly_time) == (time(23, 59), time(0))
        assert values.morning_days == [1, 2, 3, 4, 5] and values.weekly_day == 1
        assert values.default_reminder_enabled and values.default_reminder_before_minutes is None
        async with sessions() as session:
            saved = await session.scalar(select(Task))
            assert (saved.id, saved.due_at, saved.updated_at, saved.schedule_version) == previous

    run_on_postgresql(exercise)


def test_signed_summary_buttons_and_concurrent_changes(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        morning = await screen(chat, 2)
        data = morning.reply_markup.inline_keyboard[0][0].callback_data
        assert len(data.encode()) <= 64
        original = SummaryCallback.unpack(data)
        assert "устарела" in (await click(chat, 3, data, text=morning.text, user=OTHER))[0].text
        forged = SummaryCallback(kind=original.kind, action=SummaryAction.DISABLE, signature=original.signature).pack()
        assert "устарела" in (await click(chat, 4, forged, text=morning.text))[0].text
        service = chat.dispatcher["user_settings_service"]
        results = await asyncio.gather(*(
            service.change_summary(
                telegram_id=USER, bot_id=BOT, update_id=number, kind=original.kind, action=original.action,
                signature=original.signature, busy=False,
            )
            for number in (5, 6)
        ))
        assert {result.result for result in results} == {SummaryResult.SAVED, SummaryResult.STALE}
        assert (await current(sessions)).morning_enabled and not (await current(sessions, OTHER)).morning_enabled

    run_on_postgresql(exercise)


def test_summary_rollback_replay_and_reply_error(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        morning = await screen(chat, 2)
        await press(chat, 3, morning, "Изменить время")
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)

        def abort(session, context):
            if any(isinstance(row, UserSettings) for row in session.dirty):
                raise OperationalError(None, None, OSError("test outage"))
        event.listen(sessions.class_.sync_session_class, "after_flush", abort)
        try:
            with pytest.raises(OperationalError):
                await chat.feed(4, command="06:00")
            chat.api.assert_not_awaited()
        finally:
            event.remove(sessions.class_.sync_session_class, "after_flush", abort)
        assert await state.get_state() == SummaryEdit.time.state
        assert (await current(sessions)).morning_time == time(8)
        async with sessions() as session:
            assert await session.get(ProcessedTelegramUpdate, (BOT, 4)) is None

        async def fail(bot, method, **kwargs):
            assert isinstance(method, SendMessage)
            assert (await current(sessions)).morning_time == time(6)
            raise TelegramNetworkError(method=method, message="test outage")
        chat.api.side_effect = fail
        await chat.feed(4, command="06:00")
        assert await state.get_state() is None
        assert await chat.feed(4, command="06:00") == []

    run_on_postgresql(exercise)
