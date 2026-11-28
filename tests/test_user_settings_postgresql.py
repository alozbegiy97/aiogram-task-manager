import asyncio
from datetime import UTC, datetime, time

import pytest
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import AnswerCallbackQuery, EditMessageText, SendMessage
from sqlalchemy import event, func, select, update
from sqlalchemy.exc import OperationalError

from app.database.models import ProcessedTelegramUpdate, Task, TaskRescheduleHistory, UserSettings
from app.handlers.task_move import TaskMove
from app.handlers.tasks import TaskCreation
from app.handlers.user_settings import TimezoneChange, ZoneCallback, zone_label
from app.repositories.users import UserRepository
from app.services.task_creation import TaskCreationService
from app.services.user_settings import PRESET_ZONES, UserSettingsService, ZoneResult, validate_zone
from test_task_views_postgresql import NOW, OTHER, USER, ViewsChat, owners, task, telegram_update


BOT = 123456


@pytest.mark.parametrize("name", [*PRESET_ZONES, "America/New_York", "Asia/Kathmandu"])
def test_zone_database_loads_iana_identifiers(name):
    assert validate_zone(name).key == name


@pytest.mark.parametrize("name", ["Mars/Olympus", "UTC+06:00", "Etc/GMT-6", "../UTC", "localtime"])
def test_zone_validation_rejects_unknown_and_fixed_offsets(name):
    assert validate_zone(name) is None


def test_zone_labels_follow_calendar_transitions():
    assert "UTC-05:00" in zone_label("America/New_York", datetime(2026, 1, 1, tzinfo=UTC))
    assert "UTC-04:00" in zone_label("America/New_York", datetime(2026, 7, 1, tzinfo=UTC))
    assert "UTC+05:45" in zone_label("Asia/Kathmandu", NOW)


def setup(sessions, monkeypatch):
    chat = ViewsChat(sessions, monkeypatch)
    chat.dispatcher["user_settings_service"] = UserSettingsService(sessions, clock=lambda: chat.now)
    chat.dispatcher["task_creation_service"] = TaskCreationService(sessions, clock=lambda: chat.now)
    return chat


def payload(reply, label):
    return next(
        button.callback_data
        for row in reply.reply_markup.inline_keyboard for button in row
        if button.text.startswith(label)
    )


async def click(chat, number, data, *, text, **kwargs):
    chat.api.reset_mock()
    update_data = telegram_update(number, data=data, **kwargs).model_dump(by_alias=True, exclude_none=True)
    update_data["callback_query"]["message"]["text"] = text
    await chat.dispatcher.feed_raw_update(chat.bot, update_data)
    return [call.args[1] for call in chat.api.await_args_list]


async def open_picker(chat, number=2):
    screen, = await chat.feed(number - 1, command="/settings")
    picker, answer = await click(chat, number, payload(screen, "Изменить"), text=screen.text)
    assert isinstance(answer, AnswerCallbackQuery)
    return picker


async def current(sessions, telegram_id=USER):
    async with sessions() as session:
        return await UserRepository(session).get_settings_by_telegram_id(telegram_id)


def test_settings_screen_uses_database_values_and_can_close(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        chat = setup(sessions, monkeypatch)
        absent, = await chat.feed(1, command="/settings")
        assert "/start" in absent.text
        assert await chat.feed(2, command="/settings", chat_type="group") == []
        owner, _ = await owners(sessions)
        defaults, = await chat.feed(3, command="/settings")
        assert "Asia/Bishkek (UTC+06:00)" in defaults.text
        assert "Основное напоминание: включено" in defaults.text
        assert "Раннее напоминание: выключено" in defaults.text
        assert "выключена, 08:00, пн, вт, ср, чт, пт" in defaults.text
        assert "выключена, пн, 09:00" in defaults.text
        assert "Отправками управляет запущенный планировщик." in defaults.text
        async with sessions.begin() as session:
            await session.execute(update(UserSettings).where(UserSettings.user_id == owner).values(
                timezone="Asia/Tashkent", default_reminder_enabled=False,
                default_reminder_before_minutes=33, morning_enabled=True,
                morning_time=time(7, 45), morning_days=[7, 3],
                weekly_enabled=True, weekly_day=5, weekly_time=time(21, 15),
            ))
        changed, = await chat.feed(4, command="/settings")
        assert "Asia/Tashkent (UTC+05:00)" in changed.text
        assert "Основное напоминание: выключено" in changed.text
        assert "за 33 мин." in changed.text
        assert "включена, 07:45, ср, вс" in changed.text and "включена, пт, 21:15" in changed.text
        close = payload(changed, "Закрыть")
        edit, answer = await click(chat, 5, close, text=changed.text)
        assert isinstance(edit, EditMessageText) and isinstance(answer, AnswerCallbackQuery)
        rejected, = await click(chat, 6, close, text=edit.text)
        assert "устарела" in rejected.text

    run_on_postgresql(exercise)


def test_inline_manual_invalid_replay_and_cross_user_tokens(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        picker = await open_picker(chat)
        buttons = [button for row in picker.reply_markup.inline_keyboard for button in row]
        assert all(len(button.callback_data.encode()) <= 64 for button in buttons)
        assert all(any(button.text.startswith(name) for button in buttons) for name in PRESET_ZONES)
        chosen = payload(picker, "Asia/Almaty")
        forged, = await click(chat, 3, chosen, text=picker.text, user=OTHER)
        assert "устарела" in forged.text
        bad = ZoneCallback(token=ZoneCallback.unpack(chosen).token, choice=999).pack()
        assert "устарела" in (await click(chat, 4, bad, text=picker.text))[0].text
        saved, answer = await click(chat, 5, chosen, text=picker.text)
        assert "Asia/Almaty (UTC+05:00)" in saved.text and isinstance(answer, AnswerCallbackQuery)
        assert "устарела" in (await click(chat, 5, chosen, text=picker.text))[0].text
        assert (await current(sessions, OTHER)).timezone == "Asia/Bishkek"
        picker = await open_picker(chat, 8)
        unchanged_button = payload(picker, "Asia/Almaty")
        before = await current(sessions)
        unchanged, _ = await click(chat, 9, unchanged_button, text=picker.text)
        assert "уже установлен" in unchanged.text
        assert (await current(sessions)).updated_at == before.updated_at
        picker = await open_picker(chat, 11)
        assert "Неизвестный" in (await chat.feed(12, command="UTC+06:00"))[0].text
        assert (await current(sessions)).timezone == "Asia/Almaty"
        saved, = await chat.feed(13, command="America/New_York")
        assert "UTC-05:00" in saved.text
        assert await chat.feed(13, command="America/New_York") == []
        assert (await current(sessions)).timezone == "America/New_York"
        assert "устарела" in (await click(chat, 14, payload(picker, "UTC"), text=picker.text))[0].text

    run_on_postgresql(exercise)


def test_settings_fsm_preserves_drafts_and_supports_both_cancellations(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        for index, active in enumerate((TaskCreation.waiting_for_time, TaskMove.waiting_for_deadline), 1):
            await state.set_state(active)
            await state.set_data({"draft": "retain"})
            screen, = await chat.feed(index * 10, command="/settings")
            callback, = await click(chat, index * 10 + 1, payload(screen, "Изменить"), text=screen.text)
            assert "/cancel" in callback.text
            assert await state.get_state() == active.state and await state.get_data() == {"draft": "retain"}
        await state.clear()
        picker = await open_picker(chat, 30)
        assert "отменено" in (await click(chat, 31, payload(picker, "Отмена"), text=picker.text))[0].text
        assert await state.get_state() is None
        await open_picker(chat, 33)
        assert "отменено" in (await chat.feed(34, command="/cancel"))[0].text
        assert await state.get_state() is None
        await open_picker(chat, 36)
        assert await state.get_state() == TimezoneChange.choosing.state
        await chat.feed(37, command="/start")
        assert await state.get_state() is None and (await current(sessions)).timezone == "Asia/Bishkek"

    run_on_postgresql(exercise)


def test_change_keeps_deadlines_and_changes_new_local_views(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        chat = setup(sessions, monkeypatch)
        chat.now = datetime(2026, 7, 10, 20, tzinfo=UTC)
        deadline = datetime(2026, 7, 10, 15, tzinfo=UTC)
        async with sessions.begin() as session:
            old = task(owner, "Существующее дело", deadline)
            session.add(old)
            await session.flush()
            original = (old.id, old.due_at, old.timezone, old.schedule_version, old.updated_at)
        assert "задач нет" in (await chat.feed(1, command="/today"))[0].text
        assert "10.07.2026 21:00" in (await chat.feed(2, command="/tasks"))[0].text
        await open_picker(chat, 4)
        assert "UTC-04:00" in (await chat.feed(5, command="America/New_York"))[0].text
        today, = await chat.feed(6, command="/today")
        assert "10.07.2026 11:00" in today.text and "Существующее дело" in today.text
        assert "10.07.2026 11:00" in (await chat.feed(7, command="/tasks"))[0].text
        await chat.feed(8, command="Позвонить завтра в 10:00")
        async with sessions() as session:
            old, new = (await session.scalars(select(Task).order_by(Task.id))).all()
            assert (old.id, old.due_at, old.timezone, old.schedule_version, old.updated_at) == original
            assert new.timezone == "America/New_York"
            assert new.due_at == datetime(2026, 7, 11, 14, tzinfo=UTC)
            assert await session.scalar(select(func.count()).select_from(TaskRescheduleHistory)) == 0
        settings = await current(sessions)
        assert settings.morning_time == time(8) and settings.weekly_time == time(9)

    run_on_postgresql(exercise)


def test_concurrent_timezone_changes_share_one_snapshot(run_on_postgresql):
    async def exercise(sessions):
        await owners(sessions)
        service = UserSettingsService(sessions)
        snapshot = await service.begin(telegram_id=USER, bot_id=BOT, update_id=1)
        results = await asyncio.gather(*(
            service.change_timezone(
                telegram_id=USER, bot_id=BOT, update_id=number, expected=snapshot, value=value,
            )
            for number, value in ((2, "UTC"), (3, "Europe/Moscow"))
        ))
        assert set(results) == {ZoneResult.SAVED, ZoneResult.STALE}
        assert (await current(sessions)).timezone == ("UTC" if results[0] is ZoneResult.SAVED else "Europe/Moscow")

    run_on_postgresql(exercise)


def test_timezone_rollback_keeps_fsm_and_reply_failure_is_safe(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        await owners(sessions)
        chat = setup(sessions, monkeypatch)
        await open_picker(chat)
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)

        def abort(session):
            if any(isinstance(row, UserSettings) for row in session.dirty):
                session.flush()
                raise OperationalError(None, None, OSError("test unavailable"))

        event.listen(sessions.class_.sync_session_class, "before_commit", abort)
        try:
            with pytest.raises(OperationalError):
                await chat.feed(3, command="UTC")
            chat.api.assert_not_awaited()
        finally:
            event.remove(sessions.class_.sync_session_class, "before_commit", abort)
        assert await state.get_state() == TimezoneChange.choosing.state
        assert (await current(sessions)).timezone == "Asia/Bishkek"
        async with sessions() as session:
            assert await session.get(ProcessedTelegramUpdate, (BOT, 3)) is None

        async def fail_reply(bot, method, **kwargs):
            assert isinstance(method, SendMessage) and (await current(sessions)).timezone == "UTC"
            raise TelegramNetworkError(method=method, message="test unavailable")
        chat.api.side_effect = fail_reply
        await chat.feed(3, command="UTC")
        assert await state.get_state() is None
        assert await chat.feed(3, command="UTC") == []

    run_on_postgresql(exercise)
