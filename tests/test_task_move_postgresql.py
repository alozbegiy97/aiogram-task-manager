import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import AnswerCallbackQuery, SendMessage
from sqlalchemy import event, select, update
from sqlalchemy.exc import IntegrityError, OperationalError

from app.database.models import ProcessedTelegramUpdate, Task, TaskRescheduleHistory, TaskStatus, UserSettings
from app.handlers.task_move import MoveTaskCallback, TaskMove
from app.handlers.tasks import TaskCreation
from app.repositories.tasks import TaskRepository
from app.services.task_actions import TaskActionResult, TaskActionService
from app.services.task_move import MoveFinished, MoveRejected, TaskMoveService
from test_task_actions_postgresql import BOT, read_task, seed
from test_task_views_postgresql import NOW, OTHER, USER, ViewsChat


def setup(sessions, monkeypatch, now=NOW):
    chat = ViewsChat(sessions, monkeypatch)
    chat.now = now
    service = TaskMoveService(sessions, clock=lambda: chat.now)
    chat.dispatcher["task_move_service"] = service
    return chat, service


async def history(sessions):
    async with sessions() as session:
        return (await session.scalars(select(TaskRescheduleHistory).order_by(TaskRescheduleHistory.id))).all()


def test_move_dialog_button_text_history_and_views(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        chat, _ = setup(sessions, monkeypatch)
        before = await read_task(sessions, target)
        prompt, = await chat.feed(1, command=f"/move {target}")
        assert f"#{target}" in prompt.text and "<b>Дело 0</b>" in prompt.text
        assert "Текущий срок" in prompt.text and prompt.parse_mode is None
        assert "новое время" in (await chat.feed(2, command="завтра"))[0].text
        assert f"#{target}" in (await chat.feed(3, command="/today"))[0].text
        moved, = await chat.feed(4, command="15:00")
        assert "Было: 24.11.2026 16:00" in moved.text and "Стало: 25.11.2026 15:00" in moved.text
        assert await chat.feed(4, command="15:00") == []
        after = await read_task(sessions, target)
        assert after.title == before.title and after.user_id == before.user_id
        assert after.main_reminder_enabled == before.main_reminder_enabled
        assert after.before_reminder_minutes == before.before_reminder_minutes
        first, = await history(sessions)
        assert first.task_id == target and first.user_id == before.user_id
        assert (first.old_due_at, first.new_due_at) == (before.due_at, after.due_at)
        assert (first.old_timezone, first.new_timezone) == ("UTC", "Asia/Bishkek")
        assert (first.old_schedule_version, first.new_schedule_version, after.schedule_version) == (1, 2, 2)
        assert first.changed_at == after.updated_at
        assert "задач нет" in (await chat.feed(5, command="/today"))[0].text
        page, = await chat.feed(6, command="/tasks")
        button = next(b for row in page.reply_markup.inline_keyboard for b in row if "Перенести" in b.text)
        assert len(button.callback_data.encode()) <= 64
        prompt, ack = await chat.feed(7, data=button.callback_data)
        assert isinstance(ack, AnswerCallbackQuery) and "Текущий срок" in prompt.text
        moved, = await chat.feed(8, command="Отложить на 1 час")
        assert "Стало: 24.11.2026 17:00" in moved.text
        stale, = await chat.feed(9, data=button.callback_data)
        assert "изменилась" in stale.text
        assert "Стало: 25.11.2026 18:00" in (
            await chat.feed(10, command=f"перенеси #{target} на завтра в 18:00")
        )[0].text
        assert len(await history(sessions)) == 3

    run_on_postgresql(exercise)


def test_move_fsm_isolation_and_cancel_replay(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        chat, _ = setup(sessions, monkeypatch)
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        await state.set_state(TaskCreation.waiting_for_time)
        await state.set_data({"draft": "preserve"})
        busy, = await chat.feed(1, command=f"/move {target} завтра в 12:00")
        assert "/cancel" in busy.text and await state.get_data() == {"draft": "preserve"}
        await chat.feed(2, command="/cancel")
        assert await chat.feed(1, command=f"/move {target} завтра в 12:00") == []
        await chat.feed(3, command=f"/move {target}")
        assert await state.get_state() == TaskMove.waiting_for_deadline.state
        assert "отменён" in (await chat.feed(4, command="/cancel"))[0].text
        assert await state.get_state() is None
        await chat.feed(5, command=f"/move {target}")
        assert await chat.feed(4, command="/cancel") == []
        assert await state.get_state() == TaskMove.waiting_for_deadline.state
        await chat.feed(6, command="/start")
        assert await state.get_state() is None and not await history(sessions)
        await chat.feed(7, command=f"/move {target}")
        async with sessions.begin() as session:
            await session.execute(update(Task).where(Task.id == target).values(
                title="Изменено после открытия диалога", updated_at=NOW - timedelta(minutes=5),
            ))
        stale, = await chat.feed(8, command="завтра в 18:00")
        assert "изменилась" in stale.text
        assert await state.get_state() is None and not await history(sessions)

    run_on_postgresql(exercise)


def test_no_op_bad_id_isolation_and_non_pending(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), foreign = await seed(sessions)
        chat, _ = setup(sessions, monkeypatch, NOW - timedelta(hours=1))
        before = await read_task(sessions, target)
        assert "не изменился" in (await chat.feed(1, command=f"/move {target} сегодня в 16:00"))[0].text
        after = await read_task(sessions, target)
        assert (after.updated_at, after.schedule_version, after.timezone) == (
            before.updated_at, before.schedule_version, before.timezone,
        )
        for number, raw in enumerate(("-1", "0", "x", str(2**63)), 2):
            assert "Укажи номер" in (await chat.feed(number, command=f"/move {raw}"))[0].text
        foreign_reply, = await chat.feed(6, command=f"/move {foreign}")
        absent, = await chat.feed(7, command=f"/move {2**63 - 1}")
        assert foreign_reply.text == absent.text
        forged = MoveTaskCallback(task_id=foreign, version=1).pack()
        assert (await chat.feed(8, data=forged))[0].text == absent.text
        assert "изменилась" in (await chat.feed(9, data="tm:bad:5"))[0].text
        for number, status in enumerate((TaskStatus.COMPLETED, TaskStatus.DELETED), 10):
            async with sessions.begin() as session:
                await session.execute(update(Task).where(Task.id == target).values(status=status))
            assert (await chat.feed(number, command=f"/move {target} завтра в 18:00"))[0].text == absent.text
        assert not await history(sessions)

    run_on_postgresql(exercise)


def test_move_dst_and_past_time_requires_correction(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        async with sessions.begin() as session:
            await session.execute(update(UserSettings).values(timezone="America/New_York"))
        chat, _ = setup(sessions, monkeypatch, datetime(2026, 3, 7, 17, tzinfo=UTC))
        assert "прошёл" in (await chat.feed(1, command=f"/move {target} вчера в 16:00"))[0].text
        missing, = await chat.feed(2, command="завтра в 02:30")
        assert "нет из-за перевода часов" in missing.text and not await history(sessions)
        reply, = await chat.feed(3, command="03:30")
        assert "Стало: 08.03.2026 03:30" in reply.text
        assert (await read_task(sessions, target)).due_at == datetime(2026, 3, 8, 7, 30, tzinfo=UTC)

    run_on_postgresql(exercise)


@pytest.mark.parametrize("competitor", ["move", "done", "delete"])
def test_move_concurrency_and_history_retained_on_soft_delete(
    run_on_postgresql, monkeypatch, competitor,
):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        move = TaskMoveService(sessions, clock=lambda: NOW)
        actions = TaskActionService(sessions)
        keys = {"bot_id": BOT, "telegram_id": USER, "task_id": target}
        prompt = await move.move(**keys, update_id=10)
        token, _ = await actions.prepare_delete(**keys)
        original = TaskRepository.get_for_update
        ready = asyncio.Event()
        count = 0

        async def meet(repository, **kwargs):
            nonlocal count
            count += 1
            if count >= 2:
                ready.set()
            await ready.wait()
            return await original(repository, **kwargs)

        async def compete():
            if competitor == "move":
                return await move.move(**keys, update_id=12, draft=prompt.draft, deadline="послезавтра в 10:00")
            if competitor == "done":
                return await actions.complete(**keys, update_id=12)
            result, _ = await actions.confirm_delete(bot_id=BOT, telegram_id=USER, update_id=12, token=token)
            return result

        monkeypatch.setattr(TaskRepository, "get_for_update", meet)
        first, second = await asyncio.wait_for(asyncio.gather(
            move.move(**keys, update_id=11, draft=prompt.draft, deadline="завтра в 10:00"), compete(),
        ), timeout=15)
        expected_count = sum(isinstance(result, MoveFinished) for result in (first, second))
        entries = await history(sessions)
        assert len(entries) == expected_count <= 1
        if competitor == "move":
            assert expected_count == 1 and MoveRejected.STALE in (first, second)
        elif competitor == "done":
            assert first is MoveRejected.STALE or isinstance(first, MoveFinished)
            assert second is TaskActionResult.COMPLETED
        elif isinstance(first, MoveFinished):
            assert second is TaskActionResult.STALE
        else:
            assert first is MoveRejected.UNAVAILABLE and second is TaskActionResult.DELETED

        if entries:
            fresh, _ = await actions.prepare_delete(**keys)
            result, _ = await actions.confirm_delete(bot_id=BOT, telegram_id=USER, update_id=13, token=fresh)
            assert result is TaskActionResult.DELETED and len(await history(sessions)) == 1

    run_on_postgresql(exercise)


def test_rollback_preserves_dialog_and_dedupe_and_reply_failure_is_safe(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        chat, _ = setup(sessions, monkeypatch)
        await chat.feed(1, command=f"/move {target}")
        state = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)

        def abort(session):
            if any(isinstance(row, TaskRescheduleHistory) for row in session.new):
                session.flush()
                raise OperationalError(None, None, OSError("test unavailable"))

        event.listen(sessions.class_.sync_session_class, "before_commit", abort)
        try:
            with pytest.raises(OperationalError):
                await chat.feed(2, command="завтра в 10:00")
            chat.api.assert_not_awaited()
        finally:
            event.remove(sessions.class_.sync_session_class, "before_commit", abort)
        assert await state.get_state() == TaskMove.waiting_for_deadline.state
        assert (await read_task(sessions, target)).schedule_version == 1
        assert not await history(sessions)
        async with sessions() as session:
            assert await session.get(ProcessedTelegramUpdate, (BOT, 2)) is None

        async def api(bot, method, **kwargs):
            assert isinstance(method, SendMessage) and len(await history(sessions)) == 1
            raise TelegramNetworkError(method=method, message="test outage")
        chat.api.side_effect = api
        await chat.feed(2, command="завтра в 10:00")
        assert await state.get_state() is None
        assert await chat.feed(2, command="завтра в 10:00") == []
        row, = await history(sessions)
        async with sessions.begin() as session:
            with pytest.raises(IntegrityError), session.no_autoflush:
                async with session.begin_nested():
                    session.add(TaskRescheduleHistory(
                        task_id=row.task_id, user_id=row.user_id + 1,
                        old_due_at=row.new_due_at, new_due_at=row.old_due_at,
                        old_timezone=row.new_timezone, new_timezone=row.old_timezone,
                        old_schedule_version=2, new_schedule_version=3, changed_at=NOW,
                    ))
        assert (await read_task(sessions, target)).schedule_version == 2

    run_on_postgresql(exercise)
