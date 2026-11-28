import asyncio

import pytest
from aiogram.dispatcher.event.bases import UNHANDLED
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import AnswerCallbackQuery, EditMessageText, GetUpdates, SendMessage
from sqlalchemy import event, update
from sqlalchemy.exc import OperationalError

from app import polling
from app.database.models import ProcessedTelegramUpdate, Task, TaskStatus
from app.handlers.task_actions import DeleteTaskCallback, TaskActionCallback, TaskButtonAction
from app.handlers.task_views import CompleteChoiceCallback, TaskPageCallback
from app.handlers.tasks import TaskCreation
from app.repositories.tasks import TaskRepository
from app.services import task_actions
from app.services.task_actions import TaskActionResult, TaskActionService
from app.services.task_views import PageDirection, TaskView
from test_task_views_postgresql import NOW, OTHER, USER, ViewsChat, navigation, owners, task, telegram_update


BOT = 123456


async def seed(sessions, *, count=1):
    owner, other = await owners(sessions)
    async with sessions.begin() as session:
        own = [task(owner, f"<b>Дело {i}</b>", NOW) for i in range(count)]
        foreign = task(other, "Чужое дело", NOW)
        session.add_all([*own, foreign])
        await session.flush()
        return [item.id for item in own], foreign.id


async def read_task(sessions, task_id):
    async with sessions() as session:
        return await session.get(Task, task_id)


def action(task_id, name):
    return TaskActionCallback(action=name, task_id=task_id).pack()


def confirmations(prompt):
    assert isinstance(prompt, SendMessage)
    buttons = prompt.reply_markup.inline_keyboard[0]
    assert [button.text for button in buttons] == ["Подтвердить удаление", "Отмена"]
    assert all(len(button.callback_data.encode()) <= 64 for button in buttons)
    assert DeleteTaskCallback.unpack(buttons[0].callback_data).confirm
    return tuple(button.callback_data for button in buttons)


def test_done_command_and_button_are_idempotent_and_keep_fsm(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (first, second), _ = await seed(sessions, count=2)
        chat = ViewsChat(sessions, monkeypatch)
        context = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        await context.set_state(TaskCreation.waiting_for_time)
        await context.set_data({"draft": "keep this"})
        initial, = await chat.feed(1, command="/tasks")
        done = action(second, TaskButtonAction.DONE)
        assert done in [button.callback_data for row in initial.reply_markup.inline_keyboard for button in row]
        reply, = await chat.feed(2, command=f"/done {first}")
        assert f"#{first} выполнена" in reply.text
        completed = await read_task(sessions, first)
        assert completed.completed_at == completed.updated_at and completed.schedule_version == 2
        assert await chat.feed(2, command=f"/done {first}") == []
        repeated, = await chat.feed(3, command=f"/done {first}")
        assert "уже выполнена" in repeated.text
        same = await read_task(sessions, first)
        assert (same.completed_at, same.updated_at, same.schedule_version) == (
            completed.completed_at, completed.updated_at, 2,
        )
        assert (await chat.feed(4, data=done))[0].text == f"Задача #{second} выполнена."
        assert "Открытых задач нет" in (await chat.feed(5, command="/tasks"))[0].text
        today, = await chat.feed(6, command="/today")
        assert today.text.count("✅ Выполнена") == 2
        for row in today.reply_markup.inline_keyboard:
            button, = row
            assert TaskActionCallback.unpack(button.callback_data).action is TaskButtonAction.DELETE
        assert await context.get_state() == TaskCreation.waiting_for_time.state
        assert await context.get_data() == {"draft": "keep this"}

    run_on_postgresql(exercise)


def test_delete_command_button_cancel_stale_and_last_row(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        ids, _ = await seed(sessions, count=6)
        target = ids[-1]
        chat = ViewsChat(sessions, monkeypatch)
        page, = await chat.feed(1, command="/tasks")
        next_page, = navigation(page).values()
        edit, _ = await chat.feed(2, data=next_page)
        assert f"#{target}" in edit.text
        initial, = await chat.feed(3, command=f"/del {target}")
        assert f"#{target}" in initial.text and "<b>Дело 5</b>" in initial.text
        assert initial.parse_mode is None
        confirm, cancel = confirmations(initial)
        assert (await read_task(sessions, target)).status is TaskStatus.PENDING
        assert "отменено" in (await chat.feed(4, data=cancel))[0].text
        assert "устарело" in (await chat.feed(5, data=confirm))[0].text
        context = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        await context.set_state(TaskCreation.waiting_for_date)
        await context.set_data({"draft": "existing draft"})
        prompt, answered = await chat.feed(6, data=action(target, TaskButtonAction.DELETE))
        assert isinstance(answered, AnswerCallbackQuery)
        confirm, _ = confirmations(prompt)
        assert "устарело" in (await chat.feed(7, data=confirm, user=OTHER))[0].text
        deleted, = await chat.feed(8, data=confirm)
        assert f"#{target} удалена" in deleted.text
        after = await read_task(sessions, target)
        assert after.status is TaskStatus.DELETED and after.deleted_at == after.updated_at
        assert after.schedule_version == 2
        assert "устарело" in (await chat.feed(8, data=confirm))[0].text
        assert "устарело" in (await chat.feed(9, data=confirm))[0].text
        snapshot = await read_task(sessions, target)
        assert (snapshot.deleted_at, snapshot.updated_at, snapshot.schedule_version) == (
            after.deleted_at, after.updated_at, 2,
        )
        assert "устарела" in (await chat.feed(10, data=next_page))[0].text
        refreshed, = await chat.feed(11, command="/tasks")
        assert f"#{target}" not in refreshed.text and f"#{ids[0]}" in refreshed.text
        assert f"#{target}" not in (await chat.feed(12, command="/today"))[0].text
        assert (await chat.feed(13, command=f"/done {target}"))[0].text == "Задача не найдена."
        assert await context.get_state() == TaskCreation.waiting_for_date.state
        assert await context.get_data() == {"draft": "existing draft"}

    run_on_postgresql(exercise)


def test_changed_snapshot_rejected_but_completed_task_can_be_deleted(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        chat = ViewsChat(sessions, monkeypatch)
        prompt, = await chat.feed(1, command=f"/del {target}")
        stale, _ = confirmations(prompt)
        await chat.feed(2, command=f"/done {target}")
        completed = await read_task(sessions, target)
        assert "устарело" in (await chat.feed(3, data=stale))[0].text
        assert (await read_task(sessions, target)).status is TaskStatus.COMPLETED
        prompt, = await chat.feed(4, command=f"/del {target}")
        confirm, _ = confirmations(prompt)
        await chat.feed(5, data=confirm)
        deleted = await read_task(sessions, target)
        assert deleted.status is TaskStatus.DELETED and deleted.schedule_version == 3
        assert deleted.completed_at == completed.completed_at

    run_on_postgresql(exercise)


def test_invalid_ids_and_forged_actions_do_not_expose_other_users(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (own,), foreign = await seed(sessions)
        chat = ViewsChat(sessions, monkeypatch)
        for number, value in enumerate(("-1", "0", "текст", str(2**63), "9" * 100), 1):
            for command in ("done", "del"):
                reply, = await chat.feed(10 * number + (command == "del"), command=f"/{command} {value}")
                assert "Укажи номер" in reply.text
        assert await chat.dispatcher.feed_update(
            chat.bot, telegram_update(60, command=f"/done {own}", chat_type="group")
        ) is UNHANDLED
        for number, candidate in enumerate((foreign, 2**63 - 1), 61):
            for command in ("done", "del"):
                reply, = await chat.feed(10 * number + (command == "del"), command=f"/{command} {candidate}")
                assert reply.text == "Задача не найдена."
        for data in (action(foreign, TaskButtonAction.DONE), action(foreign, TaskButtonAction.DELETE)):
            reply, = await chat.feed(70, data=data)
            assert reply.text == "Задача не найдена."
        for data in ("ta:d:bad", "tc:1:invented", action(own, TaskButtonAction.DONE)):
            reply, = await chat.feed(71, data=data, user=OTHER, chat=USER)
            assert isinstance(reply, AnswerCallbackQuery) and "устарело" in reply.text
        assert (await read_task(sessions, own)).status is TaskStatus.PENDING
        assert (await read_task(sessions, foreign)).status is TaskStatus.PENDING

    run_on_postgresql(exercise)


@pytest.mark.parametrize("competing_delete", [False, True])
def test_concurrent_transitions_lock_and_recheck(run_on_postgresql, monkeypatch, competing_delete):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        service = TaskActionService(sessions)
        token, _ = await service.prepare_delete(bot_id=BOT, telegram_id=USER, task_id=target)
        get = TaskRepository.get_for_update
        both_ready = asyncio.Event()
        arrivals = 0

        async def synchronized(repository, **kwargs):
            nonlocal arrivals
            arrivals += 1
            if arrivals == 2:
                both_ready.set()
            await both_ready.wait()
            return await get(repository, **kwargs)

        async def compete():
            if competing_delete:
                result, _ = await service.confirm_delete(bot_id=BOT, update_id=2, telegram_id=USER, token=token)
                return result
            return await service.complete(bot_id=BOT, update_id=2, telegram_id=USER, task_id=target)

        monkeypatch.setattr(TaskRepository, "get_for_update", synchronized)
        result = await asyncio.wait_for(asyncio.gather(
            service.complete(bot_id=BOT, update_id=1, telegram_id=USER, task_id=target), compete(),
        ), timeout=15)
        if not competing_delete:
            assert set(result) == {TaskActionResult.COMPLETED, TaskActionResult.ALREADY_COMPLETED}
        else:
            assert tuple(result) in {
                (TaskActionResult.COMPLETED, TaskActionResult.STALE),
                (TaskActionResult.NOT_FOUND, TaskActionResult.DELETED),
            }
        after = await read_task(sessions, target)
        assert after.schedule_version == 2
        assert (after.status is TaskStatus.DELETED) == (TaskActionResult.DELETED in result)

    run_on_postgresql(exercise)


def test_failed_commit_retries_same_update_and_failed_reply_cannot_repeat_it(
    run_on_postgresql, monkeypatch,
):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        chat = ViewsChat(sessions, monkeypatch)
        attempts = 0
        offsets = []

        def fail_once(session):
            nonlocal attempts
            if any(isinstance(item, Task) for item in session.dirty):
                attempts += 1
                if attempts == 1:
                    session.flush()
                    raise OperationalError(None, None, OSError("test outage"))

        async def api(bot, method, **kwargs):
            if isinstance(method, GetUpdates):
                offsets.append(method.offset)
                if len(offsets) <= 2:
                    assert (await read_task(sessions, target)).status is TaskStatus.PENDING
                    async with sessions() as session:
                        assert await session.get(ProcessedTelegramUpdate, (BOT, 10)) is None
                    return [telegram_update(10, command=f"/done {target}")]
                raise asyncio.CancelledError
            assert isinstance(method, SendMessage)
            assert (await read_task(sessions, target)).status is TaskStatus.COMPLETED
            async with sessions() as session:
                assert await session.get(ProcessedTelegramUpdate, (BOT, 10)) is not None
            raise TelegramNetworkError(method=method, message="test outage")

        monkeypatch.setattr(polling, "RETRY_DELAY_SECONDS", 0)
        chat.api.side_effect = api
        event.listen(sessions.class_.sync_session_class, "before_commit", fail_once)
        try:
            with pytest.raises(asyncio.CancelledError):
                await polling.poll_updates(chat.bot, chat.dispatcher)
            assert offsets == [None, None, 11]
            assert await chat.feed(10, command=f"/done {target}") == []
        finally:
            event.remove(sessions.class_.sync_session_class, "before_commit", fail_once)
        assert attempts == 2 and (await read_task(sessions, target)).schedule_version == 2

    run_on_postgresql(exercise)


def test_confirmation_expires(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        chat = ViewsChat(sessions, monkeypatch)
        monkeypatch.setattr(task_actions, "monotonic", lambda: 0)
        prompt, = await chat.feed(1, command=f"/del {target}")
        confirm, _ = confirmations(prompt)
        monkeypatch.setattr(task_actions, "monotonic", lambda: task_actions.CONFIRMATION_TTL_SECONDS)
        assert "устарело" in (await chat.feed(2, data=confirm))[0].text
        assert (await read_task(sessions, target)).status is TaskStatus.PENDING

    run_on_postgresql(exercise)



@pytest.mark.parametrize(("command", "empty"), [
    ("/done", "Открытых задач нет."),
    ("/del", "Нет задач для удаления."),
])
def test_task_selection_empty_unregistered_and_private(run_on_postgresql, monkeypatch, command, empty):
    async def exercise(sessions):
        chat = ViewsChat(sessions, monkeypatch)
        reply, = await chat.feed(1, command=command)
        assert "/start" in reply.text and reply.reply_markup is None
        await owners(sessions)
        reply, = await chat.feed(2, command=f"{command}   ")
        assert reply.text == empty and reply.reply_markup is None
        assert await chat.dispatcher.feed_update(
            chat.bot, telegram_update(3, command=command, chat_type="group")
        ) is UNHANDLED

    run_on_postgresql(exercise)


def test_done_selection_refreshes_list_and_keeps_fsm(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target, completed, deleted), _ = await seed(sessions, count=3)
        chat = ViewsChat(sessions, monkeypatch)
        await chat.feed(1, command=f"/done {completed}")
        prompt, = await chat.feed(2, command=f"/del {deleted}")
        confirm, _ = confirmations(prompt)
        await chat.feed(3, data=confirm)
        draft = chat.dispatcher.fsm.get_context(bot=chat.bot, chat_id=USER, user_id=USER)
        await draft.set_state(TaskCreation.waiting_for_time)
        await draft.set_data({"draft": "keep"})

        page, = await chat.feed(4, command="/done")
        button, = page.reply_markup.inline_keyboard[0]
        assert len(page.reply_markup.inline_keyboard) == 1
        assert len(button.callback_data.encode()) <= 64
        assert CompleteChoiceCallback.unpack(button.callback_data).task_id == target
        assert "<b>Дело 0</b>" in page.text and page.parse_mode is None
        assert f"#{completed} " not in page.text and f"#{deleted} " not in page.text

        answer, edit = await chat.feed(5, data=button.callback_data)
        assert isinstance(answer, AnswerCallbackQuery) and answer.text == f"Задача #{target} выполнена."
        assert isinstance(edit, EditMessageText) and edit.text == "Открытых задач нет."
        assert edit.reply_markup is None
        same_update, = await chat.feed(5, data=button.callback_data)
        assert same_update.text is None
        repeat, = await chat.feed(6, data=button.callback_data)
        assert "уже выполнена" in repeat.text
        assert (await read_task(sessions, target)).schedule_version == 2
        assert await draft.get_state() == TaskCreation.waiting_for_time.state
        assert await draft.get_data() == {"draft": "keep"}

    run_on_postgresql(exercise)


def test_delete_selection_includes_completed_and_confirms_each_choice(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (pending, completed, deleted), foreign = await seed(sessions, count=3)
        chat = ViewsChat(sessions, monkeypatch)
        await chat.feed(1, command=f"/done {completed}")
        prompt, = await chat.feed(2, command=f"/del {deleted}")
        confirm, _ = confirmations(prompt)
        await chat.feed(3, data=confirm)

        page, = await chat.feed(4, command="/del")
        assert "Выбери задачу для удаления" in page.text
        assert "✅ Выполнена" in page.text
        assert f"#{foreign} " not in page.text and f"#{deleted} " not in page.text
        callbacks = [button.callback_data for (button,) in page.reply_markup.inline_keyboard]
        assert callbacks == [action(item, TaskButtonAction.DELETE) for item in (pending, completed)]
        prompt, answer = await chat.feed(5, data=callbacks[1])
        assert isinstance(answer, AnswerCallbackQuery) and answer.text is None
        confirm, cancel = confirmations(prompt)
        assert (await read_task(sessions, completed)).status is TaskStatus.COMPLETED
        assert "отменено" in (await chat.feed(6, data=cancel))[0].text
        assert "устарело" in (await chat.feed(7, data=confirm))[0].text
        prompt, _ = await chat.feed(8, data=callbacks[1])
        confirm, _ = confirmations(prompt)
        assert (await chat.feed(9, data=confirm))[0].text == f"Задача #{completed} удалена."
        assert (await chat.feed(10, data=callbacks[1]))[0].text == "Задача не найдена."
        assert "устарело" in (await chat.feed(11, data=confirm))[0].text
        assert (await read_task(sessions, completed)).schedule_version == 3
        assert (await read_task(sessions, pending)).status is TaskStatus.PENDING

    run_on_postgresql(exercise)


@pytest.mark.parametrize(("command", "view"), [("/done", TaskView.DONE), ("/del", TaskView.DELETE)])
def test_task_selection_paginates_and_rejects_foreign_or_stale_callbacks(
    run_on_postgresql, monkeypatch, command, view,
):
    async def exercise(sessions):
        ids, foreign = await seed(sessions, count=6)
        chat = ViewsChat(sessions, monkeypatch)
        first, = await chat.feed(1, command=command)
        next_data = navigation(first)[PageDirection.NEXT]
        parsed = TaskPageCallback.unpack(next_data)
        assert parsed.view is view and parsed.anchor_id == ids[4]
        assert f"#{ids[5]} " not in first.text
        edit, answer = await chat.feed(2, data=next_data)
        assert f"#{ids[5]} " in edit.text and answer.text is None
        assert edit.text.splitlines()[0] == first.text.splitlines()[0]
        back, _ = await chat.feed(3, data=navigation(edit)[PageDirection.PREVIOUS])
        assert back.text == first.text

        forged = TaskPageCallback(
            view=view, direction=PageDirection.NEXT, anchor_id=foreign, day_key=0,
        ).pack()
        for number, data, user in ((4, forged, USER), (5, next_data, OTHER)):
            answer, = await chat.feed(number, data=data, user=user)
            assert isinstance(answer, AnswerCallbackQuery) and "устарела" in answer.text

        data = first.reply_markup.inline_keyboard[1][0].callback_data
        answer, = await chat.feed(6, data=data, user=OTHER)
        assert answer.text == "Задача не найдена."
        answer, = await chat.feed(7, data=data, user=OTHER, chat=USER)
        assert isinstance(answer, AnswerCallbackQuery) and answer.show_alert
        assert (await read_task(sessions, ids[0])).status is TaskStatus.PENDING

        if view is TaskView.DONE:
            assert "устарела" in (await chat.feed(8, data="td:bad"))[0].text
            await chat.feed(9, command=f"/done {ids[4]}")
        else:
            prompt, = await chat.feed(9, command=f"/del {ids[4]}")
            confirm, _ = confirmations(prompt)
            await chat.feed(10, data=confirm)
        answer, = await chat.feed(11, data=next_data)
        assert "устарела" in answer.text

    run_on_postgresql(exercise)


def test_done_selection_edit_failure_cannot_repeat_completion(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        (target,), _ = await seed(sessions)
        chat = ViewsChat(sessions, monkeypatch)
        page, = await chat.feed(1, command="/done")
        button = page.reply_markup.inline_keyboard[0][0]

        async def fail_edit(bot, method, **kwargs):
            if isinstance(method, EditMessageText):
                raise TelegramNetworkError(method=method, message="edit unavailable")

        chat.api.side_effect = fail_edit
        answer, edit = await chat.feed(2, data=button.callback_data)
        assert "выполнена" in answer.text and isinstance(edit, EditMessageText)
        repeated, = await chat.feed(2, data=button.callback_data)
        assert isinstance(repeated, AnswerCallbackQuery) and repeated.text is None
        assert (await read_task(sessions, target)).schedule_version == 2

    run_on_postgresql(exercise)
