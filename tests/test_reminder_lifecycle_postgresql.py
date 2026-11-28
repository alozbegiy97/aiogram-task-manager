import asyncio
from datetime import timedelta
from uuid import uuid4

import pytest
from aiogram.exceptions import TelegramNetworkError
from aiogram.methods import SendMessage
from sqlalchemy import insert, select, update
from sqlalchemy.exc import OperationalError

from app.database.models import ProcessedTelegramUpdate, ReminderJob, ReminderJobStatus, Task, TaskRescheduleHistory, TaskStatus, UserSettings
from app.handlers.task_move import TaskMove
from app.repositories.reminder_jobs import ReminderJobRepository
from app.repositories.tasks import TaskRepository
from app.services.reminder_backfill import backfill_reminders
from app.services.reminder_queue import ReminderQueue
from app.services.task_actions import TaskActionResult, TaskActionService
from app.services.task_move import MoveFinished, TaskMoveService
from test_task_views_postgresql import NOW, OTHER, USER, owners
from test_user_settings_postgresql import BOT, setup


async def jobs(sessions):
    async with sessions() as session:
        return (await session.scalars(select(ReminderJob).order_by(ReminderJob.id))).all()


async def read_task(sessions, task_id):
    async with sessions() as session:
        return await session.get(Task, task_id)


async def seed(sessions, owner, *, due, main=True, before=30, version=1):
    async with sessions.begin() as session:
        task = Task(user_id=owner, title="Исходная задача", timezone="Asia/Bishkek",
                    due_at=due, main_reminder_enabled=main, before_reminder_minutes=before,
                    schedule_version=version)
        session.add(task)
        await session.flush()
        return task.id


def test_creation_uses_saved_task_options_independently_and_deduplicates(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        chat = setup(sessions, monkeypatch)
        cases = (
            (False, None, {}),
            (True, None, {"main": ("pending", 60)}),
            (False, 30, {"before": ("pending", 30)}),
            (True, 60, {"main": ("pending", 60), "before": ("pending", 0)}),
            (False, 90, {"before": ("cancelled", -30)}),
        )
        for number, (main, before, expected) in enumerate(cases, 1):
            async with sessions.begin() as session:
                await session.execute(update(UserSettings).where(UserSettings.user_id == owner).values(
                    default_reminder_enabled=main, default_reminder_before_minutes=before,
                ))
            text = f"Проверка {number} через 1 час"
            assert "создано" in (await chat.feed(number, command=text))[0].text
            assert await chat.feed(number, command=text) == []
            async with sessions() as session:
                task = await session.scalar(select(Task).where(Task.title == f"Проверка {number}"))
                rows = (await session.scalars(select(ReminderJob).where(ReminderJob.task_id == task.id))).all()
                actual = {
                    row.reminder_type.value: (
                        row.status.value, (row.scheduled_at - NOW).total_seconds() / 60
                    ) for row in rows
                }
                assert actual == expected
                for row in rows:
                    assert row.user_id == owner and row.schedule_version == task.schedule_version == 1
                    if row.status is ReminderJobStatus.CANCELLED:
                        assert row.finished_at == NOW and row.last_error == "before_already_elapsed"
                    else:
                        assert row.next_attempt_at == row.scheduled_at
        before_change = [(j.id, j.scheduled_at, j.status, j.updated_at) for j in await jobs(sessions)]
        async with sessions.begin() as session:
            await session.execute(update(UserSettings).where(UserSettings.user_id == owner).values(
                default_reminder_enabled=True, default_reminder_before_minutes=None,
                timezone="America/New_York", morning_enabled=True, weekly_enabled=True,
            ))
        assert [(j.id, j.scheduled_at, j.status, j.updated_at) for j in await jobs(sessions)] == before_change

    run_on_postgresql(exercise)


async def seed_states(sessions, owner, task_id):
    claim = dict(claim_token=uuid4(), claimed_at=NOW, claim_expires_at=NOW + timedelta(seconds=30))
    shapes = [
        dict(status="pending", next_attempt_at=NOW),
        dict(status="claimed", **claim),
        dict(status="sending", sending_started_at=NOW, attempt_count=1, **claim),
        dict(status="sent", sending_started_at=NOW, attempt_count=1, sent_at=NOW, finished_at=NOW),
        dict(status="failed", finished_at=NOW, last_error="expired"),
        dict(status="cancelled", finished_at=NOW),
        dict(status="delivery_unknown", sending_started_at=NOW, attempt_count=1, finished_at=NOW),
    ]
    async with sessions.begin() as session:
        for version, shape in enumerate(shapes, 1):
            await session.execute(insert(ReminderJob).values(
                task_id=task_id, user_id=owner, schedule_version=version,
                reminder_type="main", scheduled_at=NOW, **shape,
            ))


@pytest.mark.parametrize("operation", ["move", "done", "delete"])
def test_lifecycle_cancels_only_waiting_and_never_rewrites_final_jobs(
    run_on_postgresql, monkeypatch, operation,
):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await seed(sessions, owner, due=NOW + timedelta(hours=2), version=7)
        await seed_states(sessions, owner, task_id)
        chat = setup(sessions, monkeypatch)
        chat.dispatcher["task_action_service"] = TaskActionService(sessions, clock=lambda: NOW)
        chat.dispatcher["task_move_service"] = TaskMoveService(sessions, clock=lambda: NOW)
        untouched = [(job.id, job.status, job.updated_at, job.claim_token) for job in (await jobs(sessions))[2:]]
        assert "недоступна" in (await chat.feed(1, command=f"/move {task_id}", user=OTHER))[0].text
        if operation == "move":
            untouched_all = [(job.id, job.updated_at) for job in await jobs(sessions)]
            assert "не изменился" in (await chat.feed(2, command=f"/move {task_id} сегодня в 18:00"))[0].text
            assert [(job.id, job.updated_at) for job in await jobs(sessions)] == untouched_all
            await chat.feed(3, command=f"/move {task_id} завтра в 10:00")
            expected_reason = "task_rescheduled"
        elif operation == "done":
            await chat.feed(3, command=f"/done {task_id}")
            await chat.feed(4, command=f"/done {task_id}")
            expected_reason = "task_completed"
        else:
            prompt, = await chat.feed(2, command=f"/del {task_id}")
            confirm = prompt.reply_markup.inline_keyboard[0][0].callback_data
            await chat.feed(3, data=confirm)
            await chat.feed(4, data=confirm)
            expected_reason = "task_deleted"
        rows = await jobs(sessions)
        for row in rows[:2]:
            assert row.status is ReminderJobStatus.CANCELLED and row.last_error == expected_reason
            assert row.finished_at == NOW and row.updated_at == NOW
            assert row.next_attempt_at is None and row.sending_started_at is None
            assert (row.claim_token, row.claimed_at, row.claim_expires_at) == (None, None, None)
        assert [(j.id, j.status, j.updated_at, j.claim_token) for j in rows[2:7]] == untouched
        assert (await read_task(sessions, task_id)).schedule_version == 8
        if operation == "move":
            assert await chat.feed(3, command=f"/move {task_id} завтра в 10:00") == []
            fresh = {row.reminder_type.value: row for row in rows[7:]}
            assert set(fresh) == {"main", "before"}
            assert fresh["main"].scheduled_at - fresh["before"].scheduled_at == timedelta(minutes=30)
            assert all(row.schedule_version == 8 for row in fresh.values())
        else:
            assert len(rows) == 7
            assert (await read_task(sessions, task_id)).status is (
                TaskStatus.COMPLETED if operation == "done" else TaskStatus.DELETED
            )

    run_on_postgresql(exercise)


@pytest.mark.parametrize("operation", ["create", "move", "done", "delete"])
def test_job_error_rolls_back_lifecycle_and_allows_replay_after_commit_reply_error(
    run_on_postgresql, monkeypatch, operation,
):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        chat = setup(sessions, monkeypatch)
        chat.dispatcher["task_move_service"] = TaskMoveService(sessions, clock=lambda: NOW)
        chat.dispatcher["task_action_service"] = TaskActionService(sessions, clock=lambda: NOW)
        callbacks = None
        if operation == "create":
            value = "Создание через 2 часа"
            task_id = None
        else:
            task_id = await seed(sessions, owner, due=NOW + timedelta(hours=2), before=None)
            await backfill_reminders(sessions, clock=lambda: NOW)
            if operation == "move":
                await chat.feed(1, command=f"/move {task_id}")
                value = "завтра в 10:00"
            elif operation == "done":
                value = f"/done {task_id}"
            else:
                prompt, = await chat.feed(1, command=f"/del {task_id}")
                callbacks = prompt.reply_markup.inline_keyboard[0][0].callback_data
                value = ""
        field = "insert_missing" if operation in {"create", "move"} else "cancel_waiting"
        original = getattr(ReminderJobRepository, field)

        async def fail(repository, *args, **kwargs):
            await original(repository, *args, **kwargs)
            raise OperationalError(None, None, OSError("test failed queue write"))

        async def feed():
            return await chat.feed(2, data=callbacks) if callbacks else await chat.feed(2, command=value)

        with monkeypatch.context() as patch:
            patch.setattr(ReminderJobRepository, field, fail)
            with pytest.raises(OperationalError):
                await feed()
        async with sessions() as session:
            assert await session.get(ProcessedTelegramUpdate, (BOT, 2)) is None
            assert (await session.scalars(select(TaskRescheduleHistory))).all() == []
            assert len((await session.scalars(select(Task))).all()) == (0 if task_id is None else 1)
        rows = await jobs(sessions)
        assert len(rows) == (0 if task_id is None else 1)
        assert all(row.status is ReminderJobStatus.PENDING for row in rows)
        if task_id is not None:
            before = await read_task(sessions, task_id)
            assert before.schedule_version == 1 and before.status is TaskStatus.PENDING
        if operation == "move":
            fsm = chat.dispatcher.fsm.get_context(bot=chat.bot, user_id=USER, chat_id=USER)
            assert await fsm.get_state() == TaskMove.waiting_for_deadline.state

        async def fail_reply(bot, method, **kwargs):
            if isinstance(method, SendMessage):
                async with sessions() as session:
                    assert await session.get(ProcessedTelegramUpdate, (BOT, 2)) is not None
                raise TelegramNetworkError(method=method, message="test outage")
        chat.api.side_effect = fail_reply
        await feed()
        snapshot = [(j.id, j.status, j.updated_at) for j in await jobs(sessions)]
        await feed()
        assert [(j.id, j.status, j.updated_at) for j in await jobs(sessions)] == snapshot

    run_on_postgresql(exercise)


def test_backfill_exact_windows_repeated_and_concurrent_runs(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        limits = (
            (timedelta(minutes=30), True, 30, "pending", "pending"),
            (timedelta(minutes=29), True, 30, "pending", "pending"),
            (timedelta(0), True, 30, "pending", "failed"),
            (-timedelta(minutes=60) + timedelta(microseconds=1), True, None, "pending", None),
            (-timedelta(minutes=60), True, 30, "failed", "failed"),
        )
        expected = {}
        for delta, main, before, main_status, before_status in limits:
            task_id = await seed(sessions, owner, due=NOW + delta, main=main, before=before)
            expected[(task_id, "main")] = (main_status, NOW + delta)
            if before_status:
                expected[(task_id, "before")] = (before_status, NOW + delta - timedelta(minutes=before))
        complete = await seed(sessions, owner, due=NOW)
        async with sessions.begin() as session:
            await session.execute(update(Task).where(Task.id == complete).values(status=TaskStatus.COMPLETED))
        runs = await asyncio.wait_for(asyncio.gather(*(
            backfill_reminders(sessions, batch_size=1, clock=lambda: NOW) for _ in range(2)
        )), timeout=25)
        assert all(run.processed_tasks == len(limits) and not run.errors for run in runs)
        assert sum(run.created_jobs for run in runs) == len(expected)
        assert sum(run.existing_jobs for run in runs) == len(expected)
        assert sum(run.expired_jobs for run in runs) == 3
        for job in await jobs(sessions):
            status, scheduled = expected[job.task_id, job.reminder_type.value]
            assert job.status.value == status and job.scheduled_at == scheduled
            if status == "pending":
                assert job.next_attempt_at == max(scheduled, NOW)
            else:
                assert job.next_attempt_at is None and job.last_error == "expired"
        again = await backfill_reminders(sessions, batch_size=2, clock=lambda: NOW)
        assert again.created_jobs == 0 and again.existing_jobs == len(expected)

    run_on_postgresql(exercise)


def test_backfill_rolls_back_only_failed_batch_and_can_resume(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        first = await seed(sessions, owner, due=NOW + timedelta(hours=1), before=None)
        second = await seed(sessions, owner, due=NOW + timedelta(hours=2), before=None)
        original = ReminderQueue.schedule

        async def fail(queue, task, **kwargs):
            counts = await original(queue, task, **kwargs)
            if task.id == second:
                raise OperationalError(None, None, OSError("test outage"))
            return counts

        with monkeypatch.context() as patch:
            patch.setattr(ReminderQueue, "schedule", fail)
            partial = await backfill_reminders(sessions, batch_size=1, clock=lambda: NOW)
        assert (partial.processed_tasks, partial.created_jobs, partial.errors) == (1, 1, 1)
        assert [row.task_id for row in await jobs(sessions)] == [first]
        resumed = await backfill_reminders(sessions, batch_size=1, clock=lambda: NOW)
        assert (resumed.processed_tasks, resumed.created_jobs, resumed.existing_jobs, resumed.errors) == (2, 1, 1, 0)

    run_on_postgresql(exercise)


@pytest.mark.parametrize("operation", ["move", "done", "delete"])
def test_backfill_and_mutation_share_task_first_lock(run_on_postgresql, monkeypatch, operation):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await seed(sessions, owner, due=NOW + timedelta(hours=2), before=None)
        keys = {"bot_id": BOT, "telegram_id": USER, "task_id": task_id}
        actions = TaskActionService(sessions, clock=lambda: NOW)
        move = TaskMoveService(sessions, clock=lambda: NOW)
        token, _ = await actions.prepare_delete(**keys)
        original_schedule = ReminderQueue.schedule
        original_lock = TaskRepository.get_for_update
        backfill_has_lock = asyncio.Event()
        mutation_waiting = asyncio.Event()

        async def pause(queue, task, **kwargs):
            if kwargs.get("catch_up_early"):
                backfill_has_lock.set()
                await mutation_waiting.wait()
            return await original_schedule(queue, task, **kwargs)

        async def lock(repository, **kwargs):
            mutation_waiting.set()
            return await original_lock(repository, **kwargs)

        async def mutation():
            await backfill_has_lock.wait()
            if operation == "move":
                return await move.move(**keys, update_id=1, deadline="завтра в 10:00")
            if operation == "done":
                return await actions.complete(**keys, update_id=1)
            result, _ = await actions.confirm_delete(bot_id=BOT, telegram_id=USER, update_id=1, token=token)
            return result

        monkeypatch.setattr(ReminderQueue, "schedule", pause)
        monkeypatch.setattr(TaskRepository, "get_for_update", lock)
        stats, result = await asyncio.wait_for(asyncio.gather(
            backfill_reminders(sessions, batch_size=1, clock=lambda: NOW), mutation(),
        ), timeout=20)
        assert stats.created_jobs == 1 and stats.errors == 0
        rows = await jobs(sessions)
        assert rows[0].schedule_version == 1 and rows[0].status is ReminderJobStatus.CANCELLED
        if operation == "move":
            assert isinstance(result, MoveFinished)
            assert rows[1].schedule_version == 2 and rows[1].status is ReminderJobStatus.PENDING
        else:
            assert result in {TaskActionResult.COMPLETED, TaskActionResult.DELETED}
            assert len(rows) == 1

    run_on_postgresql(exercise)
