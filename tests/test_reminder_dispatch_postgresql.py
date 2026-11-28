import asyncio
from dataclasses import replace
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.database.models import ReminderJob, ReminderJobStatus as Status, Task
from app.repositories.reminder_jobs import ReminderJobRepository
from app.repositories.tasks import TaskRepository
from app.services.reminder_backfill import backfill_reminders
from app.services.reminder_dispatch import (
    CLAIM_LEASE, MAX_ATTEMPTS, SENDING_LEASE, PreparationReason as Reason,
    ReminderDispatch, SendPermit,
)
from app.services.reminder_queue import ReminderQueue
from app.services.task_actions import TaskActionResult, TaskActionService
from app.services.task_move import MoveFinished, TaskMoveService
from test_reminder_lifecycle_postgresql import jobs, seed, seed_states
from test_task_views_postgresql import NOW, USER, owners
from test_user_settings_postgresql import BOT


SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)


async def queued(sessions, owner, due=NOW, *, main=True, before=None, now=None):
    task_id = await seed(sessions, owner, due=due, main=main, before=before)
    async with sessions.begin() as session:
        task = await session.get(Task, task_id)
        await ReminderQueue(session).schedule(task, now=now or due - 2 * MINUTE)
    return task_id


async def lock_job(session, job_id):
    return await session.scalar(select(ReminderJob).where(ReminderJob.id == job_id).with_for_update())


def test_claim_limits_order_future_and_attempt_count(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_ids = [
            await queued(sessions, owner, NOW + offset * MINUTE)
            for offset in (0, -1, -1, 1)
        ]
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        first = await dispatch.claim_ready(limit=2)
        assert [claim.task_id for claim in first] == task_ids[1:3]
        assert len({claim.token for claim in first}) == 2
        assert [claim.task_id for claim in await dispatch.claim_ready()] == task_ids[:1]
        assert await dispatch.claim_ready() == []
        rows = await jobs(sessions)
        for row in rows[:3]:
            assert row.status is Status.CLAIMED and row.next_attempt_at is None
            assert row.claimed_at == row.updated_at == NOW
            assert row.claim_expires_at == NOW + CLAIM_LEASE and row.attempt_count == 0
        assert rows[3].status is Status.PENDING and rows[3].next_attempt_at > NOW

    run_on_postgresql(exercise)


def test_two_claimers_use_independent_connections_and_skip_locked(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        first_task = await queued(sessions, owner)
        second_task = await queued(sessions, owner)
        has_lock = asyncio.Event()
        release = asyncio.Event()
        connection_ids = set()
        select_ready = ReminderJobRepository.ready_for_update

        async def controlled(repo, **kwargs):
            connection_ids.add(await repo.session.scalar(text("SELECT pg_backend_pid()")))
            rows = await select_ready(repo, **kwargs)
            if rows and rows[0].task_id == first_task:
                has_lock.set()
                await release.wait()
            return rows

        monkeypatch.setattr(ReminderJobRepository, "ready_for_update", controlled)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        first = asyncio.create_task(dispatch.claim_ready(limit=1))
        try:
            await asyncio.wait_for(has_lock.wait(), 10)
            second, = await asyncio.wait_for(dispatch.claim_ready(limit=2), 10)
            assert second.task_id == second_task
        finally:
            release.set()
            first_claim, = await asyncio.wait_for(first, 10)
        assert first_claim.task_id == first_task and first_claim.token != second.token
        assert len(connection_ids) == 2

    run_on_postgresql(exercise)


def test_simultaneous_preparation_grants_a_single_permit(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, other = await owners(sessions)
        await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        claim, = await dispatch.claim_ready()
        assert await dispatch.prepare_send(replace(claim, user_id=other)) is Reason.JOB_NOT_FOUND
        assert await dispatch.prepare_send(replace(claim, token=uuid4())) is Reason.STALE_TOKEN
        locked = asyncio.Event()
        competitor = asyncio.Event()
        take_task = TaskRepository.get_for_update
        entries = 0

        async def controlled(repo, **kwargs):
            nonlocal entries
            entries += 1
            if entries == 2:
                competitor.set()
                return await take_task(repo, **kwargs)
            task = await take_task(repo, **kwargs)
            locked.set()
            await competitor.wait()
            return task

        async def second():
            await locked.wait()
            return await dispatch.prepare_send(claim)

        monkeypatch.setattr(TaskRepository, "get_for_update", controlled)
        permit, rejection = await asyncio.wait_for(asyncio.gather(dispatch.prepare_send(claim), second()), 10)
        assert isinstance(permit, SendPermit)
        assert (permit.claim, permit.attempt_count, permit.expires_at) == (claim, 1, NOW + SENDING_LEASE)
        assert rejection is Reason.NOT_CLAIMED
        row, = await jobs(sessions)
        assert row.status is Status.SENDING and row.claim_token == claim.token
        assert row.sending_started_at == row.updated_at == NOW and row.attempt_count == 1

    run_on_postgresql(exercise)


@pytest.mark.parametrize("kind", ["main", "before"])
@pytest.mark.parametrize("edge", ["lower_before", "lower", "upper_before", "upper"])
def test_preparation_window_edges(run_on_postgresql, kind, edge):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner, main=kind == "main", before=1 if kind == "before" else None)
        row, = await jobs(sessions)
        upper = NOW + (60 * MINUTE if kind == "main" else timedelta(0))
        moment = {
            "lower_before": row.scheduled_at - SECOND,
            "lower": row.scheduled_at,
            "upper_before": upper - SECOND,
            "upper": upper,
        }[edge]
        dispatch = ReminderDispatch(sessions, clock=lambda: moment)
        if edge == "lower_before":
            # Emulate a clock stepping back after a valid claim.
            assert await dispatch.claim_ready() == []
            claim, = await ReminderDispatch(sessions, clock=lambda: row.scheduled_at).claim_ready()
            assert await dispatch.prepare_send(claim) is Reason.NOT_READY
        else:
            claim, = await dispatch.claim_ready()
            result = await dispatch.prepare_send(claim)
            if edge == "upper":
                assert result is Reason.EXPIRED
                failed, = await jobs(sessions)
                assert failed.status is Status.FAILED and failed.last_error == "expired"
                assert failed.finished_at == moment and failed.claim_token is None
            else:
                assert isinstance(result, SendPermit)
                assert (result.claim, result.attempt_count, result.expires_at) == (claim, 1, moment + SENDING_LEASE)

    run_on_postgresql(exercise)


@pytest.mark.parametrize(
    ("change", "reason", "status"),
    [
        ({"main_reminder_enabled": False}, Reason.REMINDER_DISABLED, Status.CANCELLED),
        ({"schedule_version": 2}, Reason.TASK_RESCHEDULED, Status.CANCELLED),
        ({"due_at": NOW + MINUTE}, Reason.SCHEDULE_MISMATCH, Status.CANCELLED),
        ({}, Reason.ATTEMPTS_EXHAUSTED, Status.FAILED),
    ],
)
def test_preparation_rechecks_schedule_and_attempt_limit(run_on_postgresql, change, reason, status):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        claim, = await dispatch.claim_ready()
        async with sessions.begin() as session:
            if change:
                await session.execute(update(Task).where(Task.id == task_id).values(**change))
            else:
                await session.execute(update(ReminderJob).where(ReminderJob.id == claim.job_id).values(
                    attempt_count=MAX_ATTEMPTS,
                ))
        assert await dispatch.prepare_send(claim) is reason
        row, = await jobs(sessions)
        assert row.status is status and row.last_error == reason
        assert row.attempt_count == (0 if change else MAX_ATTEMPTS)
        assert row.claim_token is row.claimed_at is row.claim_expires_at is None

    run_on_postgresql(exercise)


def test_recovery_after_restart_reclaims_safely_and_preserves_unknown(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner)
        await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        claimed, sending = await dispatch.claim_ready()
        permit = await dispatch.prepare_send(sending)
        assert isinstance(permit, SendPermit)
        assert (permit.claim, permit.attempt_count, permit.expires_at) == (sending, 1, NOW + SENDING_LEASE)
        restarted = ReminderDispatch(async_sessionmaker(sessions.kw["bind"]), clock=lambda: NOW + CLAIM_LEASE)
        assert await restarted.prepare_send(claimed) is Reason.LEASE_EXPIRED
        assert await restarted.recover_claimed() == 1
        assert await restarted.recover_sending() == 0
        row = (await jobs(sessions))[0]
        assert row.status is Status.PENDING and row.next_attempt_at == NOW + CLAIM_LEASE
        assert row.claim_token is row.claimed_at is row.claim_expires_at is None
        assert row.attempt_count == 0
        fresh, = await restarted.claim_ready()
        assert fresh.job_id == claimed.job_id and fresh.token != claimed.token
        assert await restarted.prepare_send(claimed) is Reason.STALE_TOKEN
        assert isinstance(await restarted.prepare_send(fresh), SendPermit)

        at_expiry = ReminderDispatch(sessions, clock=lambda: NOW + SENDING_LEASE)
        assert await at_expiry.recover_sending(limit=1) == 1
        row = (await jobs(sessions))[1]
        assert row.status is Status.DELIVERY_UNKNOWN and row.last_error == "sending_lease_expired"
        assert row.finished_at == NOW + SENDING_LEASE and row.sending_started_at == NOW
        assert row.attempt_count == 1 and row.claim_token is row.claimed_at is row.claim_expires_at is None
        assert await at_expiry.recover_sending() == 0
        assert await at_expiry.claim_ready() == []
        assert await at_expiry.prepare_send(sending) is Reason.NOT_CLAIMED

    run_on_postgresql(exercise)


def test_recover_claimed_expires_at_upper_boundary_and_cancels_old_version(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner, NOW - 59 * MINUTE)
        await queued(sessions, owner, NOW + MINUTE, main=False, before=1)
        stale = await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        assert len(await dispatch.claim_ready()) == 3
        async with sessions.begin() as session:
            await session.execute(update(Task).where(Task.id == stale).values(schedule_version=2))
        now = NOW + MINUTE
        recovery = ReminderDispatch(sessions, clock=lambda: now)
        assert await recovery.recover_claimed(limit=2) == 2
        assert await recovery.recover_claimed() == 1
        rows = await jobs(sessions)
        assert [row.status for row in rows] == [Status.FAILED, Status.FAILED, Status.CANCELLED]
        assert [row.last_error for row in rows] == ["expired", "expired", "task_rescheduled"]
        assert all(row.finished_at == now and row.claim_token is None and row.attempt_count == 0 for row in rows)

    run_on_postgresql(exercise)


@pytest.mark.parametrize("mode", ["claimed", "sending"])
def test_competing_recoveries_and_final_state(run_on_postgresql, monkeypatch, mode):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        claim, = await dispatch.claim_ready()
        if mode == "sending":
            assert isinstance(await dispatch.prepare_send(claim), SendPermit)
        ready = asyncio.Event()
        competing = asyncio.Event()
        method = "expired_claims" if mode == "claimed" else "expired_sending_for_update"
        original = getattr(ReminderJobRepository, method)
        entries = 0

        async def controlled(repo, **kwargs):
            nonlocal entries
            entries += 1
            if entries == 2:
                rows = await original(repo, **kwargs)
                competing.set()
                return rows
            rows = await original(repo, **kwargs)
            ready.set()
            await competing.wait()
            return rows

        monkeypatch.setattr(ReminderJobRepository, method, controlled)
        recovery = ReminderDispatch(sessions, clock=lambda: NOW + SENDING_LEASE)
        recover = getattr(recovery, f"recover_{mode}")

        async def second():
            await ready.wait()
            return await recover()

        counts = await asyncio.wait_for(asyncio.gather(recover(), second()), 10)
        assert sorted(counts) == [0, 1]
        row, = await jobs(sessions)
        assert row.task_id == task_id
        assert row.status is (Status.PENDING if mode == "claimed" else Status.DELIVERY_UNKNOWN)
        assert await recover() == 0

    run_on_postgresql(exercise)


def test_recover_does_not_overwrite_terminal_results(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await seed(sessions, owner, due=NOW, before=None, version=7)
        await seed_states(sessions, owner, task_id)
        states = [(row.id, row.status, row.updated_at, row.last_error) for row in (await jobs(sessions))[3:]]
        service = ReminderDispatch(sessions, clock=lambda: NOW + MINUTE)
        assert await service.recover_claimed() == 1
        assert await service.recover_sending() == 1
        assert [(row.id, row.status, row.updated_at, row.last_error) for row in (await jobs(sessions))[3:]] == states

    run_on_postgresql(exercise)


def test_recover_sending_skips_a_concurrent_finalization(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        claim, = await dispatch.claim_ready()
        permit = await dispatch.prepare_send(claim)
        assert isinstance(permit, SendPermit)
        recovery = ReminderDispatch(sessions, clock=lambda: permit.expires_at)
        async with sessions.begin() as finalizing:
            row = await lock_job(finalizing, claim.job_id)
            row.status = Status.SENT
            row.sent_at = row.finished_at = permit.expires_at - SECOND
            row.claim_token = row.claimed_at = row.claim_expires_at = None
            await finalizing.flush()
            assert await asyncio.wait_for(recovery.recover_sending(), 10) == 0
        assert await recovery.recover_sending() == 0
        row, = await jobs(sessions)
        assert row.status is Status.SENT and row.sent_at == permit.expires_at - SECOND

    run_on_postgresql(exercise)


@pytest.mark.parametrize("operation", ["claim_ready", "prepare_send", "recover_claimed", "recover_sending"])
def test_database_error_rolls_back_changes(run_on_postgresql, operation):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        args = ()
        if operation != "claim_ready":
            claim, = await dispatch.claim_ready()
            if operation == "prepare_send":
                args = (claim,)
            elif operation == "recover_sending":
                assert isinstance(await dispatch.prepare_send(claim), SendPermit)
        if operation.startswith("recover"):
            dispatch = ReminderDispatch(sessions, clock=lambda: NOW + SENDING_LEASE)
        before, = await jobs(sessions)

        def fail_after_flush(session):
            session.flush()
            session.execute(text("SELECT 1 / 0"))

        target = sessions.class_.sync_session_class
        event.listen(target, "before_commit", fail_after_flush)
        try:
            with pytest.raises(DBAPIError, match="division by zero"):
                await getattr(dispatch, operation)(*args)
        finally:
            event.remove(target, "before_commit", fail_after_flush)
        after, = await jobs(sessions)
        assert [(column.key, getattr(after, column.key)) for column in ReminderJob.__table__.columns] == [
            (column.key, getattr(before, column.key)) for column in ReminderJob.__table__.columns
        ]
        assert await getattr(dispatch, operation)(*args)

    run_on_postgresql(exercise)


@pytest.mark.parametrize("operation", ["move", "done", "delete"])
@pytest.mark.parametrize("send_first", [False, True])
def test_task_change_races_with_preparation(run_on_postgresql, monkeypatch, operation, send_first):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await queued(sessions, owner)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        claim, = await dispatch.claim_ready()
        actions = TaskActionService(sessions, clock=lambda: NOW)
        keys = {"bot_id": BOT, "telegram_id": USER, "task_id": task_id}
        confirmation, _ = await actions.prepare_delete(**keys)

        async def mutate():
            if operation == "move":
                return await TaskMoveService(sessions, clock=lambda: NOW).move(
                    **keys, update_id=1, deadline="завтра в 10:00",
                )
            if operation == "done":
                return await actions.complete(**keys, update_id=1)
            result, _ = await actions.confirm_delete(bot_id=BOT, telegram_id=USER, update_id=1, token=confirmation)
            return result

        take_task = TaskRepository.get_for_update
        task_locked = asyncio.Event()
        second_entered = asyncio.Event()

        async def controlled(repo, **kwargs):
            is_sender = kwargs.get("include_deleted", False)
            if is_sender != send_first:
                second_entered.set()
                return await take_task(repo, **kwargs)
            task = await take_task(repo, **kwargs)
            task_locked.set()
            await second_entered.wait()
            return task

        monkeypatch.setattr(TaskRepository, "get_for_update", controlled)

        async def send():
            return await dispatch.prepare_send(claim)

        first, second = (send, mutate) if send_first else (mutate, send)

        async def start_second():
            await task_locked.wait()
            return await second()

        results = await asyncio.wait_for(asyncio.gather(first(), start_second()), 10)
        preparation, mutation = results if send_first else results[::-1]
        row = (await jobs(sessions))[0]
        if send_first:
            assert isinstance(preparation, SendPermit) and row.status is Status.SENDING
        else:
            assert preparation is Reason.NOT_CLAIMED and row.status is Status.CANCELLED
        if operation == "move":
            assert isinstance(mutation, MoveFinished)
            assert (await jobs(sessions))[1].schedule_version == 2
        else:
            assert mutation in {TaskActionResult.COMPLETED, TaskActionResult.DELETED}

    run_on_postgresql(exercise)


def test_preparation_reads_fresh_clock_after_both_locks_during_recovery(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await queued(sessions, owner)
        now = NOW
        dispatch = ReminderDispatch(sessions, clock=lambda: now)
        claim, = await dispatch.claim_ready()
        about_to_lock_job = asyncio.Event()
        recovery_snapshot = asyncio.Event()
        take_job = ReminderJobRepository.get_for_update
        list_expired = ReminderJobRepository.expired_claims

        async def observe_job_lock(repo, claim):
            about_to_lock_job.set()
            return await take_job(repo, claim)

        async def observe_expired(repo, **kwargs):
            result = await list_expired(repo, **kwargs)
            assert result == [claim]
            recovery_snapshot.set()
            return result

        monkeypatch.setattr(ReminderJobRepository, "get_for_update", observe_job_lock)
        monkeypatch.setattr(ReminderJobRepository, "expired_claims", observe_expired)
        async with sessions.begin() as blocker:
            await lock_job(blocker, claim.job_id)
            preparing = asyncio.create_task(dispatch.prepare_send(claim))
            await asyncio.wait_for(about_to_lock_job.wait(), 10)
            async with sessions() as observer:
                assert await observer.scalar(
                    select(Task.id).where(Task.id == task_id).with_for_update(skip_locked=True)
                ) is None
            now = NOW + CLAIM_LEASE
            recovering = asyncio.create_task(dispatch.recover_claimed())
            await asyncio.wait_for(recovery_snapshot.wait(), 10)

        result, recovered = await asyncio.wait_for(asyncio.gather(preparing, recovering), 10)
        assert result is Reason.LEASE_EXPIRED and recovered == 1
        row, = await jobs(sessions)
        assert row.status is Status.PENDING and row.attempt_count == 0 and row.next_attempt_at == now

    run_on_postgresql(exercise)


def test_backfill_during_claim_preserves_existing_and_new_rows(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        old_task = await queued(sessions, owner)
        missing_task = await seed(sessions, owner, due=NOW, before=None)
        ready = asyncio.Event()
        selected = asyncio.Event()
        schedule = ReminderQueue.schedule

        async def pause_after_insert(queue, task, **kwargs):
            counts = await schedule(queue, task, **kwargs)
            if task.id == missing_task:
                ready.set()
                await selected.wait()
            return counts

        monkeypatch.setattr(ReminderQueue, "schedule", pause_after_insert)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
        backfill = asyncio.create_task(backfill_reminders(sessions, clock=lambda: NOW))
        try:
            await asyncio.wait_for(ready.wait(), 10)
            claim, = await asyncio.wait_for(dispatch.claim_ready(), 10)
            assert claim.task_id == old_task
        finally:
            selected.set()
            stats = await asyncio.wait_for(backfill, 10)
        assert (stats.existing_jobs, stats.created_jobs) == (1, 1)
        new_claim, = await dispatch.claim_ready()
        assert new_claim.task_id == missing_task
        assert (await jobs(sessions))[0].claim_token == claim.token

    run_on_postgresql(exercise)
