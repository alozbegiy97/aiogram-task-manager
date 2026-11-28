import asyncio
from dataclasses import replace
from datetime import time, timedelta
from uuid import uuid4

import pytest
from aiogram import Bot
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import DBAPIError

from app.config.reminders import CLAIM_LEASE, MAX_ATTEMPTS, MAX_BATCH_SIZE, SENDING_LEASE
from app.database.models import (
    NotificationLog, ReminderJobStatus as Status, SummaryJob, SummaryJobPart, SummaryPartStatus as PartStatus,
    SummarySchedule, SummaryScheduleKind as Kind, Task, UserSettings,
)
from app.repositories.summary_jobs import SummaryJobRepository
from app.repositories.summary_schedules import SummaryScheduleRepository
from app.repositories.tasks import TaskRepository
from app.repositories.users import UserRepository
from app.services.summary_dispatch import SummaryDispatch, SummaryPreparationReason as Reason, SummarySendPermit
from app.services.summary_scheduling import SummarySchedulingService
from app.services.user_settings import SummaryAction, SummaryKind, SummaryResult, UserSettingsService, ZoneResult
from test_summary_scheduling_postgresql import (
    HOUR, TICK, jobs, parts, preferences, summary_change, with_history, zone_change,
)
from test_summary_snapshots_postgresql import enqueue_morning, prepare
from test_task_views_postgresql import USER, owners, task
from test_weekly_snapshots_postgresql import FRIDAY, enqueue_weekly


SECOND = timedelta(seconds=1)


@pytest.fixture(autouse=True)
def forbid_telegram(monkeypatch):
    async def forbidden(*args, **kwargs):
        pytest.fail("DEV-5D.1 must not call Telegram")

    monkeypatch.setattr(Bot, "__call__", forbidden)


async def seeded(sessions, kind):
    if kind is Kind.MORNING:
        return await enqueue_morning(sessions)
    owner, _, job = await enqueue_weekly(sessions)
    return owner, job


async def batch(sessions):
    for owner in await owners(sessions):
        await preferences(
            sessions, owner, morning_enabled=True, morning_days=[5], morning_time=time(9),
            weekly_enabled=True, weekly_day=5, weekly_time=time(9),
        )
    service = SummarySchedulingService(sessions)
    assert await service.initialize_batch(now=FRIDAY) == 4
    assert (await service.enqueue_due_batch(now=FRIDAY)).created == 4
    return await jobs(sessions)


async def assert_no_journal(sessions):
    async with sessions() as session:
        assert await session.scalar(select(NotificationLog.id)) is None


def test_claim_due_order_limits_and_leases(with_history):
    async def exercise(sessions):
        rows = await batch(sessions)
        now = FRIDAY + HOUR
        async with sessions.begin() as session:
            for row, due in zip(rows, (now, FRIDAY, FRIDAY, now + TICK), strict=True):
                await session.execute(update(SummaryJob).where(SummaryJob.id == row.id).values(next_attempt_at=due))
        dispatch = SummaryDispatch(sessions, clock=lambda: now)
        for limit in (0, MAX_BATCH_SIZE + 1):
            with pytest.raises(ValueError, match="limit must be between"):
                await dispatch.claim_ready(limit=limit)
        first = await dispatch.claim_ready(limit=2)
        remaining = await dispatch.claim_ready()
        assert [claim.job_id for claim in first] == [row.id for row in rows[1:3]]
        assert [claim.job_id for claim in remaining] == [rows[0].id]
        assert len({claim.claim_token for claim in first + remaining}) == 3
        assert await dispatch.claim_ready() == []
        after = await jobs(sessions)
        for row in after[:3]:
            assert row.status is Status.CLAIMED and row.attempt_count == 0
            assert row.claimed_at == row.updated_at == now and row.claim_expires_at == now + CLAIM_LEASE
            assert row.next_attempt_at is row.snapshot_at is None
        assert after[3].status is Status.PENDING and after[3].next_attempt_at == now + TICK
        assert not await parts(sessions)
        await assert_no_journal(sessions)

    with_history(exercise)


def test_two_claimers_use_skip_locked_on_independent_connections(with_history, monkeypatch):
    async def exercise(sessions):
        before = await batch(sessions)
        waiting = asyncio.Event()
        release = asyncio.Event()
        connections = set()
        lock = SummaryJobRepository.ready_for_update

        async def controlled(repo, **kwargs):
            connections.add(await repo.session.scalar(text("SELECT pg_backend_pid()")))
            locked = await lock(repo, **kwargs)
            if locked and locked[0].id == before[0].id:
                waiting.set()
                await release.wait()
            return locked

        monkeypatch.setattr(SummaryJobRepository, "ready_for_update", controlled)
        first = asyncio.create_task(SummaryDispatch(sessions, clock=lambda: FRIDAY).claim_ready(limit=1))
        try:
            await asyncio.wait_for(waiting.wait(), 10)
            other = await asyncio.wait_for(SummaryDispatch(sessions, clock=lambda: FRIDAY).claim_ready(), 10)
            assert [claim.job_id for claim in other] == [row.id for row in before[1:]]
        finally:
            release.set()
            one, = await asyncio.wait_for(first, 10)
        assert one.job_id == before[0].id and len(connections) == 2

    with_history(exercise)


@pytest.mark.parametrize("kind", list(Kind))
def test_claimed_release_builds_snapshot_and_authorizes_first_part(with_history, kind):
    async def exercise(sessions):
        owner, job = await seeded(sessions, kind)
        now = job.scheduled_at
        async with sessions.begin() as session:
            session.add(task(owner, "Прочитать документ", now + HOUR))
        dispatch = SummaryDispatch(sessions, clock=lambda: now)
        claim, = await dispatch.claim_ready()
        assert not await parts(sessions)
        permit = await dispatch.prepare_send(claim)
        row, = await jobs(sessions)
        part, = await parts(sessions)
        assert permit == SummarySendPermit(
            job.id, owner, kind, part.id, 1, 1, 1, claim.claim_token, USER, part.body,
            now, now + SENDING_LEASE, job.expires_at,
        )
        assert "Прочитать документ" in permit.body
        assert row.status is Status.SENDING and part.status is PartStatus.SENDING
        assert row.snapshot_at == row.sending_started_at == part.sending_started_at == row.updated_at == part.updated_at == now
        assert row.claim_token == claim.claim_token and row.claim_expires_at == now + SENDING_LEASE
        assert row.attempt_count == part.attempt_count == row.next_part_number == 1
        assert part.finished_at is part.sent_at is None
        await assert_no_journal(sessions)

    with_history(exercise)


@pytest.mark.parametrize("attempts", [1, MAX_ATTEMPTS])
def test_reuses_snapshot_and_limits_only_current_part(with_history, attempts):
    async def exercise(sessions):
        owner, job = await seeded(sessions, Kind.WEEKLY)
        async with sessions.begin() as session:
            session.add(task(owner, "🚀" * 5000, FRIDAY))
        initial = await prepare(sessions, job, now=FRIDAY)
        prior = await parts(sessions)
        assert len(prior) > 2
        async with sessions.begin() as session:
            await session.execute(update(Task).where(Task.user_id == owner).values(title="Изменённое название"))
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                attempt_count=MAX_ATTEMPTS + attempts, next_part_number=2,
            ))
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.id == prior[0].id).values(
                status=PartStatus.SENT, attempt_count=MAX_ATTEMPTS, sending_started_at=FRIDAY,
                sent_at=FRIDAY, finished_at=FRIDAY,
            ))
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.id == prior[1].id).values(
                attempt_count=attempts, sending_started_at=FRIDAY, last_error="retry_after",
            ))
        now = FRIDAY + SECOND
        dispatch = SummaryDispatch(sessions, clock=lambda: now)
        claim, = await dispatch.claim_ready()
        result = await dispatch.prepare_send(claim)
        row, = await jobs(sessions)
        after = await parts(sessions)
        assert [part.body for part in after] == [part.body for part in initial.parts]
        assert (after[0].status, after[0].attempt_count, after[0].sent_at) == (PartStatus.SENT, MAX_ATTEMPTS, FRIDAY)
        if attempts < MAX_ATTEMPTS:
            assert isinstance(result, SummarySendPermit)
            assert (result.part_id, result.part_number, result.attempt_number) == (prior[1].id, 2, attempts + 1)
            assert row.attempt_count == MAX_ATTEMPTS + attempts + 1
            assert after[1].last_error is None and after[1].status is PartStatus.SENDING
            assert all(part.status is PartStatus.PENDING and not part.attempt_count for part in after[2:])
        else:
            assert result is Reason.ATTEMPTS_EXHAUSTED
            assert row.status is Status.FAILED and row.next_part_number is row.claim_token is None
            assert row.attempt_count == 2 * MAX_ATTEMPTS
            assert all(part.status is PartStatus.CANCELLED for part in after[1:])
        await assert_no_journal(sessions)

    with_history(exercise)


@pytest.mark.parametrize("failure", ["owner", "token", "lease", "version", "disabled", "snapshot"])
def test_preparation_rejects_invalid_claim_or_release(with_history, failure):
    async def exercise(sessions):
        owner, job = await seeded(sessions, Kind.WEEKLY)
        now = FRIDAY
        dispatch = SummaryDispatch(sessions, clock=lambda: now)
        claim, = await dispatch.claim_ready()
        if failure == "owner":
            claim = replace(claim, user_id=owner + 1)
            expected, status = Reason.JOB_NOT_FOUND, Status.CLAIMED
        elif failure == "token":
            claim = replace(claim, claim_token=uuid4())
            expected, status = Reason.STALE_TOKEN, Status.CLAIMED
        elif failure == "lease":
            now += CLAIM_LEASE
            expected, status = Reason.LEASE_EXPIRED, Status.CLAIMED
        elif failure == "version":
            async with sessions.begin() as session:
                await session.execute(update(SummarySchedule).where(SummarySchedule.id == job.schedule_id).values(
                    schedule_version=job.schedule_version + 1,
                ))
            expected, status = Reason.SCHEDULE_CHANGED, Status.CANCELLED
        elif failure == "disabled":
            await preferences(sessions, owner, weekly_enabled=False)
            expected, status = Reason.DISABLED, Status.CANCELLED
        else:
            assert await prepare(sessions, job, now=now, token=claim.claim_token)
            async with sessions.begin() as session:
                await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(part_count=2))
            expected, status = Reason.INCONSISTENT_SNAPSHOT, Status.FAILED
        assert await dispatch.prepare_send(claim) is expected
        row, = await jobs(sessions)
        assert row.status is status and row.attempt_count == 0
        saved_parts = await parts(sessions)
        if failure == "snapshot":
            part, = saved_parts
            assert row.part_count == 2 and part.status is PartStatus.CANCELLED and part.attempt_count == 0
        else:
            assert not saved_parts
        if status is Status.CLAIMED:
            assert row.claimed_at == FRIDAY and row.claim_expires_at == FRIDAY + CLAIM_LEASE
        await assert_no_journal(sessions)

    with_history(exercise)


def test_delivered_part_cannot_be_authorized_again(with_history):
    async def exercise(sessions):
        _, job = await seeded(sessions, Kind.WEEKLY)
        await prepare(sessions, job, now=FRIDAY)
        async with sessions.begin() as session:
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(attempt_count=1))
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.summary_job_id == job.id).values(
                status=PartStatus.SENT, attempt_count=1, sending_started_at=FRIDAY, sent_at=FRIDAY, finished_at=FRIDAY,
            ))
        dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)
        claim, = await dispatch.claim_ready()
        assert await dispatch.prepare_send(claim) is Reason.INCONSISTENT_SNAPSHOT
        part, = await parts(sessions)
        assert (part.status, part.attempt_count, part.sent_at) == (PartStatus.SENT, 1, FRIDAY)
        await assert_no_journal(sessions)

    with_history(exercise)


@pytest.mark.parametrize("kind", list(Kind))
@pytest.mark.parametrize("edge", ["last", "exact", "while_waiting"])
def test_send_checks_saved_window_using_clock_after_locks(with_history, monkeypatch, kind, edge):
    async def exercise(sessions):
        _, job = await seeded(sessions, kind)
        now = job.expires_at - SECOND
        dispatch = SummaryDispatch(sessions, clock=lambda: now)
        claim, = await dispatch.claim_ready()
        if edge == "last":
            now = job.expires_at - TICK
            permit = await dispatch.prepare_send(claim)
            assert isinstance(permit, SummarySendPermit) and permit.expires_at == job.expires_at
            assert permit.sending_started_at == now
            return
        if edge == "exact":
            now = job.expires_at
            assert await dispatch.prepare_send(claim) is Reason.EXPIRED
        else:
            snapshotted = asyncio.Event()
            continue_dispatch = asyncio.Event()
            authorizing = asyncio.Event()
            snapshot = dispatch.snapshots.prepare
            lock_settings = SummaryScheduleRepository.lock_settings

            async def pause(**kwargs):
                result = await snapshot(**kwargs)
                snapshotted.set()
                await continue_dispatch.wait()
                return result

            async def observe(repo, user_id):
                if snapshotted.is_set():
                    authorizing.set()
                return await lock_settings(repo, user_id)

            monkeypatch.setattr(dispatch.snapshots, "prepare", pause)
            monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", observe)
            sending = asyncio.create_task(dispatch.prepare_send(claim))
            try:
                await asyncio.wait_for(snapshotted.wait(), 10)
                async with sessions.begin() as session:
                    await session.scalar(select(UserSettings).where(UserSettings.user_id == job.user_id).with_for_update())
                    continue_dispatch.set()
                    await asyncio.wait_for(authorizing.wait(), 10)
                    now = job.expires_at
            finally:
                continue_dispatch.set()
                assert await asyncio.wait_for(sending, 10) is Reason.EXPIRED
            part, = await parts(sessions)
            assert part.status is PartStatus.CANCELLED and part.attempt_count == 0
        row, = await jobs(sessions)
        assert row.status is Status.FAILED and row.finished_at == now and row.attempt_count == 0
        await assert_no_journal(sessions)

    with_history(exercise)


def test_two_executors_can_authorize_only_one_current_part(with_history, monkeypatch):
    async def exercise(sessions):
        owner, job = await seeded(sessions, Kind.WEEKLY)
        async with sessions.begin() as session:
            session.add(task(owner, "я" * 5000, FRIDAY))
        dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)
        claim, = await dispatch.claim_ready()
        second_dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)
        barrier = asyncio.Barrier(2)
        connections = set()
        authorize = SummaryDispatch._authorize

        async def concurrent(self, session, claim):
            connections.add(await session.scalar(text("SELECT pg_backend_pid()")))
            await barrier.wait()
            return await authorize(self, session, claim)

        monkeypatch.setattr(SummaryDispatch, "_authorize", concurrent)
        outcomes = await asyncio.wait_for(asyncio.gather(
            dispatch.prepare_send(claim), second_dispatch.prepare_send(claim),
        ), 20)
        permits = [result for result in outcomes if isinstance(result, SummarySendPermit)]
        assert len(connections) == 2 and len(permits) == 1 and Reason.NOT_CLAIMED in outcomes
        assert permits[0].part_number == 1
        saved = await parts(sessions)
        assert len(saved) > 1
        assert saved[0].status is PartStatus.SENDING and saved[0].attempt_count == 1
        assert all(part.status is PartStatus.PENDING and part.attempt_count == 0 for part in saved[1:])
        row, = await jobs(sessions)
        assert row.id == job.id and row.attempt_count == row.next_part_number == 1

    with_history(exercise)


def test_claim_and_settings_update_do_not_take_locks_in_reverse_order(with_history, monkeypatch):
    async def exercise(sessions):
        _, job = await seeded(sessions, Kind.WEEKLY)
        queue_locked = asyncio.Event()
        settings_reached_queue = asyncio.Event()
        ready = SummaryJobRepository.ready_for_update
        lock_open = SummaryJobRepository.lock_open

        async def wait_for_settings(repo, **kwargs):
            rows = await ready(repo, **kwargs)
            queue_locked.set()
            await settings_reached_queue.wait()
            return rows

        async def observe(repo, **kwargs):
            settings_reached_queue.set()
            return await lock_open(repo, **kwargs)

        monkeypatch.setattr(SummaryJobRepository, "ready_for_update", wait_for_settings)
        monkeypatch.setattr(SummaryJobRepository, "lock_open", observe)
        dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)

        async def disable():
            await queue_locked.wait()
            service = UserSettingsService(sessions, clock=lambda: FRIDAY + TICK)
            return await summary_change(service, SummaryKind.WEEKLY, SummaryAction.DISABLE)

        claimed, changed = await asyncio.wait_for(asyncio.gather(dispatch.claim_ready(), disable()), 20)
        assert claimed[0].job_id == job.id and changed.result is SummaryResult.SAVED
        assert await dispatch.prepare_send(claimed[0]) is Reason.NOT_CLAIMED
        row, = await jobs(sessions)
        assert row.status is Status.CANCELLED and row.claim_token is None and not await parts(sessions)

    with_history(exercise)


@pytest.mark.parametrize("change", ["time_before_snapshot", "time_after_snapshot", "zone_after_snapshot", "disable_after_snapshot"])
def test_settings_change_invalidates_claim_before_sending(with_history, monkeypatch, change):
    async def exercise(sessions):
        _, job = await seeded(sessions, Kind.WEEKLY)
        dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)
        claim, = await dispatch.claim_ready()
        reached = asyncio.Event()
        changed = asyncio.Event()
        snapshot = dispatch.snapshots.prepare

        async def pause(**kwargs):
            if change == "time_before_snapshot":
                reached.set()
                await changed.wait()
                return await snapshot(**kwargs)
            result = await snapshot(**kwargs)
            assert result.parts
            reached.set()
            await changed.wait()
            return result

        monkeypatch.setattr(dispatch.snapshots, "prepare", pause)
        preparing = asyncio.create_task(dispatch.prepare_send(claim))
        try:
            await asyncio.wait_for(reached.wait(), 10)
            service = UserSettingsService(sessions, clock=lambda: FRIDAY + TICK)
            if change == "zone_after_snapshot":
                assert await zone_change(service, "Asia/Tashkent") is ZoneResult.SAVED
            else:
                value = SummaryAction.DISABLE if change == "disable_after_snapshot" else time(10)
                assert (await summary_change(service, SummaryKind.WEEKLY, value)).result is SummaryResult.SAVED
        finally:
            changed.set()
            assert await asyncio.wait_for(preparing, 10) is Reason.NOT_CLAIMED
        row, = await jobs(sessions)
        assert row.id == job.id and row.attempt_count == 0 and row.claim_token is None
        if change == "disable_after_snapshot":
            assert row.status is Status.CANCELLED
            assert all(part.status is PartStatus.CANCELLED for part in await parts(sessions))
        else:
            assert row.status is Status.PENDING and row.scheduled_at == FRIDAY + HOUR
            assert row.snapshot_at is row.part_count is row.next_part_number is None
            assert not await parts(sessions)
        await assert_no_journal(sessions)

    with_history(exercise)


def test_disabling_while_authorization_commits_preserves_started_part(with_history, monkeypatch):
    async def exercise(sessions):
        owner, job = await seeded(sessions, Kind.WEEKLY)
        async with sessions.begin() as session:
            session.add(task(owner, "🚀" * 5000, FRIDAY))
        dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)
        claim, = await dispatch.claim_ready()
        authorized = asyncio.Event()
        disabling = asyncio.Event()
        authorize = dispatch._authorize
        get_settings = UserRepository.get_settings_by_telegram_id

        async def pause(session, claim):
            permit = await authorize(session, claim)
            assert isinstance(permit, SummarySendPermit)
            authorized.set()
            await disabling.wait()
            return permit

        async def observe(repo, telegram_id, *, for_update=False):
            if for_update:
                disabling.set()
            return await get_settings(repo, telegram_id, for_update=for_update)

        async def disable():
            await authorized.wait()
            service = UserSettingsService(sessions, clock=lambda: FRIDAY + TICK)
            return await summary_change(service, SummaryKind.WEEKLY, SummaryAction.DISABLE)

        monkeypatch.setattr(dispatch, "_authorize", pause)
        monkeypatch.setattr(UserRepository, "get_settings_by_telegram_id", observe)
        permit, change = await asyncio.wait_for(asyncio.gather(dispatch.prepare_send(claim), disable()), 20)
        assert isinstance(permit, SummarySendPermit) and change.result is SummaryResult.SAVED
        row, = await jobs(sessions)
        assert row.id == job.id and row.status is Status.SENDING and row.attempt_count == 1
        assert row.claim_token == permit.claim_token and row.claim_expires_at == permit.claim_expires_at
        saved = await parts(sessions)
        assert len(saved) > 1 and saved[0].id == permit.part_id and saved[0].status is PartStatus.SENDING
        assert all(part.status is PartStatus.CANCELLED and not part.attempt_count for part in saved[1:])
        await assert_no_journal(sessions)

    with_history(exercise)


@pytest.mark.parametrize("transition", [Status.CLAIMED, Status.SENDING])
@pytest.mark.parametrize("lost_acknowledgement", [False, True])
def test_commit_failure_never_returns_claim_or_send_permit(with_history, transition, lost_acknowledgement):
    async def exercise(sessions):
        _, job = await seeded(sessions, Kind.WEEKLY)
        dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)
        if transition is Status.SENDING:
            claim, = await dispatch.claim_ready()
            call = lambda: dispatch.prepare_send(claim)
        else:
            call = dispatch.claim_ready

        def at_commit(session):
            if any(isinstance(row, SummaryJob) and row.status is transition for row in session.dirty):
                if lost_acknowledgement:
                    session.info["lose_commit_acknowledgement"] = True
                else:
                    session.flush()
                    session.execute(text("SELECT 1 / 0"))

        def after_commit(session):
            if session.info.pop("lose_commit_acknowledgement", False):
                raise RuntimeError("commit acknowledgement lost")

        checked_out = set()

        def checkout(_connection, record, _proxy):
            checked_out.add(record)

        def checkin(_connection, record):
            checked_out.remove(record)

        target = sessions.class_.sync_session_class
        pool = sessions.kw["bind"].sync_engine.pool
        event.listen(target, "before_commit", at_commit)
        event.listen(target, "after_commit", after_commit)
        event.listen(pool, "checkout", checkout)
        event.listen(pool, "checkin", checkin)
        try:
            error, detail = (RuntimeError, "acknowledgement lost") if lost_acknowledgement else (DBAPIError, "division by zero")
            with pytest.raises(error, match=detail):
                await call()
            assert not checked_out
        finally:
            event.remove(target, "before_commit", at_commit)
            event.remove(target, "after_commit", after_commit)
            event.remove(pool, "checkout", checkout)
            event.remove(pool, "checkin", checkin)
        row, = await jobs(sessions)
        assert row.id == job.id
        if transition is Status.SENDING:
            part, = await parts(sessions)
            if lost_acknowledgement:
                assert row.status is Status.SENDING and part.status is PartStatus.SENDING
                assert row.attempt_count == part.attempt_count == 1
                assert await dispatch.prepare_send(claim) is Reason.NOT_CLAIMED
            else:
                assert row.status is Status.CLAIMED and part.status is PartStatus.PENDING
                assert row.attempt_count == part.attempt_count == 0
        else:
            assert row.status is (Status.CLAIMED if lost_acknowledgement else Status.PENDING)
            assert row.attempt_count == 0 and not await parts(sessions)
        await assert_no_journal(sessions)

    with_history(exercise)


def test_part_write_failure_rolls_back_flushed_sending_parent(with_history):
    async def exercise(sessions):
        _, job = await seeded(sessions, Kind.WEEKLY)
        dispatch = SummaryDispatch(sessions, clock=lambda: FRIDAY)
        claim, = await dispatch.claim_ready()

        def fail_part_write(mapper, connection, part):
            if part.status is PartStatus.SENDING:
                assert connection.scalar(select(SummaryJob.status).where(SummaryJob.id == job.id)) is Status.SENDING
                connection.execute(text("SELECT 1 / 0"))

        event.listen(SummaryJobPart, "before_update", fail_part_write)
        try:
            with pytest.raises(DBAPIError, match="division by zero"):
                await dispatch.prepare_send(claim)
        finally:
            event.remove(SummaryJobPart, "before_update", fail_part_write)
        row, = await jobs(sessions)
        part, = await parts(sessions)
        assert row.status is Status.CLAIMED and part.status is PartStatus.PENDING
        assert row.attempt_count == part.attempt_count == 0
        assert row.sending_started_at is part.sending_started_at is None
        assert row.claim_token == claim.claim_token and row.snapshot_at == FRIDAY
        assert isinstance(await dispatch.prepare_send(claim), SummarySendPermit)

    with_history(exercise)
