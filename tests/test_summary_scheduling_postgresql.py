import asyncio
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import delete, insert, select, update
from sqlalchemy.exc import OperationalError

from app.database.models import (
    NotificationLog, ProcessedTelegramUpdate, ReminderJobStatus as Status, SummaryJob,
    SummaryJobPart, SummaryPartStatus, SummarySchedule, SummaryScheduleKind as Kind, Task, User, UserSettings,
)
from app.repositories.summary_jobs import SummaryJobRepository
from app.repositories.summary_schedules import SummaryScheduleRepository
from app.services import user_settings
from app.services.registration import RegistrationService
from app.services.summary_scheduling import MAX_SLOT_ADVANCES, SummarySchedulingService
from app.services.user_settings import (
    ReminderAction, ReminderSnapshot, SummaryAction, SummaryKind, SummaryResult, SummarySnapshot,
    UserSettingsService, ZoneResult, ZoneSnapshot,
)
from test_task_views_postgresql import USER, owners, task
from test_user_settings_postgresql import BOT, current


SLOT = datetime(2026, 11, 23, 2, tzinfo=UTC)  # Monday 08:00 in Bishkek.
DAY = timedelta(days=1)
HOUR = timedelta(hours=1)
TICK = timedelta(microseconds=1)


@pytest.fixture
def with_history(run_on_postgresql):
    def run(case):
        async def exercise(sessions):
            try:
                await case(sessions)
            finally:
                # The real downgrade intentionally refuses populated summary history.
                async with sessions.begin() as session:
                    await session.execute(delete(NotificationLog).where(NotificationLog.summary_job_id.is_not(None)))
                    await session.execute(delete(SummaryJobPart))
                    await session.execute(delete(SummaryJob))

        run_on_postgresql(exercise)

    return run


async def schedules(sessions, owner):
    async with sessions() as session:
        return {row.kind: row for row in (await session.scalars(
            select(SummarySchedule).where(SummarySchedule.user_id == owner)
        )).all()}


async def jobs(sessions):
    async with sessions() as session:
        return (await session.scalars(select(SummaryJob).order_by(SummaryJob.id))).all()


async def parts(sessions):
    async with sessions() as session:
        return (await session.scalars(select(SummaryJobPart).order_by(SummaryJobPart.id))).all()


async def preferences(sessions, owner, **values):
    async with sessions.begin() as session:
        await session.execute(update(UserSettings).where(UserSettings.user_id == owner).values(**values))


async def summary_change(settings, kind, change, *, update_id=71):
    before = SummarySnapshot.from_settings(await settings.get(USER), kind)
    if change in (SummaryAction.ENABLE, SummaryAction.DISABLE):
        signature = settings.summary_signature(bot_id=BOT, telegram_id=USER, action=change, snapshot=before)
        return await settings.change_summary(
            bot_id=BOT, update_id=update_id, telegram_id=USER, kind=kind, action=change,
            signature=signature, busy=False,
        )
    return await settings.save_summary(
        expected=before, bot_id=BOT, update_id=update_id, telegram_id=USER,
        action=SummaryAction.TIME if isinstance(change, time) else SummaryAction.DAYS,
        local_time=change if isinstance(change, time) else None,
        days=change if isinstance(change, tuple) else (),
    )


async def zone_change(settings, zone, *, update_id=72):
    return await settings.change_timezone(
        bot_id=BOT, update_id=update_id, telegram_id=USER,
        expected=ZoneSnapshot.from_settings(await settings.get(USER)), value=zone,
    )


async def make_due(sessions):
    owner, _ = await owners(sessions)
    await preferences(sessions, owner, morning_enabled=True)
    scheduler = SummarySchedulingService(sessions)
    assert await scheduler.initialize_batch(now=SLOT - HOUR) == 4
    return owner, scheduler


@pytest.mark.parametrize("existing", [False, True], ids=["registration", "migration"])
def test_initialization_is_bounded_idempotent_and_has_no_history(run_on_postgresql, existing):
    async def exercise(sessions):
        if existing:
            def seed_at_0005(connection):
                config = Config(Path(__file__).resolve().parents[1] / "alembic.ini")
                config.attributes["connection"] = connection
                command.downgrade(config, "0005_notification_logs")
                owner = connection.scalar(insert(User).values(telegram_id=USER).returning(User.id))
                connection.execute(insert(UserSettings).values(user_id=owner, morning_enabled=True))
                command.upgrade(config, "head")
                return owner

            async with sessions.begin() as session:
                owner = await (await session.connection()).run_sync(seed_at_0005)
        else:
            await RegistrationService(sessions, "Asia/Bishkek").register(
                bot_id=BOT, update_id=1, telegram_id=USER, username=None, first_name="Test",
            )
            owner = (await current(sessions)).user_id
            await preferences(sessions, owner, morning_enabled=True, weekly_enabled=False)
        scheduler = SummarySchedulingService(sessions)
        assert all(row.initialized_at is None for row in (await schedules(sessions, owner)).values())
        assert await scheduler.initialize_batch(now=SLOT + TICK, limit=1) == 1
        assert sum(row.initialized_at is not None for row in (await schedules(sessions, owner)).values()) == 1
        assert await scheduler.initialize_batch(now=SLOT + TICK, limit=1) == 1
        assert await scheduler.initialize_batch(now=SLOT + DAY * 10) == 0
        stored = await schedules(sessions, owner)
        assert stored[Kind.MORNING].next_run_at == SLOT + DAY
        assert stored[Kind.WEEKLY].next_run_at is stored[Kind.WEEKLY].next_local_date is None
        assert all(row.initialized_at == SLOT + TICK and row.schedule_version == 1 for row in stored.values())
        assert not await jobs(sessions)

    run_on_postgresql(exercise)


def test_effective_settings_initialize_only_affected_kinds_and_leave_task_deadlines(run_on_postgresql):
    async def exercise(sessions):
        owner, other = await owners(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "Срок неизменен", SLOT))
        now = SLOT
        service = UserSettingsService(sessions, clock=lambda: now)
        assert (await summary_change(service, SummaryKind.MORNING, SummaryAction.ENABLE)).result is SummaryResult.SAVED
        initial = await schedules(sessions, owner)
        assert initial[Kind.MORNING].initialized_at == initial[Kind.MORNING].next_run_at == SLOT
        assert initial[Kind.WEEKLY].initialized_at is None
        now += TICK
        assert (await summary_change(service, SummaryKind.MORNING, time(8), update_id=73)).result is SummaryResult.UNCHANGED
        assert (await summary_change(service, SummaryKind.MORNING, time(10), update_id=74)).result is SummaryResult.SAVED
        assert (await summary_change(service, SummaryKind.WEEKLY, (5,), update_id=75)).result is SummaryResult.SAVED
        updated = await schedules(sessions, owner)
        assert (updated[Kind.MORNING].schedule_version, updated[Kind.WEEKLY].schedule_version) == (3, 2)
        assert updated[Kind.MORNING].next_run_at == SLOT + 2 * HOUR
        assert updated[Kind.WEEKLY].initialized_at == now and updated[Kind.WEEKLY].next_run_at is None

        snapshot = ReminderSnapshot.from_settings(await current(sessions))
        action = ReminderAction.MAIN_OFF
        signature = service.reminder_signature(bot_id=BOT, telegram_id=USER, action=action, snapshot=snapshot)
        await service.change_reminder(
            bot_id=BOT, update_id=76, telegram_id=USER, signature=signature, action=action, busy=False,
        )
        assert (await schedules(sessions, owner))[Kind.MORNING].schedule_version == 3
        assert (await zone_change(service, "Asia/Tashkent")) is ZoneResult.SAVED
        assert (await zone_change(service, "Asia/Tashkent", update_id=77)) is ZoneResult.UNCHANGED
        final = await schedules(sessions, owner)
        assert (final[Kind.MORNING].schedule_version, final[Kind.WEEKLY].schedule_version) == (4, 3)
        assert final[Kind.MORNING].next_run_at == SLOT + 3 * HOUR
        assert final[Kind.MORNING].initialized_at == SLOT
        assert all(row.schedule_version == 1 for row in (await schedules(sessions, other)).values())
        async with sessions() as session:
            assert await session.scalar(select(Task.due_at)) == SLOT
        assert not await jobs(sessions)

    run_on_postgresql(exercise)


@pytest.mark.parametrize(("offset", "created", "expired"), [
    (-TICK, 0, 0), (timedelta(), 1, 0), (HOUR, 1, 0),
    (16 * HOUR - TICK, 1, 0), (16 * HOUR, 0, 1),
])
def test_enqueue_half_open_window_and_atomic_advancement(with_history, offset, created, expired):
    async def exercise(sessions):
        owner, scheduler = await make_due(sessions)
        now = SLOT + offset
        result = await scheduler.enqueue_due_batch(now=now)
        assert (result.created, result.expired, result.occupied) == (created, expired, 0)
        row = (await schedules(sessions, owner))[Kind.MORNING]
        assert row.next_run_at == SLOT + (DAY if created or expired else timedelta())
        if created:
            job, = await jobs(sessions)
            assert job.status is Status.PENDING and job.attempt_count == 0
            assert job.period_key == job.period_start_date == SLOT.date()
            assert job.scheduled_at == SLOT and job.next_attempt_at == now
            assert job.expires_at == SLOT + 16 * HOUR
        assert len(await jobs(sessions)) == created and not await parts(sessions)
        assert (await SummarySchedulingService(sessions).enqueue_due_batch(now=now)).created == 0

    with_history(exercise)


def test_backlog_resumes_after_bound_without_losing_catch_up(with_history):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await preferences(sessions, owner, morning_enabled=True, morning_days=list(range(1, 8)))
        service = SummarySchedulingService(sessions)
        await service.initialize_batch(now=SLOT)
        now = SLOT + 40 * DAY + HOUR
        first = await service.enqueue_due_batch(now=now)
        assert (first.expired, first.created) == (MAX_SLOT_ADVANCES, 0)
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == SLOT + MAX_SLOT_ADVANCES * DAY
        restarted = SummarySchedulingService(sessions)
        second = await restarted.enqueue_due_batch(now=now)
        assert (second.expired, second.created) == (40 - MAX_SLOT_ADVANCES, 1)
        job, = await jobs(sessions)
        assert job.scheduled_at == SLOT + 40 * DAY and job.next_attempt_at == now

    with_history(exercise)


@pytest.mark.parametrize(("zone", "initial", "first", "next_run"), [
    ("Australia/Lord_Howe", "2026-10-03T00:00Z", "2026-10-03T15:30Z", "2026-10-04T15:06Z"),
    ("Pacific/Apia", "2011-12-29T14:00Z", "2011-12-30T12:06Z", "2011-12-31T12:06Z"),
    ("Asia/Bishkek", "2026-12-31T00:05Z", "2026-12-31T20:06Z", "2027-01-01T20:06Z"),
])
def test_initialization_and_advance_reuse_calendar(with_history, zone, initial, first, next_run):
    async def exercise(sessions):
        owner, _ = await owners(sessions, zone)
        await preferences(sessions, owner, morning_enabled=True, morning_time=time(2, 6), morning_days=list(range(1, 8)))
        scheduler = SummarySchedulingService(sessions)
        await scheduler.initialize_batch(now=datetime.fromisoformat(initial))
        instant = datetime.fromisoformat(first)
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == instant
        assert (await scheduler.enqueue_due_batch(now=instant)).created == 1
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == datetime.fromisoformat(next_run)

    with_history(exercise)


def test_enqueue_rolls_back_insert_and_cursor_together(with_history, monkeypatch):
    async def exercise(sessions):
        owner, scheduler = await make_due(sessions)
        advance = SummarySchedulingService._advance

        async def fail_after_progress(session, *args):
            await advance(session, *args)
            await session.flush()
            raise OperationalError(None, None, OSError("test outage"))

        with monkeypatch.context() as patch:
            patch.setattr(SummarySchedulingService, "_advance", staticmethod(fail_after_progress))
            with pytest.raises(OperationalError):
                await scheduler.enqueue_due_batch(now=SLOT)
        assert not await jobs(sessions)
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == SLOT
        assert (await scheduler.enqueue_due_batch(now=SLOT)).created == 1

    with_history(exercise)


def test_invalid_cursor_before_initialization_is_rebased_without_historical_job(with_history):
    async def exercise(sessions):
        owner, scheduler = await make_due(sessions)
        async with sessions.begin() as session:
            await session.execute(update(SummarySchedule).where(
                SummarySchedule.user_id == owner, SummarySchedule.kind == Kind.MORNING,
            ).values(initialized_at=SLOT + TICK))
        assert (await scheduler.enqueue_due_batch(now=SLOT + TICK)).created == 0
        row = (await schedules(sessions, owner))[Kind.MORNING]
        assert row.next_run_at == SLOT + DAY and not await jobs(sessions)

    with_history(exercise)


def test_replan_same_period_serializes_with_claim_and_invalidates_old_token(with_history, monkeypatch):
    async def exercise(sessions):
        owner, scheduler = await make_due(sessions)
        await scheduler.enqueue_due_batch(now=SLOT)
        job, = await jobs(sessions)
        token = uuid4()
        claim_locked = asyncio.Event()
        change_attempted = asyncio.Event()
        original = SummaryJobRepository.lock_open

        async def observe_lock(repository, **kwargs):
            change_attempted.set()
            return await original(repository, **kwargs)

        monkeypatch.setattr(SummaryJobRepository, "lock_open", observe_lock)

        async def claim():
            async with sessions.begin() as session:
                await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                    status=Status.CLAIMED, next_attempt_at=None, claim_token=token,
                    claimed_at=SLOT, claim_expires_at=SLOT + HOUR,
                    snapshot_at=SLOT, part_count=1, next_part_number=1,
                ))
                await session.execute(insert(SummaryJobPart).values(summary_job_id=job.id, part_number=1, body="draft"))
                claim_locked.set()
                await change_attempted.wait()

        async def change():
            await claim_locked.wait()
            service = UserSettingsService(sessions, clock=lambda: SLOT + TICK)
            return await summary_change(service, SummaryKind.MORNING, time(10))

        _, changed = await asyncio.wait_for(asyncio.gather(claim(), change()), 15)
        assert changed.result is SummaryResult.SAVED
        row, = await jobs(sessions)
        assert row.id == job.id and row.period_key == job.period_key and row.schedule_version == 2
        assert row.status is Status.PENDING and row.scheduled_at == row.next_attempt_at == SLOT + 2 * HOUR
        assert row.claim_token is row.claimed_at is row.claim_expires_at is None
        assert row.snapshot_at is row.part_count is row.next_part_number is None and not await parts(sessions)
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == row.scheduled_at + DAY
        async with sessions.begin() as session:
            stale = await session.scalar(update(SummaryJob).where(
                SummaryJob.id == row.id, SummaryJob.status == Status.CLAIMED, SummaryJob.claim_token == token,
            ).values(last_error="stale").returning(SummaryJob.id))
            assert stale is None

    with_history(exercise)


def test_different_period_cancels_and_reenable_does_not_reopen_original_key(with_history):
    async def exercise(sessions):
        owner, scheduler = await make_due(sessions)
        await scheduler.enqueue_due_batch(now=SLOT)
        now = SLOT + TICK
        changes = UserSettingsService(sessions, clock=lambda: now)
        assert (await summary_change(changes, SummaryKind.MORNING, (2,))).result is SummaryResult.SAVED
        first, = await jobs(sessions)
        assert first.status is Status.CANCELLED and first.last_error == "summary_schedule_changed"
        await summary_change(changes, SummaryKind.MORNING, SummaryAction.DISABLE, update_id=73)
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at is None
        await summary_change(changes, SummaryKind.MORNING, time(10), update_id=74)
        await summary_change(changes, SummaryKind.MORNING, (1, 2), update_id=75)
        await summary_change(changes, SummaryKind.MORNING, SummaryAction.ENABLE, update_id=76)
        result = await scheduler.enqueue_due_batch(now=SLOT + 2 * HOUR)
        assert (result.created, result.occupied) == (0, 1)
        after, = await jobs(sessions)
        assert after.id == first.id and after.status is Status.CANCELLED and after.updated_at == first.updated_at
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == SLOT + DAY + 2 * HOUR

    with_history(exercise)


def test_weekly_change_from_monday_to_friday_keeps_same_closed_key(with_history):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await preferences(sessions, owner, weekly_enabled=True)
        scheduler = SummarySchedulingService(sessions)
        await scheduler.initialize_batch(now=SLOT)
        monday = SLOT + HOUR
        assert (await scheduler.enqueue_due_batch(now=monday)).created == 1
        job, = await jobs(sessions)
        async with sessions.begin() as session:
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                status=Status.SENT, sent_at=monday, finished_at=monday, next_attempt_at=None,
                attempt_count=1, snapshot_at=monday, part_count=1,
            ))
        service = UserSettingsService(sessions, clock=lambda: monday + TICK)
        assert (await summary_change(service, SummaryKind.WEEKLY, (5,))).result is SummaryResult.SAVED
        result = await scheduler.enqueue_due_batch(now=monday + 4 * DAY)
        assert (result.created, result.occupied) == (0, 1)
        row, = await jobs(sessions)
        assert row.id == job.id and row.period_key == monday.date() and row.status is Status.SENT
        assert row.schedule_version == 1 and row.sent_at == monday
        assert (await schedules(sessions, owner))[Kind.WEEKLY].next_run_at == monday + 11 * DAY

    with_history(exercise)


@pytest.mark.parametrize("status", [Status.PENDING, Status.CLAIMED, Status.SENDING])
def test_setting_change_preserves_attempts_and_active_send(with_history, status):
    async def exercise(sessions):
        owner, scheduler = await make_due(sessions)
        await scheduler.enqueue_due_batch(now=SLOT)
        job, = await jobs(sessions)
        token = uuid4()
        async with sessions.begin() as session:
            leased = status is not Status.PENDING
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                status=status, attempt_count=2 if status is Status.SENDING else 1,
                next_attempt_at=None if leased else SLOT,
                claim_token=token if leased else None, claimed_at=SLOT if leased else None,
                claim_expires_at=SLOT + HOUR if leased else None,
                sending_started_at=SLOT if status is Status.SENDING else None,
                snapshot_at=SLOT, part_count=3, next_part_number=2,
            ))
            sent_part = await session.scalar(insert(SummaryJobPart).values(
                summary_job_id=job.id, part_number=1, body="sent snapshot",
                status=SummaryPartStatus.SENT, attempt_count=1, sending_started_at=SLOT,
                finished_at=SLOT, sent_at=SLOT,
            ).returning(SummaryJobPart.id))
            await session.execute(insert(SummaryJobPart).values(
                summary_job_id=job.id, part_number=2, body="current snapshot",
                status=SummaryPartStatus.SENDING if status is Status.SENDING else SummaryPartStatus.PENDING,
                attempt_count=int(status is Status.SENDING),
                sending_started_at=SLOT if status is Status.SENDING else None,
            ))
            await session.execute(insert(SummaryJobPart).values(summary_job_id=job.id, part_number=3, body="tail"))
            await session.execute(insert(NotificationLog).values(
                user_id=owner, summary_job_id=job.id, summary_job_part_id=sent_part, notification_type="morning",
                attempt_number=1, result="sent", started_at=SLOT, finished_at=SLOT, telegram_message_id=888,
            ))
        settings = UserSettingsService(sessions, clock=lambda: SLOT + TICK)
        await summary_change(settings, SummaryKind.MORNING, time(10))
        after, = await jobs(sessions)
        first, second, third = await parts(sessions)
        assert (after.period_key, after.schedule_version, after.snapshot_at) == (job.period_key, 1, SLOT)
        assert (first.status, first.body, first.attempt_count) == (SummaryPartStatus.SENT, "sent snapshot", 1)
        assert third.status is SummaryPartStatus.CANCELLED and third.body == "tail"
        if status is Status.SENDING:
            assert after.status is Status.SENDING and after.claim_token == token and after.claim_expires_at == SLOT + HOUR
            assert second.status is SummaryPartStatus.SENDING and second.attempt_count == 1
        else:
            assert after.status is Status.CANCELLED and after.claim_token is None
            assert second.status is SummaryPartStatus.CANCELLED and second.attempt_count == 0
        async with sessions() as session:
            item = (await session.scalars(select(NotificationLog))).one()
            assert item.summary_job_part_id == first.id and item.telegram_message_id == 888

    with_history(exercise)


def test_settings_and_update_key_rollback_with_schedule_and_job(with_history, monkeypatch):
    async def exercise(sessions):
        owner, scheduler = await make_due(sessions)
        await scheduler.enqueue_due_batch(now=SLOT)
        original = user_settings.apply_schedule_settings

        async def fail_after_changes(session, *args, **kwargs):
            await original(session, *args, **kwargs)
            await session.flush()
            raise OperationalError(None, None, OSError("test outage"))

        service = UserSettingsService(sessions, clock=lambda: SLOT + TICK)
        with monkeypatch.context() as patch:
            patch.setattr("app.services.user_settings.apply_schedule_settings", fail_after_changes)
            with pytest.raises(OperationalError):
                await summary_change(service, SummaryKind.MORNING, time(10))
        assert (await current(sessions)).morning_time == time(8)
        assert (await schedules(sessions, owner))[Kind.MORNING].schedule_version == 1
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == SLOT + DAY
        assert (await jobs(sessions))[0].scheduled_at == SLOT
        async with sessions() as session:
            assert await session.get(ProcessedTelegramUpdate, (BOT, 71)) is None
        assert (await summary_change(service, SummaryKind.MORNING, time(10))).result is SummaryResult.SAVED
        assert (await summary_change(service, SummaryKind.MORNING, time(10))).result is SummaryResult.DUPLICATE

    with_history(exercise)


@pytest.mark.parametrize("operation", ["initialize", "enqueue"])
def test_two_processors_recheck_same_candidate_using_independent_connections(with_history, monkeypatch, operation):
    async def exercise(sessions):
        if operation == "initialize":
            owner, _ = await owners(sessions)
            await preferences(sessions, owner, morning_enabled=True)
        else:
            owner, _ = await make_due(sessions)
        attempts = 0
        first_locked = asyncio.Event()
        second_arrived = asyncio.Event()
        original = SummaryScheduleRepository.lock_settings

        async def observe_lock(repository, user_id):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                result = await original(repository, user_id)
                first_locked.set()
                await second_arrived.wait()
                return result
            second_arrived.set()
            return await original(repository, user_id)

        monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", observe_lock)

        async def process():
            service = SummarySchedulingService(sessions)
            if operation == "initialize":
                return await service.initialize_batch(now=SLOT, limit=1)
            return (await service.enqueue_due_batch(now=SLOT, limit=1)).created

        async def second():
            await first_locked.wait()
            return await process()

        assert sorted(await asyncio.wait_for(asyncio.gather(process(), second()), 15)) == [0, 1]
        expected = SLOT if operation == "initialize" else SLOT + DAY
        assert (await schedules(sessions, owner))[Kind.MORNING].next_run_at == expected
        assert len(await jobs(sessions)) == int(operation == "enqueue")

    with_history(exercise)


@pytest.mark.parametrize("change", ["initialize", "disable", "time", "zone"])
def test_stale_preselection_is_rechecked_after_settings_commit(with_history, monkeypatch, change):
    async def exercise(sessions):
        if change == "initialize":
            owner, _ = await owners(sessions)
            await preferences(sessions, owner, morning_enabled=True)
        else:
            owner, _ = await make_due(sessions)
        candidate_seen = asyncio.Event()
        resume = asyncio.Event()
        original = SummaryScheduleRepository.lock_settings

        async def pause(repository, user_id):
            candidate_seen.set()
            await resume.wait()
            return await original(repository, user_id)

        monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", pause)
        service = SummarySchedulingService(sessions)
        method = service.initialize_batch if change == "initialize" else service.enqueue_due_batch
        scan = asyncio.create_task(method(now=SLOT, limit=1))
        try:
            await asyncio.wait_for(candidate_seen.wait(), 10)
            settings = UserSettingsService(sessions, clock=lambda: SLOT + TICK)
            if change == "zone":
                assert await zone_change(settings, "Asia/Tashkent") is ZoneResult.SAVED
            else:
                value = SummaryAction.DISABLE if change == "disable" else time(10)
                assert (await summary_change(settings, SummaryKind.MORNING, value)).result is SummaryResult.SAVED
        finally:
            resume.set()
            result = await asyncio.wait_for(scan, 10)
        assert (result if change == "initialize" else result.created) == 0
        row = (await schedules(sessions, owner))[Kind.MORNING]
        expected = {"disable": None, "zone": SLOT + HOUR, "time": SLOT + 2 * HOUR, "initialize": SLOT + 2 * HOUR}
        assert row.schedule_version == 2 and row.next_run_at == expected[change]
        assert not await jobs(sessions)

    with_history(exercise)


@pytest.mark.parametrize("limit", [0, 101, True])
def test_invalid_batch_limit_rejected_before_storage(limit):
    service = SummarySchedulingService(None)
    with pytest.raises(ValueError, match="limit"):
        asyncio.run(service.enqueue_due_batch(now=SLOT, limit=limit))


def test_naive_initialization_rejected_before_storage():
    service = SummarySchedulingService(None)
    with pytest.raises(ValueError, match="time zone"):
        asyncio.run(service.initialize_batch(now=SLOT.replace(tzinfo=None)))
