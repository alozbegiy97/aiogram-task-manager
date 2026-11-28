import asyncio
from dataclasses import replace
from datetime import UTC, datetime, time, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from app.database.models import (
    NotificationLog, ReminderJobStatus as Status, SummaryJob, SummaryJobPart,
    SummaryPartStatus as PartStatus, SummarySchedule, SummaryScheduleKind as Kind, Task, TaskStatus,
)
from app.repositories.summary_job_parts import SummaryJobPartRepository
from app.repositories.summary_schedules import SummaryScheduleRepository
from app.repositories.tasks import TaskRepository
from app.services.summary_scheduling import SummarySchedulingService
from app.services.summary_snapshots import SnapshotRejection, SummarySnapshot, SummarySnapshotService
from app.services.user_settings import SummaryAction, SummaryKind, SummaryResult, UserSettingsService, ZoneResult
from test_summary_scheduling_postgresql import (
    DAY, HOUR, SLOT, TICK, jobs, make_due, parts, preferences, summary_change, with_history, zone_change,
)
from test_task_views_postgresql import owners, task


async def enqueue_morning(sessions):
    owner, scheduler = await make_due(sessions)
    assert (await scheduler.enqueue_due_batch(now=SLOT)).created == 1
    job, = await jobs(sessions)
    return owner, job


async def prepare(sessions, job, *, now=SLOT, token=None):
    return await SummarySnapshotService(sessions).prepare(
        user_id=job.user_id, job_id=job.id, snapshot_at=now, claim_token=token,
    )


def test_snapshot_uses_saved_day_and_zone_and_limits_to_open_owner_tasks(with_history):
    async def exercise(sessions):
        owner, job = await enqueue_morning(sessions)
        async with sessions.begin() as session:
            completed = task(owner, "выполненная задача", SLOT, TaskStatus.COMPLETED)
            completed.completed_at = SLOT
            deleted = task(owner, "удалённая задача", SLOT, TaskStatus.DELETED)
            deleted.deleted_at = SLOT
            session.add_all((
                task(owner, "открытая просроченная вчера", SLOT - DAY),
                task(owner, "открытая просроченная сегодня", SLOT),
                task(owner, "ровно момент снимка", SLOT + HOUR),
                task(owner, "будущая локальная дата", job.expires_at),
                task(owner + 1, "чужой долг", SLOT - DAY),
                completed, deleted,
            ))
        # A different live settings date must not be substituted for the saved job's day.
        # Normal settings edits are tested separately and update the version.
        await preferences(sessions, owner, timezone="Pacific/Honolulu")
        service = SummarySnapshotService(sessions)
        assert await service.prepare(
            user_id=owner + 1, job_id=job.id, snapshot_at=SLOT + HOUR,
        ) is SnapshotRejection.NOT_FOUND
        snapshot = await prepare(sessions, job, now=SLOT + HOUR)
        assert isinstance(snapshot, SummarySnapshot)
        message, = snapshot.parts
        text = message.body
        assert "понедельник, 23 ноября 2026" in text
        assert "Открытых задач дня: 2\nПросроченных задач: 2" in text
        assert "• 09:00 — ровно момент снимка" in text
        assert "• 22.11.2026 08:00 — открытая просроченная вчера" in text
        assert text.count("открытая просроченная сегодня") == 1
        assert all(title not in text for title in ("выполненная задача", "удалённая задача", "будущая локальная дата", "чужой долг"))
        saved, = await jobs(sessions)
        part, = await parts(sessions)
        assert saved.snapshot_at == snapshot.snapshot_at == SLOT + HOUR
        assert saved.status is Status.PENDING and saved.attempt_count == 0
        assert saved.part_count == saved.next_part_number == part.part_number == 1
        assert part.status is PartStatus.PENDING and part.attempt_count == 0 and part.body == message.body
        assert part.sending_started_at is part.finished_at is part.sent_at is part.last_error is None
        async with sessions() as session:
            assert await session.scalar(select(NotificationLog.id)) is None

    with_history(exercise)


@pytest.mark.parametrize(("start", "end", "hours"), [
    ("2026-03-08T05:00Z", "2026-03-09T04:00Z", 23),
    ("2026-11-01T04:00Z", "2026-11-02T05:00Z", 25),
])
def test_snapshot_obeys_dst_day_edges(with_history, start, end, hours):
    async def exercise(sessions):
        first = datetime.fromisoformat(start)
        following = datetime.fromisoformat(end)
        owner, _ = await owners(sessions, "America/New_York")
        await preferences(sessions, owner, morning_enabled=True, morning_days=[7], morning_time=time(0))
        scheduler = SummarySchedulingService(sessions)
        await scheduler.initialize_batch(now=first)
        assert (await scheduler.enqueue_due_batch(now=following - TICK)).created == 1
        job, = await jobs(sessions)
        assert job.expires_at - job.scheduled_at == hours * HOUR
        async with sessions.begin() as session:
            session.add_all((
                task(owner, "перед началом", first - TICK),
                task(owner, "ровно начало", first),
                task(owner, "последняя микросекунда", following - TICK),
                task(owner, "граница будущего дня", following),
            ))
        snap = await prepare(sessions, job, now=following - TICK)
        body = snap.parts[0].body
        assert "Открытых задач дня: 2\nПросроченных задач: 2" in body
        assert "• 23:59 — последняя микросекунда" in body
        assert "ровно начало" in body and "перед началом" in body
        assert "граница будущего дня" not in body

    with_history(exercise)


def test_reused_snapshot_has_same_rows_after_task_change_and_started_attempt(with_history):
    async def exercise(sessions):
        owner, job = await enqueue_morning(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "🚀" * 5000, SLOT + HOUR))
        initial = await prepare(sessions, job)
        prior_parts = await parts(sessions)
        assert len(initial.parts) == len(prior_parts) > 2
        async with sessions.begin() as session:
            await session.execute(update(Task).where(Task.user_id == owner).values(title="поздняя правка"))
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                attempt_count=1, next_part_number=2,
            ))
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.id == prior_parts[0].id).values(
                status=PartStatus.SENT, attempt_count=1, sending_started_at=SLOT, sent_at=SLOT, finished_at=SLOT,
            ))
        assert await prepare(sessions, job, now=SLOT + HOUR) == initial
        saved_parts = await parts(sessions)
        row, = await jobs(sessions)
        assert [(part.id, part.body) for part in saved_parts] == [(part.id, part.body) for part in prior_parts]
        assert row.part_count == len(saved_parts) and row.next_part_number == 2 and row.attempt_count == 1

    with_history(exercise)


def test_inconsistent_snapshot_is_not_rebuilt_or_accepted(with_history):
    async def exercise(sessions):
        owner, job = await enqueue_morning(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "a" * 5000, SLOT))
        initial = await prepare(sessions, job)
        assert isinstance(initial, SummarySnapshot) and len(initial.parts) >= 2
        async with sessions.begin() as session:
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(next_part_number=2))
        assert await prepare(sessions, job) is SnapshotRejection.INCONSISTENT_SNAPSHOT
        saved, = await jobs(sessions)
        assert saved.snapshot_at == initial.snapshot_at
        assert saved.next_part_number == 2 and saved.part_count == len(initial.parts)
        assert [part.body for part in await parts(sessions)] == [part.body for part in initial.parts]

    with_history(exercise)


def test_replan_removes_unused_snapshot_and_builds_fresh_one(with_history):
    async def exercise(sessions):
        owner, job = await enqueue_morning(sessions)
        before = await prepare(sessions, job)
        service = UserSettingsService(sessions, clock=lambda: SLOT + TICK)
        assert (await summary_change(service, SummaryKind.MORNING, time(10))).result is SummaryResult.SAVED
        changed, = await jobs(sessions)
        assert changed.id == job.id and changed.scheduled_at == SLOT + 2 * HOUR
        assert changed.snapshot_at is changed.part_count is changed.next_part_number is None
        assert not await parts(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "новая задача", changed.scheduled_at))
        after = await prepare(sessions, changed, now=changed.scheduled_at)
        assert after != before and "новая задача" in after.parts[0].body

    with_history(exercise)


@pytest.mark.parametrize("reason", ["expired", "early", "stale", "disabled", "cancelled"])
def test_ineligible_job_cannot_create_snapshot(with_history, reason):
    async def exercise(sessions):
        owner, job = await enqueue_morning(sessions)
        now = SLOT
        expected = SnapshotRejection.INACTIVE_SCHEDULE
        if reason == "disabled":
            await preferences(sessions, owner, morning_enabled=False)
        elif reason == "stale":
            async with sessions.begin() as session:
                await session.execute(update(SummarySchedule).where(SummarySchedule.id == job.schedule_id).values(schedule_version=2))
        elif reason == "cancelled":
            async with sessions.begin() as session:
                await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                    status=Status.CANCELLED, next_attempt_at=None, finished_at=SLOT,
                ))
            expected = SnapshotRejection.INACTIVE_JOB
        else:
            now = job.expires_at if reason == "expired" else job.scheduled_at - TICK
            expected = SnapshotRejection.OUTSIDE_WINDOW
        assert await prepare(sessions, job, now=now) is expected
        assert all(row.snapshot_at is row.part_count is row.next_part_number is None for row in await jobs(sessions))
        assert not await parts(sessions)

    with_history(exercise)


def test_claimed_snapshot_requires_current_token_and_half_open_lease(with_history):
    async def exercise(sessions):
        _, job = await enqueue_morning(sessions)
        token = uuid4()
        async with sessions.begin() as session:
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                status=Status.CLAIMED, next_attempt_at=None, claim_token=token,
                claimed_at=SLOT, claim_expires_at=SLOT + HOUR,
            ))
        for supplied, now in [(None, SLOT), (uuid4(), SLOT), (token, SLOT - TICK), (token, SLOT + HOUR)]:
            assert await prepare(sessions, job, now=now, token=supplied) is SnapshotRejection.INVALID_CLAIM
        assert not await parts(sessions)
        valid = await prepare(sessions, job, now=SLOT + HOUR - TICK, token=token)
        assert isinstance(valid, SummarySnapshot)
        saved, = await jobs(sessions)
        assert saved.status is Status.CLAIMED and saved.claim_token == token and saved.attempt_count == 0

    with_history(exercise)


def test_two_connections_build_one_snapshot(with_history, monkeypatch):
    async def exercise(sessions):
        _, job = await enqueue_morning(sessions)
        reading = asyncio.Event()
        second_arrived = asyncio.Event()
        task_reads = 0
        settings_locks = 0
        read = TaskRepository.morning_summary_tasks
        lock = SummaryScheduleRepository.lock_settings

        async def pause_first(repository, **kwargs):
            nonlocal task_reads
            task_reads += 1
            reading.set()
            await second_arrived.wait()
            return await read(repository, **kwargs)

        async def observe(repository, user_id):
            nonlocal settings_locks
            settings_locks += 1
            if settings_locks == 2:
                second_arrived.set()
            return await lock(repository, user_id)

        monkeypatch.setattr(TaskRepository, "morning_summary_tasks", pause_first)
        monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", observe)

        async def second():
            await reading.wait()
            return await prepare(sessions, job, now=SLOT + TICK)

        first, later = await asyncio.wait_for(asyncio.gather(prepare(sessions, job), second()), 30)
        assert isinstance(first, SummarySnapshot) and first == later
        saved, = await jobs(sessions)
        assert task_reads == 1 and saved.part_count == saved.next_part_number == len(await parts(sessions)) == 1

    with_history(exercise)


@pytest.mark.parametrize("change", ["disable", "timezone"])
def test_settings_change_wins_after_snapshot_preselection(with_history, monkeypatch, change):
    async def exercise(sessions):
        _, job = await enqueue_morning(sessions)
        starting = asyncio.Event()
        resume = asyncio.Event()
        lock = SummaryScheduleRepository.lock_settings

        async def wait_for_change(repository, owner):
            starting.set()
            await resume.wait()
            return await lock(repository, owner)

        monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", wait_for_change)
        running = asyncio.create_task(prepare(sessions, job))
        try:
            await asyncio.wait_for(starting.wait(), 15)
            settings = UserSettingsService(sessions, clock=lambda: SLOT + TICK)
            if change == "disable":
                assert (await summary_change(settings, SummaryKind.MORNING, SummaryAction.DISABLE)).result is SummaryResult.SAVED
                expected = SnapshotRejection.INACTIVE_SCHEDULE
            else:
                assert await zone_change(settings, "Asia/Tashkent") is ZoneResult.SAVED
                expected = SnapshotRejection.OUTSIDE_WINDOW
        finally:
            resume.set()
            result = await asyncio.wait_for(running, 15)
        assert result is expected
        saved, = await jobs(sessions)
        assert saved.snapshot_at is saved.part_count is saved.next_part_number is None and not await parts(sessions)

    with_history(exercise)


def test_failed_middle_part_rolls_back_parent_and_all_parts(with_history, monkeypatch):
    async def exercise(sessions):
        owner, job = await enqueue_morning(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "a" * 15000, SLOT))
        add = SummaryJobPartRepository.add_pending

        def bad_part(repository, job_id, messages):
            assert len(messages) > 2
            malformed = (messages[0], replace(messages[1], body=" "), *messages[2:])
            add(repository, job_id, malformed)

        with monkeypatch.context() as patch:
            patch.setattr(SummaryJobPartRepository, "add_pending", bad_part)
            with pytest.raises(IntegrityError, match="ck_summary_parts_body"):
                await prepare(sessions, job)
        saved, = await jobs(sessions)
        assert saved.snapshot_at is saved.part_count is saved.next_part_number is None
        assert not await parts(sessions)
        assert isinstance(await prepare(sessions, job), SummarySnapshot)

    with_history(exercise)
