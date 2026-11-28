import asyncio
from dataclasses import replace
from datetime import datetime, time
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
from app.repositories.users import UserRepository
from app.services.summary_scheduling import SummarySchedulingService
from app.services.summary_snapshots import SnapshotRejection, SummarySnapshot
from app.services.user_settings import SummaryAction, SummaryKind, SummaryResult, UserSettingsService, ZoneResult
from test_summary_scheduling_postgresql import (
    DAY, HOUR, TICK, jobs, parts, preferences, summary_change, with_history, zone_change,
)
from test_summary_snapshots_postgresql import prepare
from test_task_views_postgresql import owners, task


FRIDAY = datetime.fromisoformat("2026-11-27T03:00Z")  # 09:00 in Bishkek.


async def enqueue_weekly(sessions, *, slot=FRIDAY, timezone="Asia/Bishkek", morning=False):
    owner, other = await owners(sessions, timezone)
    await preferences(
        sessions, owner, weekly_enabled=True, weekly_day=5, weekly_time=time(9),
        morning_enabled=morning, morning_days=[5], morning_time=time(9),
    )
    scheduling = SummarySchedulingService(sessions)
    assert await scheduling.initialize_batch(now=slot - TICK) == 4
    assert (await scheduling.enqueue_due_batch(now=slot)).created == (2 if morning else 1)
    weekly = next(job for job in await jobs(sessions) if job.kind is Kind.WEEKLY)
    assert weekly.scheduled_at == slot and weekly.expires_at == slot + DAY
    return owner, other, weekly


def test_catchup_uses_saved_friday_range_and_zone_with_exact_bounds(with_history):
    async def exercise(sessions):
        owner, other, job = await enqueue_weekly(sessions)
        assert job.period_key.isoformat() == "2026-11-23"
        assert job.period_start_date.isoformat() == "2026-11-27"
        start = datetime.fromisoformat("2026-11-26T18:00Z")
        end = datetime.fromisoformat("2026-12-03T18:00Z")
        async with sessions.begin() as session:
            completed = task(owner, "выполненная", start, TaskStatus.COMPLETED)
            completed.completed_at = start
            deleted = task(owner, "удалённая", start, TaskStatus.DELETED)
            deleted.deleted_at = start
            session.add_all((
                task(owner, "просрочка вне плана", start - TICK),
                task(owner, "ровно начало плана", start),
                task(owner, "край плана", end - TICK),
                task(owner, "ровно конец плана", end),
                task(other, "чужая задача", start),
                completed, deleted,
            ))
        # Deliberately diverge live settings from the saved zone without replanning this fixture.
        await preferences(sessions, owner, timezone="Pacific/Honolulu")
        assert await prepare(sessions, job, now=job.expires_at) is SnapshotRejection.OUTSIDE_WINDOW
        result = await prepare(sessions, job, now=job.expires_at - TICK)
        assert isinstance(result, SummarySnapshot)
        message, = result.parts
        assert "27 ноября 2026 — 3 декабря 2026\nОткрытых задач: 2" in message.body
        assert "пятница, 27 ноября 2026\n• 00:00 · открыта — ровно начало плана" in message.body
        assert "четверг, 3 декабря 2026\n• 23:59 · открыта — край плана" in message.body
        assert all(title not in message.body for title in (
            "просрочка вне плана", "ровно конец плана", "чужая задача", "выполненная", "удалённая",
        ))
        saved, = await jobs(sessions)
        part, = await parts(sessions)
        assert saved.snapshot_at == result.snapshot_at == job.expires_at - TICK
        assert saved.part_count == saved.next_part_number == part.part_number == 1
        assert saved.status is Status.PENDING and saved.attempt_count == part.attempt_count == 0
        assert part.status is PartStatus.PENDING and part.body == message.body
        assert part.sending_started_at is part.finished_at is part.sent_at is part.last_error is None
        async with sessions() as session:
            assert await session.scalar(select(NotificationLog.id)) is None

    with_history(exercise)


@pytest.mark.parametrize(("slot", "zone", "end", "expected"), [
    ("2026-03-06T14:00Z", "America/New_York", "2026-03-13T04:00Z", "12 марта 2026"),
    ("2026-10-30T13:00Z", "America/New_York", "2026-11-06T05:00Z", "5 ноября 2026"),
    ("2026-12-25T03:00Z", "Asia/Bishkek", "2026-12-31T18:00Z", "31 декабря 2026"),
    ("2027-01-01T03:00Z", "Asia/Bishkek", "2027-01-07T18:00Z", "7 января 2027"),
])
def test_weekly_upper_bound_at_dst_and_new_year(with_history, slot, zone, end, expected):
    async def exercise(sessions):
        owner, _, job = await enqueue_weekly(sessions, slot=datetime.fromisoformat(slot), timezone=zone)
        boundary = datetime.fromisoformat(end)
        async with sessions.begin() as session:
            session.add_all((
                task(owner, "последняя микросекунда", boundary - TICK),
                task(owner, "верхняя граница", boundary),
            ))
        result = await prepare(sessions, job, now=job.scheduled_at)
        assert isinstance(result, SummarySnapshot)
        body = result.parts[0].body
        assert f"— {expected}\nОткрытых задач: 1" in body
        assert "• 23:59 · открыта — последняя микросекунда" in body and "верхняя граница" not in body

    with_history(exercise)


def test_weekly_selection_crosses_year_and_leaves_morning_independent(with_history):
    async def exercise(sessions):
        slot = datetime.fromisoformat("2027-12-31T03:00Z")
        owner, _, weekly = await enqueue_weekly(sessions, slot=slot, morning=True)
        morning = next(job for job in await jobs(sessions) if job.kind is Kind.MORNING)
        async with sessions.begin() as session:
            session.add_all((task(owner, "Сегодня", slot), task(owner, "В новом году", slot + DAY)))
        after_midnight = slot + 18 * HOUR
        assert await prepare(sessions, morning, now=after_midnight) is SnapshotRejection.OUTSIDE_WINDOW
        week = await prepare(sessions, weekly, now=after_midnight)
        day = await prepare(sessions, morning, now=slot)
        assert isinstance(week, SummarySnapshot) and isinstance(day, SummarySnapshot)
        assert "31 декабря 2027 — 6 января 2028" in week.parts[0].body
        assert "суббота, 1 января 2028" in week.parts[0].body and "В новом году" in week.parts[0].body
        assert "Доброе утро!" in day.parts[0].body and "В новом году" not in day.parts[0].body
        assert len({part.summary_job_id for part in await parts(sessions)}) == 2
        service = UserSettingsService(sessions, clock=lambda: after_midnight)
        assert (await summary_change(service, SummaryKind.WEEKLY, SummaryAction.DISABLE)).result is SummaryResult.SAVED
        current = {job.kind: job for job in await jobs(sessions)}
        assert current[Kind.WEEKLY].status is Status.CANCELLED
        assert current[Kind.MORNING].status is Status.PENDING
        assert current[Kind.MORNING].schedule_version == morning.schedule_version

    with_history(exercise)


def test_weekly_claim_and_version_are_checked(with_history):
    async def exercise(sessions):
        _, _, job = await enqueue_weekly(sessions)
        token = uuid4()
        async with sessions.begin() as session:
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                status=Status.CLAIMED, next_attempt_at=None, claim_token=token,
                claimed_at=FRIDAY, claim_expires_at=FRIDAY + HOUR,
            ))
        assert await prepare(sessions, job, now=FRIDAY, token=uuid4()) is SnapshotRejection.INVALID_CLAIM
        assert await prepare(sessions, job, now=FRIDAY + HOUR, token=token) is SnapshotRejection.INVALID_CLAIM
        assert not await parts(sessions)
        assert isinstance(await prepare(sessions, job, now=FRIDAY, token=token), SummarySnapshot)
        async with sessions.begin() as session:
            await session.execute(update(SummarySchedule).where(SummarySchedule.id == job.schedule_id).values(
                schedule_version=job.schedule_version + 1,
            ))
        assert await prepare(sessions, job, now=FRIDAY, token=token) is SnapshotRejection.INACTIVE_SCHEDULE

    with_history(exercise)


def test_weekly_concurrent_prepare_builds_once_and_reuses_saved_text(with_history, monkeypatch):
    async def exercise(sessions):
        owner, _, job = await enqueue_weekly(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "🚀" * 5000, FRIDAY))
        reading = asyncio.Event()
        second_arrived = asyncio.Event()
        reads = 0
        contenders = 0
        read = TaskRepository.weekly_summary_tasks
        lock = SummaryScheduleRepository.lock_settings

        async def pause(repo, **kwargs):
            nonlocal reads
            reads += 1
            reading.set()
            await second_arrived.wait()
            return await read(repo, **kwargs)

        async def observe(repo, user_id):
            nonlocal contenders
            contenders += 1
            if contenders == 2:
                second_arrived.set()
            return await lock(repo, user_id)

        monkeypatch.setattr(TaskRepository, "weekly_summary_tasks", pause)
        monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", observe)

        async def second():
            await reading.wait()
            return await prepare(sessions, job, now=FRIDAY + TICK)

        first, later = await asyncio.wait_for(asyncio.gather(prepare(sessions, job, now=FRIDAY), second()), 30)
        assert isinstance(first, SummarySnapshot) and first == later
        saved, = await jobs(sessions)
        rows = await parts(sessions)
        assert reads == 1 and saved.part_count == len(rows) == len(first.parts) > 1
        assert saved.next_part_number == 1
        assert [(row.part_number, row.body) for row in rows] == [(part.number, part.body) for part in first.parts]
        async with sessions.begin() as session:
            await session.execute(update(Task).where(Task.user_id == owner).values(title="После снимка"))
            await session.execute(update(SummaryJob).where(SummaryJob.id == job.id).values(
                attempt_count=1, next_part_number=2,
            ))
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.id == rows[0].id).values(
                status=PartStatus.SENT, attempt_count=1, sending_started_at=FRIDAY, sent_at=FRIDAY, finished_at=FRIDAY,
            ))
        assert await prepare(sessions, job, now=FRIDAY + HOUR) == first
        assert reads == 1
        settings = UserSettingsService(sessions, clock=lambda: FRIDAY + TICK)
        assert (await summary_change(settings, SummaryKind.WEEKLY, time(10))).result is SummaryResult.SAVED
        saved, = await jobs(sessions)
        assert saved.status is Status.CANCELLED and saved.part_count == len(rows) and saved.attempt_count == 1
        assert [(row.id, row.body) for row in await parts(sessions)] == [(row.id, row.body) for row in rows]

    with_history(exercise)


@pytest.mark.parametrize(("change", "rejection"), [
    (time(10), SnapshotRejection.OUTSIDE_WINDOW),
    ((6,), SnapshotRejection.OUTSIDE_WINDOW),
    (SummaryAction.DISABLE, SnapshotRejection.INACTIVE_SCHEDULE),
    ("Asia/Tashkent", SnapshotRejection.OUTSIDE_WINDOW),
])
def test_concurrent_weekly_settings_change_wins_before_snapshot_locks(with_history, monkeypatch, change, rejection):
    async def exercise(sessions):
        _, _, job = await enqueue_weekly(sessions)
        starting = asyncio.Event()
        resume = asyncio.Event()
        lock = SummaryScheduleRepository.lock_settings

        async def wait_for_change(repo, user_id):
            starting.set()
            await resume.wait()
            return await lock(repo, user_id)

        monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", wait_for_change)
        running = asyncio.create_task(prepare(sessions, job, now=FRIDAY))
        try:
            await asyncio.wait_for(starting.wait(), 15)
            service = UserSettingsService(sessions, clock=lambda: FRIDAY + TICK)
            if change == "Asia/Tashkent":
                assert await zone_change(service, change) is ZoneResult.SAVED
            else:
                assert (await summary_change(service, SummaryKind.WEEKLY, change)).result is SummaryResult.SAVED
        finally:
            resume.set()
            result = await asyncio.wait_for(running, 15)
        assert result is rejection
        saved, = await jobs(sessions)
        assert saved.snapshot_at is saved.part_count is saved.next_part_number is None and not await parts(sessions)

    with_history(exercise)


def test_weekly_time_change_resets_snapshot_when_preparation_wins(with_history, monkeypatch):
    async def exercise(sessions):
        owner, _, job = await enqueue_weekly(sessions)
        reading = asyncio.Event()
        settings_arrived = asyncio.Event()
        read = TaskRepository.weekly_summary_tasks
        get_settings = UserRepository.get_settings_by_telegram_id

        async def pause(repo, **kwargs):
            reading.set()
            await settings_arrived.wait()
            return await read(repo, **kwargs)

        async def observe(repo, telegram_id, *, for_update=False):
            if for_update:
                settings_arrived.set()
            return await get_settings(repo, telegram_id, for_update=for_update)

        with monkeypatch.context() as patch:
            patch.setattr(TaskRepository, "weekly_summary_tasks", pause)
            patch.setattr(UserRepository, "get_settings_by_telegram_id", observe)

            async def change_time():
                await reading.wait()
                settings = UserSettingsService(sessions, clock=lambda: FRIDAY + TICK)
                return await summary_change(settings, SummaryKind.WEEKLY, time(10))

            result, change = await asyncio.wait_for(
                asyncio.gather(prepare(sessions, job, now=FRIDAY), change_time()), 30,
            )
        assert isinstance(result, SummarySnapshot) and change.result is SummaryResult.SAVED
        saved, = await jobs(sessions)
        assert saved.id == job.id and saved.scheduled_at == FRIDAY + HOUR and saved.period_key == job.period_key
        assert saved.snapshot_at is saved.part_count is saved.next_part_number is None and not await parts(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "После перепланирования", FRIDAY + HOUR))
        replacement = await prepare(sessions, saved, now=saved.scheduled_at)
        assert isinstance(replacement, SummarySnapshot) and replacement != result
        assert "После перепланирования" in replacement.parts[0].body

    with_history(exercise)


def test_weekly_bad_middle_part_rolls_back_the_whole_snapshot(with_history, monkeypatch):
    async def exercise(sessions):
        owner, _, job = await enqueue_weekly(sessions)
        async with sessions.begin() as session:
            session.add(task(owner, "🚀" * 5000, FRIDAY))
        add = SummaryJobPartRepository.add_pending

        def invalid_part(repo, job_id, messages):
            assert len(messages) > 2
            add(repo, job_id, (messages[0], replace(messages[1], body=" "), *messages[2:]))

        with monkeypatch.context() as patch:
            patch.setattr(SummaryJobPartRepository, "add_pending", invalid_part)
            with pytest.raises(IntegrityError, match="ck_summary_parts_body"):
                await prepare(sessions, job, now=FRIDAY)
        saved, = await jobs(sessions)
        assert saved.snapshot_at is saved.part_count is saved.next_part_number is None
        assert saved.attempt_count == 0 and saved.status is Status.PENDING and not await parts(sessions)
        assert isinstance(await prepare(sessions, job, now=FRIDAY), SummarySnapshot)

    with_history(exercise)
