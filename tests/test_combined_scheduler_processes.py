import asyncio
from contextlib import asynccontextmanager
from datetime import time, timedelta
import json
import os
from pathlib import Path
import sys

import pytest
from sqlalchemy import select

from app.config.reminders import SENDING_LEASE
from app.database.models import NotificationLog, NotificationResult as Result, ReminderJobStatus as Status, SummaryPartStatus as Part
from app.services.summary_recovery import SummaryRecovery
from test_reminder_dispatch_postgresql import queued
from test_scheduler_resilience_processes import ROOT, SchedulerProcess
from test_scheduler_resilience_queue import jobs as reminder_jobs
from test_summary_delivery_postgresql import scenario
from test_summary_scheduling_postgresql import jobs, parts, preferences, with_history
from test_task_views_postgresql import owners, task
from test_weekly_snapshots_postgresql import FRIDAY


SCRIPT = Path(__file__).with_name("combined_scheduler_process.py")


@asynccontextmanager
async def process(directory, *, phase="none", now=FRIDAY, parallel=1, auto_start=True):
    directory.mkdir()
    env = os.environ | {
        "PYTHONPATH": str(ROOT), "DATABASE_URL": os.environ["DEV_1B_TEST_DATABASE_URL"],
        "TELEGRAM_BOT_TOKEN": "123456:dev5d4-test-only", "SCHEDULER_INTERVAL_SECONDS": "0.12",
        "SCHEDULER_BATCH_SIZE": "20", "SCHEDULER_MAX_PARALLEL": str(parallel),
        "SCHEDULER_SHUTDOWN_TIMEOUT_SECONDS": "20", "PYTHONIOENCODING": "utf-8",
    }
    child_process = await asyncio.create_subprocess_exec(
        sys.executable, "-B", str(SCRIPT), str(directory), phase, now.isoformat(),
        cwd=ROOT, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
    )
    child = SchedulerProcess(child_process, directory)
    reader = asyncio.create_task(child.read())
    try:
        # Windows process startup may lag under load before the application runs.
        startup_timeout = 240 if os.name == "nt" else 90
        await child.wait_for(lambda lines: "READY" in lines, timeout=startup_timeout)
        if auto_start:
            child.mark("start")
        yield child
    finally:
        if child_process.returncode is None:
            child.terminate()
        await asyncio.wait_for(child_process.wait(), 10)
        await reader


def posts(child):
    file = child.directory / "posts.jsonl"
    return [tuple(json.loads(line)) for line in file.read_text("ascii").splitlines()] if file.exists() else []


async def when_jobs(sessions, predicate):
    async with asyncio.timeout(90):
        while True:
            rows = await jobs(sessions)
            if predicate(rows):
                return rows
            await asyncio.sleep(0.1)


@pytest.mark.parametrize("partial", [False, True])
@pytest.mark.parametrize(("phase", "crashed", "count", "final"), [
    ("claimed", Status.CLAIMED, 0, Status.SENT),
    ("sending", Status.SENDING, 0, Status.DELIVERY_UNKNOWN),
    ("reserved", Status.SENDING, 0, Status.DELIVERY_UNKNOWN),
    ("http", Status.SENDING, 1, Status.DELIVERY_UNKNOWN),
    ("after_response", Status.SENDING, 1, Status.DELIVERY_UNKNOWN),
    ("after_commit", Status.SENT, 1, Status.SENT),
])
def test_summary_process_crash_matrix(with_history, tmp_path, phase, crashed, count, final, partial):
    async def exercise(sessions):
        s = await scenario(sessions, long=partial)
        previous = []
        before_snapshot = None
        if partial:
            permit = await s.authorize()
            assert permit.part_count > 2
            await s.delivery.deliver(permit)
            previous = [log.id for log in await s.history()]
            before_snapshot = (await jobs(sessions))[0].snapshot_at
        async with process(tmp_path / "original", phase=phase) as original:
            await original.wait_for(lambda lines: f"PHASE {phase}" in lines)
            await original.kill()
            assert len(posts(original)) == count
            assert "TRANSPORT_CLOSED" not in original.output and "POOL_CLOSED" not in original.output
        old, = await jobs(sessions)
        cut_part = 2 if partial else 1
        assert old.status is (Status.PENDING if phase == "after_commit" and partial else crashed)
        written = await parts(sessions)
        frozen_text = [(p.id, p.body) for p in written]
        if phase in ("sending", "reserved", "http", "after_response"):
            assert (written[cut_part - 1].request_reserved_at is None) == (phase == "sending")
        initial_log = [log.id for log in await s.history()]
        if phase == "after_commit":
            previous += initial_log[-1:]
        pause = "before_claim" if phase == "claimed" else "none"
        async with process(tmp_path / "restart", phase=pause, now=s.now + SENDING_LEASE) as restart:
            if phase == "claimed":
                await restart.wait_for(lambda lines: "PHASE before_claim" in lines)
                reclaimed, = await jobs(sessions)
                assert reclaimed.status is Status.PENDING and reclaimed.claim_token is None
                restart.mark("release")
            await when_jobs(sessions, lambda rows: len(rows) == 1 and rows[0].status is final)
            restart.request_stop()
            await restart.stopped_cleanly()
        new, = await jobs(sessions)
        saved = await parts(sessions)
        replay = posts(restart)
        expected = (
            list(range(cut_part, new.part_count + 1)) if phase == "claimed"
            else list(range(cut_part + 1, new.part_count + 1)) if phase == "after_commit"
            else []
        )
        assert [post[2] for post in replay] == expected
        assert all(post == ("weekly", old.id, post[2], 1) for post in posts(original) + replay)
        assert len(set(posts(original) + replay)) == count + len(expected)
        assert new.attempt_count == sum(part.attempt_count for part in saved)
        assert len({(log.summary_job_part_id, log.attempt_number) for log in await s.history()}) == len(await s.history())
        if frozen_text:
            assert [(p.id, p.body) for p in saved] == frozen_text and new.snapshot_at == old.snapshot_at
        if partial:
            assert new.snapshot_at == before_snapshot and saved[0].status is Part.SENT
        logs = await s.history()
        assert [log.id for log in logs[:len(previous)]] == previous
        if partial:
            assert logs[0].telegram_message_id == 1
        if final is Status.DELIVERY_UNKNOWN:
            assert saved[cut_part - 1].status is Part.DELIVERY_UNKNOWN
            assert all(p.status is Part.CANCELLED for p in saved[cut_part:])
            assert logs[-1].result is Result.DELIVERY_UNKNOWN
            assert logs[-1].error_code == "sending_lease_expired" and logs[-1].telegram_message_id is None
            assert saved[cut_part - 1].request_reserved_at == written[cut_part - 1].request_reserved_at
        else:
            assert all(p.status is Part.SENT for p in saved)
        if phase == "after_commit":
            assert logs[cut_part - 1].telegram_message_id == 100_000 * old.id + 10 * cut_part + 1

    with_history(exercise)


@pytest.mark.parametrize(("phase", "expected", "count"), [
    ("before_claim", Status.PENDING, 0), ("claimed", Status.CLAIMED, 0),
    ("sending", Status.SENDING, 0), ("reserved", Status.SENDING, 0),
    ("http", Status.SENT, 1), ("after_response", Status.SENT, 1),
    ("hung-http", Status.SENDING, 1),
])
def test_process_shutdown_at_scheduler_boundaries(with_history, tmp_path, phase, expected, count):
    async def exercise(sessions):
        s = await scenario(sessions)
        target = "after_response" if phase == "hung-http" else phase
        async with process(tmp_path / "stop", phase=target) as child:
            await child.wait_for(lambda lines: f"PHASE {target}" in lines)
            child.request_stop()
            await child.wait_for(lambda lines: any("scheduler_stopping" in line for line in lines))
            if phase != "hung-http":
                child.mark("release")
            await child.stopped_cleanly()
        assert len(posts(child)) == count
        row, = await jobs(sessions)
        assert row.status is expected
        if phase == "hung-http":
            assert any("scheduler_drain_timeout" in line for line in child.output)
        if expected in (Status.CLAIMED, Status.SENDING):
            async with process(tmp_path / "restart-after-stop", now=s.now + SENDING_LEASE) as restart:
                final = Status.SENT if expected is Status.CLAIMED else Status.DELIVERY_UNKNOWN
                await when_jobs(sessions, lambda rows: rows[0].status is final)
                restart.request_stop()
                await restart.stopped_cleanly()
            assert len(posts(restart)) == int(expected is Status.CLAIMED)

    with_history(exercise)


@pytest.mark.parametrize(("parallel", "crash"), [(1, False), (3, False), (3, True)])
def test_two_processes_share_mixed_work_and_recover_after_loss(with_history, tmp_path, parallel, crash):
    async def exercise(sessions):
        first_owner, second_owner = await owners(sessions)
        await preferences(
            sessions, first_owner, morning_enabled=True, morning_days=[5], morning_time=time(9),
            weekly_enabled=True, weekly_day=5, weekly_time=time(9),
        )
        async with sessions.begin() as session:
            session.add(task(first_owner, "я" * 8400, FRIDAY))
        for _ in range(6):
            await queued(sessions, second_owner, due=FRIDAY)
        async with (
            process(tmp_path / "first", phase="after_response", parallel=parallel, auto_start=False) as first,
            process(tmp_path / "second", phase="after_response", parallel=parallel, auto_start=False) as second,
        ):
            for child in (first, second):
                child.mark("start")
            await asyncio.gather(*(c.wait_for(lambda lines: "PHASE after_response" in lines) for c in (first, second)))
            if crash:
                await first.kill()
                second.mark("advance")
            else:
                first.mark("release")
            second.mark("release")
            terminal = {Status.SENT, Status.DELIVERY_UNKNOWN}
            reports = await when_jobs(
                sessions, lambda rows: len(rows) == 2 and all(j.status in terminal for j in rows),
            )
            async with asyncio.timeout(90):
                while not all(r.status in terminal for r in await reminder_jobs(sessions)):
                    await asyncio.sleep(0.1)
            for child in ((second,) if crash else (first, second)):
                child.request_stop()
                await child.stopped_cleanly()
        records = posts(first) + posts(second)
        assert posts(first) and posts(second)
        assert len(records) == len(set(records))
        assert {p[0] for p in records if p[0] != "reminder"} <= {"weekly", "morning"}
        reminders = await reminder_jobs(sessions)
        assert len(reminders) == 6
        for row in reminders:
            sent = ("reminder", row.id, 1, 1) in records
            assert row.attempt_count == 1
            assert sent or (crash and row.status is Status.DELIVERY_UNKNOWN)
        async with sessions() as session:
            history = (await session.scalars(select(NotificationLog).order_by(NotificationLog.id))).all()
        assert len({(h.reminder_job_id, h.summary_job_part_id, h.attempt_number) for h in history}) == len(history)
        assert len([h for h in history if h.reminder_job_id is not None]) == 6
        for child in (first, second):
            counts = [int(line.split()[1]) for line in child.output if line.startswith("ACTIVE ")]
            assert counts and max(counts) <= parallel
        saved = await parts(sessions)
        for job in reports:
            own_parts = [p for p in saved if p.summary_job_id == job.id]
            assert job.attempt_count == sum(p.attempt_count for p in own_parts)
            observed = {post[2] for post in records if post[:2] == (job.kind.value, job.id)}
            assert sorted(observed) == list(range(1, max(observed, default=0) + 1))
            number_by_id = {part.id: part.part_number for part in own_parts}
            logged_parts = [number_by_id[h.summary_job_part_id] for h in history if h.summary_job_id == job.id]
            assert logged_parts == list(range(1, 1 + job.attempt_count))
        if not crash:
            assert all(job.status is Status.SENT and job.part_count > 1 for job in reports)
            assert {p[0] for p in records} == {"reminder", "morning", "weekly"}
            assert len(records) == len(saved) + 6
        else:
            assert any(job.status is Status.DELIVERY_UNKNOWN for job in reports) or any(
                row.status is Status.DELIVERY_UNKNOWN for row in await reminder_jobs(sessions)
            )

    with_history(exercise)
