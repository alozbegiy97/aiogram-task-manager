import asyncio
import os
import signal
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from app.database.models import NotificationResult as Result, ReminderJobStatus as Status
from app.services.reminder_dispatch import SENDING_LEASE
from test_reminder_delivery_postgresql import history
from test_reminder_dispatch_postgresql import queued
from test_reminder_lifecycle_postgresql import jobs
from test_task_views_postgresql import NOW, owners


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = Path(__file__).with_name("scheduler_process.py")


class SchedulerProcess:
    def __init__(self, process, directory):
        self.process = process
        self.directory = directory
        self.output = []
        self.updated = asyncio.Event()

    async def read(self):
        assert self.process.stdout is not None
        async for line in self.process.stdout:
            self.output.append(line.decode("utf-8", errors="replace").strip())
            self.updated.set()
        self.updated.set()

    async def wait_for(self, predicate, *, timeout=90):
        try:
            async with asyncio.timeout(timeout):
                while not predicate(self.output):
                    assert self.process.returncode is None, self.output
                    self.updated.clear()
                    await self.updated.wait()
                    assert self.process.returncode is None or predicate(self.output), self.output
        except TimeoutError as error:
            raise AssertionError(self.output) from error

    def mark(self, name):
        (self.directory / name).touch()

    def calls(self):
        record = self.directory / "calls"
        return [int(line) for line in record.read_text(encoding="ascii").splitlines()] if record.exists() else []

    def terminate(self):
        if os.name == "nt":
            # The venv launcher can have a separate PID from the actual Python process.
            pid = next((int(line.split()[1]) for line in self.output if line.startswith("PROCESS ")), None)
            if pid is not None:
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                return
        self.process.kill()

    async def kill(self):
        self.terminate()
        code = await asyncio.wait_for(self.process.wait(), 10)
        assert code != 0
        if os.name != "nt":
            assert code == -signal.SIGKILL

    def request_stop(self):
        if os.name == "nt":
            self.mark("stop")
        else:
            self.process.send_signal(signal.SIGTERM)

    async def stopped_cleanly(self):
        assert await asyncio.wait_for(self.process.wait(), 60) == 0, self.output
        await self.wait_for(lambda output: any("scheduler_stopped" in line for line in output))
        assert self.output.index("TRANSPORT_CLOSED") < self.output.index("POOL_CLOSED")


@asynccontextmanager
async def scheduler_process(directory, *, pause_at="none", now=NOW, parallel=1):
    directory.mkdir()
    env = os.environ | {
        "PYTHONPATH": str(ROOT),
        "DATABASE_URL": os.environ["DEV_1B_TEST_DATABASE_URL"],
        "TELEGRAM_BOT_TOKEN": "123456:dev4d-test-only",
        "SCHEDULER_INTERVAL_SECONDS": "0.15",
        "SCHEDULER_BATCH_SIZE": "20",
        "SCHEDULER_MAX_PARALLEL": str(parallel),
        "SCHEDULER_SHUTDOWN_TIMEOUT_SECONDS": "20",
        "PYTHONIOENCODING": "utf-8",
    }
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-B", str(SCRIPT), str(directory), pause_at, now.isoformat(),
        cwd=ROOT, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
    )
    child = SchedulerProcess(process, directory)
    reader = asyncio.create_task(child.read())
    try:
        await child.wait_for(lambda lines: "READY" in lines)
        yield child
    finally:
        if process.returncode is None:
            child.terminate()
        await asyncio.wait_for(process.wait(), 10)
        await reader


@pytest.mark.parametrize(("phase", "at_crash", "before_calls", "after_calls", "final"), [
    ("claimed", Status.CLAIMED, 0, 1, Status.SENT),
    ("sending", Status.SENDING, 0, 0, Status.DELIVERY_UNKNOWN),
    ("network", Status.SENDING, 1, 0, Status.DELIVERY_UNKNOWN),
    ("after_response", Status.SENDING, 1, 0, Status.DELIVERY_UNKNOWN),
    ("after_commit", Status.SENT, 1, 0, Status.SENT),
])
def test_os_kill_and_restart_across_commit_boundaries(
    run_on_postgresql, tmp_path, phase, at_crash, before_calls, after_calls, final,
):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_id = await queued(sessions, owner)
        async with scheduler_process(tmp_path / "original", pause_at=phase) as original:
            await original.wait_for(lambda lines: phase in lines)
            await original.kill()
            assert original.calls() == [task_id] * before_calls
        assert "TRANSPORT_CLOSED" not in original.output and "POOL_CLOSED" not in original.output
        row, = await jobs(sessions)
        assert row.status is at_crash
        assert row.attempt_count == int(at_crash is not Status.CLAIMED)
        assert (row.claim_token is None) == (at_crash is Status.SENT)
        logs = await history(sessions)
        assert len(logs) == int(at_crash is Status.SENT)
        previous_log = logs[0].id if logs else None

        async with scheduler_process(tmp_path / "restart", now=NOW + SENDING_LEASE) as replacement:
            await replacement.wait_for(lambda lines: any(line.startswith("CYCLE ") for line in lines))
            if after_calls:
                await replacement.wait_for(lambda lines: f"SAVED {task_id}" in lines)
            replacement.request_stop()
            await replacement.stopped_cleanly()
            assert replacement.calls() == [task_id] * after_calls
        final_row, = await jobs(sessions)
        log, = await history(sessions)
        assert final_row.status is final and final_row.attempt_count == log.attempt_number == 1
        assert final_row.claim_token is final_row.claim_expires_at is final_row.claimed_at is None
        assert log.result is (Result.SENT if final is Status.SENT else Result.DELIVERY_UNKNOWN)
        assert log.telegram_message_id == (1000 + task_id if final is Status.SENT else None)
        if previous_log is not None:
            assert log.id == previous_log and final_row.updated_at == row.updated_at

    run_on_postgresql(exercise)


def test_over_capacity_two_processes_continue_after_one_is_killed(run_on_postgresql, tmp_path):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_ids = {await queued(sessions, owner) for _ in range(7)}
        async with (
            scheduler_process(tmp_path / "victim", pause_at="gate", parallel=2) as victim,
            scheduler_process(tmp_path / "survivor", pause_at="gate", parallel=2) as survivor,
        ):
            victim.mark("start")
            survivor.mark("start")
            count = lambda lines: sum(line.startswith("CALL ") for line in lines)
            await asyncio.gather(
                victim.wait_for(lambda lines: count(lines) == 2),
                survivor.wait_for(lambda lines: count(lines) == 2),
            )
            rows = await jobs(sessions)
            assert sum(row.status is Status.SENDING for row in rows) == 4
            assert sum(row.status is Status.PENDING for row in rows) == 3
            lost = set(victim.calls())
            assert len(lost) == 2 and lost.isdisjoint(survivor.calls())
            await victim.kill()
            survivor.mark("release")
            await survivor.wait_for(lambda lines: sum(line.startswith("SAVED ") for line in lines) == 5)
            survivor.mark("advance")
            await survivor.wait_for(lambda lines: any("recovered_sending=2" in line for line in lines))
            survivor.request_stop()
            await survivor.stopped_cleanly()
            assert len(survivor.calls()) == 5
            assert set(survivor.calls()) == task_ids - lost
        assert len(await history(sessions)) == 7
        for row in await jobs(sessions):
            assert row.status is (Status.DELIVERY_UNKNOWN if row.task_id in lost else Status.SENT)
            assert row.attempt_count == 1 and row.claim_token is None

    run_on_postgresql(exercise)


@pytest.mark.parametrize("force", [False, True])
def test_os_graceful_shutdown_drains_or_cancels_and_closes_resources(run_on_postgresql, tmp_path, force):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        first = await queued(sessions, owner)
        second = await queued(sessions, owner)
        async with scheduler_process(tmp_path / "worker", pause_at="after_response" if force else "gate") as child:
            child.mark("start")
            marker = "after_response" if force else f"CALL {first}"
            await child.wait_for(lambda lines: marker in lines)
            child.request_stop()
            await child.wait_for(lambda lines: any("scheduler_stopping" in line for line in lines))
            if not force:
                child.mark("release")
            await child.stopped_cleanly()
            assert child.calls() == [first]
            if force:
                assert "CANCELLED after_response" in child.output
                assert any("scheduler_drain_timeout" in line for line in child.output)
            else:
                assert child.output.index(f"SAVED {first}") < child.output.index("TRANSPORT_CLOSED")
        saved = {row.task_id: row.status for row in await jobs(sessions)}
        assert saved == {first: Status.SENDING if force else Status.SENT, second: Status.PENDING}
        if force:
            async with scheduler_process(tmp_path / "restart", now=NOW + SENDING_LEASE) as restart:
                await restart.wait_for(lambda lines: f"SAVED {second}" in lines)
                restart.request_stop()
                await restart.stopped_cleanly()
                assert restart.calls() == [second]
            assert {row.status for row in await jobs(sessions)} == {Status.SENT, Status.DELIVERY_UNKNOWN}

    run_on_postgresql(exercise)
