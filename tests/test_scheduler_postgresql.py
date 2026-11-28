import asyncio
import os
import sys
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.database.models import NotificationResult, ReminderJobStatus
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import SENDING_LEASE, ReminderDispatch
from app.services.reminder_worker import ReminderWorker
from test_reminder_delivery_postgresql import history
from test_reminder_dispatch_postgresql import queued
from test_reminder_lifecycle_postgresql import jobs
from test_scheduler import until
from test_task_views_postgresql import NOW, owners


ROOT = Path(__file__).resolve().parents[1]


def make_worker(sessions, sender, *, now=NOW, max_parallel=5):
    dispatch = ReminderDispatch(sessions, clock=lambda: now)
    return ReminderWorker(
        dispatch, ReminderDelivery(dispatch, sender, clock=lambda: now),
        batch_size=20, max_parallel=max_parallel, stopping=asyncio.Event(),
    )


def test_independent_workers_do_not_duplicate_network_calls(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        task_ids = {await queued(sessions, owner) for _ in range(6)}
        calls = []
        all_started = asyncio.Event()
        release = asyncio.Event()

        async def sender(method, *, request_timeout):
            calls.append(method.text)
            if len(calls) == len(task_ids):
                all_started.set()
            await release.wait()
            return SimpleNamespace(message_id=len(calls))

        second_sessions = async_sessionmaker(sessions.kw["bind"])
        first = make_worker(sessions, sender, max_parallel=3)
        second = make_worker(second_sessions, sender, max_parallel=3)
        try:
            await asyncio.gather(first.tick(), second.tick())
            await asyncio.wait_for(all_started.wait(), 10)
            assert len(first._active) == len(second._active) == 3
            assert len(calls) == len(set(calls)) == len(task_ids)
        finally:
            release.set()
            await asyncio.gather(first.drain(timeout=5), second.drain(timeout=5))
        assert all(row.status is ReminderJobStatus.SENT for row in await jobs(sessions))
        assert len(await history(sessions)) == 6 and len(calls) == 6

    run_on_postgresql(exercise)


def test_worker_continues_after_a_postgresql_connection_is_terminated(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner)
        calls = []
        sent = asyncio.Event()

        async def sender(method, *, request_timeout):
            calls.append(method)
            sent.set()
            return SimpleNamespace(message_id=432)

        first_commit = sessions.class_.sync_session_class

        def disconnect(session):
            # Only terminates the connection running this isolated test's first queue transaction.
            session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))

        worker = make_worker(sessions, sender, max_parallel=1)
        event.listen(first_commit, "before_commit", disconnect, once=True)
        try:
            await worker.tick()
            await until(lambda: worker._cycle is None)
        finally:
            event.remove(first_commit, "before_commit", disconnect)
        row, = await jobs(sessions)
        assert row.status is ReminderJobStatus.PENDING and not calls
        await worker.tick()
        await asyncio.wait_for(sent.wait(), 10)
        await worker.drain(timeout=5)
        row, = await jobs(sessions)
        assert row.status is ReminderJobStatus.SENT and len(calls) == 1

    run_on_postgresql(exercise)


def test_forced_stop_and_restart_recovers_sending_without_resend_and_claimed_with_delivery(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        in_flight = await queued(sessions, owner)
        only_claimed = await queued(sessions, owner)
        calls = []
        http_started = asyncio.Event()
        http_cancelled = asyncio.Event()

        async def stalled(method, *, request_timeout):
            calls.append(method.text)
            http_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                http_cancelled.set()

        worker = make_worker(sessions, stalled, max_parallel=1)
        await worker.tick()
        await asyncio.wait_for(http_started.wait(), 10)
        extra, = await worker.dispatch.claim_ready(limit=1)
        assert extra.task_id == only_claimed
        await worker.drain(timeout=0)
        assert http_cancelled.is_set() and not worker._active and worker._cycle is None
        await worker.tick()
        rows = await jobs(sessions)
        assert [row.status for row in rows] == [ReminderJobStatus.SENDING, ReminderJobStatus.CLAIMED]

        delivered = asyncio.Event()

        async def after_restart(method, *, request_timeout):
            calls.append(method.text)
            delivered.set()
            return SimpleNamespace(message_id=101)

        restarted = make_worker(sessions, after_restart, now=NOW + SENDING_LEASE)
        await restarted.tick()
        await asyncio.wait_for(delivered.wait(), 10)
        await restarted.drain(timeout=5)
        by_task = {row.task_id: row for row in await jobs(sessions)}
        assert by_task[in_flight].status is ReminderJobStatus.DELIVERY_UNKNOWN
        assert by_task[only_claimed].status is ReminderJobStatus.SENT
        assert {log.result for log in await history(sessions)} == {
            NotificationResult.DELIVERY_UNKNOWN, NotificationResult.SENT,
        }
        assert len(calls) == 2 and f"#{in_flight}\n" in calls[0] and f"#{only_claimed}\n" in calls[1]
        await until(lambda: not any(task.get_name().startswith("reminder-") for task in asyncio.all_tasks()))

    run_on_postgresql(exercise)


CHILD = """
import asyncio
import os
import runpy
import signal
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import aiohttp
from alembic import command
from app import polling, reminder_telegram
from app.services import reminder_backfill
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch

clock = lambda: datetime.fromisoformat(os.environ["SCHEDULER_TEST_CLOCK"])
exit_marker = Path(os.environ["SCHEDULER_TEST_EXIT"])
start_marker = exit_marker.with_name("start")

def forbidden(*args, **kwargs):
    print("FORBIDDEN", flush=True)
    raise AssertionError("Forbidden external or startup operation")

polling.poll_updates = forbidden
reminder_backfill.backfill_reminders = forbidden
command.upgrade = forbidden
aiohttp.ClientSession._request = forbidden

async def wait_for_exit():
    while not exit_marker.exists():
        await asyncio.sleep(0.02)

async def request_stop():
    await wait_for_exit()
    signal.raise_signal(signal.SIGTERM)

class FakeTransport:
    def __init__(self, token):
        assert token == "123456:scheduler-test-only"
        print("READY", flush=True)

    async def __call__(self, method, *, request_timeout):
        print("SEND", flush=True)
        await wait_for_exit()
        return SimpleNamespace(message_id=700)

    async def close(self):
        print("TRANSPORT_CLOSED", flush=True)

reminder_telegram.ReminderTelegramTransport = FakeTransport
init_dispatch = ReminderDispatch.__init__
init_delivery = ReminderDelivery.__init__
claim_ready = ReminderDispatch.claim_ready
first = True

def configure_dispatch(self, sessions):
    init_dispatch(self, sessions, clock=clock)

def configure_delivery(self, dispatch, sender):
    init_delivery(self, dispatch, sender, clock=clock)

async def observe_claim(self, *, limit):
    global first
    while not start_marker.exists():
        await asyncio.sleep(0.02)
    result = await claim_ready(self, limit=limit)
    if first:
        first = False
        print("CLAIM", len(result), flush=True)
        asyncio.create_task(request_stop())
    return result

ReminderDispatch.__init__ = configure_dispatch
ReminderDelivery.__init__ = configure_delivery
ReminderDispatch.claim_ready = observe_claim
runpy.run_module("app.scheduler", run_name="__main__")
"""


def test_two_os_processes_use_real_entrypoint_and_send_only_once(run_on_postgresql, tmp_path):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner)
        exit_marker = tmp_path / "release-and-stop"
        env = os.environ | {
            "DATABASE_URL": os.environ["DEV_1B_TEST_DATABASE_URL"],
            "TELEGRAM_BOT_TOKEN": "123456:scheduler-test-only",
            "SCHEDULER_TEST_CLOCK": NOW.isoformat(),
            "SCHEDULER_TEST_EXIT": str(exit_marker),
            "SCHEDULER_INTERVAL_SECONDS": "2",
            "SCHEDULER_MAX_PARALLEL": "1",
            "SCHEDULER_BATCH_SIZE": "20",
            "SCHEDULER_SHUTDOWN_TIMEOUT_SECONDS": "30",
        }
        seen = [[], []]
        children = []
        updated = asyncio.Event()

        async def read_output(process, lines):
            assert process.stdout is not None
            async for line in process.stdout:
                lines.append(line.decode("utf-8", errors="replace").strip())
                updated.set()

        async def wait_for_output(predicate):
            async with asyncio.timeout(90):
                while not predicate():
                    updated.clear()
                    await updated.wait()

        readers = []
        try:
            for lines in seen:
                child = await asyncio.create_subprocess_exec(
                    sys.executable, "-B", "-c", CHILD, cwd=ROOT, env=env,
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                )
                children.append(child)
                readers.append(asyncio.create_task(read_output(child, lines)))
            assert children[0].pid != children[1].pid
            await wait_for_output(lambda: all("READY" in lines for lines in seen))
            exit_marker.with_name("start").touch()
            await wait_for_output(lambda: all(any(line.startswith("CLAIM ") for line in lines) for lines in seen))
            await wait_for_output(lambda: any("SEND" in lines for lines in seen))
            exit_marker.touch()
            values = await asyncio.wait_for(asyncio.gather(*(child.wait() for child in children)), 45)
            await asyncio.gather(*readers)
            assert values == [0, 0], seen
        finally:
            for child in children:
                if child.returncode is None:
                    child.kill()
            await asyncio.gather(*(child.wait() for child in children))
            await asyncio.gather(*readers)
        assert sorted(next(line for line in lines if line.startswith("CLAIM ")) for lines in seen) == [
            "CLAIM 0", "CLAIM 1",
        ]
        assert sum(lines.count("SEND") for lines in seen) == 1
        assert all(lines.count("TRANSPORT_CLOSED") == 1 and "FORBIDDEN" not in lines for lines in seen)
        assert all(any("scheduler_stopped" in line for line in lines) for lines in seen)
        row, = await jobs(sessions)
        log, = await history(sessions)
        assert row.status is ReminderJobStatus.SENT and log.telegram_message_id == 700

    run_on_postgresql(exercise)
