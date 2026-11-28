"""Child entry point for DEV-5D.4. The scheduler itself runs unmodified."""
import asyncio
import contextvars
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import runpy
import signal
import sys
from types import SimpleNamespace

import aiohttp

from app import reminder_telegram
from app.database import connection
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch, SendPermit
from app.services.reminder_worker import ReminderWorker
from app.services.summary_delivery import SummaryDelivery
from app.services.summary_dispatch import SummaryDispatch, SummarySendPermit
from app.services.summary_recovery import SummaryRecovery
from app.services.summary_results import ReservationResult, SummaryResults
from app.services.summary_scheduling import SummarySchedulingService


directory = Path(sys.argv[1])
phase = sys.argv[2]
initial = datetime.fromisoformat(sys.argv[3])
active = 0
permit_context = contextvars.ContextVar("test_permit")
observed = set()


def announce(*fields):
    print(*fields, flush=True)


def clock():
    file = directory / "clock"
    if file.exists():
        return datetime.fromisoformat(file.read_text("ascii"))
    return initial + (timedelta(minutes=2) if (directory / "advance").exists() else timedelta())


async def checkpoint(name):
    if name == phase and name not in observed:
        observed.add(name)
        announce("PHASE", name)
        while not (directory / "release").exists():
            await asyncio.sleep(0.02)


async def watch_windows_stop():
    if os.name == "nt":
        while not (directory / "stop").exists():
            await asyncio.sleep(0.02)
        signal.raise_signal(signal.SIGINT)


class Transport:
    def __init__(self, token):
        assert token == "123456:dev5d4-test-only"
        announce("PROCESS", os.getpid())
        announce("READY")
        self.stop_task = asyncio.create_task(watch_windows_stop())

    async def __call__(self, method, *, request_timeout):
        assert request_timeout == 12
        permit = permit_context.get()
        if isinstance(permit, SummarySendPermit):
            row = [permit.kind.value, permit.job_id, permit.part_number, permit.attempt_number]
            assert method.text == permit.body and method.chat_id == permit.chat_id
        else:
            row = ["reminder", permit.claim.job_id, 1, permit.attempt_count]
        with (directory / "posts.jsonl").open("a", encoding="ascii") as stream:
            stream.write(json.dumps(row) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        announce("POST", *row)
        await checkpoint("http")
        return SimpleNamespace(message_id=100_000 * row[1] + 10 * row[2] + row[3])

    async def close(self):
        self.stop_task.cancel()
        await asyncio.gather(self.stop_task, return_exceptions=True)
        assert active == 0
        assert not any(t.get_name().startswith(("summary-job-", "reminder-")) for t in asyncio.all_tasks())
        announce("TRANSPORT_CLOSED")


original_database = connection.create_database


def database(settings):
    db = original_database(settings)

    async def dispose():
        assert db.engine.pool.checkedout() == 0
        await db.engine.dispose()
        announce("POOL_CLOSED")

    return SimpleNamespace(engine=SimpleNamespace(dispose=dispose), session_factory=db.session_factory)


original_worker = ReminderWorker.__init__
original_tick = ReminderWorker.tick


def configure_worker(self, *args, **kwargs):
    original_worker(self, *args, clock=clock, **kwargs)


async def tick_after_release(self):
    if (directory / "start").exists():
        await original_tick(self)


def with_clock(cls):
    original = cls.__init__

    def configure(self, *args, **kwargs):
        return original(self, *args, clock=clock, **kwargs)

    cls.__init__ = configure


for service in (ReminderDispatch, ReminderDelivery, SummaryDispatch, SummaryRecovery, SummaryResults, SummaryDelivery):
    with_clock(service)


original_claim = SummaryDispatch.claim_ready
original_enqueue = SummarySchedulingService.enqueue_due_batch
original_prepare = SummaryDispatch.prepare_send
original_reminder_prepare = ReminderDispatch.prepare_send
original_reserve = SummaryResults.reserve_request
original_finish = SummaryResults.finish_send
original_deliver = SummaryDelivery.deliver


async def enqueue(self, **kwargs):
    result = await original_enqueue(self, **kwargs)
    await checkpoint("before_claim")
    return result


async def claim(self, **kwargs):
    claims = await original_claim(self, **kwargs)
    if claims:
        await checkpoint("claimed")
    return claims


async def prepare(self, item):
    permit = await original_prepare(self, item)
    if isinstance(permit, SummarySendPermit):
        await checkpoint("sending")
    return permit


async def reminder_prepare(self, item):
    permit = await original_reminder_prepare(self, item)
    if isinstance(permit, SendPermit):
        permit_context.set(permit)
    return permit


async def reserve(self, permit):
    result = await original_reserve(self, permit)
    if result is ReservationResult.RESERVED:
        await checkpoint("reserved")
    return result


async def finish(self, permit, outcome, **kwargs):
    await checkpoint("after_response")
    result = await original_finish(self, permit, outcome, **kwargs)
    await checkpoint("after_commit")
    return result


async def deliver(self, permit):
    token = permit_context.set(permit)
    try:
        return await original_deliver(self, permit)
    finally:
        permit_context.reset(token)


def track(operation):
    async def execute(self, *args):
        global active
        active += 1
        announce("ACTIVE", active)
        assert active <= self.max_parallel
        try:
            return await operation(self, *args)
        finally:
            active -= 1

    return execute


async def forbid_http(*args, **kwargs):
    raise AssertionError("Real HTTP is prohibited in the scheduler subprocess")


connection.create_database = database
reminder_telegram.ReminderTelegramTransport = Transport
aiohttp.ClientSession._request = forbid_http
ReminderWorker.__init__ = configure_worker
ReminderWorker.tick = tick_after_release
ReminderWorker._deliver = track(ReminderWorker._deliver)
ReminderWorker._deliver_summary = track(ReminderWorker._deliver_summary)
SummaryDispatch.claim_ready = claim
SummarySchedulingService.enqueue_due_batch = enqueue
SummaryDispatch.prepare_send = prepare
ReminderDispatch.prepare_send = reminder_prepare
SummaryResults.reserve_request = reserve
SummaryResults.finish_send = finish
SummaryDelivery.deliver = deliver
runpy.run_module("app.scheduler", run_name="__main__")
