"""Start the real scheduler entry point with test-only transport and barriers."""

import asyncio
import os
import runpy
import signal
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

print(f"PROCESS {os.getpid()}", flush=True)

import aiohttp

from app import reminder_telegram
from app.database import connection
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch, SendPermit


directory = Path(sys.argv[1])
pause_at = sys.argv[2]
now = datetime.fromisoformat(sys.argv[3])


def clock():
    return now + timedelta(seconds=60) if (directory / "advance").exists() else now


def notify(event):
    print(event, flush=True)


async def checkpoint(event):
    notify(event)
    if event == pause_at:
        try:
            await asyncio.Event().wait()
        finally:
            notify(f"CANCELLED {event}")


async def win_stop_marker():
    while not (directory / "stop").exists():
        await asyncio.sleep(0.02)
    signal.raise_signal(signal.SIGTERM)


class Transport:
    def __init__(self, token):
        assert token == "123456:dev4d-test-only"
        notify("READY")
        if os.name == "nt":
            asyncio.create_task(win_stop_marker())

    async def __call__(self, method, *, request_timeout):
        task_id = int(method.text.splitlines()[0].rsplit("#", maxsplit=1)[1])
        with (directory / "calls").open("a", encoding="ascii") as log:
            log.write(f"{task_id}\n")
            log.flush()
            os.fsync(log.fileno())
        notify(f"CALL {task_id}")
        if pause_at == "gate":
            while not (directory / "release").exists():
                await asyncio.sleep(0.02)
        await checkpoint("network")
        return SimpleNamespace(message_id=1000 + task_id)

    async def close(self):
        assert not any(task.get_name().startswith("reminder-") for task in asyncio.all_tasks())
        notify("TRANSPORT_CLOSED")


create_database = connection.create_database
init_dispatch = ReminderDispatch.__init__
init_delivery = ReminderDelivery.__init__
claim_ready = ReminderDispatch.claim_ready
prepare_send = ReminderDispatch.prepare_send
finish_send = ReminderDispatch.finish_send


def database(settings):
    db = create_database(settings)

    async def dispose():
        await db.engine.dispose()
        notify("POOL_CLOSED")

    return SimpleNamespace(engine=SimpleNamespace(dispose=dispose), session_factory=db.session_factory)


def configure_dispatch(self, sessions):
    init_dispatch(self, sessions, clock=clock)


def configure_delivery(self, dispatch, transport):
    init_delivery(self, dispatch, transport, clock=clock)


async def claim(self, *, limit):
    if pause_at == "gate":
        while not (directory / "start").exists():
            await asyncio.sleep(0.02)
    result = await claim_ready(self, limit=limit)
    if result:
        await checkpoint("claimed")
    notify(f"CYCLE {len(result)}")
    return result


async def prepare(self, item):
    result = await prepare_send(self, item)
    if isinstance(result, SendPermit):
        await checkpoint("sending")
    return result


async def finish(self, permit, outcome, *, observed_at):
    await checkpoint("after_response")
    result = await finish_send(self, permit, outcome, observed_at=observed_at)
    await checkpoint("after_commit")
    notify(f"SAVED {permit.claim.task_id}")
    return result


async def forbid_http(*args, **kwargs):
    raise AssertionError("Real HTTP is prohibited in the scheduler subprocess")


connection.create_database = database
reminder_telegram.ReminderTelegramTransport = Transport
aiohttp.ClientSession._request = forbid_http
ReminderDispatch.__init__ = configure_dispatch
ReminderDelivery.__init__ = configure_delivery
ReminderDispatch.claim_ready = claim
ReminderDispatch.prepare_send = prepare
ReminderDispatch.finish_send = finish
runpy.run_module("app.scheduler", run_name="__main__")
