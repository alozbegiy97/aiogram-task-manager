import asyncio
import logging
from datetime import UTC, timedelta
from types import SimpleNamespace
from uuid import uuid4

import pytest
from apscheduler.events import EVENT_SCHEDULER_SHUTDOWN
from apscheduler.jobstores.memory import MemoryJobStore
from pydantic import ValidationError
from sqlalchemy.exc import OperationalError

from app import scheduler as runtime
from app.config.settings import SchedulerSettings
from app.repositories.reminder_jobs import ReminderClaim
from app.services.reminder_dispatch import PreparationReason
from app.services.reminder_worker import ReminderWorker


def settings(**values):
    return SchedulerSettings(
        _env_file=None, database_url="postgresql+asyncpg://tester:test-only@127.0.0.1/test",
        telegram_bot_token="123456:test-only", **values,
    )


def claim(job_id):
    return ReminderClaim(job_id, job_id, 1, uuid4())


class Dispatch:
    def __init__(self, claims=()):
        self.claims = list(claims)
        self.calls = []

    async def recover_sending(self, *, limit):
        self.calls.append(("sending", limit))
        return 0

    async def recover_claimed(self, *, limit):
        self.calls.append(("claimed", limit))
        return 0

    async def claim_ready(self, *, limit):
        self.calls.append(("claim", limit))
        taken = self.claims[:limit]
        del self.claims[:limit]
        return taken


async def until(predicate):
    async with asyncio.timeout(30):
        while not predicate():
            await asyncio.sleep(0.005)


async def stop_apscheduler(scheduler):
    closed = asyncio.Event()
    scheduler.add_listener(lambda _: closed.set(), EVENT_SCHEDULER_SHUTDOWN)
    scheduler.shutdown(wait=False)
    await asyncio.wait_for(closed.wait(), 5)


def test_scheduler_settings_from_env_and_defaults(monkeypatch):
    for name in ("INTERVAL_SECONDS", "BATCH_SIZE", "MAX_PARALLEL", "SHUTDOWN_TIMEOUT_SECONDS"):
        monkeypatch.delenv(f"SCHEDULER_{name}", raising=False)
    config = settings()
    assert config.scheduler_interval_seconds == 2
    assert config.scheduler_batch_size == 20
    assert config.scheduler_max_parallel == 5
    assert config.scheduler_shutdown_timeout_seconds == 30
    monkeypatch.setenv("SCHEDULER_BATCH_SIZE", "2")
    monkeypatch.setenv("SCHEDULER_MAX_PARALLEL", "3")
    assert (settings().scheduler_batch_size, settings().scheduler_max_parallel) == (2, 3)


@pytest.mark.parametrize(("key", "value"), [
    ("scheduler_interval_seconds", 0), ("scheduler_interval_seconds", 31),
    ("scheduler_batch_size", 0), ("scheduler_batch_size", 101),
    ("scheduler_max_parallel", 0), ("scheduler_max_parallel", 6),
    ("scheduler_shutdown_timeout_seconds", 19), ("scheduler_shutdown_timeout_seconds", 61),
])
def test_scheduler_settings_reject_invalid_ranges(key, value):
    with pytest.raises(ValidationError) as error:
        settings(**{key: value})
    assert error.value.errors()[0]["loc"] == (key,)


def test_configures_utc_memory_store_and_runs_immediately_then_periodically():
    async def exercise():
        started = asyncio.Event()
        periodic = asyncio.Event()
        calls = []
        loop = asyncio.get_running_loop()

        async def tick():
            calls.append(loop.time())
            (started if len(calls) == 1 else periodic).set()

        scheduler = runtime.build_scheduler(SimpleNamespace(tick=tick), settings(scheduler_interval_seconds=0.5))
        assert scheduler.timezone is UTC
        assert isinstance(scheduler._jobstores["default"], MemoryJobStore)
        job, = scheduler.get_jobs()
        assert job.id == "reminder_queue" and job.coalesce and job.max_instances == 1
        assert job.trigger.interval == timedelta(seconds=0.5)
        assert job.next_run_time.tzinfo is UTC
        scheduler.start()
        try:
            await asyncio.wait_for(started.wait(), 0.4)
            await asyncio.wait_for(periodic.wait(), 3)
            assert len(calls) >= 2
        finally:
            await stop_apscheduler(scheduler)

    asyncio.run(exercise())


def test_cycles_do_not_overlap_and_fill_only_free_capacity(caplog):
    async def exercise():
        dispatch = Dispatch(claim(number) for number in range(1, 9))
        recovery_started = asyncio.Event()
        release_recovery = asyncio.Event()
        release_delivery = {number: asyncio.Event() for number in range(1, 9)}
        started = set()
        parallel = set()
        peak = 0
        active_recoveries = 0

        async def recover_sending(*, limit):
            nonlocal active_recoveries
            active_recoveries += 1
            assert active_recoveries == 1
            recovery_started.set()
            try:
                await release_recovery.wait()
                return await Dispatch.recover_sending(dispatch, limit=limit)
            finally:
                active_recoveries -= 1

        dispatch.recover_sending = recover_sending

        async def deliver(item):
            nonlocal peak
            started.add(item.job_id)
            parallel.add(item.job_id)
            peak = max(peak, len(parallel))
            try:
                await release_delivery[item.job_id].wait()
                if item.job_id == 1:
                    raise RuntimeError("private URL and task text")
                return PreparationReason.NOT_CLAIMED
            finally:
                parallel.remove(item.job_id)

        worker = ReminderWorker(
            dispatch, SimpleNamespace(deliver=deliver), batch_size=20, max_parallel=5, stopping=asyncio.Event(),
        )
        await worker.tick()
        await asyncio.wait_for(recovery_started.wait(), 5)
        for _ in range(10):
            await worker.tick()
        release_recovery.set()
        await until(lambda: len(started) == 5 and worker._cycle is None)
        assert dispatch.calls == [("sending", 20), ("claimed", 20), ("claim", 5)]
        assert len(dispatch.claims) == 3 and len(worker._active) == 5
        await worker.tick()
        await until(lambda: worker._cycle is None)
        assert [limit for kind, limit in dispatch.calls if kind == "claim"] == [5]

        release_delivery[1].set()
        await until(lambda: len(worker._active) == 4)
        await worker.tick()
        await until(lambda: 6 in started)
        assert [limit for kind, limit in dispatch.calls if kind == "claim"] == [5, 1]
        assert peak == 5 and len(dispatch.claims) == 2
        for event in release_delivery.values():
            event.set()
        await worker.drain(timeout=1)
        assert not worker._active and worker._cycle is None
        assert not [task for task in asyncio.all_tasks() if task.get_name().startswith("reminder-")]

    asyncio.run(exercise())
    assert "scheduler_delivery_failed" in caplog.text and "private URL" not in caplog.text


def test_recovers_after_one_cycle_fails_without_logging_database_payload(caplog):
    async def exercise():
        dispatch = Dispatch([claim(100)])
        attempts = 0
        delivered = asyncio.Event()

        async def restore(*, limit):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise OperationalError(None, None, OSError("postgresql://secret-password@localhost"))
            return await Dispatch.recover_sending(dispatch, limit=limit)

        async def deliver(_):
            delivered.set()
            return PreparationReason.NOT_CLAIMED

        dispatch.recover_sending = restore
        worker = ReminderWorker(
            dispatch, SimpleNamespace(deliver=deliver), batch_size=3, max_parallel=5, stopping=asyncio.Event(),
        )
        await worker.tick()
        await until(lambda: worker._cycle is None)
        assert attempts == 1 and not dispatch.calls
        await worker.tick()
        await asyncio.wait_for(delivered.wait(), 5)
        await worker.drain(timeout=1)
        assert attempts == 2 and ("claim", 3) in dispatch.calls

    asyncio.run(exercise())
    assert "error_type=OperationalError" in caplog.text and "secret-password" not in caplog.text


@pytest.mark.parametrize("force", [False, True])
def test_stop_during_claim_waits_or_cancels_and_never_starts_delivery(force):
    async def exercise():
        dispatch = Dispatch()
        at_claim = asyncio.Event()
        release_claim = asyncio.Event()
        claim_finished = asyncio.Event()
        delivered = []

        async def claim_ready(*, limit):
            assert limit == 1
            at_claim.set()
            try:
                await release_claim.wait()
                return [claim(1)]
            finally:
                claim_finished.set()

        async def deliver(item):
            delivered.append(item)
            return PreparationReason.NOT_CLAIMED

        dispatch.claim_ready = claim_ready
        worker = ReminderWorker(
            dispatch, SimpleNamespace(deliver=deliver), batch_size=20, max_parallel=1, stopping=asyncio.Event(),
        )
        await worker.tick()
        await asyncio.wait_for(at_claim.wait(), 5)
        stopping = asyncio.create_task(worker.drain(timeout=0 if force else 2))
        await worker.stopping.wait()
        await worker.tick()
        if not force:
            assert not stopping.done()
            release_claim.set()
        await stopping
        assert claim_finished.is_set() and not delivered and not worker._active and worker._cycle is None

    asyncio.run(exercise())


@pytest.mark.parametrize("active", [False, True])
def test_runtime_drains_before_closing_transport_and_pool(monkeypatch, active, caplog):
    async def exercise():
        dispatch = Dispatch([claim(1)] if active else [])
        stopping = asyncio.Event()
        sending = asyncio.Event()
        finish_network = asyncio.Event()
        store_finished = asyncio.Event()
        events = []

        async def close():
            assert not active or store_finished.is_set()
            events.append("transport_closed")

        async def dispose():
            events.append("pool_closed")

        async def deliver(_):
            sending.set()
            await finish_network.wait()
            store_finished.set()
            events.append("stored")
            return PreparationReason.NOT_CLAIMED

        monkeypatch.setattr(runtime, "create_database", lambda _: SimpleNamespace(
            engine=SimpleNamespace(dispose=dispose), session_factory=object(),
        ))
        monkeypatch.setattr(runtime, "ReminderTelegramTransport", lambda _: SimpleNamespace(close=close))
        monkeypatch.setattr(runtime, "ReminderDispatch", lambda _: dispatch)
        monkeypatch.setattr(runtime, "ReminderDelivery", lambda *_: SimpleNamespace(deliver=deliver))
        process = asyncio.create_task(runtime.run_scheduler(settings(), stopping=stopping))
        if active:
            await asyncio.wait_for(sending.wait(), 5)
        else:
            await until(lambda: ("claim", 5) in dispatch.calls)
        stopping.set()
        finish_network.set()
        await asyncio.wait_for(process, 5)
        assert events == (["stored"] if active else []) + ["transport_closed", "pool_closed"]

    with caplog.at_level(logging.INFO):
        asyncio.run(exercise())
    assert "scheduler_started" in caplog.text and "scheduler_stopped" in caplog.text
