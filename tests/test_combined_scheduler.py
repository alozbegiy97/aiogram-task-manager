import asyncio
from datetime import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from aiohttp import ClientSession

from app import scheduler as runtime
from app.config.settings import SchedulerSettings
from app.database.models import ReminderJobStatus as Status, SummaryPartStatus as Part, SummaryScheduleKind as Kind
from app.repositories.reminder_jobs import ReminderClaim
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch
from app.services.reminder_worker import ReminderWorker, SummaryQueue
from app.services.summary_delivery import SummaryDelivery
from app.services.summary_dispatch import SummaryClaim, SummaryDispatch, SummaryPreparationReason
from app.services.summary_recovery import SummaryRecovery
from app.services.summary_results import SummaryResults
from app.services.summary_scheduling import SummarySchedulingService
from test_reminder_dispatch_postgresql import queued
from test_scheduler import until
from test_summary_delivery_postgresql import Sender, scenario
from test_summary_scheduling_postgresql import jobs, parts, preferences, schedules, with_history
from test_task_views_postgresql import owners, task
from test_weekly_snapshots_postgresql import FRIDAY


@pytest.fixture(autouse=True)
def forbid_http(monkeypatch):
    async def forbidden(*args, **kwargs):
        pytest.fail("DEV-5D.3 scheduler tests prohibit live HTTP")

    monkeypatch.setattr(ClientSession, "_request", forbidden)


@pytest.mark.parametrize("parallel", [1, 5])
@pytest.mark.parametrize("summary_fault", [False, True])
def test_scheduler_persistent_fairness_shared_limit_and_isolation(parallel, summary_fault):
    async def exercise():
        executing = set()
        peaks = []
        releases = {}
        opened = []
        claim_limits = []
        operation_limits = []
        stopping = asyncio.Event()

        async def maintenance(*, limit, now=None):
            operation_limits.append(limit)
            return 0

        async def enqueue(*, limit, now):
            await maintenance(limit=limit, now=now)
            return SimpleNamespace(schedules=0)

        async def broken(*, limit):
            await maintenance(limit=limit)
            raise OSError("private payload")

        async def claim_for(summary, limit):
            claim_limits.append((summary, limit))
            if summary and summary_fault:
                raise OSError("secret")
            offset = len(releases)
            result = []
            for identifier in range(offset + 1, offset + limit + 1):
                releases[identifier] = asyncio.Event()
                item = SummaryClaim(identifier, 1, uuid4()) if summary else ReminderClaim(identifier, identifier, 1, uuid4())
                result.append(item)
            return result

        async def process(summary, item):
            executing.add(item.job_id)
            opened.append(summary)
            peaks.append(len(executing))
            await releases[item.job_id].wait()
            executing.remove(item.job_id)
            return SummaryPreparationReason.NOT_CLAIMED

        reminders = SimpleNamespace(
            recover_claimed=maintenance, recover_sending=maintenance,
            claim_ready=lambda limit: claim_for(False, limit),
        )
        summaries = SummaryQueue(
            SimpleNamespace(initialize_batch=maintenance, enqueue_due_batch=enqueue),
            SimpleNamespace(recover_sending=broken if summary_fault else maintenance, recover_claimed=maintenance),
            SimpleNamespace(claim_ready=lambda limit: claim_for(True, limit), prepare_send=lambda item: process(True, item)),
            None,
        )
        worker = ReminderWorker(reminders, SimpleNamespace(deliver=lambda item: process(False, item)),
                                batch_size=7, max_parallel=parallel, stopping=stopping, summaries=summaries)
        try:
            for cycle in range(3):
                await worker.tick()
                await until(lambda: worker._cycle is None and len(executing) == parallel)
                requests = len(claim_limits)
                for _ in range(8):
                    await worker.tick()
                await until(lambda: worker._cycle is None)
                assert len(claim_limits) == requests
                for e in releases.values():
                    e.set()
                await until(lambda: not worker._active)
        finally:
            await worker.drain(timeout=1)
        assert max(peaks) == parallel
        assert all(limit == 7 for limit in operation_limits)
        if summary_fault:
            assert opened == [False] * (parallel * 3)
        else:
            assert opened == [index % 2 == 0 for index in range(parallel * 3)]
            assert all(limit == 1 for _, limit in claim_limits)

    asyncio.run(exercise())


def test_two_workers_schedule_and_deliver_both_kinds_and_reminder_once(with_history):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await preferences(
            sessions, owner, morning_enabled=True, morning_days=[5], morning_time=time(9),
            weekly_enabled=True, weekly_day=5, weekly_time=time(9),
        )
        await queued(sessions, owner, due=FRIDAY)
        async with sessions.begin() as session:
            session.add(task(owner, "Я" * 8500, FRIDAY))
        clock = lambda: FRIDAY
        sender = Sender()

        def worker():
            dispatch = ReminderDispatch(sessions, clock=clock)
            summary = SummaryQueue(
                SummarySchedulingService(sessions), SummaryRecovery(sessions, clock=clock),
                SummaryDispatch(sessions, clock=clock), SummaryDelivery(SummaryResults(sessions, clock=clock), sender, clock=clock),
            )
            return ReminderWorker(dispatch, ReminderDelivery(dispatch, sender, clock=clock), batch_size=3,
                                  max_parallel=2, stopping=asyncio.Event(), summaries=summary, clock=clock)

        first, second = worker(), worker()
        try:
            for _ in range(10):
                await asyncio.gather(first.tick(), second.tick())
                await until(lambda: all(w._cycle is None and not w._active for w in (first, second)))
                current = await jobs(sessions)
                if len(current) == 2 and all(j.status is Status.SENT for j in current):
                    break
            assert {j.kind for j in current} == set(Kind)
            assert all(j.status is Status.SENT and j.part_count > 1 for j in current)
            assert all(item.initialized_at == FRIDAY for item in (await schedules(sessions, owner)).values())
            saved = await parts(sessions)
            assert all(part.status is Part.SENT and part.attempt_count == 1 for part in saved)
            assert len(sender.calls) == len(saved) + 1
            assert [call.text for call in sender.calls if call.text.startswith("⏰")] and sum(
                call.text.startswith("⏰") for call in sender.calls
            ) == 1
        finally:
            await asyncio.gather(first.drain(timeout=1), second.drain(timeout=1))

    with_history(exercise)


@pytest.mark.parametrize("pause_at", ["before_authorize", "after_authorize", "after_reserve", "http"])
def test_runtime_shutdown_does_not_start_new_post_and_orders_resource_closure(with_history, monkeypatch, pause_at):
    async def exercise(sessions):
        await scenario(sessions)
        entered = asyncio.Event()
        resume = asyncio.Event()
        stopping = asyncio.Event()
        events = []
        calls = []
        claim_count = 0
        clock = lambda: FRIDAY

        async def pause(where):
            if where == pause_at:
                entered.set()
                await resume.wait()

        class Transport:
            def __init__(self, token):
                pass

            async def __call__(self, method, *, request_timeout):
                assert not stopping.is_set()
                calls.append(method)
                await pause("http")
                events.append("http_done")
                return SimpleNamespace(message_id=777)

            async def close(self):
                if pause_at == "http":
                    assert events == ["http_done"]
                    assert (await jobs(sessions))[0].status is Status.SENT
                events.append("transport_close")

        class Dispatch(SummaryDispatch):
            async def claim_ready(self, **kwargs):
                nonlocal claim_count
                claim_count += 1
                assert not stopping.is_set()
                return await super().claim_ready(**kwargs)

            async def prepare_send(self, claim):
                await pause("before_authorize")
                if pause_at == "before_authorize" and stopping.is_set():
                    # Model an interrupted preparation before the authorization transaction opens.
                    raise asyncio.CancelledError()
                result = await super().prepare_send(claim)
                await pause("after_authorize")
                return result

        class Results(SummaryResults):
            async def reserve_request(self, permit):
                result = await super().reserve_request(permit)
                await pause("after_reserve")
                return result

        async def dispose():
            events.append("pool_close")

        monkeypatch.setattr(runtime, "create_database", lambda _: SimpleNamespace(
            engine=SimpleNamespace(dispose=dispose), session_factory=sessions,
        ))
        monkeypatch.setattr(runtime, "ReminderTelegramTransport", Transport)
        monkeypatch.setattr(runtime, "SummaryDispatch", lambda factory: Dispatch(factory, clock=clock))
        monkeypatch.setattr(runtime, "SummaryRecovery", lambda factory: SummaryRecovery(factory, clock=clock))
        monkeypatch.setattr(runtime, "SummaryResults", lambda factory: Results(factory, clock=clock))
        monkeypatch.setattr(runtime, "SummaryDelivery", lambda results, sender: SummaryDelivery(results, sender, clock=clock))
        monkeypatch.setattr(runtime, "ReminderWorker", lambda *args, **kwargs: ReminderWorker(*args, **kwargs, clock=clock))
        settings = SchedulerSettings(
            database_url="postgresql+asyncpg://test:test@127.0.0.1/test",
            telegram_bot_token="123456:dev5d3-test-only",
            scheduler_interval_seconds=0.1, scheduler_max_parallel=1,
        )
        run = asyncio.create_task(runtime.run_scheduler(settings, stopping=stopping))
        try:
            await asyncio.wait_for(entered.wait(), 15)
            stopping.set()
        finally:
            stopping.set()
            resume.set()
            await asyncio.wait_for(run, 15)
        assert claim_count == 1 and events[-2:] == ["transport_close", "pool_close"]
        job, = await jobs(sessions)
        if pause_at == "before_authorize":
            assert job.status is Status.CLAIMED and not await parts(sessions)
        else:
            part, = await parts(sessions)
            assert job.status is (Status.SENT if pause_at == "http" else Status.SENDING)
            assert (part.request_reserved_at is not None) == (pause_at in ("http", "after_reserve"))
        assert len(calls) == int(pause_at == "http")

    with_history(exercise)
