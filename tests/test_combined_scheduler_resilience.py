import asyncio
from datetime import time, timedelta
from types import SimpleNamespace

import pytest
from aiogram.exceptions import TelegramRetryAfter
from sqlalchemy import event, update

from app.config.reminders import SENDING_LEASE
from app.database.models import (
    NotificationResult as Result, ReminderJobStatus as Status, SummaryPartStatus as Part, SummaryJobPart,
    SummaryScheduleKind as Kind,
)
from app.repositories.summary_jobs import SummaryJobRepository
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch
from app.services.reminder_worker import ReminderWorker, SummaryQueue
from app.services.summary_dispatch import SummaryDispatch
from app.services.summary_recovery import SummaryRecovery
from app.services.summary_results import SummaryResults
from app.services.summary_scheduling import SummarySchedulingService
from app.services.user_settings import SummaryAction, SummaryKind, SummaryResult, UserSettingsService
from test_scheduler import until
from test_scheduler_resilience_queue import proxied_sessions
from test_summary_delivery_postgresql import SECOND, Scenario, scenario
from test_summary_scheduling_postgresql import TICK, jobs, parts, preferences, summary_change, with_history
from test_task_views_postgresql import owners
from test_weekly_snapshots_postgresql import FRIDAY


def make_worker(scenario, *, limit=1):
    sessions, clock, sender = scenario.sessions, scenario.clock, scenario.sender
    reminders = ReminderDispatch(sessions, clock=clock)
    queue = SummaryQueue(
        SummarySchedulingService(sessions), SummaryRecovery(sessions, clock=clock), scenario.dispatch, scenario.delivery,
    )
    return ReminderWorker(reminders, ReminderDelivery(reminders, sender, clock=clock),
                          summaries=queue, batch_size=4, max_parallel=limit,
                          stopping=asyncio.Event(), clock=clock)


async def tick(worker):
    await worker.tick()
    await until(lambda: worker._cycle is None and not worker._active)


@pytest.mark.parametrize(("stage", "stalled", "before_post", "final"), [
    ("claim", Status.PENDING, 0, Status.SENT),
    ("snapshot", Status.CLAIMED, 0, Status.SENT),
    ("authorize", Status.CLAIMED, 0, Status.SENT),
    ("before_reserve", Status.SENDING, 0, Status.DELIVERY_UNKNOWN),
    ("reserve_write", Status.SENDING, 0, Status.DELIVERY_UNKNOWN),
    ("response", Status.SENDING, 1, Status.DELIVERY_UNKNOWN),
    ("journal", Status.SENDING, 1, Status.DELIVERY_UNKNOWN),
    ("recovery", Status.SENDING, 0, Status.DELIVERY_UNKNOWN),
])
def test_real_tcp_disconnect_in_combined_scheduler(with_history, monkeypatch, stage, stalled, before_post, final):
    async def exercise(sessions):
        seeded = await scenario(sessions)
        initial = seeded.now
        if stage == "recovery":
            await seeded.authorize()
            initial += SENDING_LEASE
        async with proxied_sessions(sessions.kw["bind"].url) as (link, engine, proxied):
            s = Scenario(proxied, initial)
            worker = make_worker(s)
            cut = False

            def disconnect():
                nonlocal cut
                if not cut:
                    assert link.writers
                    cut = True
                    link.cut()

            if stage in ("reserve_write", "journal", "recovery"):
                def intercept(conn, cursor, statement, parameters, context, executemany):
                    if stage == "reserve_write":
                        match = statement.startswith("UPDATE summary_job_parts") and "request_reserved_at" in statement
                    else:
                        match = statement.startswith("INSERT INTO notification_logs")
                    if match:
                        disconnect()

                event.listen(engine.sync_engine, "before_cursor_execute", intercept)
            elif stage == "response":
                async def response(method):
                    disconnect()
                    return SimpleNamespace(message_id=777)

                s.sender.response = response
            else:
                target, name = {
                    "claim": (SummaryJobRepository, "ready_for_update"),
                    "snapshot": (s.dispatch.snapshots, "prepare"),
                    "authorize": (s.dispatch, "_authorize"),
                    "before_reserve": (s.results, "reserve_request"),
                }[stage]
                operation = getattr(target, name)

                async def interrupted(*args, **kwargs):
                    disconnect()
                    return await operation(*args, **kwargs)

                monkeypatch.setattr(target, name, interrupted)
            try:
                await tick(worker)
                assert cut and engine.pool.checkedout() == 0
                row, = await jobs(sessions)
                assert row.status is stalled and not await seeded.history()
                observed = await parts(sessions)
                if observed and stalled is Status.SENDING:
                    assert (observed[0].request_reserved_at is not None) == bool(before_post)
                assert len(s.sender.calls) == before_post
                link.online = True
                if stalled in (Status.SENDING, Status.CLAIMED):
                    s.now = row.claim_expires_at
                await tick(worker)
                assert (await jobs(sessions))[0].status is final
                assert len(s.sender.calls) == before_post + int(final is Status.SENT)
                entry, = await seeded.history()
                assert entry.result is (Result.SENT if final is Status.SENT else Result.DELIVERY_UNKNOWN)
                assert engine.pool.checkedout() == 0
            finally:
                await worker.drain(timeout=1)
                if stage in ("reserve_write", "journal", "recovery"):
                    event.remove(engine.sync_engine, "before_cursor_execute", intercept)

    with_history(exercise)


@pytest.mark.parametrize("kind", list(Kind))
@pytest.mark.parametrize(("edge", "post_count", "expected"), [
    ("last", 1, Status.SENT), ("exact", 0, Status.FAILED),
    ("before_reserve", 0, Status.FAILED), ("after_reserve", 0, Status.FAILED),
    ("short_lease", 0, Status.DELIVERY_UNKNOWN), ("retry_at_end", 1, Status.FAILED),
])
def test_combined_scheduler_respects_saved_time_boundaries(with_history, monkeypatch, kind, edge, post_count, expected):
    async def exercise(sessions):
        s = await scenario(sessions, kind=kind, near_end=edge != "short_lease")
        row, = await jobs(sessions)
        if edge == "last":
            s.now = row.expires_at - TICK
        if edge in ("exact", "before_reserve", "short_lease"):
            authorize = s.dispatch.prepare_send

            async def prepare(item):
                if edge == "exact":
                    s.now = row.expires_at
                grant = await authorize(item)
                if edge == "before_reserve":
                    s.now = row.expires_at
                if edge == "short_lease":
                    s.now = grant.claim_expires_at - timedelta(seconds=19)
                return grant

            monkeypatch.setattr(s.dispatch, "prepare_send", prepare)
        if edge == "after_reserve":
            reserve = s.results.reserve_request

            async def prepare(permit):
                result = await reserve(permit)
                s.now = row.expires_at
                return result

            monkeypatch.setattr(s.results, "reserve_request", prepare)
        if edge == "retry_at_end":
            async def reply(method):
                raise TelegramRetryAfter(method, "simulated", 1)

            s.sender.response = reply
        worker = make_worker(s)
        try:
            await tick(worker)
            assert (await jobs(sessions))[0].status is expected
            assert len(s.sender.calls) == post_count
            assert (await jobs(sessions))[0].expires_at == row.expires_at
            if edge == "retry_at_end":
                entry, = await s.history()
                assert entry.result is Result.RETRY_AFTER
        finally:
            await worker.drain(timeout=1)

    with_history(exercise)


@pytest.mark.parametrize("during_http", [False, True])
def test_combined_scheduler_settings_change_during_or_after_first_part(with_history, during_http):
    async def exercise(sessions):
        s = await scenario(sessions, long=True)
        settings = UserSettingsService(sessions, clock=s.clock)

        async def disable():
            result = await summary_change(settings, SummaryKind.WEEKLY, SummaryAction.DISABLE)
            assert result.result is SummaryResult.SAVED

        async def respond(method):
            if during_http:
                await disable()
            return SimpleNamespace(message_id=88)

        s.sender.response = respond
        worker = make_worker(s)
        try:
            await tick(worker)
            if not during_http:
                await disable()
            await tick(worker)
            row, = await jobs(sessions)
            sent, *rest = await parts(sessions)
            entry, = await s.history()
            assert row.status is Status.CANCELLED and sent.status is Part.SENT
            assert entry.telegram_message_id == 88 and all(part.status is Part.CANCELLED for part in rest)
            assert len(s.sender.calls) == 1
        finally:
            await worker.drain(timeout=1)

    with_history(exercise)


def test_corrupt_sending_does_not_fill_recovery_batch(with_history, caplog):
    async def exercise(sessions):
        for owner in await owners(sessions):
            await preferences(sessions, owner, weekly_enabled=True, weekly_day=5, weekly_time=time(9))
        plan = SummarySchedulingService(sessions)
        await plan.initialize_batch(now=FRIDAY)
        assert (await plan.enqueue_due_batch(now=FRIDAY)).created == 2
        s = Scenario(sessions, FRIDAY)
        claims = await s.dispatch.claim_ready(limit=2)
        broken, healthy = [await s.dispatch.prepare_send(claim) for claim in claims]
        async with sessions.begin() as session:
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.id == broken.part_id).values(status=Part.PENDING))
        s.now += SENDING_LEASE + SECOND
        recover = SummaryRecovery(sessions, clock=s.clock)
        assert await recover.recover_sending(limit=1) == 1
        assert await recover.recover_sending(limit=1) == 0
        entry, = await s.history()
        assert entry.summary_job_id == healthy.job_id and entry.result is Result.DELIVERY_UNKNOWN
        assert (await jobs(sessions))[0].status is Status.SENDING
        assert (await parts(sessions))[0].status is Part.PENDING and not s.sender.calls
        assert "summary_recovery_inconsistent_sending" not in caplog.text

    with_history(exercise)
