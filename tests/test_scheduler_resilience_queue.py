import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace

import pytest
from aiogram.exceptions import TelegramRetryAfter
from sqlalchemy import event
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.database.models import NotificationResult as Result, ReminderJobStatus as Status
from app.scheduler import build_scheduler
from app.services.reminder_delivery import ReminderDelivery
from app.services.reminder_dispatch import ReminderDispatch
from app.services.reminder_worker import ReminderWorker
from app.services.task_actions import TaskActionResult, TaskActionService
from test_reminder_delivery_postgresql import history
from test_reminder_dispatch_postgresql import MINUTE, SECOND, queued
from test_reminder_lifecycle_postgresql import jobs
from test_scheduler import settings, stop_apscheduler, until
from test_task_views_postgresql import NOW, USER, owners
from test_user_settings_postgresql import BOT


class DatabaseLink:
    """Pass PostgreSQL TCP through until the test cuts the connection."""

    def __init__(self, target_port):
        self.target_port = target_port
        self.online = True
        self.writers = set()
        self.handlers = set()

    def cut(self):
        self.online = False
        for writer in self.writers:
            writer.transport.abort()

    async def connect(self, reader, client):
        handler = asyncio.current_task()
        self.handlers.add(handler)
        self.writers.add(client)
        upstream = None
        pipes = []
        try:
            if not self.online:
                return
            response, upstream = await asyncio.open_connection("127.0.0.1", self.target_port)
            self.writers.add(upstream)
            if not self.online:
                return

            async def copy(source, destination):
                while chunk := await source.read(65536):
                    destination.write(chunk)
                    await destination.drain()

            pipes = [
                asyncio.create_task(copy(reader, upstream)),
                asyncio.create_task(copy(response, client)),
            ]
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for pipe in pipes:
                pipe.cancel()
            await asyncio.gather(*pipes, return_exceptions=True)
            closing = [writer for writer in (client, upstream) if writer is not None]
            for writer in closing:
                writer.close()
                self.writers.discard(writer)
            await asyncio.gather(*(writer.wait_closed() for writer in closing), return_exceptions=True)
            self.handlers.discard(handler)


@asynccontextmanager
async def proxied_sessions(url):
    link = DatabaseLink(url.port)
    server = await asyncio.start_server(link.connect, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    engine = create_async_engine(url.set(port=port), pool_pre_ping=True)
    try:
        yield link, engine, async_sessionmaker(engine, expire_on_commit=False)
    finally:
        server.close()
        link.cut()
        await server.wait_closed()
        await asyncio.gather(*link.handlers, return_exceptions=True)
        await engine.dispose()


@pytest.mark.parametrize(("stage", "stalled", "calls_while_offline"), [
    ("claim", Status.PENDING, 0),
    ("prepare", Status.CLAIMED, 0),
    ("response", Status.SENDING, 1),
    ("journal", Status.SENDING, 1),
])
def test_real_database_link_outage_and_recovery_without_restarting_scheduler(
    run_on_postgresql, monkeypatch, caplog, stage, stalled, calls_while_offline,
):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        await queued(sessions, owner)
        now = NOW
        calls = []
        failed_cycles = []
        loop = asyncio.get_running_loop()
        async with proxied_sessions(sessions.kw["bind"].url) as (link, engine, isolated):
            dispatch = ReminderDispatch(isolated, clock=lambda: now)
            recover = dispatch.recover_sending
            failures_observed = asyncio.Event()
            cut_once = False

            def disconnect():
                nonlocal cut_once
                if not cut_once:
                    cut_once = True
                    link.cut()

            if stage == "journal":
                def intercept(conn, cursor, statement, parameters, context, executemany):
                    if statement.startswith("INSERT INTO notification_logs"):
                        disconnect()

                event.listen(engine.sync_engine, "before_cursor_execute", intercept)
            else:
                name = {"claim": "claim_ready", "prepare": "prepare_send", "response": "finish_send"}[stage]
                operation = getattr(dispatch, name)

                async def disconnected(*args, **kwargs):
                    disconnect()
                    return await operation(*args, **kwargs)

                monkeypatch.setattr(dispatch, name, disconnected)

            async def recover_sending(*, limit):
                try:
                    return await recover(limit=limit)
                except Exception:
                    if not link.online:
                        failed_cycles.append(loop.time())
                        if len(failed_cycles) >= 3:
                            failures_observed.set()
                    raise

            async def sender(method, *, request_timeout):
                calls.append(method)
                return SimpleNamespace(message_id=800)

            monkeypatch.setattr(dispatch, "recover_sending", recover_sending)
            worker = ReminderWorker(
                dispatch, ReminderDelivery(dispatch, sender, clock=lambda: now),
                batch_size=20, max_parallel=1, stopping=asyncio.Event(),
            )
            scheduler = build_scheduler(worker, settings(scheduler_interval_seconds=0.2))
            scheduler.start()
            try:
                await asyncio.wait_for(failures_observed.wait(), 10)
                await until(lambda: not worker._active)
                assert failed_cycles[2] - failed_cycles[0] >= 0.22
                before, = await jobs(sessions)
                assert before.status is stalled
                assert len(calls) == calls_while_offline and await history(sessions) == []
                now += 60 * SECOND
                link.online = True
                expected = Status.DELIVERY_UNKNOWN if stalled is Status.SENDING else Status.SENT
                async with asyncio.timeout(10):
                    while (await jobs(sessions))[0].status is not expected:
                        await asyncio.sleep(0.02)
            finally:
                worker.stopping.set()
                scheduler.pause()
                await worker.drain(timeout=4)
                await stop_apscheduler(scheduler)
        assert len(calls) == 1
        log, = await history(sessions)
        final, = await jobs(sessions)
        assert final.attempt_count == log.attempt_number == 1 and final.claim_token is None
        assert log.result is (Result.DELIVERY_UNKNOWN if expected is Status.DELIVERY_UNKNOWN else Result.SENT)
        assert log.telegram_message_id == (800 if expected is Status.SENT else None)

    run_on_postgresql(exercise)
    assert "scheduler_cycle_failed" in caplog.text


@pytest.mark.parametrize(("kind", "condition", "expected", "api_calls"), [
    ("main", "last", Status.SENT, 1),
    ("main", "boundary", Status.FAILED, 0),
    ("before", "last", Status.SENT, 1),
    ("before", "boundary", Status.FAILED, 0),
    ("main", "after_claim", Status.FAILED, 0),
    ("before", "after_sending", Status.FAILED, 0),
    ("main", "retry_outside", Status.FAILED, 1),
])
def test_worker_checks_windows_at_every_boundary(run_on_postgresql, monkeypatch, kind, condition, expected, api_calls):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        is_main = kind == "main"
        due = NOW if is_main else NOW + MINUTE
        end = due + 60 * MINUTE if is_main else due
        await queued(sessions, owner, due, main=is_main, before=None if is_main else 1)
        now = end if condition == "boundary" else end - timedelta(microseconds=1)
        dispatch = ReminderDispatch(sessions, clock=lambda: now)
        calls = []

        async def sender(method, *, request_timeout):
            calls.append(method)
            if condition == "retry_outside":
                raise TelegramRetryAfter(method, "flood", retry_after=1)
            return SimpleNamespace(message_id=500)

        if condition in {"after_claim", "after_sending"}:
            operation = "claim_ready" if condition == "after_claim" else "prepare_send"
            original = getattr(dispatch, operation)

            async def advance(*args, **kwargs):
                nonlocal now
                report = await original(*args, **kwargs)
                now = end
                return report

            monkeypatch.setattr(dispatch, operation, advance)

        worker = ReminderWorker(
            dispatch, ReminderDelivery(dispatch, sender, clock=lambda: now),
            batch_size=20, max_parallel=1, stopping=asyncio.Event(),
        )
        await worker.tick()
        await until(lambda: worker._cycle is None and not worker._active)
        row, = await jobs(sessions)
        assert row.status is expected and row.claim_token is None and len(calls) == api_calls
        recorded = await history(sessions)
        assert len(recorded) == int(row.attempt_count > 0)
        if recorded:
            expected_result = {"last": Result.SENT, "after_sending": Result.FAILED, "retry_outside": Result.RETRY_AFTER}
            assert recorded[0].result is expected_result[condition]
        await worker.tick()
        await until(lambda: worker._cycle is None and not worker._active)
        after, = await jobs(sessions)
        assert after.updated_at == row.updated_at and len(calls) == api_calls
        await worker.drain(timeout=2)

    run_on_postgresql(exercise)


def test_task_changed_while_capacity_is_full_is_never_sent(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        first, cancelled, last = [await queued(sessions, owner) for _ in range(3)]
        started = asyncio.Event()
        release = asyncio.Event()
        calls = []
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW)

        async def sender(method, *, request_timeout):
            calls.append(int(method.text.splitlines()[0].rsplit("#", 1)[1]))
            started.set()
            await release.wait()
            return SimpleNamespace(message_id=123)

        worker = ReminderWorker(
            dispatch, ReminderDelivery(dispatch, sender, clock=lambda: NOW),
            batch_size=20, max_parallel=1, stopping=asyncio.Event(),
        )
        try:
            await worker.tick()
            await asyncio.wait_for(started.wait(), 5)
            await worker.tick()
            await until(lambda: worker._cycle is None)
            waiting = (await jobs(sessions))[1:]
            assert all(row.status is Status.PENDING and row.claim_token is None for row in waiting)
            service = TaskActionService(sessions, clock=lambda: NOW)
            result = await service.complete(bot_id=BOT, update_id=1, telegram_id=USER, task_id=cancelled)
            assert result is TaskActionResult.COMPLETED
            release.set()
            await until(lambda: not worker._active)
            await worker.tick()
            await until(lambda: worker._cycle is None and not worker._active)
        finally:
            release.set()
            await worker.drain(timeout=4)
        assert calls == [first, last]
        assert [row.status for row in await jobs(sessions)] == [Status.SENT, Status.CANCELLED, Status.SENT]
        assert len(await history(sessions)) == 2

    run_on_postgresql(exercise)
