import asyncio
from dataclasses import replace
from datetime import time, timedelta
from types import SimpleNamespace

import pytest
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter, TelegramServerError
from sqlalchemy import event, select, text, update
from sqlalchemy.exc import DBAPIError

from app.config.reminders import MINIMUM_SENDING_LEASE, REQUEST_TIMEOUT_SECONDS
from app.database.models import (
    NotificationLog, NotificationResult as Result, ReminderJobStatus as Status,
    SummaryJob, SummaryJobPart, SummaryPartStatus as Part, SummaryScheduleKind as Kind,
)
from app.repositories.notification_logs import AttemptOutcome, DeliveryError, NotificationLogRepository
from app.repositories.summary_job_parts import SummaryJobPartRepository
from app.repositories.summary_schedules import SummaryScheduleRepository
from app.services.reminder_dispatch import SaveResult
from app.services.summary_delivery import SummaryDelivery
from app.services.summary_dispatch import SummaryDispatch, SummarySendPermit
from app.services.summary_results import ReservationResult, SummaryResults
from app.services.user_settings import SummaryAction, SummaryKind, SummaryResult, UserSettingsService, ZoneResult
from test_summary_dispatch_postgresql import seeded
from test_summary_scheduling_postgresql import jobs, parts, summary_change, with_history, zone_change
from test_task_views_postgresql import USER, task


SECOND = timedelta(seconds=1)
TICK = timedelta(microseconds=1)


class Sender:
    def __init__(self, response=None):
        self.calls = []
        self.response = response

    async def __call__(self, method, *, request_timeout):
        self.calls.append(method)
        assert method.parse_mode is None
        assert request_timeout == REQUEST_TIMEOUT_SECONDS
        if self.response is not None:
            return await self.response(method)
        return SimpleNamespace(message_id=len(self.calls))


class Scenario:
    def __init__(self, sessions, now):
        self.sessions = sessions
        self.now = now
        self.dispatch = SummaryDispatch(sessions, clock=self.clock)
        self.results = SummaryResults(sessions, clock=self.clock)
        self.sender = Sender()
        self.delivery = SummaryDelivery(self.results, self.sender, clock=self.clock)

    def clock(self):
        return self.now

    async def authorize(self):
        claim, = await self.dispatch.claim_ready()
        permit = await self.dispatch.prepare_send(claim)
        assert isinstance(permit, SummarySendPermit)
        return permit

    async def history(self):
        async with self.sessions() as session:
            return (await session.scalars(select(NotificationLog).order_by(NotificationLog.id))).all()


async def scenario(sessions, *, kind=Kind.WEEKLY, long=False, near_end=False):
    owner, job = await seeded(sessions, kind)
    if long:
        async with sessions.begin() as session:
            session.add(task(owner, "<>&_*🚀" * 4000, job.scheduled_at))
    return Scenario(sessions, job.expires_at - SECOND if near_end else job.scheduled_at)


@pytest.mark.parametrize("kind", list(Kind))
def test_one_part_delivers_plain_snapshot_and_replayed_permit_makes_no_post(with_history, kind):
    async def exercise(sessions):
        s = await scenario(sessions, kind=kind)
        permit = await s.authorize()
        assert permit.chat_id == USER
        assert (await s.delivery.deliver(permit)).save_result is SaveResult.SAVED
        assert await s.delivery.deliver(permit) is ReservationResult.STALE_PERMIT
        assert [(call.chat_id, call.text) for call in s.sender.calls] == [(USER, permit.body)]
        job, = await jobs(sessions)
        part, = await parts(sessions)
        row, = await s.history()
        assert job.status is Status.SENT and part.status is Part.SENT
        assert job.next_part_number is job.next_attempt_at is job.claim_token is job.sending_started_at is None
        assert part.request_reserved_at == part.sent_at == job.sent_at == s.now
        assert (row.summary_job_id, row.summary_job_part_id, row.user_id, row.attempt_number) == (
            job.id, part.id, job.user_id, 1,
        )
        assert row.notification_type.value == kind.value and row.reminder_job_id is None
        assert row.telegram_message_id == 1 and row.started_at == row.finished_at == s.now

    with_history(exercise)


@pytest.mark.parametrize("closed", [False, True])
def test_duplicate_permit_across_instances_during_http_does_not_mutate_or_send(with_history, closed):
    async def exercise(sessions):
        s = await scenario(sessions, near_end=True)
        permit = await s.authorize()
        in_http = asyncio.Event()
        respond = asyncio.Event()

        async def response(method):
            in_http.set()
            await respond.wait()
            return SimpleNamespace(message_id=50)

        s.sender.response = response
        first = asyncio.create_task(s.delivery.deliver(permit))
        other_sender = Sender()
        other = SummaryDelivery(SummaryResults(sessions, clock=s.clock), other_sender, clock=s.clock)
        try:
            await asyncio.wait_for(in_http.wait(), 10)
            if closed:
                s.now = permit.claim_expires_at
            assert await asyncio.wait_for(other.deliver(replace(permit)), 10) is ReservationResult.ALREADY_RESERVED
            row, = await jobs(sessions)
            part, = await parts(sessions)
            assert (row.status, row.claim_token, part.status) == (Status.SENDING, permit.claim_token, Part.SENDING)
            assert part.request_reserved_at == permit.sending_started_at
            assert not await s.history()
        finally:
            respond.set()
            assert (await asyncio.wait_for(first, 10)).result is Result.SENT
        assert len(s.sender.calls) == 1 and not other_sender.calls and len(await s.history()) == 1

    with_history(exercise)


def test_next_part_and_retry_after_use_separate_permits_and_total_attempts_exceed_three(with_history):
    async def exercise(sessions):
        s = await scenario(sessions, long=True)
        first = await s.authorize()
        assert first.part_count > 3
        await s.delivery.deliver(first)
        second = await s.authorize()
        assert second.part_number == 2

        async def limited(method):
            raise TelegramRetryAfter(method, "private payload", 3700)

        s.sender.response = limited
        assert (await s.delivery.deliver(second)).result is Result.RETRY_AFTER
        row, = await jobs(sessions)
        assert row.next_part_number == 2 and row.next_attempt_at == s.now + timedelta(seconds=3700)
        current = (await parts(sessions))[1]
        assert current.request_reserved_at is None and current.attempt_count == 1 and current.status is Part.PENDING
        assert await s.dispatch.claim_ready() == []
        s.now = row.next_attempt_at
        retry = await s.authorize()
        assert retry.part_id == second.part_id and retry.attempt_number == 2
        assert retry.claim_token != second.claim_token
        assert await s.delivery.deliver(second) is ReservationResult.STALE_PERMIT
        s.sender.response = None
        for number in range(2, first.part_count + 1):
            permit = retry if number == 2 else await s.authorize()
            assert permit.part_number == number
            await s.delivery.deliver(permit)
        row, = await jobs(sessions)
        assert row.status is Status.SENT and row.attempt_count == first.part_count + 1
        assert len(s.sender.calls) == len(await s.history()) == row.attempt_count
        assert all(part.status is Part.SENT and part.request_reserved_at for part in await parts(sessions))

    with_history(exercise)


@pytest.mark.parametrize("case", ["exhausted", "exact_window", "failed", "unknown"])
def test_retry_stops_or_error_ends_partially_delivered_release(with_history, case):
    async def exercise(sessions):
        s = await scenario(sessions, long=True)
        first = await s.authorize()
        await s.delivery.deliver(first)
        second = await s.authorize()

        async def response(method):
            if case == "failed":
                raise TelegramForbiddenError(method, "secret user and token")
            if case == "unknown":
                raise TelegramServerError(method, "secret body")
            delay = int((second.expires_at - s.now).total_seconds()) if case == "exact_window" else 1
            raise TelegramRetryAfter(method, "secret api data", delay)

        s.sender.response = response
        outcome = await s.delivery.deliver(second)
        assert len(s.sender.calls) == 2
        if case == "exhausted":
            for attempt in (2, 3):
                s.now += SECOND
                permit = await s.authorize()
                assert permit.attempt_number == attempt and permit.part_id == second.part_id
                outcome = await s.delivery.deliver(permit)
            assert len(s.sender.calls) == 4
        assert await s.dispatch.claim_ready() == []
        row, = await jobs(sessions)
        previous, current, *rest = await parts(sessions)
        assert previous.status is Part.SENT and previous.request_reserved_at
        assert current.request_reserved_at and all(part.status is Part.CANCELLED for part in rest)
        assert row.status is (Status.DELIVERY_UNKNOWN if case == "unknown" else Status.FAILED)
        assert current.status is (Part.DELIVERY_UNKNOWN if case == "unknown" else Part.FAILED)
        assert outcome.result is {"failed": Result.FAILED, "unknown": Result.DELIVERY_UNKNOWN}.get(case, Result.RETRY_AFTER)
        logs = await s.history()
        assert len(logs) == len(s.sender.calls) and logs[0].telegram_message_id == 1
        assert all("secret" not in (log.error_message or "") for log in logs)

    with_history(exercise)


@pytest.mark.parametrize("change", ["disable", "time", "day", "zone", "last", "reenable", "retry"])
def test_settings_change_after_reservation_preserves_current_outcome(with_history, change):
    async def exercise(sessions):
        s = await scenario(sessions, long=change != "last")
        permit = await s.authorize()

        async def response(method):
            service = UserSettingsService(sessions, clock=s.clock)
            if change == "zone":
                assert await zone_change(service, "Asia/Tashkent") is ZoneResult.SAVED
            else:
                value = {"time": time(10), "day": (6,)}.get(change, SummaryAction.DISABLE)
                assert (await summary_change(service, SummaryKind.WEEKLY, value)).result is SummaryResult.SAVED
                if change == "reenable":
                    assert (await summary_change(
                        service, SummaryKind.WEEKLY, SummaryAction.ENABLE, update_id=77,
                    )).result is SummaryResult.SAVED
            if change == "retry":
                raise TelegramRetryAfter(method, "confirmed", 1)
            return SimpleNamespace(message_id=9)

        s.sender.response = response
        report = await s.delivery.deliver(permit)
        row, = await jobs(sessions)
        current, *rest = await parts(sessions)
        saved, = await s.history()
        assert row.status is (Status.SENT if change == "last" else Status.CANCELLED)
        assert current.status is (Part.FAILED if change == "retry" else Part.SENT)
        assert current.request_reserved_at == s.now and all(part.status is Part.CANCELLED for part in rest)
        assert saved.result is report.result is (Result.RETRY_AFTER if change == "retry" else Result.SENT)
        assert len(s.sender.calls) == 1 and await s.dispatch.claim_ready() == []

    with_history(exercise)


@pytest.mark.parametrize("case", ["closed_before", "closed_after", "lease_after", "stopped_after", "closed_under_lock", "clock_reversed_after"])
def test_zero_posts_when_preflight_fails_or_process_stops(with_history, monkeypatch, case):
    async def exercise(sessions):
        s = await scenario(sessions, near_end="closed" in case)
        permit = await s.authorize()
        previous = s.results.reserve_request
        if case in ("closed_before", "closed_under_lock"):
            if case == "closed_before":
                s.now = permit.expires_at
            else:
                from app.database.models import UserSettings
                from app.repositories.summary_schedules import SummaryScheduleRepository

                attempted = asyncio.Event()
                lock = SummaryScheduleRepository.lock_settings

                async def observe(repo, user_id):
                    attempted.set()
                    return await lock(repo, user_id)

                monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", observe)
                async with sessions.begin() as holder:
                    await holder.scalar(select(UserSettings).where(UserSettings.user_id == permit.user_id).with_for_update())
                    pending = asyncio.create_task(s.delivery.deliver(permit))
                    await asyncio.wait_for(attempted.wait(), 10)
                    s.now = permit.expires_at
                report = await asyncio.wait_for(pending, 10)
                assert report.result is Result.FAILED
        else:
            async def after_commit(value):
                result = await previous(value)
                assert result is ReservationResult.RESERVED
                if case == "stopped_after":
                    raise asyncio.CancelledError()
                if case == "closed_after":
                    s.now = permit.expires_at
                elif case == "clock_reversed_after":
                    s.now = permit.sending_started_at - TICK
                else:
                    s.now = permit.claim_expires_at - MINIMUM_SENDING_LEASE + TICK
                return result

            monkeypatch.setattr(s.results, "reserve_request", after_commit)
        if case == "stopped_after":
            with pytest.raises(asyncio.CancelledError):
                await s.delivery.deliver(permit)
            other = SummaryDelivery(SummaryResults(sessions, clock=s.clock), s.sender, clock=s.clock)
            assert await other.deliver(permit) is ReservationResult.ALREADY_RESERVED
            assert not await s.history()
        elif case != "closed_under_lock":
            report = await s.delivery.deliver(permit)
            assert report.result is (Result.DELIVERY_UNKNOWN if case == "lease_after" else Result.FAILED)
        part, = await parts(sessions)
        assert (part.request_reserved_at is None) == (case in ("closed_before", "closed_under_lock"))
        assert not s.sender.calls
        if case != "stopped_after":
            log, = await s.history()
            assert log.telegram_message_id is None

    with_history(exercise)


@pytest.mark.parametrize("stage", ["reserve_rollback", "reserve_ack", "save_rollback", "save_ack", "save_exhausted"])
def test_commit_faults_return_connections_and_never_repost(with_history, stage):
    async def exercise(sessions):
        s = await scenario(sessions)
        permit = await s.authorize()
        remaining = 2 if stage == "save_exhausted" else 1
        checked_out = set()

        def checkout(conn, record, proxy):
            checked_out.add(record)

        def checkin(conn, record):
            checked_out.remove(record)

        def before_commit(session):
            nonlocal remaining
            reserving = any(isinstance(part, SummaryJobPart) and part.request_reserved_at and part.status is Part.SENDING
                            for part in session.dirty)
            saving = any(isinstance(log, NotificationLog) for log in session.new)
            if remaining and (reserving if stage.startswith("reserve") else saving):
                remaining -= 1
                if stage.endswith("_ack"):
                    session.info["lost"] = True
                elif stage == "reserve_rollback":
                    session.flush()
                    session.execute(text("SELECT 1 / 0"))
                else:
                    session.flush()
                    raise OSError("injected database disconnect")

        def after_commit(session):
            if session.info.pop("lost", False):
                raise OSError("injected lost commit acknowledgement")

        pool = sessions.kw["bind"].sync_engine.pool
        target = sessions.class_.sync_session_class
        listeners = [(pool, "checkout", checkout), (pool, "checkin", checkin),
                     (target, "before_commit", before_commit), (target, "after_commit", after_commit)]
        for args in listeners:
            event.listen(*args)
        try:
            if stage in ("reserve_rollback", "reserve_ack", "save_exhausted"):
                with pytest.raises(DBAPIError if stage == "reserve_rollback" else OSError):
                    await s.delivery.deliver(permit)
            else:
                result = await s.delivery.deliver(permit)
                assert result.save_result is (SaveResult.ALREADY_SAVED if stage == "save_ack" else SaveResult.SAVED)
            assert not checked_out and remaining == 0
        finally:
            for args in listeners:
                event.remove(*args)
        row, = await jobs(sessions)
        part, = await parts(sessions)
        assert len(s.sender.calls) == int(stage.startswith("save"))
        assert len(await s.history()) == int(stage in ("save_ack", "save_rollback"))
        assert (part.request_reserved_at is None) == (stage == "reserve_rollback")
        if stage in ("reserve_ack", "save_exhausted"):
            assert row.status is Status.SENDING
            assert await s.delivery.deliver(permit) is ReservationResult.ALREADY_RESERVED
            assert len(s.sender.calls) == int(stage.startswith("save"))

    with_history(exercise)


def test_stale_and_late_results_and_concurrent_result_saves(with_history):
    async def exercise(sessions):
        s = await scenario(sessions)
        permit = await s.authorize()
        sent = AttemptOutcome(Result.SENT, message_id=42)
        for altered in (replace(permit, claim_token=replace_token()), replace(permit, attempt_number=2)):
            assert await s.delivery.deliver(altered) is ReservationResult.STALE_PERMIT
        assert await s.results.reserve_request(permit) is ReservationResult.RESERVED
        concurrent = SummaryResults(sessions, clock=s.clock)
        results = await asyncio.gather(
            s.results.finish_send(permit, sent, observed_at=s.now),
            concurrent.finish_send(permit, sent, observed_at=s.now),
        )
        assert set(results) == {SaveResult.SAVED, SaveResult.ALREADY_SAVED}
        late = AttemptOutcome(Result.DELIVERY_UNKNOWN, DeliveryError.LEASE_EXPIRED)
        assert await s.results.finish_send(permit, late, observed_at=s.now) is SaveResult.SUPERSEDED
        log, = await s.history()
        assert log.telegram_message_id == 42 and not s.sender.calls

    with_history(exercise)


def replace_token():
    from uuid import uuid4

    return uuid4()

def test_two_transactions_race_before_reserving_same_permit(with_history, monkeypatch):
    async def exercise(sessions):
        s = await scenario(sessions)
        permit = await s.authorize()
        first_locked = asyncio.Event()
        both_started = asyncio.Event()
        connections = set()
        second_observed = asyncio.Event()
        lock_parts = SummaryJobPartRepository.lock_for_jobs
        lock_settings = SummaryScheduleRepository.lock_settings

        async def observe(repo, user_id):
            pid = await repo.session.scalar(text("SELECT pg_backend_pid()"))
            connections.add(pid)
            if len(connections) == 2:
                both_started.set()
            return await lock_settings(repo, user_id)

        async def pause(repo, ids):
            rows = await lock_parts(repo, ids)
            if not first_locked.is_set():
                first_locked.set()
                await both_started.wait()
            return rows

        async def respond(method):
            await second_observed.wait()
            return SimpleNamespace(message_id=80)

        monkeypatch.setattr(SummaryJobPartRepository, "lock_for_jobs", pause)
        monkeypatch.setattr(SummaryScheduleRepository, "lock_settings", observe)
        s.sender.response = respond
        other_sender = Sender()
        other = SummaryDelivery(SummaryResults(sessions, clock=s.clock), other_sender, clock=s.clock)

        async def second():
            await first_locked.wait()
            result = await other.deliver(permit)
            second_observed.set()
            return result

        first, duplicate = await asyncio.wait_for(asyncio.gather(s.delivery.deliver(permit), second()), 20)
        assert first.result is Result.SENT and duplicate is ReservationResult.ALREADY_RESERVED
        assert len(connections) >= 2 and len(s.sender.calls) == 1 and not other_sender.calls
        assert len(await s.history()) == 1

    with_history(exercise)


def test_ledger_insert_error_rolls_back_result_and_preserves_reservation(with_history, monkeypatch):
    async def exercise(sessions):
        s = await scenario(sessions, long=True)
        permit = await s.authorize()
        add = NotificationLogRepository.add_summary

        def invalid_log(repo, job, part, outcome, **kwargs):
            outcome = replace(outcome, message_id=-1)
            add(repo, job, part, outcome, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(NotificationLogRepository, "add_summary", invalid_log)
            with pytest.raises(DBAPIError, match="ck_notification_logs_result_payload"):
                await s.delivery.deliver(permit)
        job, = await jobs(sessions)
        current, *rest = await parts(sessions)
        assert job.status is Status.SENDING and current.status is Part.SENDING
        assert current.request_reserved_at is not None and all(part.status is Part.PENDING for part in rest)
        assert len(s.sender.calls) == 1 and not await s.history()
        assert await s.delivery.deliver(permit) is ReservationResult.ALREADY_RESERVED
        assert len(s.sender.calls) == 1

    with_history(exercise)


def test_recovery_result_wins_before_late_success(with_history):
    async def exercise(sessions):
        s = await scenario(sessions, long=True)
        permit = await s.authorize()

        async def late_response(method):
            s.now = permit.claim_expires_at
            recovery = AttemptOutcome(Result.DELIVERY_UNKNOWN, DeliveryError.LEASE_EXPIRED)
            # Stand-in for the future recovery worker's already-committed outcome.
            other = SummaryResults(sessions, clock=s.clock)
            assert await other.finish_send(permit, recovery, observed_at=s.now) is SaveResult.SAVED
            return SimpleNamespace(message_id=80)

        s.sender.response = late_response
        result = await s.delivery.deliver(permit)
        assert result.save_result is SaveResult.SUPERSEDED and len(s.sender.calls) == 1
        log, = await s.history()
        job, = await jobs(sessions)
        current, *rest = await parts(sessions)
        assert log.result is Result.DELIVERY_UNKNOWN and log.telegram_message_id is None
        assert job.status is Status.DELIVERY_UNKNOWN and current.status is Part.DELIVERY_UNKNOWN
        assert all(part.status is Part.CANCELLED for part in rest)

    with_history(exercise)
