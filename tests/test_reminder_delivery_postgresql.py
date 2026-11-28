import asyncio
from dataclasses import replace
from types import SimpleNamespace
from uuid import uuid4

import pytest
from aiogram import exceptions
from sqlalchemy import delete, event, insert, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError

from app.database.models import NotificationLog, NotificationResult as Result, ReminderJob, ReminderJobStatus as Status
from app.database.models import Task, UserSettings
from app.repositories.notification_logs import AttemptOutcome, DeliveryError, NotificationLogRepository
from app.repositories.reminder_jobs import ReminderJobRepository
from app.services.reminder_delivery import DeliveryReport, REQUEST_TIMEOUT_SECONDS, ReminderDelivery
from app.services.reminder_dispatch import MAX_ATTEMPTS, SENDING_LEASE, PreparationReason, ReminderDispatch, SaveResult
from app.services.task_actions import TaskActionResult, TaskActionService
from app.services.task_move import MoveFinished, TaskMoveService
from test_reminder_dispatch_postgresql import MINUTE, SECOND, lock_job, queued
from test_reminder_lifecycle_postgresql import jobs
from test_task_views_postgresql import NOW, USER, owners
from test_user_settings_postgresql import BOT


class Sender:
    def __init__(self, answer=None):
        self.answer = answer
        self.calls = []

    async def __call__(self, method, *, request_timeout):
        self.calls.append(method)
        assert request_timeout == REQUEST_TIMEOUT_SECONDS
        if self.answer is not None:
            return await self.answer(method)
        return SimpleNamespace(message_id=123)


async def history(sessions):
    async with sessions() as session:
        return (await session.scalars(select(NotificationLog).order_by(NotificationLog.id))).all()


async def setup_attempt(sessions, *, early=False):
    owner, other = await owners(sessions)
    due = NOW + MINUTE if early else NOW
    task_id = await queued(sessions, owner, due, main=not early, before=1 if early else None)
    dispatch = ReminderDispatch(sessions, clock=lambda: NOW)
    claim, = await dispatch.claim_ready()
    return dispatch, claim, task_id, owner, other


@pytest.mark.parametrize("early", [False, True])
def test_delivery_to_owner_uses_current_zone_and_plain_text_outside_transaction(run_on_postgresql, early):
    async def exercise(sessions):
        dispatch, claim, task_id, owner, _ = await setup_attempt(sessions, early=early)
        assert await history(sessions) == []
        title = "<b>&_[пример](link)</b> " + "😀" * 5000
        async with sessions.begin() as session:
            await session.execute(update(Task).where(Task.id == task_id).values(title=title))
            await session.execute(update(UserSettings).where(UserSettings.user_id == owner).values(
                timezone="America/New_York",
            ))

        async def verify_transaction(method):
            async with sessions.begin() as session:
                assert await session.scalar(text(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    "AND state = 'idle in transaction'"
                )) == 0
                row = await lock_job(session, claim.job_id)
                assert row.status is Status.SENDING and row.attempt_count == 1
            assert method.chat_id == USER and method.parse_mode is None
            assert "<b>&_[пример](link)</b>" in method.text and "…" in method.text
            assert len(method.text.encode("utf-16-le")) // 2 <= 4096
            heading = "Приближается срок задачи" if early else "Наступил срок задачи"
            assert f"{heading} #{task_id}" in method.text
            assert f"24.11.2026 в 05:0{int(early)} (America/New_York)" in method.text
            return SimpleNamespace(message_id=987)

        sender = Sender(verify_transaction)
        service = ReminderDelivery(dispatch, sender, clock=lambda: NOW)
        assert await service.deliver(claim) == DeliveryReport(Result.SENT, SaveResult.SAVED)
        assert await service.deliver(claim) is PreparationReason.NOT_CLAIMED
        assert len(sender.calls) == 1
        log, = await history(sessions)
        row, = await jobs(sessions)
        assert row.status is Status.SENT and row.sent_at == row.finished_at == NOW
        assert row.claim_token is row.claimed_at is row.claim_expires_at is None
        assert log.result is Result.SENT and log.telegram_message_id == 987
        assert log.notification_type.value == ("before" if early else "main")
        assert (log.user_id, log.reminder_job_id, log.attempt_number) == (owner, row.id, 1)
        assert log.started_at == log.finished_at == NOW and log.error_code is log.error_message is None

    run_on_postgresql(exercise)


@pytest.mark.parametrize(("exception", "result", "code"), [
    (exceptions.TelegramBadRequest, Result.FAILED, DeliveryError.BAD_REQUEST),
    (exceptions.TelegramForbiddenError, Result.FAILED, DeliveryError.FORBIDDEN),
    (exceptions.TelegramUnauthorizedError, Result.FAILED, DeliveryError.UNAUTHORIZED),
    (exceptions.TelegramNotFound, Result.FAILED, DeliveryError.NOT_FOUND),
    (exceptions.TelegramConflictError, Result.FAILED, DeliveryError.CONFLICT),
    (exceptions.TelegramEntityTooLarge, Result.FAILED, DeliveryError.ENTITY_TOO_LARGE),
    (exceptions.TelegramNetworkError, Result.DELIVERY_UNKNOWN, DeliveryError.NETWORK),
    (exceptions.TelegramServerError, Result.DELIVERY_UNKNOWN, DeliveryError.SERVER),
    (exceptions.RestartingTelegram, Result.DELIVERY_UNKNOWN, DeliveryError.SERVER),
    (exceptions.TelegramAPIError, Result.DELIVERY_UNKNOWN, DeliveryError.API_ERROR),
    (exceptions.ClientDecodeError, Result.DELIVERY_UNKNOWN, DeliveryError.INVALID_RESPONSE),
    (TimeoutError, Result.DELIVERY_UNKNOWN, DeliveryError.TIMEOUT),
    (OSError, Result.DELIVERY_UNKNOWN, DeliveryError.NETWORK),
])
def test_classifies_one_api_call_and_records_only_safe_diagnostics(run_on_postgresql, exception, result, code):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions)
        secret = "mock-sensitive-response"

        async def reply(method):
            if issubclass(exception, exceptions.TelegramAPIError):
                raise exception(method=method, message=secret)
            if exception is exceptions.ClientDecodeError:
                raise exception(secret, ValueError(secret), secret)
            raise exception(secret)

        sender = Sender(reply)
        delivery = ReminderDelivery(dispatch, sender, clock=lambda: NOW)
        assert await delivery.deliver(claim) == DeliveryReport(result, SaveResult.SAVED)
        row, = await jobs(sessions)
        log, = await history(sessions)
        assert row.status.value == result.value and row.last_error == code
        assert log.result is result and log.error_code == code and secret not in log.error_message
        assert row.claim_token is None and row.next_attempt_at is None
        assert await delivery.deliver(claim) is PreparationReason.NOT_CLAIMED
        assert await dispatch.claim_ready() == [] and len(sender.calls) == 1

    run_on_postgresql(exercise)


@pytest.mark.parametrize(("early", "delay", "pending"), [
    (False, 10, True), (False, 3600, False), (False, 3700, False),
    (True, 59, True), (True, 60, False), (True, 61, False),
])
def test_retry_after_window(run_on_postgresql, early, delay, pending):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions, early=early)

        async def reply(method):
            raise exceptions.TelegramRetryAfter(method, "flood", delay)

        sender = Sender(reply)
        service = ReminderDelivery(dispatch, sender, clock=lambda: NOW)
        assert await service.deliver(claim) == DeliveryReport(Result.RETRY_AFTER, SaveResult.SAVED)
        row, = await jobs(sessions)
        assert row.status is (Status.PENDING if pending else Status.FAILED)
        assert row.next_attempt_at == (NOW + delay * SECOND if pending else None)
        assert row.last_error == ("telegram_retry_after" if pending else "expired")
        assert row.claim_token is None and row.attempt_count == 1
        assert row.sending_started_at == (None if pending else NOW)
        log, = await history(sessions)
        assert log.result is Result.RETRY_AFTER and log.started_at == log.finished_at == NOW
        assert len(sender.calls) == 1 and await dispatch.claim_ready() == []

    run_on_postgresql(exercise)


def test_retry_after_stops_at_three_started_attempts(run_on_postgresql):
    async def exercise(sessions):
        _, claim, *_ = await setup_attempt(sessions)
        now = NOW
        dispatch = ReminderDispatch(sessions, clock=lambda: now)

        async def reply(method):
            raise exceptions.TelegramRetryAfter(method, "flood", 1)

        sender = Sender(reply)
        service = ReminderDelivery(dispatch, sender, clock=lambda: now)
        for attempt in range(1, MAX_ATTEMPTS + 1):
            if attempt > 1:
                claim, = await dispatch.claim_ready()
            assert (await service.deliver(claim)).result is Result.RETRY_AFTER
            now += SECOND
        row, = await jobs(sessions)
        assert row.status is Status.FAILED and row.last_error == "attempts_exhausted"
        assert [log.attempt_number for log in await history(sessions)] == [1, 2, 3]
        assert len(sender.calls) == 3 and await dispatch.claim_ready() == []

    run_on_postgresql(exercise)


@pytest.mark.parametrize("operation", ["move", "done", "delete"])
def test_retry_after_does_not_resurrect_task_changed_during_request(run_on_postgresql, operation):
    async def exercise(sessions):
        dispatch, claim, task_id, *_ = await setup_attempt(sessions)

        async def reply(method):
            actions = TaskActionService(sessions, clock=lambda: NOW)
            keys = {"bot_id": BOT, "telegram_id": USER, "task_id": task_id}
            if operation == "move":
                move = TaskMoveService(sessions, clock=lambda: NOW)
                assert isinstance(await move.move(**keys, update_id=1, deadline="завтра в 10:00"), MoveFinished)
            elif operation == "done":
                assert await actions.complete(**keys, update_id=1) is TaskActionResult.COMPLETED
            else:
                token, _ = await actions.prepare_delete(**keys)
                action, _ = await actions.confirm_delete(bot_id=BOT, telegram_id=USER, update_id=1, token=token)
                assert action is TaskActionResult.DELETED
            raise exceptions.TelegramRetryAfter(method, "flood", 1)

        sender = Sender(reply)
        result = await ReminderDelivery(dispatch, sender, clock=lambda: NOW).deliver(claim)
        assert result == DeliveryReport(Result.RETRY_AFTER, SaveResult.SAVED)
        old = (await jobs(sessions))[0]
        assert old.status is Status.FAILED and old.next_attempt_at is None
        assert old.last_error == {"move": "task_rescheduled", "done": "task_completed", "delete": "task_deleted"}[
            operation
        ]
        assert len(sender.calls) == 1 and len(await history(sessions)) == 1

    run_on_postgresql(exercise)


def test_low_lease_and_uncommitted_sending_make_no_api_calls(run_on_postgresql):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions)
        sender = Sender()
        delivery = ReminderDelivery(dispatch, sender, clock=lambda: NOW + 41 * SECOND)
        target = sessions.class_.sync_session_class

        def fail_prepare(session):
            session.flush()
            session.execute(text("SELECT 1 / 0"))

        event.listen(target, "before_commit", fail_prepare)
        try:
            with pytest.raises(DBAPIError):
                await delivery.deliver(claim)
        finally:
            event.remove(target, "before_commit", fail_prepare)
        assert not sender.calls and await history(sessions) == []
        row, = await jobs(sessions)
        assert row.status is Status.CLAIMED and row.attempt_count == 0
        assert await delivery.deliver(claim) == DeliveryReport(Result.DELIVERY_UNKNOWN, SaveResult.SAVED)
        log, = await history(sessions)
        assert log.error_code == "insufficient_sending_lease" and not sender.calls

    run_on_postgresql(exercise)


def test_early_window_that_closes_after_preparation_makes_no_api_call(run_on_postgresql):
    async def exercise(sessions):
        _, claim, *_ = await setup_attempt(sessions, early=True)
        dispatch = ReminderDispatch(sessions, clock=lambda: NOW + 59 * SECOND)
        # Renew the fixture's claim shortly before the sending window ends.
        recovery = ReminderDispatch(sessions, clock=lambda: NOW + 30 * SECOND)
        assert await recovery.recover_claimed() == 1
        fresh, = await dispatch.claim_ready()
        assert fresh.job_id == claim.job_id
        sender = Sender()
        result = await ReminderDelivery(dispatch, sender, clock=lambda: NOW + MINUTE).deliver(fresh)
        assert result == DeliveryReport(Result.FAILED, SaveResult.SAVED)
        log, = await history(sessions)
        assert log.error_code == "window_expired_before_request" and not sender.calls

    run_on_postgresql(exercise)


@pytest.mark.parametrize("failure", ["rollback_once", "commit_response_lost", "both_unavailable"])
def test_persistence_retry_never_reinvokes_telegram(run_on_postgresql, monkeypatch, failure):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions)
        finish = dispatch.finish_send
        store_calls = 0
        target = sessions.class_.sync_session_class

        def disconnect_before_commit(session):
            session.flush()
            raise OperationalError(None, None, OSError("simulated database outage"), connection_invalidated=True)

        async def interrupted(*args, **kwargs):
            nonlocal store_calls
            store_calls += 1
            if failure == "commit_response_lost" and store_calls == 1:
                assert await finish(*args, **kwargs) is SaveResult.SAVED
                raise OperationalError(None, None, OSError("lost COMMIT reply"), connection_invalidated=True)
            if failure == "both_unavailable" or (failure == "rollback_once" and store_calls == 1):
                event.listen(target, "before_commit", disconnect_before_commit)
                try:
                    return await finish(*args, **kwargs)
                finally:
                    event.remove(target, "before_commit", disconnect_before_commit)
            return await finish(*args, **kwargs)

        monkeypatch.setattr(dispatch, "finish_send", interrupted)
        sender = Sender()
        report = await ReminderDelivery(dispatch, sender, clock=lambda: NOW).deliver(claim)
        assert len(sender.calls) == 1 and store_calls == 2
        if failure == "both_unavailable":
            assert report.save_result is SaveResult.DEFERRED and await history(sessions) == []
            assert (await jobs(sessions))[0].status is Status.SENDING
            restarted = ReminderDispatch(sessions, clock=lambda: NOW + SENDING_LEASE)
            assert await restarted.recover_sending() == 1
            log, = await history(sessions)
            assert log.result is Result.DELIVERY_UNKNOWN and await restarted.claim_ready() == []
        else:
            expected = SaveResult.ALREADY_SAVED if failure == "commit_response_lost" else SaveResult.SAVED
            assert report == DeliveryReport(Result.SENT, expected)
            log, = await history(sessions)
            assert log.telegram_message_id == 123 and (await jobs(sessions))[0].status is Status.SENT
        assert len(sender.calls) == 1

    run_on_postgresql(exercise)


@pytest.mark.parametrize("winner", ["result", "recovery"])
def test_recovery_and_telegram_result_in_both_commit_orders(run_on_postgresql, monkeypatch, winner):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions)
        now = NOW
        dispatch.clock = lambda: now
        request_started = asyncio.Event()
        release_response = asyncio.Event()
        result_has_lock = asyncio.Event()
        release_commit = asyncio.Event()

        async def reply(_):
            request_started.set()
            await release_response.wait()
            return SimpleNamespace(message_id=123)

        orig_get = dispatch.finish_send

        async def retain_result_lock(*args, **kwargs):
            lock = ReminderJobRepository.get_for_update

            async def paused(repository, claim):
                row = await lock(repository, claim)
                result_has_lock.set()
                await release_commit.wait()
                return row

            with monkeypatch.context() as scoped:
                scoped.setattr(ReminderJobRepository, "get_for_update", paused)
                return await orig_get(*args, **kwargs)

        if winner == "result":
            monkeypatch.setattr(dispatch, "finish_send", retain_result_lock)
        sender = Sender(reply)
        sending = asyncio.create_task(ReminderDelivery(dispatch, sender, clock=lambda: now).deliver(claim))
        try:
            await asyncio.wait_for(request_started.wait(), 10)
            now += SENDING_LEASE
            if winner == "result":
                release_response.set()
                await asyncio.wait_for(result_has_lock.wait(), 10)
                assert await dispatch.recover_sending() == 0
            else:
                assert await dispatch.recover_sending() == 1
        finally:
            release_response.set()
            release_commit.set()
            report = await asyncio.wait_for(sending, 10)
        row, = await jobs(sessions)
        log, = await history(sessions)
        if winner == "result":
            assert report == DeliveryReport(Result.SENT, SaveResult.SAVED)
            assert row.status is Status.SENT and log.result is Result.SENT and log.telegram_message_id == 123
        else:
            assert report == DeliveryReport(Result.SENT, SaveResult.SUPERSEDED)
            assert row.status is Status.DELIVERY_UNKNOWN and log.result is Result.DELIVERY_UNKNOWN
            assert log.error_code == "sending_lease_expired" and log.telegram_message_id is None
        assert len(sender.calls) == 1 and await dispatch.recover_sending() == 0

    run_on_postgresql(exercise)


def test_concurrent_finish_writes_one_attempt_and_rejects_stale_token(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions)
        permit = await dispatch.prepare_send(claim)
        outcome = AttemptOutcome(Result.SENT, message_id=321)
        old = replace(permit, claim=replace(claim, token=uuid4()))
        assert await dispatch.finish_send(old, outcome, observed_at=NOW) is SaveResult.SUPERSEDED
        assert await dispatch.finish_send(
            replace(permit, attempt_count=2), outcome, observed_at=NOW,
        ) is SaveResult.SUPERSEDED
        assert await history(sessions) == []

        first_locked = asyncio.Event()
        second_waiting = asyncio.Event()
        lock = ReminderJobRepository.get_for_update
        entries = 0

        async def controlled(repository, claim):
            nonlocal entries
            entries += 1
            if entries == 2:
                second_waiting.set()
                return await lock(repository, claim)
            row = await lock(repository, claim)
            first_locked.set()
            await second_waiting.wait()
            return row

        monkeypatch.setattr(ReminderJobRepository, "get_for_update", controlled)

        async def duplicate():
            await first_locked.wait()
            return await dispatch.finish_send(permit, outcome, observed_at=NOW)

        a, b = await asyncio.wait_for(asyncio.gather(
            dispatch.finish_send(permit, outcome, observed_at=NOW), duplicate(),
        ), 10)
        assert (a, b) == (SaveResult.SAVED, SaveResult.ALREADY_SAVED)
        log, = await history(sessions)
        assert log.telegram_message_id == 321
        different = AttemptOutcome(Result.SENT, message_id=999)
        assert await dispatch.finish_send(permit, different, observed_at=NOW) is SaveResult.SUPERSEDED
        assert (await history(sessions))[0].telegram_message_id == 321

    run_on_postgresql(exercise)


def test_cancelled_process_after_receiving_success_is_recovered_without_resend(run_on_postgresql, monkeypatch):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions)
        sender = Sender()

        async def stopped(*args, **kwargs):
            assert len(sender.calls) == 1
            raise asyncio.CancelledError

        monkeypatch.setattr(dispatch, "finish_send", stopped)
        with pytest.raises(asyncio.CancelledError):
            await ReminderDelivery(dispatch, sender, clock=lambda: NOW).deliver(claim)
        row, = await jobs(sessions)
        assert row.status is Status.SENDING and await history(sessions) == []
        restarted = ReminderDispatch(sessions, clock=lambda: NOW + SENDING_LEASE)
        assert await restarted.recover_sending() == 1
        assert await restarted.claim_ready() == [] and len(sender.calls) == 1
        log, = await history(sessions)
        assert log.result is Result.DELIVERY_UNKNOWN

    run_on_postgresql(exercise)


@pytest.mark.parametrize("transition", ["recover", "finish"])
def test_failed_journal_insert_rolls_back_job_transition(run_on_postgresql, monkeypatch, transition):
    async def exercise(sessions):
        dispatch, claim, *_ = await setup_attempt(sessions)
        permit = await dispatch.prepare_send(claim)
        restart = ReminderDispatch(sessions, clock=lambda: NOW + SENDING_LEASE)
        store_valid = NotificationLogRepository.add

        def invalid(repository, job, outcome, *, now):
            store_valid(repository, job, outcome, now=now)
            log, = repository.session.new
            log.attempt_number = 0

        async def act():
            if transition == "recover":
                return await restart.recover_sending()
            return await dispatch.finish_send(permit, AttemptOutcome(Result.SENT, message_id=123), observed_at=NOW)

        with monkeypatch.context() as scoped:
            scoped.setattr(NotificationLogRepository, "add", invalid)
            with pytest.raises(IntegrityError, match="ck_notification_logs_attempt"):
                await act()
        assert await history(sessions) == []
        row, = await jobs(sessions)
        assert row.status is Status.SENDING and row.claim_token == claim.token
        assert await act()
        assert len(await history(sessions)) == 1

    run_on_postgresql(exercise)


def test_journal_constraints_and_preservation_after_soft_delete(run_on_postgresql):
    async def exercise(sessions):
        dispatch, claim, task_id, owner, other = await setup_attempt(sessions)
        sender = Sender()
        assert (await ReminderDelivery(dispatch, sender, clock=lambda: NOW).deliver(claim)).result is Result.SENT
        fields = dict(
            reminder_job_id=claim.job_id, user_id=owner, notification_type="main", attempt_number=2,
            result="sent", started_at=NOW, finished_at=NOW, telegram_message_id=789,
        )
        cases = [
            ({"user_id": other}, "fk_notification_logs_reminder_owner"),
            ({"attempt_number": 1}, "uq_notification_logs_reminder_attempt"),
            ({"attempt_number": 0}, "ck_notification_logs_attempt"),
            ({"telegram_message_id": None}, "ck_notification_logs_result_payload"),
            ({"notification_type": "other"}, "ck_notification_logs_type"),
            ({"result": "other", "telegram_message_id": None, "error_code": "x", "error_message": "x"},
             "ck_notification_logs_result"),
            ({"finished_at": NOW - SECOND}, "ck_notification_logs_time_order"),
        ]
        for change, name in cases:
            with pytest.raises(IntegrityError, match=name):
                async with sessions.begin() as session:
                    await session.execute(insert(NotificationLog).values(fields | change))
        with pytest.raises(IntegrityError, match="fk_notification_logs_reminder_owner"):
            async with sessions.begin() as session:
                await session.execute(delete(ReminderJob).where(ReminderJob.id == claim.job_id))

        actions = TaskActionService(sessions, clock=lambda: NOW)
        token, _ = await actions.prepare_delete(bot_id=BOT, telegram_id=USER, task_id=task_id)
        result, _ = await actions.confirm_delete(bot_id=BOT, telegram_id=USER, update_id=1, token=token)
        assert result is TaskActionResult.DELETED
        log, = await history(sessions)
        assert log.result is Result.SENT and log.telegram_message_id == 123
        assert len(sender.calls) == 1

    run_on_postgresql(exercise)
