import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import event, text, update
from sqlalchemy.exc import DBAPIError

from app.config.reminders import CLAIM_LEASE
from app.database.models import (
    NotificationLog, NotificationResult as Result, ReminderJobStatus as Job, SummaryJob, SummaryJobPart,
    SummaryPartStatus as Part, SummarySchedule,
)
from app.repositories.summary_jobs import SummaryJobRepository
from app.services.reminder_dispatch import SaveResult
from app.services.summary_recovery import SummaryRecovery
from app.services.summary_results import ReservationResult
from test_summary_delivery_postgresql import Scenario, scenario
from test_summary_dispatch_postgresql import batch
from test_summary_scheduling_postgresql import TICK, jobs, parts, preferences, with_history
from test_summary_snapshots_postgresql import prepare
from test_weekly_snapshots_postgresql import FRIDAY


@pytest.mark.parametrize("state", ["new", "snapshot", "partial", "disabled", "stale", "expired", "inconsistent"])
def test_recover_claimed_uses_fresh_lease_and_preserves_committed_history(with_history, state):
    async def exercise(sessions):
        s = await scenario(sessions, long=state in ("snapshot", "partial", "disabled", "stale", "inconsistent"), near_end=state == "expired")
        row, = await jobs(sessions)
        if state == "partial":
            await s.delivery.deliver(await s.authorize())
        elif state in ("snapshot", "disabled", "stale", "inconsistent"):
            assert (await prepare(sessions, row, now=s.now)).parts
        claim, = await s.dispatch.claim_ready()
        before, = await jobs(sessions)
        if state == "disabled":
            await preferences(sessions, before.user_id, weekly_enabled=False)
        elif state in ("stale", "inconsistent"):
            async with sessions.begin() as session:
                if state == "stale":
                    await session.execute(update(SummarySchedule).where(SummarySchedule.id == before.schedule_id).values(
                        schedule_version=before.schedule_version + 1,
                    ))
                else:
                    await session.execute(update(SummaryJob).where(SummaryJob.id == before.id).values(
                        part_count=before.part_count + 1,
                    ))
        history = [log.id for log in await s.history()]
        post_count = len(s.sender.calls)
        original_parts = [(p.id, p.body, p.attempt_count) for p in await parts(sessions)]
        changed = {"disabled": Job.CANCELLED, "stale": Job.CANCELLED, "expired": Job.FAILED, "inconsistent": Job.FAILED}
        recovery = SummaryRecovery(sessions, clock=s.clock)
        with pytest.raises(ValueError, match="limit"):
            await recovery.recover_claimed(limit=0)
        s.now = before.claim_expires_at - TICK
        assert await recovery.recover_claimed() == 0
        s.now = before.claim_expires_at
        assert await recovery.recover_claimed() == 1
        assert await recovery.recover_claimed() == 0
        after, = await jobs(sessions)
        saved = await parts(sessions)
        assert after.status is changed.get(state, Job.PENDING)
        assert after.claim_token is after.claimed_at is after.claim_expires_at is None
        assert after.snapshot_at == before.snapshot_at and after.attempt_count == before.attempt_count
        assert [(p.id, p.body, p.attempt_count) for p in saved] == original_parts
        if state not in changed:
            assert after.next_attempt_at == s.now and after.next_part_number == before.next_part_number
        else:
            assert after.next_attempt_at is after.next_part_number is None
            assert all(p.status is Part.CANCELLED for p in saved)
        if state == "partial":
            assert saved[0].status is Part.SENT and after.next_part_number == 2
        assert [log.id for log in await s.history()] == history
        assert len(s.sender.calls) == post_count

    with_history(exercise)


def test_candidate_with_changed_token_is_skipped(with_history, monkeypatch):
    async def exercise(sessions):
        s = await scenario(sessions)
        claim, = await s.dispatch.claim_ready()
        s.now += CLAIM_LEASE
        token = uuid4()
        read = SummaryJobRepository.expired_candidates

        async def change_after_read(repo, **kwargs):
            rows = await read(repo, **kwargs)
            async with sessions.begin() as session:
                await session.execute(update(SummaryJob).where(SummaryJob.id == claim.job_id).values(claim_token=token))
            return rows

        recovery = SummaryRecovery(sessions, clock=s.clock)
        with monkeypatch.context() as patch:
            patch.setattr(SummaryJobRepository, "expired_candidates", change_after_read)
            assert await recovery.recover_claimed() == 0
        row, = await jobs(sessions)
        assert row.status is Job.CLAIMED and row.claim_token == token
        assert await recovery.recover_claimed() == 1
        assert not await s.history() and not s.sender.calls

    with_history(exercise)


@pytest.mark.parametrize("reserved", [False, True])
def test_two_recoverers_at_lease_boundary_finish_one_attempt(with_history, monkeypatch, reserved):
    async def exercise(sessions):
        s = await scenario(sessions, long=True)
        await s.delivery.deliver(await s.authorize())
        permit = await s.authorize()
        if reserved:
            assert await s.results.reserve_request(permit) is ReservationResult.RESERVED
        recovery = SummaryRecovery(sessions, clock=s.clock)
        s.now = permit.claim_expires_at - TICK
        assert await recovery.recover_sending() == 0
        s.now = permit.claim_expires_at
        read = SummaryJobRepository.expired_candidates
        both = asyncio.Barrier(2)
        connections = set()

        async def paired(repo, **kwargs):
            rows = await read(repo, **kwargs)
            connections.add(await repo.session.scalar(text("SELECT pg_backend_pid()")))
            await both.wait()
            return rows

        with monkeypatch.context() as patch:
            patch.setattr(SummaryJobRepository, "expired_candidates", paired)
            other = SummaryRecovery(sessions, clock=s.clock)
            recovered = await asyncio.wait_for(asyncio.gather(recovery.recover_sending(), other.recover_sending()), 20)
        assert sorted(recovered) == [0, 1] and len(connections) == 2
        assert await recovery.recover_sending() == 0
        old, current, *future = await parts(sessions)
        after, = await jobs(sessions)
        assert old.status is Part.SENT and current.status is Part.DELIVERY_UNKNOWN
        assert current.request_reserved_at == (permit.sending_started_at if reserved else None)
        assert current.finished_at == s.now and current.sending_started_at == permit.sending_started_at
        assert all(part.status is Part.CANCELLED for part in future)
        assert after.status is Job.DELIVERY_UNKNOWN and after.attempt_count == 2
        assert after.next_part_number is after.next_attempt_at is after.claim_token is after.sending_started_at is None
        sent, uncertain = await s.history()
        assert sent.telegram_message_id == 1
        assert uncertain.result is Result.DELIVERY_UNKNOWN and uncertain.error_code == "sending_lease_expired"
        assert uncertain.reminder_job_id is None and uncertain.summary_job_part_id == current.id
        assert uncertain.attempt_number == 1 and uncertain.started_at == permit.sending_started_at
        assert len(s.sender.calls) == 1

    with_history(exercise)


@pytest.mark.parametrize("first", ["http", "recovery"])
def test_real_recovery_and_http_result_keep_first_commit(with_history, monkeypatch, first):
    async def exercise(sessions):
        s = await scenario(sessions)
        permit = await s.authorize()
        in_http = asyncio.Event()
        response = asyncio.Event()
        scanned = asyncio.Event()
        continue_recovery = asyncio.Event()
        read = SummaryJobRepository.expired_candidates

        async def respond(method):
            in_http.set()
            await response.wait()
            return type("Response", (), {"message_id": 99})()

        async def delayed(repo, **kwargs):
            rows = await read(repo, **kwargs)
            scanned.set()
            await continue_recovery.wait()
            return rows

        s.sender.response = respond
        delivery = asyncio.create_task(s.delivery.deliver(permit))
        await asyncio.wait_for(in_http.wait(), 10)
        s.now = permit.claim_expires_at
        recovery = SummaryRecovery(sessions, clock=s.clock)
        if first == "http":
            monkeypatch.setattr(SummaryJobRepository, "expired_candidates", delayed)
            recovering = asyncio.create_task(recovery.recover_sending())
            try:
                await asyncio.wait_for(scanned.wait(), 10)
                response.set()
                assert (await asyncio.wait_for(delivery, 10)).save_result is SaveResult.SAVED
            finally:
                continue_recovery.set()
            assert await asyncio.wait_for(recovering, 10) == 0
        else:
            try:
                assert await recovery.recover_sending() == 1
            finally:
                response.set()
            assert (await asyncio.wait_for(delivery, 10)).save_result is SaveResult.SUPERSEDED
        log, = await s.history()
        assert log.result is (Result.SENT if first == "http" else Result.DELIVERY_UNKNOWN)
        assert (await jobs(sessions))[0].status is (Job.SENT if first == "http" else Job.DELIVERY_UNKNOWN)
        assert len(s.sender.calls) == 1

    with_history(exercise)


@pytest.mark.parametrize("fault", ["before_commit", "after_commit", "log_insert"])
def test_recovery_commit_faults_and_atomic_log(with_history, fault, monkeypatch):
    async def exercise(sessions):
        s = await scenario(sessions)
        permit = await s.authorize()
        s.now = permit.claim_expires_at
        recovery = SummaryRecovery(sessions, clock=s.clock)
        trigger = True
        pool = sessions.kw["bind"].sync_engine.pool
        target = sessions.class_.sync_session_class
        borrowed = set()

        def checkout(conn, record, proxy):
            borrowed.add(record)

        def checkin(conn, record):
            borrowed.remove(record)

        def before_commit(session):
            nonlocal trigger
            log = next((row for row in session.new if isinstance(row, NotificationLog)), None)
            if not trigger or log is None:
                return
            trigger = False
            if fault == "after_commit":
                session.info["lost"] = True
            elif fault == "log_insert":
                log.summary_job_part_id = -1
            else:
                session.flush()
                session.execute(text("SELECT 1 / 0"))

        def after_commit(session):
            if session.info.pop("lost", False):
                raise OSError("simulated lost acknowledgement")

        listeners = [(pool, "checkout", checkout), (pool, "checkin", checkin),
                     (target, "before_commit", before_commit), (target, "after_commit", after_commit)]
        for args in listeners:
            event.listen(*args)
        try:
            with pytest.raises(OSError if fault == "after_commit" else DBAPIError):
                await recovery.recover_sending()
            assert not borrowed
        finally:
            for args in listeners:
                event.remove(*args)
        job, = await jobs(sessions)
        part, = await parts(sessions)
        if fault == "after_commit":
            assert job.status is Job.DELIVERY_UNKNOWN and part.status is Part.DELIVERY_UNKNOWN
            assert await recovery.recover_sending() == 0
        else:
            assert not await s.history() and job.status is Job.SENDING and part.status is Part.SENDING
            assert await recovery.recover_sending() == 1
        assert len(await s.history()) == 1 and not s.sender.calls

    with_history(exercise)


@pytest.mark.parametrize("concurrent", [False, True])
def test_corrupt_prefix_cannot_fill_sending_batch(with_history, monkeypatch, concurrent):
    async def exercise(sessions):
        await batch(sessions)
        s = Scenario(sessions, FRIDAY)
        claims = await s.dispatch.claim_ready(limit=4)
        permits = [await s.dispatch.prepare_send(claim) for claim in claims]
        broken, wrong_total, wrong_number, healthy = permits
        async with sessions.begin() as session:
            for permit, changes in (
                (broken, {"status": Part.PENDING}),
                (wrong_total, {"attempt_count": 2}),
                (wrong_number, {"part_number": 2}),
            ):
                await session.execute(
                    update(SummaryJobPart).where(SummaryJobPart.id == permit.part_id).values(**changes),
                )
        s.now = healthy.claim_expires_at
        observed_ids = []
        connections = set()
        read = SummaryJobRepository.expired_candidates
        barrier = asyncio.Barrier(2) if concurrent else None

        async def observe(repo, **kwargs):
            rows = await read(repo, **kwargs)
            observed_ids.append([row.id for row in rows])
            if barrier is not None:
                connections.add(await repo.session.scalar(text("SELECT pg_backend_pid()")))
                await barrier.wait()
            return rows

        with monkeypatch.context() as patch:
            patch.setattr(SummaryJobRepository, "expired_candidates", observe)
            if concurrent:
                results = await asyncio.wait_for(asyncio.gather(*(
                    SummaryRecovery(sessions, clock=s.clock).recover_sending(limit=2) for _ in range(2)
                )), 20)
                assert sorted(results) == [0, 1] and len(connections) == 2
                assert observed_ids == [[healthy.job_id], [healthy.job_id]]
            else:
                assert await SummaryRecovery(sessions, clock=s.clock).recover_sending(limit=2) == 1
                # Recreate the service as after a restart. There is no cursor state to recover.
                assert await SummaryRecovery(sessions, clock=s.clock).recover_sending(limit=2) == 0
                assert observed_ids == [[healthy.job_id], []]

        old, bad_total, bad_number, recovered = await jobs(sessions)
        assert [old.status, bad_total.status, bad_number.status] == [Job.SENDING] * 3
        saved = await parts(sessions)
        assert saved[0].status is Part.PENDING and saved[1].attempt_count == 2 and saved[2].part_number == 2
        assert recovered.status is Job.DELIVERY_UNKNOWN
        log, = await s.history()
        assert log.summary_job_id == healthy.job_id and log.result is Result.DELIVERY_UNKNOWN
        assert not s.sender.calls

    with_history(exercise)


def test_repaired_part_position_returns_to_recovery_after_restart(with_history):
    async def exercise(sessions):
        s = await scenario(sessions, long=True)
        first = await s.authorize()
        await s.delivery.deliver(first)
        second = await s.authorize()
        assert second.part_number == 2 and second.part_count > 2
        async with sessions.begin() as session:
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.id == first.part_id).values(
                part_number=second.part_count + 1,
            ))
        s.now = second.claim_expires_at
        assert await SummaryRecovery(sessions, clock=s.clock).recover_sending(limit=1) == 0
        assert (await jobs(sessions))[0].status is Job.SENDING
        assert len(await s.history()) == 1

        async with sessions.begin() as session:
            await session.execute(update(SummaryJobPart).where(SummaryJobPart.id == first.part_id).values(part_number=1))
        assert await SummaryRecovery(sessions, clock=s.clock).recover_sending(limit=1) == 1
        sent, recovered = await s.history()
        assert sent.telegram_message_id == 1
        assert recovered.summary_job_part_id == second.part_id and recovered.result is Result.DELIVERY_UNKNOWN
        assert len(s.sender.calls) == 1

    with_history(exercise)
