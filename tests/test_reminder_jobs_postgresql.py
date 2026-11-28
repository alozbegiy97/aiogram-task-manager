from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import delete, insert, inspect, select, update
from sqlalchemy.exc import IntegrityError

from app.database.models import ReminderJob, ReminderJobStatus, ReminderType, Task, TaskStatus
from test_task_views_postgresql import owners, task


SCHEDULED = datetime(2026, 11, 24, 16, tzinfo=timezone(timedelta(hours=6)))


async def seed(session, user_id):
    row = task(user_id, "Напоминание", SCHEDULED)
    session.add(row)
    await session.flush()
    return {
        "task_id": row.id, "user_id": user_id, "schedule_version": 1,
        "reminder_type": ReminderType.MAIN, "scheduled_at": SCHEDULED,
        "next_attempt_at": SCHEDULED,
    }


async def reject(session, values, constraint):
    with pytest.raises(IntegrityError, match=constraint), session.no_autoflush:
        async with session.begin_nested():
            await session.execute(insert(ReminderJob).values(values))


def test_jobs_match_owner_and_keep_old_versions_after_task_changes(run_on_postgresql):
    async def exercise(sessions):
        owner, other = await owners(sessions)
        async with sessions.begin() as session:
            values = await seed(session, owner)
            job = ReminderJob(**values)
            session.add(job)
            await session.flush()
            assert job.id > 0 and job.attempt_count == 0 and job.status is ReminderJobStatus.PENDING
            assert job.created_at.utcoffset() is not None and job.updated_at.utcoffset() is not None
            early = SCHEDULED - timedelta(minutes=30)
            await session.execute(insert(ReminderJob).values(values | {
                "reminder_type": ReminderType.BEFORE, "scheduled_at": early, "next_attempt_at": early,
            }))
            await reject(session, values, "uq_reminder_jobs_task_version_type")
            await reject(session, values | {"task_id": -1}, "fk_reminder_jobs_task_owner")
            await reject(session, values | {"user_id": other, "schedule_version": 2}, "fk_reminder_jobs_task_owner")
            task_id = values["task_id"]
            await session.execute(update(Task).where(Task.id == task_id).values(schedule_version=2))
            await session.execute(insert(ReminderJob).values(values | {"schedule_version": 2}))
            await session.execute(update(Task).where(Task.id == task_id).values(
                status=TaskStatus.DELETED, deleted_at=SCHEDULED, schedule_version=3,
            ))
            with pytest.raises(IntegrityError, match="fk_reminder_jobs_task_owner"):
                async with session.begin_nested():
                    await session.execute(delete(Task).where(Task.id == task_id))
        async with sessions() as session:
            jobs = (await session.scalars(select(ReminderJob).order_by(ReminderJob.id))).all()
            assert [(job.schedule_version, job.reminder_type) for job in jobs] == [
                (1, ReminderType.MAIN), (1, ReminderType.BEFORE), (2, ReminderType.MAIN),
            ]
            assert jobs[0].scheduled_at.isoformat() == SCHEDULED.astimezone(UTC).isoformat()
            assert (await session.get(Task, task_id)).status is TaskStatus.DELETED

    run_on_postgresql(exercise)


def test_queue_checks_state_shapes_on_postgresql(run_on_postgresql):
    async def exercise(sessions):
        owner, _ = await owners(sessions)
        async with sessions.begin() as session:
            base = await seed(session, owner)
            claimed_at = SCHEDULED + timedelta(seconds=1)
            expires_at = claimed_at + timedelta(seconds=30)
            claimed = dict(
                status="claimed", next_attempt_at=None, claim_token=uuid4(),
                claimed_at=claimed_at, claim_expires_at=expires_at,
            )
            sending = claimed | {
                "status": "sending", "sending_started_at": claimed_at, "attempt_count": 1,
            }
            terminal = {"next_attempt_at": None, "finished_at": expires_at}
            for changes, constraint in (
                ({"reminder_type": "bad"}, "ck_reminder_jobs_type"),
                ({"status": "skipped", "next_attempt_at": None}, "ck_reminder_jobs_status"),
                ({"schedule_version": 0}, "ck_reminder_jobs_version"),
                ({"attempt_count": -1}, "ck_reminder_jobs_attempt_count"),
                ({"next_attempt_at": None}, "ck_reminder_jobs_next_attempt"),
                ({"next_attempt_at": SCHEDULED - timedelta(seconds=1)}, "ck_reminder_jobs_next_attempt"),
                ({"claim_token": uuid4()}, "ck_reminder_jobs_claim"),
                (claimed | {"claim_token": None}, "ck_reminder_jobs_claim"),
                (claimed | {"claim_expires_at": claimed_at}, "ck_reminder_jobs_claim"),
                (sending | {"sending_started_at": None}, "ck_reminder_jobs_sending"),
                (sending | {"sending_started_at": expires_at}, "ck_reminder_jobs_sending"),
                (sending | {"attempt_count": 0}, "ck_reminder_jobs_sending"),
                (terminal | {"status": "cancelled", "finished_at": None}, "ck_reminder_jobs_finished"),
                (terminal | {"status": "failed", "sent_at": expires_at}, "ck_reminder_jobs_finished"),
                (terminal | {"status": "delivery_unknown"}, "ck_reminder_jobs_sending"),
            ):
                await reject(session, base | changes, constraint)

            for version, valid in enumerate((
                claimed, sending,
                terminal | {"status": "cancelled"},
                terminal | {"status": "failed", "last_error": "expired"},
                terminal | {"status": "delivery_unknown", "sending_started_at": claimed_at, "attempt_count": 1},
                terminal | {
                    "status": "sent", "sending_started_at": claimed_at,
                    "attempt_count": 1, "sent_at": expires_at,
                },
            ), 1):
                await session.execute(insert(ReminderJob).values(base | valid | {"schedule_version": version}))

            def verify_columns(connection):
                columns = {column["name"]: column for column in inspect(connection).get_columns("reminder_jobs")}
                for name in (
                    "scheduled_at", "next_attempt_at", "claimed_at", "claim_expires_at",
                    "sending_started_at", "finished_at", "sent_at", "created_at", "updated_at",
                ):
                    assert columns[name]["type"].timezone
                for name in ("scheduled_at", "created_at", "updated_at"):
                    assert not columns[name]["nullable"]

            await session.run_sync(lambda sync_session: verify_columns(sync_session.connection()))

    run_on_postgresql(exercise)
