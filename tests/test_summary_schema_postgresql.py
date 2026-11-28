import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import MetaData, Table, insert, inspect, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.database.models import NotificationLog, ReminderJob, SummaryJob, SummaryJobPart, SummarySchedule, Task, User, UserSettings


PREVIOUS = "0005_notification_logs"
REVISION = "0006_summary_schedules"
NOW = datetime(2026, 11, 23, 9, tzinfo=UTC)  # Monday


@pytest.fixture
def migration_transaction(disposable_postgresql_url):
    def run(case):
        async def exercise():
            engine = create_async_engine(disposable_postgresql_url, poolclass=NullPool)
            try:
                async with engine.connect() as db:
                    transaction = await db.begin()

                    def migrate(connection):
                        assert inspect(connection).get_table_names() == []
                        config = Config(Path(__file__).resolve().parents[1] / "alembic.ini")
                        config.attributes["connection"] = connection
                        command.upgrade(config, PREVIOUS)
                        case(connection, config)

                    try:
                        await db.run_sync(migrate)
                    finally:
                        await transaction.rollback()
            finally:
                await engine.dispose()

        asyncio.run(exercise())

    return run


def add_owner(connection, telegram_id, **preferences):
    owner = connection.scalar(insert(User).values(telegram_id=telegram_id).returning(User.id))
    connection.execute(insert(UserSettings).values(user_id=owner, **preferences))
    return owner


def add_legacy_log(connection, owner):
    task = connection.scalar(insert(Task).values(
        user_id=owner, timezone="Asia/Bishkek", title="Существующая задача", due_at=NOW,
    ).returning(Task.id))
    reminder = connection.scalar(insert(ReminderJob).values(
        task_id=task, user_id=owner, schedule_version=1, reminder_type="main",
        scheduled_at=NOW, next_attempt_at=NOW,
    ).returning(ReminderJob.id))
    legacy = Table("notification_logs", MetaData(), autoload_with=connection)
    connection.execute(insert(legacy).values(
        user_id=owner, reminder_job_id=reminder, notification_type="main", attempt_number=1,
        result="sent", started_at=NOW, finished_at=NOW, telegram_message_id=777,
    ))
    return legacy, tuple(connection.execute(select(legacy)).one())


def test_summary_migration_preserves_settings_and_reminder_log_in_both_directions(migration_transaction):
    def exercise(connection, config):
        owner = add_owner(connection, 123, morning_enabled=True, weekly_enabled=True, timezone="Europe/Berlin")
        other = add_owner(connection, 124)
        preferences = connection.execute(select(UserSettings.__table__).order_by(UserSettings.user_id)).all()
        legacy, log_before = add_legacy_log(connection, owner)
        for _ in range(2):
            command.upgrade(config, REVISION)
            rows = connection.execute(select(SummarySchedule.__table__)).all()
            assert {(row.user_id, row.kind.value) for row in rows} == {
                (owner, "morning"), (owner, "weekly"), (other, "morning"), (other, "weekly"),
            }
            assert all(row.schedule_version == 1 for row in rows)
            assert all(row.initialized_at is row.next_run_at is row.next_local_date is None for row in rows)
            assert connection.execute(select(SummaryJob.__table__)).first() is None
            assert connection.execute(select(SummaryJobPart.id)).first() is None
            assert tuple(connection.execute(select(legacy)).one()) == log_before
            log = connection.execute(select(NotificationLog.__table__)).one()
            assert log.summary_job_id is log.summary_job_part_id is None
            column = next(c for c in inspect(connection).get_columns("notification_logs") if c["name"] == "notification_type")
            assert column["type"].length == 7

            command.downgrade(config, PREVIOUS)
            assert not any(name.startswith("summary_") for name in inspect(connection).get_table_names())
            assert connection.execute(select(UserSettings.__table__).order_by(UserSettings.user_id)).all() == preferences
            assert tuple(connection.execute(select(legacy)).one()) == log_before
            columns = {c["name"]: c for c in inspect(connection).get_columns("notification_logs")}
            assert columns["notification_type"]["type"].length == 6
            assert not columns["reminder_job_id"]["nullable"] and "summary_job_id" not in columns

    migration_transaction(exercise)


def job_fields(schedules, owner, kind="morning"):
    return dict(
        schedule_id=schedules[owner, kind], user_id=owner, kind=kind, schedule_version=1,
        period_key=NOW.date(), period_start_date=NOW.date(), scheduled_at=NOW,
        expires_at=NOW + (timedelta(days=1) if kind == "weekly" else timedelta(hours=12)),
        timezone="Asia/Bishkek", next_attempt_at=NOW,
    )


def find_schedules(connection):
    rows = connection.execute(select(SummarySchedule.__table__))
    return {(row.user_id, row.kind.value): row.id for row in rows}


def rejects(connection, statement, constraint):
    with pytest.raises(IntegrityError, match=constraint), connection.begin_nested():
        connection.execute(statement)


def test_summary_schema_enforces_periods_states_ownership_and_part_attempts(migration_transaction):
    def exercise(connection, config):
        owner = add_owner(connection, 123)
        other = add_owner(connection, 124)
        command.upgrade(config, REVISION)
        schedules = find_schedules(connection)
        rejects(connection, insert(SummarySchedule).values(user_id=owner, kind="morning"),
                "uq_summary_schedules_user_kind")
        rejects(connection, insert(SummarySchedule).values(user_id=-1, kind="morning"),
                "fk_summary_schedules_settings")
        schedule = update(SummarySchedule).where(SummarySchedule.id == schedules[owner, "morning"])
        rejects(connection, schedule.values(schedule_version=0), "ck_summary_schedules_version")
        rejects(connection, schedule.values(next_run_at=NOW), "ck_summary_schedules_cursor")
        rejects(connection, schedule.values(next_run_at=NOW, next_local_date=NOW.date()), "ck_summary_schedules_cursor")
        connection.execute(schedule.values(initialized_at=NOW, next_run_at=NOW, next_local_date=NOW.date()))

        fields = job_fields(schedules, owner)
        for change, constraint in [
            ({"user_id": other}, "fk_summary_jobs_schedule"),
            ({"schedule_id": schedules[owner, "weekly"]}, "fk_summary_jobs_schedule"),
            ({"period_key": NOW.date() + timedelta(days=1)}, "ck_summary_jobs_period"),
            ({"expires_at": NOW, "next_attempt_at": None, "status": "failed", "finished_at": NOW},
             "ck_summary_jobs_window"),
            ({"next_attempt_at": fields["expires_at"]}, "ck_summary_jobs_next_attempt"),
            ({"next_attempt_at": NOW - timedelta(seconds=1)}, "ck_summary_jobs_next_attempt"),
            ({"status": "bad", "next_attempt_at": None}, "ck_summary_jobs_status"),
            ({"status": "claimed", "next_attempt_at": None}, "ck_summary_jobs_claim"),
            ({"claim_token": uuid4()}, "ck_summary_jobs_claim"),
            ({"status": "failed", "next_attempt_at": None}, "ck_summary_jobs_finished"),
            ({"attempt_count": -1}, "ck_summary_jobs_attempts"),
            ({"snapshot_at": NOW}, "ck_summary_jobs_snapshot"),
            ({"snapshot_at": NOW, "part_count": 1, "next_part_number": 2}, "ck_summary_jobs_snapshot"),
        ]:
            rejects(connection, insert(SummaryJob).values(fields | change), constraint)
        job_id = connection.scalar(insert(SummaryJob).values(fields).returning(SummaryJob.id))
        rejects(connection, insert(SummaryJob).values(fields | {"schedule_version": 2}), "uq_summary_jobs_period")
        weekly = job_fields(schedules, owner, "weekly")
        rejects(connection, insert(SummaryJob).values(weekly | {"expires_at": NOW + timedelta(hours=23)}),
                "ck_summary_jobs_window")
        rejects(connection, insert(SummaryJob).values(weekly | {"period_key": NOW.date() + timedelta(days=1)}),
                "ck_summary_jobs_period")
        connection.execute(insert(SummaryJob).values(weekly | {"period_start_date": NOW.date() + timedelta(days=6)}))
        active = update(SummaryJob).where(SummaryJob.id == job_id)
        claim = dict(status="claimed", next_attempt_at=None, claim_token=uuid4(), claimed_at=NOW,
                     claim_expires_at=NOW + timedelta(seconds=30))
        connection.execute(active.values(**claim))
        rejects(connection, active.values(claim_expires_at=NOW), "ck_summary_jobs_claim")
        rejects(connection, active.values(status="sending", sending_started_at=NOW), "ck_summary_jobs_sending")
        sending = dict(status="sending", sending_started_at=NOW, attempt_count=4, snapshot_at=NOW,
                       part_count=2, next_part_number=2)
        connection.execute(active.values(**sending))
        rejects(connection, active.values(sending_started_at=claim["claim_expires_at"]), "ck_summary_jobs_sending")

        part = dict(summary_job_id=job_id, part_number=1, body="Снимок")
        for change, constraint in [
            ({"part_number": 0}, "ck_summary_parts_number"),
            ({"body": "  "}, "ck_summary_parts_body"),
            ({"attempt_count": 4}, "ck_summary_parts_attempts"),
            ({"status": "claimed"}, "ck_summary_parts_status"),
            ({"status": "sending"}, "ck_summary_parts_sending"),
            ({"status": "failed"}, "ck_summary_parts_finished"),
        ]:
            rejects(connection, insert(SummaryJobPart).values(part | change), constraint)
        connection.execute(insert(SummaryJobPart).values(part))
        rejects(connection, insert(SummaryJobPart).values(part), "uq_summary_parts_number")

    migration_transaction(exercise)


def test_summary_log_linkage_and_downgrade_refuse_to_destroy_history(migration_transaction):
    def exercise(connection, config):
        owner = add_owner(connection, 123)
        other = add_owner(connection, 124)
        legacy, old_log = add_legacy_log(connection, owner)
        command.upgrade(config, REVISION)
        schedules = find_schedules(connection)
        job_id = connection.scalar(insert(SummaryJob).values(job_fields(schedules, owner)).returning(SummaryJob.id))

        def assert_downgrade_refused():
            with pytest.raises(IntegrityError, match="Cannot downgrade 0006: summary history exists"):
                with connection.begin_nested():
                    command.downgrade(config, PREVIOUS)
            version = Table("alembic_version", MetaData(), autoload_with=connection)
            assert connection.scalar(select(version.c.version_num)) == REVISION
            assert tuple(connection.execute(select(legacy).where(legacy.c.reminder_job_id.is_not(None))).one()) == old_log

        # Even a parent row without a snapshot or log blocks the downgrade.
        assert_downgrade_refused()
        other_job = connection.scalar(insert(SummaryJob).values(
            job_fields(schedules, other),
        ).returning(SummaryJob.id))
        part_ids = [
            connection.scalar(insert(SummaryJobPart).values(
                summary_job_id=job, part_number=number, body="Снимок",
            ).returning(SummaryJobPart.id))
            for job, number in [(job_id, 1), (job_id, 2), (other_job, 1)]
        ]
        first, second, wrong_part = part_ids
        fields = dict(
            user_id=owner, summary_job_id=job_id, summary_job_part_id=first, notification_type="morning",
            attempt_number=1, result="sent", started_at=NOW, finished_at=NOW, telegram_message_id=900,
        )
        for change, constraint in [
            ({"user_id": other}, "fk_notification_logs_summary_owner_kind"),
            ({"notification_type": "weekly"}, "fk_notification_logs_summary_owner_kind"),
            ({"notification_type": "main"}, "ck_notification_logs_source_type"),
            ({"summary_job_part_id": wrong_part}, "fk_notification_logs_summary_part"),
            ({"summary_job_part_id": None}, "ck_notification_logs_source"),
            ({"summary_job_id": None, "summary_job_part_id": None}, "ck_notification_logs_source"),
            ({"reminder_job_id": 1, "notification_type": "main"}, "ck_notification_logs_source"),
            ({"attempt_number": 0}, "ck_notification_logs_attempt"),
        ]:
            rejects(connection, insert(NotificationLog).values(fields | change), constraint)
        connection.execute(insert(NotificationLog).values(fields))
        connection.execute(insert(NotificationLog).values(fields | {"summary_job_part_id": second}))
        rejects(connection, insert(NotificationLog).values(fields), "uq_notification_logs_summary_attempt")
        assert_downgrade_refused()
        assert len(connection.execute(select(NotificationLog.__table__)).all()) == 3
        assert len(connection.execute(select(SummaryJobPart.id)).all()) == 3

    migration_transaction(exercise)
