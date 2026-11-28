import asyncio
from datetime import UTC, datetime, time
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import delete, func, insert, inspect, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.database.models import NotificationLog, ProcessedTelegramUpdate, ReminderJob, Task, TaskStatus, User, UserSettings


PROJECT_ROOT = Path(__file__).resolve().parents[1]
INITIAL_REVISION = "0001_users_and_updates"
HISTORY_REVISION = "0003_task_reschedule_history"
REMINDERS_REVISION = "0004_reminder_jobs"
TABLE_NAMES = {"users", "user_settings", "processed_telegram_updates"}
HISTORY_TABLE_NAMES = TABLE_NAMES | {"alembic_version", "tasks", "task_reschedule_history"}
HEAD_TABLE_NAMES = HISTORY_TABLE_NAMES | {"reminder_jobs", "notification_logs"}
HEAD_TABLE_NAMES |= {"summary_schedules", "summary_jobs", "summary_job_parts"}


def test_upgrade_constraints_downgrade_and_reupgrade_on_postgresql(disposable_postgresql_url):
    async def run_test():
        engine = create_async_engine(disposable_postgresql_url, poolclass=NullPool)
        try:
            async with engine.connect() as connection:
                transaction = await connection.begin()
                try:
                    await connection.run_sync(exercise_migration)
                finally:
                    await transaction.rollback()
        finally:
            await engine.dispose()

    asyncio.run(run_test())


def exercise_migration(connection):
    assert inspect(connection).get_table_names() == [], "Test database must be empty"
    config = Config(PROJECT_ROOT / "alembic.ini")
    config.attributes["connection"] = connection
    command.upgrade(config, INITIAL_REVISION)
    assert set(inspect(connection).get_table_names()) == TABLE_NAMES | {"alembic_version"}

    users = User.__table__
    settings = UserSettings.__table__
    updates = ProcessedTelegramUpdate.__table__
    telegram_id = 2**40
    user_id = connection.scalar(
        insert(users).values(telegram_id=telegram_id).returning(users.c.id)
    )
    connection.execute(insert(settings).values(user_id=user_id))
    preferences = connection.execute(select(settings)).one()
    assert preferences.timezone == "Asia/Bishkek"
    assert preferences.default_reminder_enabled is True
    assert preferences.default_reminder_before_minutes is None
    assert preferences.morning_enabled is False
    assert preferences.morning_days == [1, 2, 3, 4, 5]
    assert preferences.morning_time == time(8)
    assert preferences.weekly_enabled is False
    assert preferences.weekly_day == 1
    assert preferences.weekly_time == time(9)
    assert preferences.created_at.utcoffset() is not None
    assert preferences.updated_at.utcoffset() is not None

    update_key = {"bot_id": 2**39, "update_id": 42}
    processed_at = connection.scalar(
        insert(updates).values(**update_key).returning(updates.c.processed_at)
    )
    assert processed_at.utcoffset() is not None
    connection.execute(insert(updates).values(bot_id=2**39 + 1, update_id=42))

    invalid_statements = [
        insert(users).values(telegram_id=None),
        insert(users).values(telegram_id=telegram_id),
        insert(settings).values(user_id=user_id),
        insert(settings).values(user_id=-1),
        update(settings).where(settings.c.user_id == user_id).values(weekly_day=8),
        update(settings).where(settings.c.user_id == user_id).values(morning_days=[1, 1]),
        update(settings).where(settings.c.user_id == user_id).values(morning_days=[8]),
        update(settings).where(settings.c.user_id == user_id).values(morning_days=[None]),
        update(settings).values(default_reminder_before_minutes=0),
        update(settings).values(default_reminder_before_minutes=1441),
        insert(updates).values(**update_key),
    ]
    for statement in invalid_statements:
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(statement)

    connection.execute(update(settings).values(default_reminder_before_minutes=1440))
    exercise_tasks_revision(connection, config, user_id, update_key)
    connection.execute(delete(users).where(users.c.id == user_id))
    assert connection.execute(select(settings)).first() is None

    command.downgrade(config, "base")
    assert set(inspect(connection).get_table_names()).isdisjoint(
        HEAD_TABLE_NAMES - {"alembic_version"}
    )
    command.upgrade(config, "head")
    assert set(inspect(connection).get_table_names()) == HEAD_TABLE_NAMES


def exercise_tasks_revision(connection, config, user_id, update_key):
    command.upgrade(config, HISTORY_REVISION)
    assert set(inspect(connection).get_table_names()) == HISTORY_TABLE_NAMES

    tasks = Task.__table__
    values = {
        "user_id": user_id,
        "title": "Task with valid settings",
        "due_at": datetime(2026, 11, 23, tzinfo=UTC),
        "timezone": "Asia/Bishkek",
    }
    for invalid in (
        {"title": ""},
        {"title": " \t\n "},
        {"status": "invalid"},
        {"before_reminder_minutes": 0},
        {"before_reminder_minutes": 1441},
        {"schedule_version": 0},
        {"user_id": None},
        {"user_id": -1},
    ):
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(insert(tasks).values(values | invalid))

    task_id = connection.scalar(insert(tasks).values(values).returning(tasks.c.id))
    connection.execute(insert(tasks).values(values | {"before_reminder_minutes": 1}))
    connection.execute(insert(tasks).values(values | {"before_reminder_minutes": 1440}))
    row = connection.execute(select(tasks).where(tasks.c.id == task_id)).one()
    assert row.status is TaskStatus.PENDING
    assert row.main_reminder_enabled and row.before_reminder_minutes is None
    assert row.schedule_version == 1
    assert row.completed_at is None and row.deleted_at is None
    assert row.created_at.utcoffset() is not None and row.updated_at.utcoffset() is not None
    with pytest.raises(IntegrityError), connection.begin_nested():
        connection.execute(delete(User.__table__).where(User.__table__.c.id == user_id))

    command.upgrade(config, "head")
    assert set(inspect(connection).get_table_names()) == HEAD_TABLE_NAMES
    command.check(config)
    jobs = ReminderJob.__table__
    assert connection.scalar(select(func.count()).select_from(jobs)) == 0
    job_id = connection.scalar(insert(jobs).values(
        task_id=task_id, user_id=user_id, schedule_version=1, reminder_type="main",
        scheduled_at=row.due_at, next_attempt_at=row.due_at,
    ).returning(jobs.c.id))
    command.downgrade(config, REMINDERS_REVISION)
    assert set(inspect(connection).get_table_names()) == HISTORY_TABLE_NAMES | {"reminder_jobs"}
    assert not any(
        constraint["name"] == "uq_reminder_jobs_id_user_id"
        for constraint in inspect(connection).get_unique_constraints("reminder_jobs")
    )
    assert connection.scalar(select(jobs.c.id)) == job_id
    command.upgrade(config, "head")
    assert connection.scalar(select(jobs.c.id)) == job_id
    assert connection.scalar(select(func.count()).select_from(NotificationLog.__table__)) == 0
    command.check(config)
    command.downgrade(config, HISTORY_REVISION)
    assert set(inspect(connection).get_table_names()) == HISTORY_TABLE_NAMES
    assert connection.execute(select(tasks).where(tasks.c.id == task_id)).one() == row
    command.upgrade(config, "head")
    assert connection.scalar(select(func.count()).select_from(jobs)) == 0
    command.check(config)

    command.downgrade(config, INITIAL_REVISION)
    assert set(inspect(connection).get_table_names()) == TABLE_NAMES | {"alembic_version"}
    assert connection.scalar(select(User.__table__.c.id)) == user_id
    assert connection.scalar(select(UserSettings.__table__.c.user_id)) == user_id
    assert connection.execute(
        select(ProcessedTelegramUpdate.__table__).filter_by(**update_key)
    ).one().update_id == update_key["update_id"]
