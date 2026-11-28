from io import StringIO
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import AddConstraint, CreateIndex, CreateTable

from app.database.models import Base


PROJECT_ROOT = Path(__file__).resolve().parents[1]
INITIAL_REVISION = "0001_users_and_updates"
TASKS_REVISION = "0002_tasks"
HISTORY_REVISION = "0003_task_reschedule_history"
REMINDERS_REVISION = "0004_reminder_jobs"
NOTIFICATIONS_REVISION = "0005_notification_logs"
SUMMARIES_REVISION = "0006_summary_schedules"
RESERVATION_REVISION = "0007_summary_request_reservation"


def test_tasks_revision_follows_initial_revision():
    scripts = ScriptDirectory.from_config(Config(PROJECT_ROOT / "alembic.ini"))

    assert scripts.get_heads() == [RESERVATION_REVISION]
    assert scripts.get_revision(RESERVATION_REVISION).down_revision == SUMMARIES_REVISION
    assert scripts.get_revision(SUMMARIES_REVISION).down_revision == NOTIFICATIONS_REVISION
    assert scripts.get_revision(NOTIFICATIONS_REVISION).down_revision == REMINDERS_REVISION
    assert scripts.get_revision(REMINDERS_REVISION).down_revision == HISTORY_REVISION
    assert scripts.get_revision(HISTORY_REVISION).down_revision == TASKS_REVISION
    assert scripts.get_revision(TASKS_REVISION).down_revision == INITIAL_REVISION
    assert scripts.get_revision(INITIAL_REVISION).down_revision is None


def test_offline_upgrade_matches_postgresql_models():
    output = StringIO()
    config = Config(PROJECT_ROOT / "alembic.ini", output_buffer=output)

    command.upgrade(config, "head", sql=True)

    sql = "\n".join(
        line for line in output.getvalue().splitlines() if not line.startswith("--")
    )
    statements = {
        " ".join(statement.split())
        for statement in sql.split(";")
        if statement.strip()
    }
    dialect = postgresql.dialect()
    expected_tables = {
        "users", "user_settings", "processed_telegram_updates", "tasks",
        "task_reschedule_history", "reminder_jobs", "notification_logs",
        "summary_schedules", "summary_jobs", "summary_job_parts",
    }
    assert set(Base.metadata.tables) == expected_tables
    assert sum(statement.startswith("CREATE TABLE ") for statement in statements) == 11
    added_constraints = {
        "tasks": "uq_tasks_id_user_id",
        "reminder_jobs": "uq_reminder_jobs_id_user_id",
    }
    for table in Base.metadata.sorted_tables:
        table_ddl = str(CreateTable(table).compile(dialect=dialect))
        if table.name in added_constraints:
            constraint = next(c for c in table.constraints if c.name == added_constraints[table.name])
            alter_ddl = str(AddConstraint(constraint, isolate_from_table=False).compile(dialect=dialect))
            assert " ".join(alter_ddl.split()) in statements
            added_clause = alter_ddl.split(" ADD ", maxsplit=1)[1]
            table_ddl = table_ddl.replace(f"{added_clause},", "", 1)
        if table.name.startswith("summary_"):
            # Constraint order is immaterial for the new tables.
            actual = next(statement for statement in statements if statement.startswith(f"CREATE TABLE {table.name} "))
            for line in table_ddl.splitlines()[2:-2]:
                clause = " ".join(line.split()).rstrip(",")
                if table.name == "summary_job_parts" and (
                    clause.startswith("request_reserved_at ") or clause.startswith("CONSTRAINT ck_summary_parts_request_reservation ")
                ):
                    operation = "ADD COLUMN" if clause.startswith("request_reserved_at ") else "ADD"
                    assert f"ALTER TABLE summary_job_parts {operation} {clause}" in statements
                else:
                    assert clause in actual
        elif table.name == "notification_logs":
            for clause in (
                "ALTER COLUMN notification_type TYPE VARCHAR(7)",
                "ALTER COLUMN reminder_job_id DROP NOT NULL",
                "ADD COLUMN summary_job_id BIGINT",
                "ADD COLUMN summary_job_part_id BIGINT",
                "ADD CONSTRAINT ck_notification_logs_source CHECK",
                "ADD CONSTRAINT fk_notification_logs_summary_part FOREIGN KEY",
            ):
                assert any(statement.startswith("ALTER TABLE notification_logs ") and clause in statement
                           for statement in statements)
        else:
            assert " ".join(table_ddl.split()) in statements
        for index in table.indexes:
            index_ddl = str(CreateIndex(index).compile(dialect=dialect))
            assert " ".join(index_ddl.split()) in statements


def test_offline_downgrade_removes_index_and_tables_in_dependency_order():
    output = StringIO()
    config = Config(PROJECT_ROOT / "alembic.ini", output_buffer=output)

    command.downgrade(config, f"{RESERVATION_REVISION}:base", sql=True)

    sql = output.getvalue()
    drops = [
        "RAISE EXCEPTION 'Cannot downgrade 0007: active summary request reservation exists'",
        "ALTER TABLE summary_job_parts DROP COLUMN request_reserved_at;",
        "LOCK TABLE user_settings, summary_schedules, summary_jobs, summary_job_parts, notification_logs",
        "RAISE EXCEPTION 'Cannot downgrade 0006: summary history exists'",
        "ALTER TABLE notification_logs DROP COLUMN summary_job_part_id;",
        "DROP TABLE summary_job_parts;",
        "DROP TABLE summary_jobs;",
        "DROP TABLE summary_schedules;",
        "DROP TABLE notification_logs;",
        "ALTER TABLE reminder_jobs DROP CONSTRAINT uq_reminder_jobs_id_user_id;",
        "DROP TABLE reminder_jobs;",
        "DROP TABLE task_reschedule_history;",
        "ALTER TABLE tasks DROP CONSTRAINT uq_tasks_id_user_id;",
        "DROP TABLE tasks;",
        "DROP INDEX ix_processed_telegram_updates_processed_at;",
        "DROP TABLE processed_telegram_updates;",
        "DROP TABLE user_settings;",
        "DROP TABLE users;",
    ]
    positions = [sql.index(drop) for drop in drops]
    assert positions == sorted(positions)
