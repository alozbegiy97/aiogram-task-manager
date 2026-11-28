from datetime import timedelta

import pytest
from sqlalchemy import MetaData, Table, insert, inspect, select, update
from sqlalchemy.exc import IntegrityError
from alembic import command

from app.database.models import NotificationLog, SummaryJob
from test_summary_schema_postgresql import (
    NOW, REVISION, add_legacy_log, add_owner, find_schedules, job_fields, migration_transaction, rejects,
)


NEW = "0007_summary_request_reservation"


def test_reservation_upgrade_data_checks_downgrade_and_reupgrade(migration_transaction):
    def exercise(connection, config):
        owner = add_owner(connection, 123)
        legacy, legacy_log = add_legacy_log(connection, owner)
        command.upgrade(config, REVISION)
        job = connection.scalar(insert(SummaryJob).values(
            job_fields(find_schedules(connection), owner) | {
                "snapshot_at": NOW, "part_count": 5, "next_part_number": 1, "attempt_count": 4,
            },
        ).returning(SummaryJob.id))
        old = Table("summary_job_parts", MetaData(), autoload_with=connection)
        ids = {}
        for number, status in enumerate(("sending", "sent", "failed", "delivery_unknown", "pending"), 1):
            ids[status] = connection.scalar(insert(old).values(
                summary_job_id=job, part_number=number, body=f"snapshot-{status}", status=status,
                attempt_count=int(status != "pending"), sending_started_at=None if status == "pending" else NOW,
                finished_at=NOW if status in ("sent", "failed", "delivery_unknown") else None,
                sent_at=NOW if status == "sent" else None,
            ).returning(old.c.id))
        connection.execute(insert(NotificationLog).values(
            user_id=owner, summary_job_id=job, summary_job_part_id=ids["sent"],
            notification_type="morning", attempt_number=1, result="sent",
            started_at=NOW, finished_at=NOW, telegram_message_id=99,
        ))
        original_job = connection.execute(select(SummaryJob.__table__)).one()
        original_parts = connection.execute(select(old).order_by(old.c.id)).all()
        original_history = connection.execute(select(NotificationLog.__table__).order_by(NotificationLog.id)).all()
        command.upgrade(config, NEW)
        command.check(config)
        table = Table("summary_job_parts", MetaData(), autoload_with=connection)
        field = next(c for c in inspect(connection).get_columns(table.name) if c["name"] == "request_reserved_at")
        assert field["nullable"] and field["default"] is None and field["type"].timezone
        assert connection.execute(select(old).order_by(old.c.id)).all() == original_parts
        assert connection.execute(select(SummaryJob.__table__)).one() == original_job
        assert connection.execute(select(NotificationLog.__table__).order_by(NotificationLog.id)).all() == original_history
        assert connection.scalars(select(table.c.request_reserved_at)).all() == [None] * 5

        active = update(table).where(table.c.id == ids["sending"])
        rejects(connection, active.values(request_reserved_at=NOW - timedelta(microseconds=1)),
                "ck_summary_parts_request_reservation")
        pending = update(table).where(table.c.id == ids["pending"])
        rejects(connection, pending.values(request_reserved_at=NOW), "ck_summary_parts_request_reservation")
        rejects(connection, pending.values(
            attempt_count=1, status="failed", finished_at=NOW, request_reserved_at=NOW,
        ), "ck_summary_parts_request_reservation")
        connection.execute(active.values(request_reserved_at=NOW))
        with pytest.raises(IntegrityError, match="active summary request reservation"), connection.begin_nested():
            command.downgrade(config, REVISION)
        assert connection.scalar(select(table.c.request_reserved_at).where(table.c.id == ids["sending"])) == NOW
        connection.execute(active.values(status="failed", finished_at=NOW))
        command.downgrade(config, REVISION)
        assert "request_reserved_at" not in {c["name"] for c in inspect(connection).get_columns(table.name)}
        assert tuple(connection.execute(select(legacy).where(legacy.c.reminder_job_id.is_not(None))).one()) == legacy_log
        command.upgrade(config, NEW)
        assert connection.scalars(select(table.c.request_reserved_at)).all() == [None] * 5
        assert connection.execute(select(NotificationLog.__table__).order_by(NotificationLog.id)).all() == original_history

    migration_transaction(exercise)
