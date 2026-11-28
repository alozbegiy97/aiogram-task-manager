"""Persist the one-time network reservation for a summary part."""

from alembic import op
import sqlalchemy as sa


revision = "0007_summary_request_reservation"
down_revision = "0006_summary_schedules"
branch_labels = None
depends_on = None

_CHECK = "ck_summary_parts_request_reservation"


def upgrade() -> None:
    op.add_column("summary_job_parts", sa.Column(
        "request_reserved_at", sa.DateTime(timezone=True), nullable=True,
    ))
    op.create_check_constraint(
        _CHECK, "summary_job_parts",
        "request_reserved_at IS NULL OR (status <> 'pending' AND attempt_count > 0 "
        "AND sending_started_at IS NOT NULL AND request_reserved_at >= sending_started_at)",
    )


def downgrade() -> None:
    op.execute(
        "LOCK TABLE user_settings, summary_schedules, summary_jobs, summary_job_parts IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM summary_job_parts
                       WHERE status = 'sending' AND request_reserved_at IS NOT NULL) THEN
                RAISE EXCEPTION 'Cannot downgrade 0007: active summary request reservation exists'
                    USING ERRCODE = '23514';
            END IF;
        END
        $$;
    """)
    op.drop_constraint(_CHECK, "summary_job_parts", type_="check")
    op.drop_column("summary_job_parts", "request_reserved_at")
