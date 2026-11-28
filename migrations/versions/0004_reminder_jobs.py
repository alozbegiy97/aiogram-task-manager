"""Create the persistent reminder queue."""

from alembic import op
import sqlalchemy as sa


revision = "0004_reminder_jobs"
down_revision = "0003_task_reschedule_history"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "reminder_jobs",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("task_id", sa.BigInteger(), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("reminder_type", sa.Enum(
            "main", "before", native_enum=False, create_constraint=True, name="ck_reminder_jobs_type",
        ), nullable=False),
        sa.Column("schedule_version", sa.Integer(), nullable=False),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.Enum(
            "pending", "claimed", "sending", "sent", "cancelled", "failed", "delivery_unknown",
            native_enum=False, create_constraint=True, name="ck_reminder_jobs_status",
        ), nullable=False, server_default=sa.text("'pending'")),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True)),
        sa.Column("claim_token", sa.Uuid()),
        sa.Column("claimed_at", sa.DateTime(timezone=True)),
        sa.Column("claim_expires_at", sa.DateTime(timezone=True)),
        sa.Column("sending_started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("sent_at", sa.DateTime(timezone=True)),
        sa.Column("last_error", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["task_id", "user_id"], ["tasks.id", "tasks.user_id"],
            name="fk_reminder_jobs_task_owner", ondelete="RESTRICT",
        ),
        sa.UniqueConstraint(
            "task_id", "schedule_version", "reminder_type", name="uq_reminder_jobs_task_version_type",
        ),
        sa.CheckConstraint("schedule_version > 0", name="ck_reminder_jobs_version"),
        sa.CheckConstraint("attempt_count >= 0", name="ck_reminder_jobs_attempt_count"),
        sa.CheckConstraint(
            "(status = 'pending') = (next_attempt_at IS NOT NULL) "
            "AND (next_attempt_at IS NULL OR next_attempt_at >= scheduled_at)",
            name="ck_reminder_jobs_next_attempt",
        ),
        sa.CheckConstraint(
            """(
                status IN ('claimed', 'sending')
                AND claim_token IS NOT NULL
                AND claimed_at IS NOT NULL
                AND claim_expires_at IS NOT NULL
                AND claim_expires_at > claimed_at
            ) OR (
                status NOT IN ('claimed', 'sending')
                AND claim_token IS NULL AND claimed_at IS NULL AND claim_expires_at IS NULL
            )""",
            name="ck_reminder_jobs_claim",
        ),
        sa.CheckConstraint(
            """(status NOT IN ('sending', 'sent', 'delivery_unknown') OR sending_started_at IS NOT NULL)
            AND (status NOT IN ('pending', 'claimed') OR sending_started_at IS NULL)
            AND (sending_started_at IS NULL OR attempt_count > 0)
            AND (status <> 'sending' OR (
                sending_started_at >= claimed_at AND sending_started_at < claim_expires_at
            ))""",
            name="ck_reminder_jobs_sending",
        ),
        sa.CheckConstraint(
            "(status IN ('sent', 'cancelled', 'failed', 'delivery_unknown')) = "
            "(finished_at IS NOT NULL) AND (status = 'sent') = (sent_at IS NOT NULL)",
            name="ck_reminder_jobs_finished",
        ),
    )
    op.create_index(
        "ix_reminder_jobs_pending_next_attempt", "reminder_jobs", ["next_attempt_at", "id"],
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.create_index(
        "ix_reminder_jobs_active_claim_expiry", "reminder_jobs", ["claim_expires_at", "id"],
        postgresql_where=sa.text("status IN ('claimed', 'sending')"),
    )


def downgrade() -> None:
    op.drop_table("reminder_jobs")
