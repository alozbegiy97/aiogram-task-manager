"""Store the immutable result of each finished notification attempt."""

from alembic import op
import sqlalchemy as sa


revision = "0005_notification_logs"
down_revision = "0004_reminder_jobs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_unique_constraint("uq_reminder_jobs_id_user_id", "reminder_jobs", ["id", "user_id"])
    op.create_table(
        "notification_logs",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("reminder_job_id", sa.BigInteger(), nullable=False),
        sa.Column("notification_type", sa.Enum(
            "main", "before", native_enum=False, create_constraint=True, name="ck_notification_logs_type",
        ), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("result", sa.Enum(
            "sent", "retry_after", "failed", "delivery_unknown",
            native_enum=False, create_constraint=True, name="ck_notification_logs_result",
        ), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("telegram_message_id", sa.BigInteger()),
        sa.Column("error_code", sa.String(64)),
        sa.Column("error_message", sa.String(256)),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["reminder_job_id", "user_id"], ["reminder_jobs.id", "reminder_jobs.user_id"],
            name="fk_notification_logs_reminder_owner", ondelete="RESTRICT",
        ),
        sa.UniqueConstraint("reminder_job_id", "attempt_number", name="uq_notification_logs_reminder_attempt"),
        sa.CheckConstraint("attempt_number > 0", name="ck_notification_logs_attempt"),
        sa.CheckConstraint("finished_at >= started_at", name="ck_notification_logs_time_order"),
        sa.CheckConstraint(
            "((result = 'sent' AND telegram_message_id IS NOT NULL AND telegram_message_id > 0 "
            "AND error_code IS NULL AND error_message IS NULL) OR "
            "(result <> 'sent' AND telegram_message_id IS NULL "
            "AND error_code IS NOT NULL AND error_message IS NOT NULL))",
            name="ck_notification_logs_result_payload",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"], ["users.id"], name="fk_notification_logs_user", ondelete="RESTRICT",
        ),
    )
    op.create_index(
        "ix_notification_logs_user_finished", "notification_logs", ["user_id", "finished_at", "id"],
    )


def downgrade() -> None:
    op.drop_table("notification_logs")
    op.drop_constraint("uq_reminder_jobs_id_user_id", "reminder_jobs", type_="unique")
