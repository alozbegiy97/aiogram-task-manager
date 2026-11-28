"""Create tasks with owner, status and schedule constraints."""

from alembic import op
import sqlalchemy as sa


revision = "0002_tasks"
down_revision = "0001_users_and_updates"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "tasks",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("due_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("timezone", sa.Text(), nullable=False),
        sa.Column(
            "status",
            sa.Enum(
                "pending", "completed", "deleted",
                native_enum=False,
                create_constraint=True,
                name="ck_tasks_status",
            ),
            server_default=sa.text("'pending'"),
            nullable=False,
        ),
        sa.Column("main_reminder_enabled", sa.Boolean(), server_default=sa.true(), nullable=False),
        sa.Column("before_reminder_minutes", sa.SmallInteger()),
        sa.Column("schedule_version", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.Column("deleted_at", sa.DateTime(timezone=True)),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint("title ~ '[^[:space:]]'", name="ck_tasks_title_not_blank"),
        sa.CheckConstraint(
            "before_reminder_minutes BETWEEN 1 AND 1440",
            name="ck_tasks_before_reminder_minutes",
        ),
        sa.CheckConstraint("schedule_version > 0", name="ck_tasks_schedule_version"),
        sa.ForeignKeyConstraint(
            ["user_id"], ["users.id"], name="fk_tasks_user_id", ondelete="RESTRICT"
        ),
    )
    op.create_index("ix_tasks_user_due_id", "tasks", ["user_id", "due_at", "id"])
    op.create_index(
        "ix_tasks_user_pending_due_id",
        "tasks",
        ["user_id", "due_at", "id"],
        postgresql_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.drop_table("tasks")
