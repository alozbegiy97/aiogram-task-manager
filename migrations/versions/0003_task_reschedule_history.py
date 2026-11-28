"""Store task reschedule history with the owning task."""

from alembic import op
import sqlalchemy as sa


revision = "0003_task_reschedule_history"
down_revision = "0002_tasks"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_unique_constraint("uq_tasks_id_user_id", "tasks", ["id", "user_id"])
    op.create_table(
        "task_reschedule_history",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("task_id", sa.BigInteger(), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("old_due_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("new_due_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("old_timezone", sa.Text(), nullable=False),
        sa.Column("new_timezone", sa.Text(), nullable=False),
        sa.Column("old_schedule_version", sa.Integer(), nullable=False),
        sa.Column("new_schedule_version", sa.Integer(), nullable=False),
        sa.Column("changed_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["task_id", "user_id"], ["tasks.id", "tasks.user_id"],
            name="fk_task_history_task_owner", ondelete="RESTRICT",
        ),
        sa.UniqueConstraint("task_id", "new_schedule_version", name="uq_task_history_task_version"),
        sa.CheckConstraint(
            "old_schedule_version > 0 AND new_schedule_version = old_schedule_version + 1",
            name="ck_task_history_versions",
        ),
    )


def downgrade() -> None:
    op.drop_table("task_reschedule_history")
    op.drop_constraint("uq_tasks_id_user_id", "tasks", type_="unique")
