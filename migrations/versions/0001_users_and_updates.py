"""Create users, user settings and processed Telegram updates."""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision = "0001_users_and_updates"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "users",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("telegram_id", sa.BigInteger(), nullable=False),
        sa.Column("username", sa.Text()),
        sa.Column("first_name", sa.Text()),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("telegram_id", name="uq_users_telegram_id"),
    )
    op.create_table(
        "user_settings",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column(
            "timezone", sa.Text(), server_default=sa.text("'Asia/Bishkek'"), nullable=False
        ),
        sa.Column("morning_enabled", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.Column("morning_time", sa.Time(), server_default=sa.text("'08:00'"), nullable=False),
        sa.Column(
            "morning_days",
            postgresql.ARRAY(sa.SmallInteger(), dimensions=1),
            server_default=sa.text("ARRAY[1, 2, 3, 4, 5]::smallint[]"),
            nullable=False,
        ),
        sa.Column("weekly_enabled", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.Column("weekly_day", sa.SmallInteger(), server_default=sa.text("1"), nullable=False),
        sa.Column("weekly_time", sa.Time(), server_default=sa.text("'09:00'"), nullable=False),
        sa.Column(
            "default_reminder_enabled", sa.Boolean(), server_default=sa.true(), nullable=False
        ),
        sa.Column("default_reminder_before_minutes", sa.SmallInteger()),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("user_id", name="uq_user_settings_user_id"),
        sa.CheckConstraint("weekly_day BETWEEN 1 AND 7", name="ck_user_settings_weekly_day"),
        sa.CheckConstraint(
            "default_reminder_before_minutes BETWEEN 1 AND 1440",
            name="ck_user_settings_reminder_before_minutes",
        ),
        sa.CheckConstraint(
            """CASE WHEN coalesce(array_ndims(morning_days), 1) = 1 THEN
                cardinality(morning_days) = num_nonnulls(
                    array_position(morning_days, 1::smallint),
                    array_position(morning_days, 2::smallint),
                    array_position(morning_days, 3::smallint),
                    array_position(morning_days, 4::smallint),
                    array_position(morning_days, 5::smallint),
                    array_position(morning_days, 6::smallint),
                    array_position(morning_days, 7::smallint)
                ) ELSE false END""",
            name="ck_user_settings_morning_days",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"], ["users.id"], name="fk_user_settings_user_id", ondelete="CASCADE"
        ),
    )
    op.create_table(
        "processed_telegram_updates",
        sa.Column("bot_id", sa.BigInteger(), autoincrement=False, nullable=False),
        sa.Column("update_id", sa.BigInteger(), nullable=False),
        sa.Column(
            "processed_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.PrimaryKeyConstraint("bot_id", "update_id"),
    )
    op.create_index(
        "ix_processed_telegram_updates_processed_at",
        "processed_telegram_updates",
        ["processed_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_processed_telegram_updates_processed_at",
        table_name="processed_telegram_updates",
    )
    op.drop_table("processed_telegram_updates")
    op.drop_table("user_settings")
    op.drop_table("users")
