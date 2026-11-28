"""Add persistent summary schedules, jobs and immutable delivery snapshots."""

from alembic import op
import sqlalchemy as sa


revision = "0006_summary_schedules"
down_revision = "0005_notification_logs"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        'summary_schedules',
        sa.Column('id', sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.Column('user_id', sa.BigInteger(), nullable=False),
        sa.Column('kind', sa.Enum(
            'morning', 'weekly', name='ck_summary_schedules_kind', native_enum=False, create_constraint=True,
        ), nullable=False),
        sa.Column('schedule_version', sa.BigInteger(), server_default=sa.text('1'), nullable=False),
        sa.Column('initialized_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('next_run_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('next_local_date', sa.Date(), nullable=True),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.CheckConstraint(
            '(next_run_at IS NULL) = (next_local_date IS NULL) '
            'AND (initialized_at IS NOT NULL OR next_run_at IS NULL)',
            name='ck_summary_schedules_cursor',
        ),
        sa.CheckConstraint('schedule_version > 0', name='ck_summary_schedules_version'),
        sa.ForeignKeyConstraint(['user_id'], ['user_settings.user_id'], name='fk_summary_schedules_settings', ondelete='RESTRICT'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('id', 'user_id', 'kind', name='uq_summary_schedules_identity'),
        sa.UniqueConstraint('user_id', 'kind', name='uq_summary_schedules_user_kind'),
    )
    op.create_index(
        'ix_summary_schedules_due', 'summary_schedules', ['next_run_at', 'id'], unique=False,
        postgresql_where=sa.text('next_run_at IS NOT NULL'),
    )
    op.create_table(
        'summary_jobs',
        sa.Column('id', sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.Column('schedule_id', sa.BigInteger(), nullable=False),
        sa.Column('user_id', sa.BigInteger(), nullable=False),
        sa.Column('kind', sa.Enum(
            'morning', 'weekly', name='ck_summary_jobs_kind', native_enum=False, create_constraint=True,
        ), nullable=False),
        sa.Column('schedule_version', sa.BigInteger(), nullable=False),
        sa.Column('period_key', sa.Date(), nullable=False),
        sa.Column('period_start_date', sa.Date(), nullable=False),
        sa.Column('timezone', sa.Text(), nullable=False),
        sa.Column('scheduled_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
        sa.Column('status', sa.Enum(
            'pending', 'claimed', 'sending', 'sent', 'cancelled', 'failed', 'delivery_unknown',
            name='ck_summary_jobs_status', native_enum=False, create_constraint=True,
        ), server_default=sa.text("'pending'"), nullable=False),
        sa.Column('attempt_count', sa.BigInteger(), server_default=sa.text('0'), nullable=False),
        sa.Column('next_attempt_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('claim_token', sa.Uuid(), nullable=True),
        sa.Column('claimed_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('claim_expires_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('sending_started_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('sent_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('last_error', sa.String(length=64), nullable=True),
        sa.Column('snapshot_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('part_count', sa.Integer(), nullable=True),
        sa.Column('next_part_number', sa.Integer(), nullable=True),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.CheckConstraint(
            "((status IN ('claimed', 'sending') AND claim_token IS NOT NULL "
            "AND claimed_at IS NOT NULL AND claim_expires_at IS NOT NULL AND claim_expires_at > claimed_at) "
            "OR (status NOT IN ('claimed', 'sending') AND claim_token IS NULL "
            "AND claimed_at IS NULL AND claim_expires_at IS NULL))",
            name='ck_summary_jobs_claim',
        ),
        sa.CheckConstraint(
            "(kind = 'morning' AND period_key = period_start_date) OR "
            "(kind = 'weekly' AND EXTRACT(ISODOW FROM period_key) = 1 "
            "AND period_start_date BETWEEN period_key AND period_key + 6)",
            name='ck_summary_jobs_period',
        ),
        sa.CheckConstraint(
            "(snapshot_at IS NULL) = (part_count IS NULL) AND (part_count IS NULL OR part_count > 0) "
            "AND (attempt_count = 0 OR snapshot_at IS NOT NULL) "
            "AND (status NOT IN ('sent', 'delivery_unknown') OR attempt_count > 0) "
            "AND (next_part_number IS NULL OR (part_count IS NOT NULL AND next_part_number BETWEEN 1 AND part_count))",
            name='ck_summary_jobs_snapshot',
        ),
        sa.CheckConstraint(
            "(status = 'pending') = (next_attempt_at IS NOT NULL) AND "
            "(next_attempt_at IS NULL OR (next_attempt_at >= scheduled_at AND next_attempt_at < expires_at))",
            name='ck_summary_jobs_next_attempt',
        ),
        sa.CheckConstraint(
            "(status = 'sending') = (sending_started_at IS NOT NULL) AND "
            "(status <> 'sending' OR (sending_started_at >= claimed_at "
            "AND sending_started_at < claim_expires_at AND sending_started_at >= scheduled_at "
            "AND sending_started_at < expires_at AND next_part_number IS NOT NULL AND attempt_count > 0))",
            name='ck_summary_jobs_sending',
        ),
        sa.CheckConstraint(
            "(status IN ('sent', 'failed', 'cancelled', 'delivery_unknown')) = (finished_at IS NOT NULL) "
            "AND (status = 'sent') = (sent_at IS NOT NULL) "
            "AND (sent_at IS NULL OR sent_at <= finished_at)",
            name='ck_summary_jobs_finished',
        ),
        sa.CheckConstraint(
            "scheduled_at < expires_at AND "
            "(kind <> 'weekly' OR expires_at - scheduled_at = INTERVAL '24 hours')",
            name='ck_summary_jobs_window',
        ),
        sa.CheckConstraint("timezone ~ '[^[:space:]]'", name='ck_summary_jobs_timezone'),
        sa.CheckConstraint('attempt_count >= 0', name='ck_summary_jobs_attempts'),
        sa.CheckConstraint('schedule_version > 0', name='ck_summary_jobs_version'),
        sa.ForeignKeyConstraint(
            ['schedule_id', 'user_id', 'kind'],
            ['summary_schedules.id', 'summary_schedules.user_id', 'summary_schedules.kind'],
            name='fk_summary_jobs_schedule', ondelete='RESTRICT',
        ),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('id', 'user_id', 'kind', name='uq_summary_jobs_identity'),
        sa.UniqueConstraint('user_id', 'kind', 'period_key', name='uq_summary_jobs_period'),
    )
    op.create_index(
        'ix_summary_jobs_active_claim_expiry', 'summary_jobs', ['claim_expires_at', 'id'], unique=False,
        postgresql_where=sa.text("status IN ('claimed', 'sending')"),
    )
    op.create_index(
        'ix_summary_jobs_pending_next_attempt', 'summary_jobs', ['next_attempt_at', 'id'], unique=False,
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.create_index('ix_summary_jobs_schedule', 'summary_jobs', ['schedule_id', 'id'], unique=False)
    op.create_table(
        'summary_job_parts',
        sa.Column('id', sa.BigInteger(), sa.Identity(always=False), nullable=False),
        sa.Column('summary_job_id', sa.BigInteger(), nullable=False),
        sa.Column('part_number', sa.Integer(), nullable=False),
        sa.Column('body', sa.Text(), nullable=False),
        sa.Column('status', sa.Enum(
            'pending', 'sending', 'sent', 'cancelled', 'failed', 'delivery_unknown',
            name='ck_summary_parts_status', native_enum=False, create_constraint=True,
        ), server_default=sa.text("'pending'"), nullable=False),
        sa.Column('attempt_count', sa.SmallInteger(), server_default=sa.text('0'), nullable=False),
        sa.Column('sending_started_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('sent_at', sa.DateTime(timezone=True), nullable=True),
        sa.Column('last_error', sa.String(length=64), nullable=True),
        sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.Column('updated_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
        sa.CheckConstraint(
            "(status IN ('sent', 'failed', 'cancelled', 'delivery_unknown')) = (finished_at IS NOT NULL) "
            "AND (status = 'sent') = (sent_at IS NOT NULL) "
            "AND (sent_at IS NULL OR (sent_at >= sending_started_at AND sent_at <= finished_at)) "
            "AND (finished_at IS NULL OR sending_started_at IS NULL OR finished_at >= sending_started_at)",
            name='ck_summary_parts_finished',
        ),
        sa.CheckConstraint(
            "(status NOT IN ('sending', 'sent', 'delivery_unknown') OR sending_started_at IS NOT NULL) "
            "AND (sending_started_at IS NULL OR attempt_count > 0)",
            name='ck_summary_parts_sending',
        ),
        sa.CheckConstraint("body ~ '[^[:space:]]'", name='ck_summary_parts_body'),
        sa.CheckConstraint('attempt_count BETWEEN 0 AND 3', name='ck_summary_parts_attempts'),
        sa.CheckConstraint('part_number > 0', name='ck_summary_parts_number'),
        sa.ForeignKeyConstraint(['summary_job_id'], ['summary_jobs.id'], name='fk_summary_parts_job', ondelete='RESTRICT'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('id', 'summary_job_id', name='uq_summary_parts_identity'),
        sa.UniqueConstraint('summary_job_id', 'part_number', name='uq_summary_parts_number'),
    )

    # Seed identities only. Calendar calculation starts in the next development stage.
    op.execute(
        "INSERT INTO summary_schedules (user_id, kind) "
        "SELECT settings.user_id, kinds.kind FROM user_settings AS settings "
        "CROSS JOIN (VALUES ('morning'), ('weekly')) AS kinds(kind)"
    )

    op.drop_constraint("ck_notification_logs_type", "notification_logs", type_="check")
    op.alter_column(
        "notification_logs", "notification_type", existing_type=sa.String(6), type_=sa.String(7),
        existing_nullable=False,
    )
    op.alter_column("notification_logs", "reminder_job_id", existing_type=sa.BigInteger(), nullable=True)
    op.add_column("notification_logs", sa.Column("summary_job_id", sa.BigInteger(), nullable=True))
    op.add_column("notification_logs", sa.Column("summary_job_part_id", sa.BigInteger(), nullable=True))
    op.create_check_constraint(
        "ck_notification_logs_type", "notification_logs",
        "notification_type IN ('main', 'before', 'morning', 'weekly')",
    )
    op.create_check_constraint(
        "ck_notification_logs_source", "notification_logs",
        "num_nonnulls(reminder_job_id, summary_job_id) = 1 AND "
        "(summary_job_id IS NULL) = (summary_job_part_id IS NULL)",
    )
    op.create_check_constraint(
        "ck_notification_logs_source_type", "notification_logs",
        "(reminder_job_id IS NULL OR notification_type NOT IN ('morning', 'weekly')) "
        "AND (summary_job_id IS NULL OR notification_type NOT IN ('main', 'before'))",
    )
    op.create_foreign_key(
        "fk_notification_logs_summary_owner_kind", "notification_logs", "summary_jobs",
        ["summary_job_id", "user_id", "notification_type"], ["id", "user_id", "kind"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_notification_logs_summary_part", "notification_logs", "summary_job_parts",
        ["summary_job_part_id", "summary_job_id"], ["id", "summary_job_id"],
        ondelete="RESTRICT",
    )
    op.create_unique_constraint(
        "uq_notification_logs_summary_attempt", "notification_logs", ["summary_job_part_id", "attempt_number"],
    )


def downgrade() -> None:
    # Exclude writers between the history guard and destructive DDL, including in offline SQL.
    op.execute(
        "LOCK TABLE user_settings, summary_schedules, summary_jobs, summary_job_parts, "
        "notification_logs IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $guard$
        BEGIN
            IF EXISTS (SELECT 1 FROM summary_jobs)
                OR EXISTS (SELECT 1 FROM summary_job_parts)
                OR EXISTS (
                    SELECT 1 FROM notification_logs
                    WHERE summary_job_id IS NOT NULL OR summary_job_part_id IS NOT NULL
                )
            THEN
                RAISE EXCEPTION 'Cannot downgrade 0006: summary history exists'
                    USING ERRCODE = '23514';
            END IF;
        END;
        $guard$
    """)
    op.drop_constraint("uq_notification_logs_summary_attempt", "notification_logs", type_="unique")
    op.drop_constraint("fk_notification_logs_summary_part", "notification_logs", type_="foreignkey")
    op.drop_constraint("fk_notification_logs_summary_owner_kind", "notification_logs", type_="foreignkey")
    op.drop_constraint("ck_notification_logs_source_type", "notification_logs", type_="check")
    op.drop_constraint("ck_notification_logs_source", "notification_logs", type_="check")
    op.drop_constraint("ck_notification_logs_type", "notification_logs", type_="check")
    op.drop_column("notification_logs", "summary_job_part_id")
    op.drop_column("notification_logs", "summary_job_id")
    op.alter_column("notification_logs", "reminder_job_id", existing_type=sa.BigInteger(), nullable=False)
    op.alter_column(
        "notification_logs", "notification_type", existing_type=sa.String(7), type_=sa.String(6),
        existing_nullable=False,
    )
    op.create_check_constraint(
        "ck_notification_logs_type", "notification_logs", "notification_type IN ('main', 'before')",
    )
    op.drop_table("summary_job_parts")
    op.drop_table("summary_jobs")
    op.drop_table("summary_schedules")
