from __future__ import annotations

from datetime import date, datetime, time
from enum import StrEnum
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Enum,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    Time,
    UniqueConstraint,
    Uuid,
    false,
    func,
    text,
    true,
)
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class User(Base):
    __tablename__ = "users"
    __table_args__ = (UniqueConstraint("telegram_id", name="uq_users_telegram_id"),)

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    telegram_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    username: Mapped[str | None] = mapped_column(Text)
    first_name: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    settings: Mapped[UserSettings | None] = relationship(
        back_populates="user",
        cascade="save-update, merge, delete, delete-orphan",
        passive_deletes=True,
    )


class UserSettings(Base):
    __tablename__ = "user_settings"
    __table_args__ = (
        UniqueConstraint("user_id", name="uq_user_settings_user_id"),
        CheckConstraint(
            "weekly_day BETWEEN 1 AND 7", name="ck_user_settings_weekly_day"
        ),
        CheckConstraint(
            "default_reminder_before_minutes BETWEEN 1 AND 1440",
            name="ck_user_settings_reminder_before_minutes",
        ),
        # Each valid ISO day contributes once, even if repeated in the array.
        CheckConstraint(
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
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    user_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", name="fk_user_settings_user_id", ondelete="CASCADE"),
        nullable=False,
    )
    timezone: Mapped[str] = mapped_column(Text, server_default=text("'Asia/Bishkek'"))
    morning_enabled: Mapped[bool] = mapped_column(Boolean, server_default=false())
    morning_time: Mapped[time] = mapped_column(Time, server_default=text("'08:00'"))
    morning_days: Mapped[list[int]] = mapped_column(
        ARRAY(SmallInteger, dimensions=1),
        server_default=text("ARRAY[1, 2, 3, 4, 5]::smallint[]"),
    )
    weekly_enabled: Mapped[bool] = mapped_column(Boolean, server_default=false())
    weekly_day: Mapped[int] = mapped_column(SmallInteger, server_default=text("1"))
    weekly_time: Mapped[time] = mapped_column(Time, server_default=text("'09:00'"))
    default_reminder_enabled: Mapped[bool] = mapped_column(Boolean, server_default=true())
    default_reminder_before_minutes: Mapped[int | None] = mapped_column(SmallInteger)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    user: Mapped[User] = relationship(back_populates="settings")
    summary_schedules: Mapped[list[SummarySchedule]] = relationship(passive_deletes="all")


class ProcessedTelegramUpdate(Base):
    __tablename__ = "processed_telegram_updates"
    __table_args__ = (
        Index("ix_processed_telegram_updates_processed_at", "processed_at"),
    )

    bot_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    update_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class TaskStatus(StrEnum):
    PENDING = "pending"
    COMPLETED = "completed"
    DELETED = "deleted"


class Task(Base):
    __tablename__ = "tasks"
    __table_args__ = (
        UniqueConstraint("id", "user_id", name="uq_tasks_id_user_id"),
        CheckConstraint("title ~ '[^[:space:]]'", name="ck_tasks_title_not_blank"),
        CheckConstraint(
            "before_reminder_minutes BETWEEN 1 AND 1440",
            name="ck_tasks_before_reminder_minutes",
        ),
        CheckConstraint("schedule_version > 0", name="ck_tasks_schedule_version"),
        Index("ix_tasks_user_due_id", "user_id", "due_at", "id"),
        Index(
            "ix_tasks_user_pending_due_id",
            "user_id",
            "due_at",
            "id",
            postgresql_where=text("status = 'pending'"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    user_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("users.id", name="fk_tasks_user_id", ondelete="RESTRICT"),
    )
    title: Mapped[str] = mapped_column(Text)
    due_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    timezone: Mapped[str] = mapped_column(Text)
    status: Mapped[TaskStatus] = mapped_column(
        Enum(
            TaskStatus,
            values_callable=lambda statuses: [status.value for status in statuses],
            native_enum=False,
            create_constraint=True,
            name="ck_tasks_status",
        ),
        server_default=text("'pending'"),
    )
    main_reminder_enabled: Mapped[bool] = mapped_column(Boolean, server_default=true())
    before_reminder_minutes: Mapped[int | None] = mapped_column(SmallInteger)
    schedule_version: Mapped[int] = mapped_column(Integer, server_default=text("1"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TaskRescheduleHistory(Base):
    __tablename__ = "task_reschedule_history"
    __table_args__ = (
        ForeignKeyConstraint(
            ["task_id", "user_id"], ["tasks.id", "tasks.user_id"],
            name="fk_task_history_task_owner", ondelete="RESTRICT",
        ),
        UniqueConstraint("task_id", "new_schedule_version", name="uq_task_history_task_version"),
        CheckConstraint(
            "old_schedule_version > 0 AND new_schedule_version = old_schedule_version + 1",
            name="ck_task_history_versions",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    task_id: Mapped[int] = mapped_column(BigInteger)
    user_id: Mapped[int] = mapped_column(BigInteger)
    old_due_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    new_due_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    old_timezone: Mapped[str] = mapped_column(Text)
    new_timezone: Mapped[str] = mapped_column(Text)
    old_schedule_version: Mapped[int] = mapped_column(Integer)
    new_schedule_version: Mapped[int] = mapped_column(Integer)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ReminderType(StrEnum):
    MAIN = "main"
    BEFORE = "before"


class ReminderJobStatus(StrEnum):
    PENDING = "pending"
    CLAIMED = "claimed"
    SENDING = "sending"
    SENT = "sent"
    CANCELLED = "cancelled"
    FAILED = "failed"
    DELIVERY_UNKNOWN = "delivery_unknown"


class ReminderJob(Base):
    __tablename__ = "reminder_jobs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["task_id", "user_id"], ["tasks.id", "tasks.user_id"],
            name="fk_reminder_jobs_task_owner", ondelete="RESTRICT",
        ),
        UniqueConstraint(
            "task_id", "schedule_version", "reminder_type", name="uq_reminder_jobs_task_version_type",
        ),
        UniqueConstraint("id", "user_id", name="uq_reminder_jobs_id_user_id"),
        CheckConstraint("schedule_version > 0", name="ck_reminder_jobs_version"),
        CheckConstraint("attempt_count >= 0", name="ck_reminder_jobs_attempt_count"),
        CheckConstraint(
            "(status = 'pending') = (next_attempt_at IS NOT NULL) "
            "AND (next_attempt_at IS NULL OR next_attempt_at >= scheduled_at)",
            name="ck_reminder_jobs_next_attempt",
        ),
        CheckConstraint(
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
        CheckConstraint(
            """(status NOT IN ('sending', 'sent', 'delivery_unknown') OR sending_started_at IS NOT NULL)
            AND (status NOT IN ('pending', 'claimed') OR sending_started_at IS NULL)
            AND (sending_started_at IS NULL OR attempt_count > 0)
            AND (status <> 'sending' OR (
                sending_started_at >= claimed_at AND sending_started_at < claim_expires_at
            ))""",
            name="ck_reminder_jobs_sending",
        ),
        CheckConstraint(
            "(status IN ('sent', 'cancelled', 'failed', 'delivery_unknown')) = "
            "(finished_at IS NOT NULL) AND (status = 'sent') = (sent_at IS NOT NULL)",
            name="ck_reminder_jobs_finished",
        ),
        Index(
            "ix_reminder_jobs_pending_next_attempt", "next_attempt_at", "id",
            postgresql_where=text("status = 'pending'"),
        ),
        Index(
            "ix_reminder_jobs_active_claim_expiry", "claim_expires_at", "id",
            postgresql_where=text("status IN ('claimed', 'sending')"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    task_id: Mapped[int] = mapped_column(BigInteger)
    user_id: Mapped[int] = mapped_column(BigInteger)
    reminder_type: Mapped[ReminderType] = mapped_column(
        Enum(
            ReminderType, values_callable=lambda values: [value.value for value in values],
            native_enum=False, create_constraint=True, name="ck_reminder_jobs_type",
        )
    )
    schedule_version: Mapped[int] = mapped_column(Integer)
    scheduled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[ReminderJobStatus] = mapped_column(
        Enum(
            ReminderJobStatus, values_callable=lambda values: [value.value for value in values],
            native_enum=False, create_constraint=True, name="ck_reminder_jobs_status",
        ),
        server_default=text("'pending'"),
    )
    attempt_count: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_token: Mapped[UUID | None] = mapped_column(Uuid)
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    sending_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class SummaryScheduleKind(StrEnum):
    MORNING = "morning"
    WEEKLY = "weekly"


class SummarySchedule(Base):
    __tablename__ = "summary_schedules"
    __table_args__ = (
        UniqueConstraint("user_id", "kind", name="uq_summary_schedules_user_kind"),
        UniqueConstraint("id", "user_id", "kind", name="uq_summary_schedules_identity"),
        CheckConstraint("schedule_version > 0", name="ck_summary_schedules_version"),
        CheckConstraint(
            "(next_run_at IS NULL) = (next_local_date IS NULL) "
            "AND (initialized_at IS NOT NULL OR next_run_at IS NULL)",
            name="ck_summary_schedules_cursor",
        ),
        Index(
            "ix_summary_schedules_due", "next_run_at", "id",
            postgresql_where=text("next_run_at IS NOT NULL"),
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    user_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("user_settings.user_id", name="fk_summary_schedules_settings", ondelete="RESTRICT"),
    )
    kind: Mapped[SummaryScheduleKind] = mapped_column(Enum(
        SummaryScheduleKind, values_callable=lambda values: [value.value for value in values],
        native_enum=False, create_constraint=True, name="ck_summary_schedules_kind",
    ))
    schedule_version: Mapped[int] = mapped_column(BigInteger, server_default=text("1"))
    initialized_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_local_date: Mapped[date | None] = mapped_column(Date)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(),
    )


class SummaryJob(Base):
    __tablename__ = "summary_jobs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["schedule_id", "user_id", "kind"], ["summary_schedules.id", "summary_schedules.user_id", "summary_schedules.kind"],
            name="fk_summary_jobs_schedule", ondelete="RESTRICT",
        ),
        UniqueConstraint("user_id", "kind", "period_key", name="uq_summary_jobs_period"),
        UniqueConstraint("id", "user_id", "kind", name="uq_summary_jobs_identity"),
        CheckConstraint("schedule_version > 0", name="ck_summary_jobs_version"),
        CheckConstraint("timezone ~ '[^[:space:]]'", name="ck_summary_jobs_timezone"),
        CheckConstraint(
            "(kind = 'morning' AND period_key = period_start_date) OR "
            "(kind = 'weekly' AND EXTRACT(ISODOW FROM period_key) = 1 "
            "AND period_start_date BETWEEN period_key AND period_key + 6)",
            name="ck_summary_jobs_period",
        ),
        CheckConstraint(
            "scheduled_at < expires_at AND "
            "(kind <> 'weekly' OR expires_at - scheduled_at = INTERVAL '24 hours')",
            name="ck_summary_jobs_window",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_summary_jobs_attempts"),
        CheckConstraint(
            "(status = 'pending') = (next_attempt_at IS NOT NULL) AND "
            "(next_attempt_at IS NULL OR (next_attempt_at >= scheduled_at AND next_attempt_at < expires_at))",
            name="ck_summary_jobs_next_attempt",
        ),
        CheckConstraint(
            """((status IN ('claimed', 'sending') AND claim_token IS NOT NULL
                AND claimed_at IS NOT NULL AND claim_expires_at IS NOT NULL AND claim_expires_at > claimed_at)
                OR (status NOT IN ('claimed', 'sending') AND claim_token IS NULL
                AND claimed_at IS NULL AND claim_expires_at IS NULL))""",
            name="ck_summary_jobs_claim",
        ),
        CheckConstraint(
            "(status = 'sending') = (sending_started_at IS NOT NULL) AND "
            "(status <> 'sending' OR (sending_started_at >= claimed_at "
            "AND sending_started_at < claim_expires_at AND sending_started_at >= scheduled_at "
            "AND sending_started_at < expires_at AND next_part_number IS NOT NULL "
            "AND attempt_count > 0))",
            name="ck_summary_jobs_sending",
        ),
        CheckConstraint(
            "(status IN ('sent', 'failed', 'cancelled', 'delivery_unknown')) = (finished_at IS NOT NULL) "
            "AND (status = 'sent') = (sent_at IS NOT NULL) "
            "AND (sent_at IS NULL OR sent_at <= finished_at)",
            name="ck_summary_jobs_finished",
        ),
        CheckConstraint(
            "(snapshot_at IS NULL) = (part_count IS NULL) AND (part_count IS NULL OR part_count > 0) "
            "AND (attempt_count = 0 OR snapshot_at IS NOT NULL) "
            "AND (status NOT IN ('sent', 'delivery_unknown') OR attempt_count > 0) "
            "AND (next_part_number IS NULL OR (part_count IS NOT NULL AND next_part_number BETWEEN 1 AND part_count))",
            name="ck_summary_jobs_snapshot",
        ),
        Index("ix_summary_jobs_pending_next_attempt", "next_attempt_at", "id", postgresql_where=text("status = 'pending'")),
        Index(
            "ix_summary_jobs_active_claim_expiry", "claim_expires_at", "id",
            postgresql_where=text("status IN ('claimed', 'sending')"),
        ),
        Index("ix_summary_jobs_schedule", "schedule_id", "id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    schedule_id: Mapped[int] = mapped_column(BigInteger)
    user_id: Mapped[int] = mapped_column(BigInteger)
    kind: Mapped[SummaryScheduleKind] = mapped_column(Enum(
        SummaryScheduleKind, values_callable=lambda values: [value.value for value in values],
        native_enum=False, create_constraint=True, name="ck_summary_jobs_kind",
    ))
    schedule_version: Mapped[int] = mapped_column(BigInteger)
    period_key: Mapped[date] = mapped_column(Date)
    period_start_date: Mapped[date] = mapped_column(Date)
    timezone: Mapped[str] = mapped_column(Text)
    scheduled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[ReminderJobStatus] = mapped_column(
        Enum(
            ReminderJobStatus, values_callable=lambda values: [value.value for value in values],
            native_enum=False, create_constraint=True, name="ck_summary_jobs_status",
        ), server_default=text("'pending'"),
    )
    attempt_count: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_token: Mapped[UUID | None] = mapped_column(Uuid)
    claimed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    claim_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    sending_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(String(64))
    snapshot_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    part_count: Mapped[int | None] = mapped_column(Integer)
    next_part_number: Mapped[int | None] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(),
    )


class SummaryPartStatus(StrEnum):
    PENDING = "pending"
    SENDING = "sending"
    SENT = "sent"
    CANCELLED = "cancelled"
    FAILED = "failed"
    DELIVERY_UNKNOWN = "delivery_unknown"


class SummaryJobPart(Base):
    __tablename__ = "summary_job_parts"
    __table_args__ = (
        CheckConstraint(
            "request_reserved_at IS NULL OR (status <> 'pending' AND attempt_count > 0 "
            "AND sending_started_at IS NOT NULL AND request_reserved_at >= sending_started_at)",
            name="ck_summary_parts_request_reservation",
        ),
        UniqueConstraint("summary_job_id", "part_number", name="uq_summary_parts_number"),
        UniqueConstraint("id", "summary_job_id", name="uq_summary_parts_identity"),
        CheckConstraint("part_number > 0", name="ck_summary_parts_number"),
        CheckConstraint("body ~ '[^[:space:]]'", name="ck_summary_parts_body"),
        CheckConstraint("attempt_count BETWEEN 0 AND 3", name="ck_summary_parts_attempts"),
        CheckConstraint(
            "(status NOT IN ('sending', 'sent', 'delivery_unknown') OR sending_started_at IS NOT NULL) "
            "AND (sending_started_at IS NULL OR attempt_count > 0)",
            name="ck_summary_parts_sending",
        ),
        CheckConstraint(
            "(status IN ('sent', 'failed', 'cancelled', 'delivery_unknown')) = (finished_at IS NOT NULL) "
            "AND (status = 'sent') = (sent_at IS NOT NULL) "
            "AND (sent_at IS NULL OR (sent_at >= sending_started_at AND sent_at <= finished_at)) "
            "AND (finished_at IS NULL OR sending_started_at IS NULL OR finished_at >= sending_started_at)",
            name="ck_summary_parts_finished",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    summary_job_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("summary_jobs.id", name="fk_summary_parts_job", ondelete="RESTRICT"),
    )
    part_number: Mapped[int] = mapped_column(Integer)
    body: Mapped[str] = mapped_column(Text)
    status: Mapped[SummaryPartStatus] = mapped_column(
        Enum(
            SummaryPartStatus, values_callable=lambda values: [value.value for value in values],
            native_enum=False, create_constraint=True, name="ck_summary_parts_status",
        ), server_default=text("'pending'"),
    )
    attempt_count: Mapped[int] = mapped_column(SmallInteger, server_default=text("0"))
    sending_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    request_reserved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(),
    )


class NotificationType(StrEnum):
    MAIN = "main"
    BEFORE = "before"
    MORNING = "morning"
    WEEKLY = "weekly"


class NotificationResult(StrEnum):
    SENT = "sent"
    RETRY_AFTER = "retry_after"
    FAILED = "failed"
    DELIVERY_UNKNOWN = "delivery_unknown"


class NotificationLog(Base):
    __tablename__ = "notification_logs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["reminder_job_id", "user_id"], ["reminder_jobs.id", "reminder_jobs.user_id"],
            name="fk_notification_logs_reminder_owner", ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["summary_job_id", "user_id", "notification_type"], ["summary_jobs.id", "summary_jobs.user_id", "summary_jobs.kind"],
            name="fk_notification_logs_summary_owner_kind", ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["summary_job_part_id", "summary_job_id"], ["summary_job_parts.id", "summary_job_parts.summary_job_id"],
            name="fk_notification_logs_summary_part", ondelete="RESTRICT",
        ),
        UniqueConstraint("reminder_job_id", "attempt_number", name="uq_notification_logs_reminder_attempt"),
        UniqueConstraint("summary_job_part_id", "attempt_number", name="uq_notification_logs_summary_attempt"),
        CheckConstraint(
            "num_nonnulls(reminder_job_id, summary_job_id) = 1 AND "
            "(summary_job_id IS NULL) = (summary_job_part_id IS NULL)",
            name="ck_notification_logs_source",
        ),
        CheckConstraint(
            "(reminder_job_id IS NULL OR notification_type NOT IN ('morning', 'weekly')) "
            "AND (summary_job_id IS NULL OR notification_type NOT IN ('main', 'before'))",
            name="ck_notification_logs_source_type",
        ),
        CheckConstraint("attempt_number > 0", name="ck_notification_logs_attempt"),
        CheckConstraint("finished_at >= started_at", name="ck_notification_logs_time_order"),
        CheckConstraint(
            "((result = 'sent' AND telegram_message_id IS NOT NULL AND telegram_message_id > 0 "
            "AND error_code IS NULL AND error_message IS NULL) OR "
            "(result <> 'sent' AND telegram_message_id IS NULL "
            "AND error_code IS NOT NULL AND error_message IS NOT NULL))",
            name="ck_notification_logs_result_payload",
        ),
        Index("ix_notification_logs_user_finished", "user_id", "finished_at", "id"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    user_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("users.id", name="fk_notification_logs_user", ondelete="RESTRICT"),
    )
    reminder_job_id: Mapped[int | None] = mapped_column(BigInteger)
    notification_type: Mapped[NotificationType] = mapped_column(Enum(
        NotificationType, values_callable=lambda values: [value.value for value in values],
        native_enum=False, create_constraint=True, name="ck_notification_logs_type",
    ))
    attempt_number: Mapped[int] = mapped_column(Integer)
    result: Mapped[NotificationResult] = mapped_column(Enum(
        NotificationResult, values_callable=lambda values: [value.value for value in values],
        native_enum=False, create_constraint=True, name="ck_notification_logs_result",
    ))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    telegram_message_id: Mapped[int | None] = mapped_column(BigInteger)
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_message: Mapped[str | None] = mapped_column(String(256))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    summary_job_id: Mapped[int | None] = mapped_column(BigInteger)
    summary_job_part_id: Mapped[int | None] = mapped_column(BigInteger)
