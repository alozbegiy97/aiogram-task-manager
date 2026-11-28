import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from app.config.reminders import DEFAULT_BATCH_SIZE, MAX_BATCH_SIZE, MINIMUM_SENDING_LEASE, SENDING_LEASE


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
    )

    database_url: SecretStr

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        raw_url = value.get_secret_value()
        try:
            url = make_url(raw_url)
        except (ArgumentError, ValueError):
            raise ValueError("DATABASE_URL must be a PostgreSQL URL") from None
        if url.drivername != "postgresql+asyncpg" or not url.host or not url.database:
            raise ValueError(
                "DATABASE_URL must use postgresql+asyncpg and specify a host and database"
            )
        if url.port is not None and not 1 <= url.port <= 65535:
            raise ValueError("DATABASE_URL port must be between 1 and 65535")
        return value


class TelegramSettings(DatabaseSettings):
    telegram_bot_token: SecretStr

    @field_validator("telegram_bot_token")
    @classmethod
    def validate_token_format(cls, value: SecretStr) -> SecretStr:
        if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", value.get_secret_value()):
            raise ValueError("TELEGRAM_BOT_TOKEN must have Telegram bot token format")
        return value


class Settings(TelegramSettings):
    default_timezone: str = "Asia/Bishkek"

    @field_validator("default_timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError("DEFAULT_TIMEZONE must be a valid IANA time zone") from None
        return value


class SchedulerSettings(TelegramSettings):
    scheduler_interval_seconds: float = Field(default=2.0, ge=0.1, le=30)
    scheduler_batch_size: int = Field(default=DEFAULT_BATCH_SIZE, ge=1, le=MAX_BATCH_SIZE)
    scheduler_max_parallel: int = Field(default=5, ge=1, le=5)
    scheduler_shutdown_timeout_seconds: float = Field(
        default=30.0, ge=MINIMUM_SENDING_LEASE.total_seconds(), le=SENDING_LEASE.total_seconds(),
    )
