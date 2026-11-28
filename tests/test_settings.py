import pytest
from pydantic import ValidationError

from app.config.settings import DatabaseSettings, Settings


FAKE_TOKEN = "123456:unit-test-only"
TEST_DATABASE_URL = "postgresql+asyncpg://tester:fake-password@localhost/test_db"


@pytest.fixture
def settings_env(monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", FAKE_TOKEN)
    monkeypatch.setenv("DATABASE_URL", TEST_DATABASE_URL)
    monkeypatch.delenv("DEFAULT_TIMEZONE", raising=False)


def test_settings_read_environment_and_hide_secrets(settings_env):
    settings = Settings(_env_file=None)

    assert settings.default_timezone == "Asia/Bishkek"
    assert settings.telegram_bot_token.get_secret_value() == FAKE_TOKEN
    assert settings.database_url.get_secret_value() == TEST_DATABASE_URL
    assert FAKE_TOKEN not in repr(settings)
    assert "fake-password" not in repr(settings)


def test_environment_overrides_dotenv(settings_env, tmp_path):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "TELEGRAM_BOT_TOKEN=123456:from-file\nDEFAULT_TIMEZONE=Europe/Berlin\n",
        encoding="utf-8",
    )

    settings = Settings(_env_file=env_file)

    assert settings.telegram_bot_token.get_secret_value() == FAKE_TOKEN
    assert settings.default_timezone == "Europe/Berlin"


def test_database_settings_do_not_require_telegram_token(settings_env, monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN")

    settings = DatabaseSettings(_env_file=None)

    assert settings.database_url.get_secret_value() == TEST_DATABASE_URL


@pytest.mark.parametrize(
    ("env_var", "field"),
    [("TELEGRAM_BOT_TOKEN", "telegram_bot_token"), ("DATABASE_URL", "database_url")],
)
def test_required_settings(settings_env, monkeypatch, env_var, field):
    monkeypatch.delenv(env_var)

    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None)

    assert error.value.errors()[0]["loc"] == (field,)


@pytest.mark.parametrize(
    ("env_var", "value", "field"),
    [
        ("TELEGRAM_BOT_TOKEN", "bad-token", "telegram_bot_token"),
        ("DATABASE_URL", "sqlite+aiosqlite:///test.db", "database_url"),
        ("DATABASE_URL", "postgresql://localhost/test_db", "database_url"),
        ("DATABASE_URL", "postgresql+asyncpg://localhost", "database_url"),
        ("DATABASE_URL", "postgresql+asyncpg://localhost:70000/test_db", "database_url"),
        ("DEFAULT_TIMEZONE", "Imaginary/Zone", "default_timezone"),
    ],
)
def test_invalid_settings_are_rejected(settings_env, monkeypatch, env_var, value, field):
    monkeypatch.setenv(env_var, value)

    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None)

    assert error.value.errors()[0]["loc"] == (field,)
    assert value not in str(error.value)
