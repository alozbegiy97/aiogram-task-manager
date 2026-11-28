from sqlalchemy import BigInteger, UniqueConstraint

from app.database.models import ProcessedTelegramUpdate, Task, TaskStatus, User, UserSettings


def test_user_identity_and_telegram_id():
    table = User.__table__
    assert isinstance(table.c.id.type, BigInteger)
    assert table.c.id.identity is not None
    assert isinstance(table.c.telegram_id.type, BigInteger)
    assert not table.c.telegram_id.nullable
    assert any(
        isinstance(constraint, UniqueConstraint)
        and tuple(constraint.columns.keys()) == ("telegram_id",)
        for constraint in table.constraints
    )


def test_settings_belong_to_at_most_one_row_per_user():
    table = UserSettings.__table__
    assert not table.c.user_id.nullable
    assert any(
        isinstance(constraint, UniqueConstraint)
        and tuple(constraint.columns.keys()) == ("user_id",)
        for constraint in table.constraints
    )
    foreign_key, = table.c.user_id.foreign_keys
    assert foreign_key.target_fullname == "users.id"
    assert foreign_key.ondelete == "CASCADE"
    assert not User.settings.property.uselist


def test_processed_update_has_composite_key_and_timestamp_index():
    table = ProcessedTelegramUpdate.__table__
    assert tuple(table.primary_key.columns.keys()) == ("bot_id", "update_id")
    for column in (table.c.bot_id, table.c.update_id):
        assert isinstance(column.type, BigInteger)
        assert not column.nullable
    assert table.c.processed_at.type.timezone
    assert not table.c.processed_at.nullable
    assert {tuple(index.columns.keys()) for index in table.indexes} == {("processed_at",)}


def test_task_model_has_global_identity_owner_status_and_timestamp_types():
    table = Task.__table__
    assert tuple(table.primary_key.columns.keys()) == ("id",)
    assert isinstance(table.c.id.type, BigInteger)
    assert table.c.id.identity is not None
    assert not table.c.user_id.nullable
    foreign_key, = table.c.user_id.foreign_keys
    assert foreign_key.target_fullname == "users.id"
    assert foreign_key.ondelete == "RESTRICT"
    assert table.c.status.type.enums == ["pending", "completed", "deleted"]
    assert table.c.status.type.enum_class is TaskStatus
    for name in ("due_at", "created_at", "updated_at", "completed_at", "deleted_at"):
        assert table.c[name].type.timezone
    assert table.c.completed_at.nullable and table.c.deleted_at.nullable
