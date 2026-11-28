from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import SummarySchedule, SummaryScheduleKind, User, UserSettings


class UserRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def insert_user(
        self,
        *,
        telegram_id: int,
        username: str | None,
        first_name: str,
    ) -> int | None:
        statement = (
            insert(User)
            .values(telegram_id=telegram_id, username=username, first_name=first_name)
            .on_conflict_do_nothing(index_elements=[User.telegram_id])
            .returning(User.id)
        )
        return await self.session.scalar(statement)

    def add_default_settings(self, user_id: int, timezone: str) -> None:
        self.session.add(UserSettings(
            user_id=user_id,
            timezone=timezone,
            summary_schedules=[SummarySchedule(kind=kind) for kind in SummaryScheduleKind],
        ))

    async def get_settings_by_telegram_id(
        self, telegram_id: int, *, for_update: bool = False,
    ) -> UserSettings | None:
        statement = (
            select(UserSettings)
            .join(User, User.id == UserSettings.user_id)
            .where(User.telegram_id == telegram_id)
        )
        if for_update:
            statement = statement.with_for_update(of=UserSettings)
        return await self.session.scalar(statement)
