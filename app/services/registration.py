from enum import Enum, auto

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.processed_updates import record_update
from app.repositories.users import UserRepository


class RegistrationResult(Enum):
    CREATED = auto()
    EXISTING_USER = auto()
    DUPLICATE_UPDATE = auto()


class RegistrationService:
    def __init__(
        self, session_factory: async_sessionmaker[AsyncSession], default_timezone: str
    ) -> None:
        self.session_factory = session_factory
        self.default_timezone = default_timezone

    async def register(
        self,
        *,
        bot_id: int,
        update_id: int,
        telegram_id: int,
        username: str | None,
        first_name: str,
    ) -> RegistrationResult:
        async with self.session_factory.begin() as session:
            if not await record_update(session, bot_id=bot_id, update_id=update_id):
                return RegistrationResult.DUPLICATE_UPDATE

            users = UserRepository(session)
            user_id = await users.insert_user(
                telegram_id=telegram_id, username=username, first_name=first_name
            )
            if user_id is None:
                return RegistrationResult.EXISTING_USER

            users.add_default_settings(user_id, self.default_timezone)
            return RegistrationResult.CREATED
