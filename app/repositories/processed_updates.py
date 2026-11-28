from sqlalchemy import func, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import ProcessedTelegramUpdate


async def record_update(session: AsyncSession, *, bot_id: int, update_id: int) -> bool:
    expiration = func.now() - text("INTERVAL '72 hours'")
    statement = (
        insert(ProcessedTelegramUpdate)
        .values(bot_id=bot_id, update_id=update_id)
        .on_conflict_do_update(
            index_elements=[
                ProcessedTelegramUpdate.bot_id,
                ProcessedTelegramUpdate.update_id,
            ],
            set_={"processed_at": func.now()},
            # A randomly assigned ID can match an old row after a week of silence.
            where=ProcessedTelegramUpdate.processed_at < expiration,
        )
        .returning(ProcessedTelegramUpdate.update_id)
    )
    return await session.scalar(statement) is not None
