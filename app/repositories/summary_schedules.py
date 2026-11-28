from collections.abc import Collection, Sequence
from datetime import datetime

from sqlalchemy import Row, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import SummarySchedule, SummaryScheduleKind, UserSettings


class SummaryScheduleRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def uninitialized(self, *, limit: int) -> Sequence[Row[tuple[int, int]]]:
        statement = (
            select(SummarySchedule.id, SummarySchedule.user_id)
            .where(SummarySchedule.initialized_at.is_(None))
            .order_by(SummarySchedule.id)
            .limit(limit)
        )
        return (await self.session.execute(statement)).all()

    async def due(self, *, now: datetime, limit: int) -> Sequence[Row[tuple[int, int, int]]]:
        statement = (
            select(SummarySchedule.id, SummarySchedule.user_id, SummarySchedule.schedule_version)
            .where(SummarySchedule.initialized_at.is_not(None), SummarySchedule.next_run_at <= now)
            .order_by(SummarySchedule.next_run_at, SummarySchedule.id)
            .limit(limit)
        )
        return (await self.session.execute(statement)).all()

    async def lock_settings(self, user_id: int) -> UserSettings | None:
        return await self.session.scalar(
            select(UserSettings).where(UserSettings.user_id == user_id).with_for_update()
        )

    async def lock(self, *, schedule_id: int, user_id: int) -> SummarySchedule | None:
        return await self.session.scalar(select(SummarySchedule).where(
            SummarySchedule.id == schedule_id, SummarySchedule.user_id == user_id,
        ).with_for_update())

    async def lock_for_kinds(
        self, *, user_id: int, kinds: Collection[SummaryScheduleKind],
    ) -> Sequence[SummarySchedule]:
        statement = (
            select(SummarySchedule)
            .where(SummarySchedule.user_id == user_id, SummarySchedule.kind.in_(kinds))
            .order_by(SummarySchedule.id)
            .with_for_update()
        )
        return (await self.session.scalars(statement)).all()
