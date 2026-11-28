from collections.abc import Collection, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import SummaryJobPart, SummaryPartStatus
from app.services.summary_messages import MessagePart


class SummaryJobPartRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def lock_for_jobs(self, job_ids: Collection[int]) -> Sequence[SummaryJobPart]:
        if not job_ids:
            return ()
        statement = (
            select(SummaryJobPart)
            .where(SummaryJobPart.summary_job_id.in_(job_ids))
            .order_by(SummaryJobPart.id)
            .with_for_update()
        )
        return (await self.session.scalars(statement)).all()

    def add_pending(self, job_id: int, parts: Sequence[MessagePart]) -> None:
        self.session.add_all(
            SummaryJobPart(
                summary_job_id=job_id, part_number=part.number, body=part.body,
                status=SummaryPartStatus.PENDING, attempt_count=0,
            )
            for part in parts
        )
