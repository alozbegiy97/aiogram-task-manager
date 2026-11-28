from collections.abc import Sequence
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy import Row, Select, func, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.database.models import Task, TaskStatus


TaskCursor = tuple[datetime, int]


class TaskRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create(
        self,
        *,
        user_id: int,
        title: str,
        due_at: datetime,
        timezone: str,
        main_reminder_enabled: bool = True,
        before_reminder_minutes: int | None = None,
    ) -> Task:
        title = title.strip()
        if not title:
            raise ValueError("title must not be blank")
        if due_at.utcoffset() is None:
            raise ValueError("due_at must include a time zone")
        ZoneInfo(timezone)

        task = Task(
            user_id=user_id,
            title=title,
            due_at=due_at.astimezone(UTC),
            timezone=timezone,
            main_reminder_enabled=main_reminder_enabled,
            before_reminder_minutes=before_reminder_minutes,
        )
        self.session.add(task)
        await self.session.flush()
        return task

    async def get(self, *, user_id: int, task_id: int) -> Task | None:
        return await self.session.scalar(self._visible_tasks(user_id).where(Task.id == task_id))

    async def get_for_update(
        self, *, user_id: int, task_id: int, include_deleted: bool = False,
    ) -> Task | None:
        statement = select(Task).where(Task.user_id == user_id) if include_deleted else self._visible_tasks(user_id)
        return await self.session.scalar(statement.where(Task.id == task_id).with_for_update())

    async def lock_owned_batch(self, task_owners: set[tuple[int, int]]) -> Sequence[Task]:
        if not task_owners:
            return ()
        statement = (
            select(Task)
            .where(tuple_(Task.id, Task.user_id).in_(sorted(task_owners)))
            .order_by(Task.id)
            .with_for_update()
        )
        return (await self.session.scalars(statement)).all()

    async def highest_task_id(self) -> int:
        return await self.session.scalar(select(func.max(Task.id))) or 0

    async def pending_batch_for_update(
        self, *, after_id: int, through_id: int, limit: int,
    ) -> Sequence[Task]:
        statement = (
            select(Task)
            .where(Task.id > after_id, Task.id <= through_id, Task.status == TaskStatus.PENDING)
            .order_by(Task.id)
            .limit(limit)
            .with_for_update()
        )
        return (await self.session.scalars(statement)).all()

    async def exists(self, *, user_id: int, task_id: int) -> bool:
        matching = self._visible_tasks(user_id).where(Task.id == task_id)
        return bool(await self.session.scalar(select(matching.exists())))

    async def list_open(
        self,
        *,
        user_id: int,
        limit: int = 20,
        after: TaskCursor | None = None,
        before: TaskCursor | None = None,
    ) -> Sequence[Task]:
        """Pass the last task's (due_at, id) to fetch the next page."""
        statement = self._visible_tasks(user_id).where(Task.status == TaskStatus.PENDING)
        return await self._page(statement, limit, after, before)

    async def list_visible(
        self, *, user_id: int, limit: int,
        after: TaskCursor | None = None, before: TaskCursor | None = None,
    ) -> Sequence[Task]:
        return await self._page(self._visible_tasks(user_id), limit, after, before)

    async def list_for_local_day(
        self, *, user_id: int, day: date, timezone: str,
        limit: int | None = None, after: TaskCursor | None = None, before: TaskCursor | None = None,
    ) -> Sequence[Task]:
        zone = ZoneInfo(timezone)
        start = datetime.combine(day, time.min, tzinfo=zone).astimezone(UTC)
        end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=zone).astimezone(UTC)
        statement = (
            self._visible_tasks(user_id)
            .where(Task.due_at >= start, Task.due_at < end)
        )
        return await self._page(statement, limit, after, before)

    async def morning_summary_tasks(
        self, *, user_id: int, day_start: datetime, day_end: datetime, snapshot_at: datetime,
    ) -> Sequence[Row[tuple[int, str, datetime]]]:
        statement = self._open_summary_tasks(user_id, day_end).where(
            or_(Task.due_at >= day_start, Task.due_at < snapshot_at),
        )
        return (await self.session.execute(statement)).all()

    async def weekly_summary_tasks(
        self, *, user_id: int, start: datetime, end: datetime,
    ) -> Sequence[Row[tuple[int, str, datetime]]]:
        statement = self._open_summary_tasks(user_id, end).where(Task.due_at >= start)
        return (await self.session.execute(statement)).all()

    @staticmethod
    def _open_summary_tasks(user_id: int, end: datetime) -> Select[tuple[int, str, datetime]]:
        return (
            select(Task.id, Task.title, Task.due_at)
            .where(Task.user_id == user_id, Task.status == TaskStatus.PENDING, Task.due_at < end)
            .order_by(Task.due_at, Task.id)
        )

    async def _page(
        self, statement: Select[tuple[Task]], limit: int | None,
        after: TaskCursor | None, before: TaskCursor | None,
    ) -> Sequence[Task]:
        if limit is not None and limit < 1:
            raise ValueError("limit must be positive")
        if after is not None and before is not None:
            raise ValueError("choose one pagination direction")
        cursor = before if before is not None else after
        if cursor is not None and cursor[0].utcoffset() is None:
            raise ValueError("pagination cursor must include a time zone")

        key = tuple_(Task.due_at, Task.id)
        if before is not None:
            statement = statement.where(key < before).order_by(Task.due_at.desc(), Task.id.desc())
        else:
            if after is not None:
                statement = statement.where(key > after)
            statement = statement.order_by(Task.due_at, Task.id)
        rows = (await self.session.scalars(statement.limit(limit))).all()
        return list(reversed(rows)) if before is not None else rows

    @staticmethod
    def _visible_tasks(user_id: int) -> Select[tuple[Task]]:
        return select(Task).where(Task.user_id == user_id, Task.status != TaskStatus.DELETED)
