from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from enum import StrEnum
from zoneinfo import ZoneInfo

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.database.models import Task, TaskStatus
from app.repositories.tasks import TaskRepository
from app.repositories.users import UserRepository


PAGE_SIZE = 5


class TaskView(StrEnum):
    OPEN = "o"
    TODAY = "d"
    DONE = "c"
    DELETE = "x"


class PageDirection(StrEnum):
    NEXT = "n"
    PREVIOUS = "p"


@dataclass(frozen=True, slots=True)
class TaskPage:
    tasks: Sequence[Task]
    now: datetime
    day: date | None
    has_previous: bool
    has_next: bool


class StaleTaskPage(Exception):
    """The anchor or requested page is no longer in the current view."""


class TaskViewService:
    def __init__(
        self, sessions: async_sessionmaker[AsyncSession], *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.sessions = sessions
        self.clock = clock

    async def page(
        self, telegram_id: int, view: TaskView, *,
        anchor_id: int | None = None, direction: PageDirection = PageDirection.NEXT,
        day_key: int = 0,
    ) -> TaskPage | None:
        async with self.sessions() as session:
            settings = await UserRepository(session).get_settings_by_telegram_id(telegram_id)
            if settings is None:
                return None

            zone = ZoneInfo(settings.timezone)
            now = self.clock().astimezone(zone)
            day = now.date() if view is TaskView.TODAY else None
            repository = TaskRepository(session)
            cursor = None
            if anchor_id is not None:
                if day_key != (day.toordinal() if day else 0) or not 1 <= anchor_id <= 2**63 - 1:
                    raise StaleTaskPage
                anchor = await repository.get(user_id=settings.user_id, task_id=anchor_id)
                if anchor is None or (
                    anchor.due_at.astimezone(zone).date() != day
                    if day else view is not TaskView.DELETE and anchor.status != TaskStatus.PENDING
                ):
                    raise StaleTaskPage
                cursor = (anchor.due_at, anchor.id)

            backward = direction is PageDirection.PREVIOUS
            after = None if backward else cursor
            before = cursor if backward else None
            if view is TaskView.DELETE:
                rows = await repository.list_visible(
                    user_id=settings.user_id, limit=PAGE_SIZE + 1, after=after, before=before
                )
            elif day is None:
                rows = await repository.list_open(
                    user_id=settings.user_id, limit=PAGE_SIZE + 1, after=after, before=before
                )
            else:
                rows = await repository.list_for_local_day(
                    user_id=settings.user_id, day=day, timezone=settings.timezone,
                    limit=PAGE_SIZE + 1, after=after, before=before,
                )
            if cursor is not None and not rows:
                raise StaleTaskPage
            extra = len(rows) > PAGE_SIZE
            return TaskPage(
                tasks=rows[-PAGE_SIZE:] if backward else rows[:PAGE_SIZE],
                now=now, day=day,
                has_previous=extra if backward else cursor is not None,
                has_next=cursor is not None if backward else extra,
            )
