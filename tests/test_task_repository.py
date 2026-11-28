import asyncio
from datetime import UTC, date, datetime, timedelta
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest

from app.database.models import TaskStatus, User
from app.repositories.tasks import TaskRepository


async def create_owners(session) -> tuple[int, int]:
    users = [User(telegram_id=2**40), User(telegram_id=2**40 + 1)]
    session.add_all(users)
    await session.flush()
    return users[0].id, users[1].id


def test_create_flushes_without_committing(run_on_postgresql):
    async def exercise(sessions):
        async with sessions.begin() as session:
            owner_id, _ = await create_owners(session)

        async with sessions() as writing:
            created = await TaskRepository(writing).create(
                user_id=owner_id,
                title="  Позвонить клиенту  ",
                due_at=datetime(2026, 11, 22, 20, tzinfo=ZoneInfo("Asia/Bishkek")),
                timezone="Asia/Bishkek",
                main_reminder_enabled=False,
                before_reminder_minutes=60,
            )
            task_id = created.id
            assert created.title == "Позвонить клиенту"
            assert created.due_at == datetime(2026, 11, 22, 14, tzinfo=UTC)
            assert created.timezone == "Asia/Bishkek"
            assert created.status is TaskStatus.PENDING and created.schedule_version == 1
            assert not created.main_reminder_enabled and created.before_reminder_minutes == 60
            async with sessions() as reading:
                assert not await TaskRepository(reading).exists(user_id=owner_id, task_id=task_id)
            await writing.rollback()

        async with sessions() as session:
            assert await TaskRepository(session).get(user_id=owner_id, task_id=task_id) is None

    run_on_postgresql(exercise)


def test_owner_scope_and_open_pagination_on_postgresql(run_on_postgresql):
    async def exercise(sessions):
        due = datetime(2026, 11, 22, 14, tzinfo=UTC)
        async with sessions.begin() as session:
            owner, other = await create_owners(session)
            repo = TaskRepository(session)

            async def add(user_id, title, due_at=due):
                return await repo.create(
                    user_id=user_id, title=title, due_at=due_at, timezone="UTC"
                )

            first_tie = await add(owner, "First tie")
            foreign = await add(other, "Someone else's task", due - timedelta(days=1))
            second_tie = await add(owner, "Second tie")
            first_due = await add(owner, "Earliest", due - timedelta(hours=1))
            completed = await add(owner, "Completed", due)
            completed.status = TaskStatus.COMPLETED
            completed.completed_at = due
            deleted = await add(owner, "Deleted", due)
            deleted.status = TaskStatus.DELETED
            deleted.deleted_at = due
            await session.flush()

            ids = {task.id for task in (first_tie, foreign, second_tie, first_due, completed, deleted)}
            assert len(ids) == 6
            assert await repo.get(user_id=owner, task_id=first_tie.id) is first_tie
            assert await repo.get(user_id=owner, task_id=completed.id) is completed
            assert await repo.get(user_id=other, task_id=foreign.id) is foreign
            assert await repo.exists(user_id=owner, task_id=first_tie.id)
            for task_id in (foreign.id, deleted.id, max(ids) + 1):
                assert await repo.get(user_id=owner, task_id=task_id) is None
                assert not await repo.exists(user_id=owner, task_id=task_id)

            page = await repo.list_open(user_id=owner, limit=2)
            assert [task.id for task in page] == [first_due.id, first_tie.id]
            last = page[-1]
            next_page = await repo.list_open(user_id=owner, limit=2, after=(last.due_at, last.id))
            assert [task.id for task in next_page] == [second_tie.id]
            last = next_page[-1]
            assert not await repo.list_open(user_id=owner, after=(last.due_at, last.id))
            assert await repo.list_open(user_id=other) == [foreign]

    run_on_postgresql(exercise)


@pytest.mark.parametrize(
    ("timezone", "day", "start_utc", "end_utc"),
    [
        ("Asia/Bishkek", "2026-11-22", "2026-11-21T18:00Z", "2026-11-22T18:00Z"),
        ("America/New_York", "2026-03-08", "2026-03-08T05:00Z", "2026-03-09T04:00Z"),
        ("America/New_York", "2026-11-01", "2026-11-01T04:00Z", "2026-11-02T05:00Z"),
        ("America/Sao_Paulo", "2018-11-04", "2018-11-04T03:00Z", "2018-11-05T02:00Z"),
    ],
    ids=["local-midnight", "short-day", "long-day", "midnight-dst-gap"],
)
def test_local_calendar_day_uses_both_utc_boundaries(
    run_on_postgresql, timezone, day, start_utc, end_utc
):
    async def exercise(sessions):
        start = datetime.fromisoformat(start_utc)
        end = datetime.fromisoformat(end_utc)
        edge = timedelta(microseconds=1)
        async with sessions.begin() as session:
            owner, other = await create_owners(session)
            repo = TaskRepository(session)

            async def add(title, due_at, user_id=owner):
                return await repo.create(
                    user_id=user_id, title=title, due_at=due_at, timezone="UTC"
                )

            await add("Previous day", start - edge)
            await add("Next day", end)
            first = await add("First instant", start)
            last = await add("Last instant", end - edge)
            last.status = TaskStatus.COMPLETED
            last.completed_at = end
            deleted = await add("Hidden from day", start)
            deleted.status = TaskStatus.DELETED
            deleted.deleted_at = end
            await add("Foreign", start, user_id=other)
            await session.flush()

            tasks = await repo.list_for_local_day(
                user_id=owner, day=date.fromisoformat(day), timezone=timezone
            )
            assert [task.id for task in tasks] == [first.id, last.id]

    run_on_postgresql(exercise)


def test_invalid_input_is_rejected_before_database_operations():
    async def exercise():
        session = AsyncMock()
        repo = TaskRepository(session)
        values = {
            "user_id": 1,
            "title": "Task",
            "due_at": datetime(2026, 11, 22, tzinfo=UTC),
            "timezone": "UTC",
        }
        with pytest.raises(ValueError, match="title"):
            await repo.create(**(values | {"title": " \t\n"}))
        with pytest.raises(ValueError, match="due_at"):
            await repo.create(**(values | {"due_at": values["due_at"].replace(tzinfo=None)}))
        with pytest.raises(ZoneInfoNotFoundError):
            await repo.create(**(values | {"timezone": "Invalid/Timezone"}))
        with pytest.raises(ValueError, match="limit"):
            await repo.list_open(user_id=1, limit=0)
        session.add.assert_not_called()
        session.flush.assert_not_awaited()

    asyncio.run(exercise())
