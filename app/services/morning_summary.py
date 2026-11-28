from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

from app.services.summary_calendar import UtcInterval
from app.services.summary_formatting import SummaryTask as SummaryTask, russian_weekday_date, title_in_line


@dataclass(frozen=True, slots=True)
class MorningSummary:
    text: str
    day_count: int
    overdue_count: int


def format_morning_summary(
    tasks: Iterable[SummaryTask], *, period_start_date: date, timezone: str,
    day: UtcInterval, snapshot_at: datetime,
) -> MorningSummary:
    zone = ZoneInfo(timezone)
    if snapshot_at.utcoffset() is None:
        raise ValueError("snapshot_at must include a time zone")
    snapshot_at = snapshot_at.astimezone(UTC)
    day_count = 0
    upcoming = []
    overdue = []
    timed_tasks = []
    for task in tasks:
        if task.due_at.utcoffset() is None:
            raise ValueError("task deadlines must include a time zone")
        timed_tasks.append((task.due_at.astimezone(UTC), task))
    for due_at, task in sorted(timed_tasks, key=lambda item: (item[0], item[1].id)):
        if due_at >= day.end:
            continue
        in_day = due_at >= day.start
        day_count += int(in_day)
        is_overdue = due_at < snapshot_at
        if not is_overdue and not in_day:
            continue
        deadline = due_at.astimezone(zone)
        clock = deadline.strftime("%H:%M")
        if is_overdue and deadline.date() != period_start_date:
            clock = f"{deadline:%d.%m.%Y} {clock}"
        line = f"• {clock} — {title_in_line(task.title)}"
        (overdue if is_overdue else upcoming).append(line)

    lines = [
        "Доброе утро!",
        russian_weekday_date(period_start_date),
        f"Открытых задач дня: {day_count}",
        f"Просроченных задач: {len(overdue)}",
    ]
    if upcoming:
        lines.extend(("", "Задачи дня", *upcoming))
    elif day_count == 0:
        lines.extend(("", "На этот день открытых задач нет."))
    if overdue:
        lines.extend(("", "Просроченные задачи", *overdue))
    return MorningSummary("\n".join(lines), day_count, len(overdue))
