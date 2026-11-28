from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from app.services.summary_calendar import WEEKLY_PERIOD_DAYS
from app.services.summary_formatting import SummaryTask, russian_date, russian_weekday_date, title_in_line


@dataclass(frozen=True, slots=True)
class WeeklySummary:
    text: str
    task_count: int


def format_weekly_summary(
    tasks: Iterable[SummaryTask], *, period_start_date: date, timezone: str,
) -> WeeklySummary:
    """Format the seven local dates beginning with the scheduled release date."""
    zone = ZoneInfo(timezone)
    last_day = period_start_date + timedelta(days=WEEKLY_PERIOD_DAYS - 1)
    groups: dict[date, list[tuple[datetime, SummaryTask]]] = {}
    count = 0
    for task in tasks:
        if task.due_at.utcoffset() is None:
            raise ValueError("task deadlines must include a time zone")
        due_at = task.due_at.astimezone(UTC)
        local_day = due_at.astimezone(zone).date()
        if period_start_date <= local_day <= last_day:
            groups.setdefault(local_day, []).append((due_at, task))
            count += 1

    lines = [
        "Недельный план",
        f"{russian_date(period_start_date)} — {russian_date(last_day)}",
        f"Открытых задач: {count}",
    ]
    for day, entries in sorted(groups.items()):
        lines.extend(("", russian_weekday_date(day)))
        for due_at, task in sorted(entries, key=lambda entry: (entry[0], entry[1].id)):
            lines.append(f"• {due_at.astimezone(zone):%H:%M} · открыта — {title_in_line(task.title)}")
    if not groups:
        lines.extend(("", "На этот период открытых задач нет."))
    return WeeklySummary("\n".join(lines), count)
