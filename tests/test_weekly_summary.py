from datetime import date, datetime

import pytest

from app.services.summary_formatting import SummaryTask
from app.services.summary_messages import MESSAGE_LIMIT, split_summary, utf16_units
from app.services.weekly_summary import format_weekly_summary


def entry(task_id: int, title: str, due_at: str) -> SummaryTask:
    return SummaryTask(task_id, title, datetime.fromisoformat(due_at))


def test_weekly_plan_groups_and_sorts_tasks_by_local_date_deadline_and_id():
    tasks = [
        entry(9, "Две задачи на одно время", "2026-11-27T04:00Z"),
        entry(4, "Позвонить", "2026-12-01T22:15Z"),
        entry(1, "Отправить отчёт", "2026-11-27T04:00Z"),
        entry(7, "Подготовить письмо", "2026-11-26T19:30Z"),
        entry(5, "Раньше диапазона", "2026-11-26T17:59:59Z"),
        entry(6, "За пределами недели", "2026-12-03T18:00Z"),
    ]
    plan = format_weekly_summary(tasks, period_start_date=date(2026, 11, 27), timezone="Asia/Bishkek")
    assert plan.task_count == 4
    assert plan.text == (
        "Недельный план\n27 ноября 2026 — 3 декабря 2026\nОткрытых задач: 4"
        "\n\nпятница, 27 ноября 2026"
        "\n• 01:30 · открыта — Подготовить письмо"
        "\n• 10:00 · открыта — Отправить отчёт"
        "\n• 10:00 · открыта — Две задачи на одно время"
        "\n\nсреда, 2 декабря 2026"
        "\n• 04:15 · открыта — Позвонить"
    )


@pytest.mark.parametrize(("first", "last"), [
    ("2026-11-02", "8 ноября 2026"),
    ("2026-12-30", "5 января 2027"),
    ("2024-02-25", "2 марта 2024"),
])
def test_empty_range_keeps_both_dates_and_one_message(first, last):
    plan = format_weekly_summary([], period_start_date=date.fromisoformat(first), timezone="Asia/Bishkek")
    lines = plan.text.splitlines()
    assert lines[1].endswith(f" — {last}")
    assert lines[2:] == ["Открытых задач: 0", "", "На этот период открытых задач нет."]
    assert plan.task_count == 0 and len(split_summary(plan.text)) == 1


def test_fold_is_sorted_by_absolute_instant_and_leap_day_is_rendered():
    plan = format_weekly_summary([
        entry(1, "Вторая 01:15", "2026-11-01T06:15Z"),
        entry(2, "Первая 01:45", "2026-11-01T05:45Z"),
    ], period_start_date=date(2026, 10, 30), timezone="America/New_York")
    assert plan.text.index("01:45 · открыта") < plan.text.index("01:15 · открыта")
    leap = format_weekly_summary([
        entry(1, "Встреча", "2024-02-28T20:00Z"),
    ], period_start_date=date(2024, 2, 25), timezone="Asia/Bishkek")
    assert "четверг, 29 февраля 2024\n• 02:00 · открыта — Встреча" in leap.text


def test_weekly_long_unicode_plan_uses_existing_lossless_splitter():
    first_title = "<b> & *_\nложный заголовок\u202e\t👩‍💻 " + "🚀" * 3300
    second_title = "Финиш 🧪 " + "я" * 7000
    plan = format_weekly_summary([
        entry(1, first_title, "2026-11-27T04:00Z"),
        entry(2, second_title, "2026-11-30T04:00Z"),
    ], period_start_date=date(2026, 11, 27), timezone="Asia/Bishkek")
    parts = split_summary(plan.text)
    assert parts == split_summary(plan.text) and len(parts) > 2
    assert [part.number for part in parts] == list(range(1, len(parts) + 1))
    assert all(part.body.strip() and utf16_units(part.body) <= MESSAGE_LIMIT for part in parts)
    assert "".join(part.body.split("\n", 1)[1] for part in parts) == plan.text
    assert "<b> & *_ ложный заголовок 👩‍💻 " + "🚀" * 3300 in plan.text
    assert "\u202e" not in plan.text and "\nложный" not in plan.text
    assert second_title in plan.text
