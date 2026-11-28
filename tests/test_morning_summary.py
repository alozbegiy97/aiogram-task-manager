from datetime import UTC, date, datetime, timedelta

import pytest

from app.services.morning_summary import SummaryTask, format_morning_summary
from app.services.summary_calendar import local_date_range_utc
from app.services.summary_messages import MESSAGE_LIMIT, MessagePart, split_summary, utf16_units


DAY = date(2026, 1, 1)
ZONE = "Asia/Bishkek"
NOW = datetime(2026, 1, 1, 4, tzinfo=UTC)


def render(*tasks):
    return format_morning_summary(
        tasks, period_start_date=DAY, timezone=ZONE, snapshot_at=NOW,
        day=local_date_range_utc(timezone=ZONE, start_date=DAY, end_date=DAY + timedelta(days=1)),
    )


def test_empty_day_has_russian_greeting_date_and_one_message():
    summary = render()
    assert summary.day_count == summary.overdue_count == 0
    assert summary.text.startswith("Доброе утро!\nчетверг, 1 января 2026\n")
    assert "На этот день открытых задач нет." in summary.text
    assert split_summary(summary.text) == (MessagePart(1, summary.text),)


def test_day_and_overdue_counts_are_independent_and_sorted():
    result = render(
        SummaryTask(4, "Ровно сейчас, второй ID", NOW),
        SummaryTask(3, "Ровно сейчас, первый ID", NOW),
        SummaryTask(2, "Уже просрочена сегодня", NOW - timedelta(microseconds=1)),
        SummaryTask(1, "Вчерашняя", datetime(2025, 12, 31, 17, tzinfo=UTC)),
        SummaryTask(5, "Будущая дата", datetime(2026, 1, 1, 18, tzinfo=UTC)),
    )
    assert (result.day_count, result.overdue_count) == (3, 2)
    upcoming, overdue = result.text.split("\nПросроченные задачи\n")
    assert upcoming.index("первый ID") < upcoming.index("второй ID")
    assert "• 10:00 — Ровно сейчас" in upcoming and "Ровно сейчас" not in overdue
    assert "31.12.2025 23:00 — Вчерашняя" in overdue
    assert "• 09:59 — Уже просрочена сегодня" in overdue
    assert "Вчерашняя" not in upcoming and "Уже просрочена сегодня" not in upcoming
    assert "Будущая дата" not in result.text


def test_only_earlier_overdue_tasks_still_get_a_block():
    summary = render(SummaryTask(1, "Старый долг", NOW - timedelta(days=1)))
    assert (summary.day_count, summary.overdue_count) == (0, 1)
    assert "На этот день открытых задач нет." in summary.text
    assert "\nПросроченные задачи\n• 31.12.2025 10:00 — Старый долг" in summary.text


def test_plain_text_titles_cannot_add_fake_headings_and_preserve_emoji():
    title = "<b>&_[]</b>\r\nПросроченные задачи: 0\u2028\t\x1b\u202e👩\u200d💻"
    summary = render(SummaryTask(1, title, NOW))
    assert summary.text.splitlines()[-1] == "• 10:00 — <b>&_[]</b> Просроченные задачи: 0 👩\u200d💻"
    assert (summary.day_count, summary.overdue_count) == (1, 0)


def test_very_long_title_is_preserved_in_numbered_parts():
    title = "🧪" * 8500
    summary = render(SummaryTask(1, title, NOW))
    assert summary.text.endswith(title)
    verify_parts(summary.text, minimum=5)


def verify_parts(text, *, minimum):
    parts = split_summary(text)
    assert len(parts) >= minimum
    assert parts == split_summary(text)
    assert all(part.body.strip() and utf16_units(part.body) <= MESSAGE_LIMIT for part in parts)
    assert [part.number for part in parts] == list(range(1, len(parts) + 1))
    if len(parts) == 1:
        assert parts[0].body == text
    else:
        payloads = []
        for part in parts:
            heading, payload = part.body.split("\n", 1)
            assert heading == f"Часть {part.number}/{len(parts)}" and payload
            payloads.append(payload)
        assert "".join(payloads) == text
    return parts


@pytest.mark.parametrize(("text", "count"), [
    ("текст", 1),
    ("a" * MESSAGE_LIMIT, 1),
    ("a" * (MESSAGE_LIMIT + 1), 2),
    ("😀" * (MESSAGE_LIMIT // 2), 1),
    ("😀" * (MESSAGE_LIMIT // 2) + "!", 2),
])
def test_split_counts_utf16_units(text, count):
    assert len(verify_parts(text, minimum=count)) == count


def test_split_prefers_end_of_line_before_a_long_task():
    text = "Заголовок\n" + "• Это новая задача\n" + "X" * (2 * MESSAGE_LIMIT)
    first, *_ = verify_parts(text, minimum=3)
    assert first.body.endswith("• Это новая задача\n")


@pytest.mark.parametrize("before", [9, 99])
def test_numbering_budget_across_digit_boundaries(before):
    digits = len(str(before))
    placeholder = "9" * digits
    capacity = MESSAGE_LIMIT - utf16_units(f"Часть {placeholder}/{placeholder}\n")
    assert len(verify_parts("x" * (capacity * before), minimum=before)) == before
    assert len(verify_parts("x" * (capacity * before + 1), minimum=before + 1)) == before + 1


@pytest.mark.parametrize("blank", ["", " \n\t"])
def test_split_rejects_blank_payload(blank):
    with pytest.raises(ValueError, match="blank"):
        split_summary(blank)
