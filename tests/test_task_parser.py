from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest

from app.services.task_parser import parse_task


NOW = datetime(2026, 11, 9, 3, tzinfo=UTC)  # Monday, 09:00 in Bishkek.


@pytest.mark.parametrize(
    ("message", "title", "due"),
    [
        ("Позвонить клиенту завтра в 15:00", "Позвонить клиенту", "2026-11-10T15:00"),
        ("Купить материалы через 2 часа", "Купить материалы", "2026-11-09T11:00"),
        ("Встреча с подрядчиком 12 ноября в 10:30", "Встреча с подрядчиком", "2026-11-12T10:30"),
        ("Отправить документы сегодня в 18:00", "Отправить документы", "2026-11-09T18:00"),
        ("Проверить проект через 30 минут", "Проверить проект", "2026-11-09T09:30"),
        ("Запланировать звонок через 1 час", "Запланировать звонок", "2026-11-09T10:00"),
        ("Позвонить завтра в 10:00", "Позвонить", "2026-11-10T10:00"),
        ("Позвонить сегодня в 15:00", "Позвонить", "2026-11-09T15:00"),
        ("Проверить почту через 2 дня", "Проверить почту", "2026-11-11T09:00"),
        ("В пятницу в 15:00 проверить смету", "проверить смету", "2026-11-13T15:00"),
        ("В среду в 15:00 отправить файл", "отправить файл", "2026-11-11T15:00"),
        ("В субботу в 15:00 отправить файл", "отправить файл", "2026-11-14T15:00"),
        ("Созвон в понедельник в 15:00", "Созвон", "2026-11-09T15:00"),
        ("Созвон в понедельник в 08:00", "Созвон", "2026-11-16T08:00"),
        ("Позвонить послезавтра в 3 часа дня", "Позвонить", "2026-11-11T15:00"),
        ("Позвонить в 15:00", "Позвонить", "2026-11-09T15:00"),
        ("Позвонить 09.11 в 08:00", "Позвонить", "2027-11-09T08:00"),
        ("Позвонить 9 ноября в 09:00", "Позвонить", "2027-11-09T09:00"),
        ("Позвонить 12.11.2026 в 10:30", "Позвонить", "2026-11-12T10:30"),
        ("Позвонить 2026-11-12 в 10:30", "Позвонить", "2026-11-12T10:30"),
        ("Позвонить 12 НОЯБРЯ 2026 г. в 10:30", "Позвонить", "2026-11-12T10:30"),
        ("Позвонить 29 февраля в 10:00", "Позвонить", "2028-02-29T10:00"),
        (
            "В «Ромашку» завтра в 10:00 отправить счёт",
            "В «Ромашку» отправить счёт",
            "2026-11-10T10:00",
        ),
        (
            "Отправить отчёт за 12 ноября завтра в 10:00",
            "Отправить отчёт за 12 ноября",
            "2026-11-10T10:00",
        ),
        (
            "Отправить «Встреча в 19:00» завтра в 10:00",
            "Отправить «Встреча в 19:00»",
            "2026-11-10T10:00",
        ),
        (
            "Обновить Python 3.12, завтра в 15:00.",
            "Обновить Python 3.12",
            "2026-11-10T15:00",
        ),
        ("Купить 3 тетради завтра, в 10:00", "Купить 3 тетради", "2026-11-10T10:00"),
    ],
)
def test_resolves_exact_deadline_and_extracts_title(message, title, due):
    result = parse_task(message, now=NOW)

    assert result.title == title
    assert result.due_at == datetime.fromisoformat(f"{due}+06:00")
    assert result.due_at.tzinfo == ZoneInfo("Asia/Bishkek")
    assert not result.needs_date and not result.needs_time and result.error is None
    assert result.local_date == result.due_at.date()
    assert result.local_time == result.due_at.time()


@pytest.mark.parametrize(
    ("message", "title", "needs_date", "needs_time", "day", "clock"),
    [
        ("Позвонить", "Позвонить", True, True, None, None),
        ("Позвонить завтра", "Позвонить", False, True, date(2026, 11, 10), None),
        ("Позвонить 12 ноября", "Позвонить", False, True, date(2026, 11, 12), None),
        ("Позвонить в пятницу", "Позвонить", False, True, date(2026, 11, 13), None),
        ("Позвонить 09.11", "Позвонить", False, True, date(2026, 11, 9), None),
        ("Позвонить в 08:00", "Позвонить", True, False, None, time(8)),
        ("Позвонить в 09:00", "Позвонить", True, False, None, time(9)),
        ("Скинуть «встреча завтра»", "Скинуть «встреча завтра»", True, True, None, None),
        ("Отправить через сайт", "Отправить через сайт", True, True, None, None),
    ],
)
def test_missing_components_are_kept_missing(message, title, needs_date, needs_time, day, clock):
    result = parse_task(message, now=NOW)

    assert result.title == title and result.due_at is None
    assert (result.needs_date, result.needs_time) == (needs_date, needs_time)
    assert (result.local_date, result.local_time) == (day, clock)
    if clock is None:
        assert result.error is None
    else:
        assert "уже прошло" in result.error


@pytest.mark.parametrize(
    ("message", "error"),
    [
        ("Звонок 31 февраля в 10:30", "Некорректная календарная дата"),
        ("Звонок 29 февраля 2026 в 10:30", "Некорректная календарная дата"),
        ("Звонок 31.04", "Некорректная календарная дата"),
        ("Звонок 2026-13-12 в 10:30", "Некорректная календарная дата"),
        ("Звонок 12 ноября 0000 в 10:30", "Некорректная календарная дата"),
        ("Звонок завтра в 25:00", "Некорректное время"),
        ("Звонок в 15:99", "Некорректное время"),
        ("Звонок в 15:0", "Некорректное время"),
        ("Звонок в 150:00", "Некорректное время"),
        ("Звонок в 3 часа", "Уточните время"),
        ("Звонок завтра в 3", "Уточните время"),
        ("Звонок завтра или послезавтра в 15:00", "неоднозначен"),
        ("Звонок завтра в 15:00 или в 16:00", "неоднозначен"),
        ("Звонок завтра в 15:00–16:00", "неоднозначен"),
        ("Звонок 12–14 ноября в 15:00", "неоднозначен"),
        ("Звонок 03/04 в 10:30", "Неоднозначный формат даты"),
        ("Звонок 12.11.26 в 10:30", "Неоднозначный формат даты"),
        ("Звонок через 2 часа 30 минут", "неоднозначен"),
        ("Звонок через 1,5 часа", "неоднозначен"),
        ("Звонок через 2 дня в 15:00", "неоднозначен"),
        ("Звонок не завтра в 15:00", "неоднозначен"),
        ("Звонок в следующую пятницу в 15:00", "неоднозначен"),
        ("Звонок завтра в 15:00 МСК", "неоднозначен"),
        ("Звонок через 0 минут", "положительный интервал"),
        ("Звонок через -2 часа", "положительный интервал"),
        ("Звонок через 9999999999999999999 дней", "слишком большой"),
        ("Звонок вчера", "уже прошёл"),
        ("Звонок сегодня в 07:00", "уже прошёл"),
        ("Звонок 2026-11-01 в 15:00", "уже прошёл"),
    ],
)
def test_impossible_past_and_ambiguous_deadlines_are_rejected(message, error):
    result = parse_task(message, now=NOW)

    assert result.due_at is None
    assert error in result.error
    assert result.needs_date or result.needs_time


@pytest.mark.parametrize("message", ["", "   ", "завтра в 15:00", "через 30 минут!", "в пятницу."])
def test_requires_nonempty_title(message):
    result = parse_task(message, now=NOW)

    assert result.title == "" and result.due_at is None
    assert result.error == "Добавьте название задачи."


@pytest.mark.parametrize(
    ("message", "due"),
    [
        ("Звонок через 30 минут", "2027-01-01T00:20+06:00"),
        ("Звонок завтра в 00:00", "2027-01-01T00:00+06:00"),
        ("Звонок 1 января в 00:00", "2027-01-01T00:00+06:00"),
        ("Звонок через 2 дня", "2027-01-02T23:50+06:00"),
    ],
)
def test_crosses_local_midnight_and_end_of_year(message, due):
    now = datetime(2026, 12, 31, 17, 50, tzinfo=UTC)
    result = parse_task(message, now=now)

    assert result.due_at == datetime.fromisoformat(due)


@pytest.mark.parametrize("message", ["Звонок сегодня в 05:00", "Звонок в 05:00"])
def test_today_uses_the_users_date_when_utc_is_still_on_the_previous_day(message):
    now = datetime(2026, 12, 31, 22, 50, tzinfo=UTC)

    result = parse_task(message, now=now)

    assert result.due_at == datetime.fromisoformat("2027-01-01T05:00+06:00")


@pytest.mark.parametrize(
    ("now", "elapsed_hours", "day"),
    [
        ("2026-03-07T10:15-05:00", 47, date(2026, 3, 9)),
        ("2026-10-31T10:15-04:00", 49, date(2026, 11, 2)),
    ],
)
def test_relative_calendar_days_preserve_wall_time_across_dst(now, elapsed_hours, day):
    now = datetime.fromisoformat(now)
    result = parse_task("Проверить проект через 2 дня", now=now, timezone="America/New_York")

    assert result.local_date == day and result.local_time == time(10, 15)
    assert result.due_at.astimezone(UTC) - now.astimezone(UTC) == timedelta(hours=elapsed_hours)


@pytest.mark.parametrize(
    ("now", "message", "due", "fold"),
    [
        ("2026-03-08T01:45-05:00", "Проверить через 30 минут", "2026-03-08T03:15-04:00", 0),
        ("2026-11-01T01:45-04:00", "Проверить через 30 минут", "2026-11-01T01:15-05:00", 1),
    ],
)
def test_elapsed_minutes_are_exact_even_when_the_wall_clock_jumps(now, message, due, fold):
    result = parse_task(message, now=datetime.fromisoformat(now), timezone="America/New_York")

    assert result.due_at.isoformat() == datetime.fromisoformat(due).isoformat()
    assert result.due_at.fold == fold


@pytest.mark.parametrize(
    ("now", "message", "error"),
    [
        ("2026-03-07T12:00-05:00", "Сделать завтра в 02:30", "нет из-за перевода часов"),
        ("2026-10-31T12:00-04:00", "Сделать завтра в 01:30", "повторяется"),
        ("2026-11-01T01:45-04:00", "Сделать в 01:30", "повторяется"),
        ("2026-03-06T02:30-05:00", "Сделать через 2 дня", "нет из-за перевода часов"),
        ("2026-10-30T01:30-04:00", "Сделать через 2 дня", "повторяется"),
    ],
)
def test_absolute_or_calendar_wall_times_in_dst_gap_or_fold_need_clarification(now, message, error):
    result = parse_task(message, now=datetime.fromisoformat(now), timezone="America/New_York")

    assert result.title == "Сделать"
    assert result.due_at is None and result.needs_time and not result.needs_date
    assert result.local_date is not None
    assert error in result.error


def test_requires_an_aware_reference_clock_and_known_zone():
    with pytest.raises(ValueError, match="now must include a time zone"):
        parse_task("Звонок завтра", now=NOW.replace(tzinfo=None))
    with pytest.raises(ZoneInfoNotFoundError):
        parse_task("Звонок завтра", now=NOW, timezone="Invalid/Zone")
