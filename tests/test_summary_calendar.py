from datetime import UTC, date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from app.services import summary_calendar
from app.services.summary_calendar import (
    NoSummarySlotError,
    UtcInterval,
    is_within_window,
    local_date_range_utc,
    next_morning_slot,
    next_weekly_slot,
)


ALL_DAYS = range(1, 8)
WEEKDAYS = range(1, 6)


@pytest.mark.parametrize(("zone", "days", "start", "expected"), [
    ("Asia/Bishkek", WEEKDAYS, "2026-11-24T07:00+06:00", "2026-11-24T02:00Z"),
    ("Asia/Tashkent", (2, 4), "2026-11-24T08:01+05:00", "2026-11-26T03:00Z"),
    ("UTC", (6, 7), "2026-11-27T09:00Z", "2026-11-28T08:00Z"),
    ("UTC", (7,), "2026-11-29T08:01Z", "2026-12-06T08:00Z"),
    ("UTC", WEEKDAYS, "2026-01-30T08:01Z", "2026-02-02T08:00Z"),
    ("UTC", ALL_DAYS, "2026-12-31T08:01Z", "2027-01-01T08:00Z"),
    ("UTC", ALL_DAYS, "2028-02-28T08:01Z", "2028-02-29T08:00Z"),
])
def test_morning_search_in_local_calendar(zone, days, start, expected):
    slot = next_morning_slot(
        timezone=zone, weekdays=days, local_time=time(8), start_at=datetime.fromisoformat(start),
    )
    assert slot.timezone == zone
    assert slot.scheduled_at == datetime.fromisoformat(expected)
    assert slot.period_key == slot.period_start_date == date.fromisoformat(expected[:10])
    assert slot.selection.start <= slot.scheduled_at < slot.selection.end == slot.expires_at
    assert all(instant.tzinfo is UTC for instant in (
        slot.scheduled_at, slot.expires_at, slot.selection.start, slot.selection.end,
    ))


def test_inclusive_and_strict_advancement_at_the_same_instant_in_different_zones():
    at_slot = datetime.fromisoformat("2026-11-24T08:00+06:00")
    fields = dict(timezone="Asia/Bishkek", weekdays=(2, 4), local_time=time(8))
    first = next_morning_slot(**fields, start_at=at_slot)
    assert first.scheduled_at == datetime.fromisoformat("2026-11-24T02:00Z")
    second = next_morning_slot(**fields, start_at=first.scheduled_at, inclusive=False)
    assert second.scheduled_at == datetime.fromisoformat("2026-11-26T02:00Z")
    assert next_morning_slot(**fields, start_at=at_slot + timedelta(microseconds=1)) == second


@pytest.mark.parametrize(("zone", "day", "clock", "first", "second_fold"), [
    ("Europe/Berlin", "2026-03-29", time(2, 26), "2026-03-29T01:00Z", None),
    ("America/New_York", "2026-03-08", time(2, 5), "2026-03-08T07:00Z", None),
    ("Australia/Lord_Howe", "2026-10-04", time(2, 6), "2026-10-03T15:30Z", None),
    ("Africa/Monrovia", "1972-01-07", time(0, 5), "1972-01-07T00:45Z", None),
    ("America/Sao_Paulo", "2018-11-04", time(0), "2018-11-04T03:00Z", None),
    ("Europe/Berlin", "2026-10-25", time(2, 30), "2026-10-25T00:30Z", "2026-10-25T01:30Z"),
    ("America/New_York", "2026-11-01", time(1, 30), "2026-11-01T05:30Z", "2026-11-01T06:30Z"),
    ("Australia/Lord_Howe", "2026-04-05", time(1, 45), "2026-04-04T14:45Z", "2026-04-04T15:15Z"),
    ("America/Havana", "2025-11-02", time(0), "2025-11-02T04:00Z", "2025-11-02T05:00Z"),
])
def test_dst_slot_is_first_valid_minute_or_earliest_fold(zone, day, clock, first, second_fold):
    scheduled = datetime.fromisoformat(first)
    params = dict(timezone=zone, weekdays=ALL_DAYS, local_time=clock)
    slot = next_morning_slot(**params, start_at=scheduled)
    assert slot.scheduled_at == scheduled
    assert slot.period_key == date.fromisoformat(day)
    if second_fold is not None:
        later = datetime.fromisoformat(second_fold)
        repeated = later.astimezone(ZoneInfo(zone))
        assert repeated.replace(tzinfo=None) == datetime.combine(date.fromisoformat(day), clock)
        assert repeated.fold == 1
        after = next_morning_slot(**params, start_at=scheduled, inclusive=False)
        from_repeat = next_morning_slot(**params, start_at=later)
        assert after == from_repeat and after.period_key == slot.period_key + timedelta(days=1)


@pytest.mark.parametrize(("zone", "day", "start", "end"), [
    ("Europe/Berlin", "2026-03-29", "2026-03-28T23:00Z", "2026-03-29T22:00Z"),
    ("Europe/Berlin", "2026-10-25", "2026-10-24T22:00Z", "2026-10-25T23:00Z"),
    ("America/New_York", "2026-03-08", "2026-03-08T05:00Z", "2026-03-09T04:00Z"),
    ("America/New_York", "2026-11-01", "2026-11-01T04:00Z", "2026-11-02T05:00Z"),
    ("Australia/Lord_Howe", "2026-10-04", "2026-10-03T13:30Z", "2026-10-04T13:00Z"),
    ("Australia/Lord_Howe", "2026-04-05", "2026-04-04T13:00Z", "2026-04-05T13:30Z"),
    ("America/Sao_Paulo", "2018-11-04", "2018-11-04T03:00Z", "2018-11-05T02:00Z"),
    ("America/Havana", "2025-11-02", "2025-11-02T04:00Z", "2025-11-03T05:00Z"),
    ("Africa/Monrovia", "1972-01-07", "1972-01-07T00:44:30Z", "1972-01-08T00:00Z"),
    ("Pacific/Apia", "2011-12-30", "2011-12-30T10:00Z", "2011-12-30T10:00Z"),
])
def test_local_days_have_shared_utc_boundaries(zone, day, start, end):
    current = date.fromisoformat(day)
    previous, following, after = (current + timedelta(days=offset) for offset in (-1, 1, 2))
    today = local_date_range_utc(timezone=zone, start_date=current, end_date=following)
    first = local_date_range_utc(timezone=zone, start_date=previous, end_date=current)
    last = local_date_range_utc(timezone=zone, start_date=following, end_date=after)
    assert today == UtcInterval(datetime.fromisoformat(start), datetime.fromisoformat(end))
    assert first.end == today.start and today.end == last.start
    # A task exactly at either shared boundary belongs to one adjacent interval.
    for boundary in (today.start, today.end):
        assert sum(window.start <= boundary < window.end for window in (first, today, last)) == 1


def test_skipped_date_creates_no_slot_and_search_has_room_for_second_week():
    fields = dict(timezone="Pacific/Apia", local_time=time(8), start_at=datetime.fromisoformat("2011-12-23T19:00Z"))
    morning = next_morning_slot(**fields, weekdays=(5,))
    weekly = next_weekly_slot(**fields, weekday=5)
    assert morning.period_key == morning.period_start_date == weekly.period_start_date == date(2012, 1, 6)
    assert weekly.period_key == date(2012, 1, 2)
    assert morning.scheduled_at == weekly.scheduled_at == datetime.fromisoformat("2012-01-05T18:00Z")


def test_gap_at_end_of_day_does_not_move_slot_to_unselected_day():
    slot = next_morning_slot(
        timezone="America/Nuuk", weekdays=(6,), local_time=time(23, 30),
        start_at=datetime.fromisoformat("2026-03-28T12:00Z"),
    )
    assert slot.period_key == date(2026, 4, 4)


@pytest.mark.parametrize(("weekday", "start", "local_day", "key", "range_end"), [
    (1, "2026-11-23T00:00Z", date(2026, 11, 23), date(2026, 11, 23), date(2026, 11, 30)),
    (5, "2025-12-26T00:00Z", date(2025, 12, 26), date(2025, 12, 22), date(2026, 1, 2)),
    (5, "2026-01-30T00:00Z", date(2026, 1, 30), date(2026, 1, 26), date(2026, 2, 6)),
])
def test_week_key_and_coverage_are_independent(weekday, start, local_day, key, range_end):
    slot = next_weekly_slot(
        timezone="UTC", weekday=weekday, local_time=time(9), start_at=datetime.fromisoformat(start),
    )
    assert slot.period_start_date == local_day and slot.period_key == key
    assert slot.selection == UtcInterval(
        datetime.combine(local_day, time.min, UTC), datetime.combine(range_end, time.min, UTC),
    )
    following = next_weekly_slot(
        timezone="UTC", weekday=weekday, local_time=time(9), start_at=slot.scheduled_at, inclusive=False,
    )
    assert following.period_key == key + timedelta(days=7) and slot.selection.end == following.selection.start


@pytest.mark.parametrize(("start", "hours", "last_hour"), [
    ("2026-03-07T00:00Z", 167, 10),
    ("2026-10-31T00:00Z", 169, 8),
])
def test_week_covers_seven_local_days_but_window_is_24_absolute_hours(start, hours, last_hour):
    slot = next_weekly_slot(
        timezone="America/New_York", weekday=6, local_time=time(9), start_at=datetime.fromisoformat(start),
    )
    assert slot.selection.end - slot.selection.start == timedelta(hours=hours)
    assert slot.expires_at - slot.scheduled_at == timedelta(hours=24)
    assert slot.expires_at.astimezone(ZoneInfo(slot.timezone)).hour == last_hour


def test_weekly_catch_up_after_midnight_preserves_planned_key_and_dates():
    slot = next_weekly_slot(
        timezone="Asia/Bishkek", weekday=5, local_time=time(21, 30),
        start_at=datetime.fromisoformat("2026-11-27T12:00Z"),
    )
    after_midnight = datetime.fromisoformat("2026-11-28T02:00+06:00")
    assert is_within_window(scheduled_at=slot.scheduled_at, expires_at=slot.expires_at, now=after_midnight)
    assert slot.period_key == date(2026, 11, 23) and slot.period_start_date == date(2026, 11, 27)
    assert slot.selection == UtcInterval(
        datetime.fromisoformat("2026-11-26T18:00Z"), datetime.fromisoformat("2026-12-03T18:00Z"),
    )


@pytest.mark.parametrize(("edge", "expected"), [
    ("before_start", False), ("start", True), ("before_end", True), ("end", False), ("after_end", False),
])
@pytest.mark.parametrize("weekly", [False, True], ids=["morning", "weekly"])
def test_window_is_half_open_for_both_kinds(edge, expected, weekly):
    options = dict(
        timezone="America/New_York", local_time=time(9), start_at=datetime.fromisoformat("2026-03-08T00:00Z"),
    )
    slot = next_weekly_slot(**options, weekday=7) if weekly else next_morning_slot(**options, weekdays=(7,))
    tick = timedelta(microseconds=1)
    at = {
        "before_start": slot.scheduled_at - tick,
        "start": slot.scheduled_at,
        "before_end": slot.expires_at - tick,
        "end": slot.expires_at,
        "after_end": slot.expires_at + tick,
    }[edge]
    assert is_within_window(scheduled_at=slot.scheduled_at, expires_at=slot.expires_at, now=at) is expected


@pytest.mark.parametrize("change", [
    {"timezone": "Imaginary/Unknown"}, {"timezone": "+06:00"}, {"weekdays": ()},
    {"weekdays": (0,)}, {"weekdays": (7, 8)}, {"weekdays": (True,)}, {"weekdays": ("1",)},
    {"local_time": "08:00"}, {"local_time": time(8, tzinfo=timezone.utc)},
    {"local_time": time(8, second=1)}, {"local_time": time(8, microsecond=1)},
    {"start_at": datetime(2026, 11, 23)},
])
def test_invalid_search_inputs_raise_value_error(change):
    args = dict(timezone="UTC", weekdays=(1,), local_time=time(8), start_at=datetime(2026, 11, 23, tzinfo=UTC))
    with pytest.raises(ValueError):
        next_morning_slot(**(args | change))


def test_absolute_window_rejects_naive_and_nonpositive_bounds():
    instant = datetime(2026, 11, 23, tzinfo=UTC)
    with pytest.raises(ValueError, match="time zone"):
        is_within_window(scheduled_at=instant, expires_at=instant + timedelta(days=1), now=instant.replace(tzinfo=None))
    with pytest.raises(ValueError, match="later"):
        is_within_window(scheduled_at=instant, expires_at=instant, now=instant)


def test_missing_slots_fail_after_bounded_search(monkeypatch):
    checked = []

    def no_slot(day, clock, zone):
        checked.append(day)
        return None

    monkeypatch.setattr(summary_calendar, "_scheduled_in_day", no_slot)
    start = datetime(2026, 11, 23, tzinfo=UTC)
    with pytest.raises(NoSummarySlotError, match="15 local dates"):
        next_morning_slot(timezone="UTC", weekdays=ALL_DAYS, local_time=time(8), start_at=start)
    assert checked == [start.date() + timedelta(days=offset) for offset in range(15)]


def test_datetime_range_overflow_has_a_calendar_error():
    with pytest.raises(NoSummarySlotError, match="datetime range"):
        next_morning_slot(timezone="UTC", weekdays=ALL_DAYS, local_time=time(8), start_at=datetime.max.replace(tzinfo=UTC))
