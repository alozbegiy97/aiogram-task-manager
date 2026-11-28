from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from app.services.local_time import local_time_candidates


WEEKLY_PERIOD_DAYS = 7

# Today plus two weekly cycles leaves room for one skipped occurrence.
_SEARCH_DATES = 15
_ONE_MINUTE = timedelta(minutes=1)
_ONE_MICROSECOND = timedelta(microseconds=1)


class NoSummarySlotError(ValueError):
    """No usable slot was found within the bounded search."""


@dataclass(frozen=True, slots=True)
class UtcInterval:
    """The half-open UTC interval [start, end), which may be empty."""

    start: datetime
    end: datetime


@dataclass(frozen=True, slots=True)
class SummarySlot:
    timezone: str
    period_key: date
    period_start_date: date
    scheduled_at: datetime
    expires_at: datetime
    selection: UtcInterval


def next_morning_slot(
    *, timezone: str, weekdays: Collection[int], local_time: time, start_at: datetime, inclusive: bool = True,
) -> SummarySlot:
    """Find a morning slot at or after start_at, or strictly after it if inclusive is false."""
    return _next_slot(timezone, weekdays, local_time, start_at, inclusive=inclusive, weekly=False)


def next_weekly_slot(
    *, timezone: str, weekday: int, local_time: time, start_at: datetime, inclusive: bool = True,
) -> SummarySlot:
    """Find a weekly slot using the same inclusive or strict search as the morning calendar."""
    return _next_slot(timezone, (weekday,), local_time, start_at, inclusive=inclusive, weekly=True)


def local_date_range_utc(*, timezone: str, start_date: date, end_date: date) -> UtcInterval:
    """Convert the local dates [start_date, end_date) to shared UTC boundaries."""
    if end_date < start_date:
        raise ValueError("end_date must be on or after start_date")
    zone = _load_zone(timezone)
    try:
        return UtcInterval(_day_boundary(start_date, zone), _day_boundary(end_date, zone))
    except OverflowError as error:
        raise ValueError("local date boundary is outside the datetime range") from error


def is_within_window(*, scheduled_at: datetime, expires_at: datetime, now: datetime) -> bool:
    """Check an existing release against its recorded absolute bounds."""
    start = _as_utc(scheduled_at)
    end = _as_utc(expires_at)
    current = _as_utc(now)
    if end <= start:
        raise ValueError("expires_at must be later than scheduled_at")
    return start <= current < end


def _load_zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (TypeError, ValueError, ZoneInfoNotFoundError) as error:
        raise ValueError("timezone must be a known IANA name") from error


def _as_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("absolute datetime must include a time zone")
    return value.astimezone(UTC)


def _next_slot(
    timezone: str, weekdays: Collection[int], local_time: time, start_at: datetime, *,
    inclusive: bool, weekly: bool,
) -> SummarySlot:
    if not weekdays or any(type(day) is not int or not 1 <= day <= 7 for day in weekdays):
        raise ValueError("select at least one ISO weekday from 1 to 7")
    if (
        not isinstance(local_time, time)
        or local_time.tzinfo is not None or local_time.second or local_time.microsecond
    ):
        raise ValueError("local_time must be a clock time without a time zone at minute precision")
    days = frozenset(weekdays)
    zone = _load_zone(timezone)

    try:
        start = _as_utc(start_at)
        local_start = start.astimezone(zone).date()
        for offset in range(_SEARCH_DATES):
            day = local_start + timedelta(days=offset)
            if day.isoweekday() not in days:
                continue
            scheduled_at = _scheduled_in_day(day, local_time, zone)
            if scheduled_at is None or scheduled_at < start or (not inclusive and scheduled_at == start):
                continue

            end_date = day + timedelta(days=WEEKLY_PERIOD_DAYS if weekly else 1)
            selection = UtcInterval(_day_boundary(day, zone), _day_boundary(end_date, zone))
            period_key = day - timedelta(days=day.weekday()) if weekly else day
            expires_at = scheduled_at + timedelta(hours=24) if weekly else selection.end
            if scheduled_at < expires_at:
                return SummarySlot(timezone, period_key, day, scheduled_at, expires_at, selection)
    except OverflowError as error:
        raise NoSummarySlotError("summary slot is outside the datetime range") from error
    raise NoSummarySlotError(f"no summary slot found within {_SEARCH_DATES} local dates")


def _scheduled_in_day(day: date, clock: time, zone: ZoneInfo) -> datetime | None:
    wall_time = datetime.combine(day, clock)
    while wall_time.date() == day:
        candidates = local_time_candidates(wall_time, zone)
        if candidates:
            return min(candidates)
        wall_time += _ONE_MINUTE
    return None


def _day_boundary(day: date, zone: ZoneInfo) -> datetime:
    midnight = datetime.combine(day, time.min)
    candidates = local_time_candidates(midnight, zone)
    if candidates:
        return min(candidates)

    # In a gap the two fold projections bracket the offset change in UTC.
    before, after = sorted(midnight.replace(tzinfo=zone, fold=fold).astimezone(UTC) for fold in (0, 1))
    while after - before > _ONE_MICROSECOND:
        middle = before + (after - before) // 2
        if middle.astimezone(zone).replace(tzinfo=None) >= midnight:
            after = middle
        else:
            before = middle
    return after
