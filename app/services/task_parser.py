import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from dateparser import parse

from app.services.local_time import local_time_candidates


@dataclass(frozen=True, slots=True)
class TaskDraft:
    title: str
    local_date: date | None = None
    local_time: time | None = None


@dataclass(frozen=True, slots=True)
class TaskParseResult:
    title: str
    due_at: datetime | None = None
    needs_date: bool = False
    needs_time: bool = False
    error: str | None = None
    local_date: date | None = None
    local_time: time | None = None


_MONTHS = (
    "января|февраля|марта|апреля|мая|июня|июля|августа|сентября|октября|ноября|декабря"
)
_WEEKDAYS = (
    "понедельник|вторник|сред[ау]|четверг|пятниц[ау]|суббот[ау]|воскресенье"
)
_UNITS = r"минут(?:а|у|ы)?|час(?:а|ов)?|день|дня|дней"
_PREFIX = r"(?:(?:в|во|на|к|до)\s+)?"

_TEMPORAL = re.compile(
    rf"""
    (?<![\w:/.])(?:
        (?P<relative>через\s+(?P<amount>[+-]?[0-9]+)\s+(?P<unit>{_UNITS}))
      | (?P<clock>{_PREFIX}
            (?P<hour>[0-9]+):(?P<minute>[0-9]+)
            (?::(?P<second>[0-9]+))?)
      | (?P<spoken>{_PREFIX}
            (?P<spoken_hour>[0-9]{{1,2}})\s+час(?:а|ов)?\s+
            (?P<daypart>утра|дня|вечера|ночи))
      | (?P<day_word>{_PREFIX}
            (?P<word>сегодня|завтра|послезавтра|вчера|позавчера))
      | (?P<weekday>{_PREFIX}(?P<weekday_word>{_WEEKDAYS}))
      | (?P<iso>{_PREFIX}(?P<iso_value>[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}))
      | (?P<dotted>{_PREFIX}
            (?P<dot_day>[0-9]{{2}})\.(?P<dot_month>[0-9]{{2}})
            (?:\.(?P<dot_year>[0-9]{{4}}))?)
      | (?P<named>{_PREFIX}
            (?P<name_day>[0-9]{{1,2}})\s+(?P<month>{_MONTHS})
            (?:\s+(?P<name_year>[0-9]{{4}})(?:\s+(?:года|г\.))?)?)
      | (?P<unclear_date>{_PREFIX}(?:
            [0-9]{{1,2}}/[0-9]{{1,2}}(?:/[0-9]{{2,4}})?
          | [0-9]{{1,2}}-[0-9]{{1,2}}-[0-9]{{2,4}}
          | [0-9]{{1,2}}\.[0-9]{{1,2}}\.[0-9]{{2}}
        ))
      | (?P<unclear_time>(?:в|к)\s+[0-9]{{1,2}}
            (?:\s+час(?:а|ов)?|(?=\s*(?:[.!?,;]|$))))
    )(?!\w|[.:/]\d)
    """,
    re.IGNORECASE | re.VERBOSE,
)
_QUOTED = re.compile(r'«[^»]*»|"[^"\n]*"|„[^“]*“')
_TITLE_DATE = re.compile(r"\b(?:за|от)\s*$", re.IGNORECASE)
_QUALIFIER = re.compile(
    r"\b(?:(?:в|во|на|к|до)\s+)?"
    r"(?:не|около|примерно|между|следующ[а-яё]+|эт[а-яё]+)\s*$",
    re.IGNORECASE,
)
_RELATIVE_PREFIX = re.compile(
    r"\bчерез\s+(?=[+-]?[0-9]|(?:полчаса|час|минуту|день|один|два|три|несколько)\b)",
    re.IGNORECASE,
)
_EXTRA_DURATION = re.compile(rf"\s+(?:и\s+)?[0-9]+\s+(?:{_UNITS})\b", re.IGNORECASE)
_DATE_RANGE_PREFIX = re.compile(r"(?<!\w)[0-9]{1,2}\s*[-–—]\s*$")
_TIMEZONE_SUFFIX = re.compile(
    r"\s+(?:UTC|GMT|MSK|МСК)\b(?:\s*[+-][0-9]{1,2}(?::[0-9]{2})?)?",
    re.IGNORECASE,
)
_DATE_KINDS = {"day_word", "weekday", "iso", "dotted", "named", "unclear_date"}
_TIME_KINDS = {"clock", "spoken", "unclear_time"}


class _InvalidLocalTime(ValueError):
    pass


def _parse_russian_date(value: str, base: datetime, **settings: str | bool) -> date:
    parsed = parse(
        value,
        languages=["ru"],
        settings={
            "RELATIVE_BASE": base.replace(tzinfo=None),
            "TIMEZONE": "UTC",
            "RETURN_AS_TIMEZONE_AWARE": False,
            **settings,
        },
    )
    if parsed is None:
        raise ValueError("Invalid calendar date")
    return parsed.date()


def _matching_dates(token: re.Match[str], base: datetime) -> Iterator[date]:
    kind = token.lastgroup
    if kind == "day_word":
        yield _parse_russian_date(token["word"], base)
        return
    if kind == "weekday":
        # Start yesterday so today's weekday is eligible if its time is still ahead.
        nearest = _parse_russian_date(
            token["weekday_word"], base - timedelta(days=1), PREFER_DATES_FROM="future"
        )
        yield nearest
        yield nearest + timedelta(weeks=1)
        return
    if kind == "iso":
        yield date.fromisoformat(token["iso_value"])
        return

    if kind == "named":
        year = token["name_year"]
        reference_year = int(year or 2000)
        given = _parse_russian_date(
            f'{token["name_day"]} {token["month"]} {reference_year:04}',
            base,
            STRICT_PARSING=True,
        )
        if given.year != reference_year or given.day != int(token["name_day"]):
            raise ValueError("Invalid calendar date")
    else:
        year = token["dot_year"]
        given = date(int(year or 2000), int(token["dot_month"]), int(token["dot_day"]))

    if year is not None:
        yield given
        return

    # Year 2000 validates a month/day independently of this year's leap status.
    for candidate_year in range(base.year, date.max.year + 1):
        try:
            candidate = given.replace(year=candidate_year)
        except ValueError:
            continue  # The only possible invalid replacement is February 29.
        if candidate >= base.date():
            yield candidate


def _read_time(token: re.Match[str]) -> time:
    if token.lastgroup == "clock":
        if (
            len(token["hour"]) > 2
            or len(token["minute"]) != 2
            or (token["second"] and len(token["second"]) != 2)
        ):
            raise ValueError("Invalid hour, minute or second format")
        return time(int(token["hour"]), int(token["minute"]), int(token["second"] or 0))
    hour = int(token["spoken_hour"])
    if not 1 <= hour <= 12:
        raise ValueError("Spoken hour must be between 1 and 12")
    period = token["daypart"].lower()
    return time(hour % 12 + (12 if period in {"дня", "вечера"} else 0))


def _localize(day: date, clock: time, zone: ZoneInfo) -> datetime:
    candidates = local_time_candidates(datetime.combine(day, clock), zone)
    if not candidates:
        raise _InvalidLocalTime("Такого местного времени нет из-за перевода часов. Укажите другое.")
    if len(candidates) > 1:
        raise _InvalidLocalTime("Местное время повторяется из-за перевода часов. Укажите другое.")
    return next(iter(candidates.values()))


def _title_without_fragments(source: str, fragments: list[tuple[int, int]]) -> str:
    pieces = []
    end = 0
    for start, stop in fragments:
        piece = source[end:start].strip(" \t\r\n,;")
        if end == 0 or piece.casefold() not in {"или", "либо", "и", "а", "-", "–", "—"}:
            pieces.append(piece)
        end = max(end, stop)
    tail = source[end:].strip(" \t\r\n,;")
    if tail.strip(".!?—–-"):
        pieces.append(tail)
    return " ".join(piece for piece in pieces if piece)


def _fragment_bounds(
    scanned: str, token: re.Match[str]
) -> tuple[int, int, bool]:
    start, end = token.span()
    prefix = _QUALIFIER.search(scanned[:start])
    if token.lastgroup in _DATE_KINDS:
        prefix = prefix or _DATE_RANGE_PREFIX.search(scanned[:start])
    suffix = _TIMEZONE_SUFFIX.match(scanned, end) if token.lastgroup in _TIME_KINDS else None
    return (
        prefix.start() if prefix else start,
        suffix.end() if suffix else end,
        prefix is not None or suffix is not None,
    )


def _resolved(title: str, due_at: datetime) -> TaskParseResult:
    return TaskParseResult(
        title, due_at=due_at, local_date=due_at.date(), local_time=due_at.time()
    )


def _relative_deadline(
    title: str, token: re.Match[str], local_now: datetime, zone: ZoneInfo
) -> TaskParseResult:
    try:
        amount = int(token["amount"])
        if amount <= 0:
            return TaskParseResult(
                title, needs_date=True, needs_time=True, error="Укажите положительный интервал."
            )
        unit = token["unit"].lower()
        if unit.startswith("д"):
            day = local_now.date() + timedelta(days=amount)
            try:
                return _resolved(title, _localize(day, local_now.time(), zone))
            except _InvalidLocalTime as error:
                return TaskParseResult(title, needs_time=True, error=str(error), local_date=day)
        duration = timedelta(minutes=amount) if unit.startswith("мин") else timedelta(hours=amount)
        return _resolved(title, (local_now.astimezone(UTC) + duration).astimezone(zone))
    except (OverflowError, ValueError):
        return TaskParseResult(
            title, needs_date=True, needs_time=True, error="Интервал слишком большой."
        )


def _calendar_deadline(
    title: str,
    date_token: re.Match[str] | None,
    time_token: re.Match[str] | None,
    local_now: datetime,
    zone: ZoneInfo,
    *,
    draft: TaskDraft | None = None,
    date_error: str | None = None,
    time_error: str | None = None,
) -> TaskParseResult:
    saved_day = draft.local_date if draft else None
    clock = draft.local_time if draft else None
    if time_error:
        clock = None
    elif time_token is not None:
        try:
            clock = _read_time(time_token)
        except ValueError:
            clock = None
            time_error = "Некорректное время. Укажите время, например 15:00."

    if date_error:
        return TaskParseResult(
            title, needs_date=True, needs_time=clock is None, error=date_error, local_time=clock
        )
    if date_token is None and saved_day is None and clock is None:
        return TaskParseResult(title, needs_date=True, needs_time=True, error=time_error)

    days = (
        _matching_dates(date_token, local_now)
        if date_token is not None
        else (saved_day or local_now.date(),)
    )
    now_utc = local_now.astimezone(UTC)
    try:
        for day in days:
            if day < local_now.date():
                continue
            if clock is None:
                return TaskParseResult(title, needs_time=True, local_date=day, error=time_error)
            try:
                due = _localize(day, clock, zone)
            except _InvalidLocalTime as error:
                return TaskParseResult(
                    title, needs_time=True, error=str(error), local_date=day, local_time=clock
                )
            if due.astimezone(UTC) > now_utc:
                return _resolved(title, due)
    except (ValueError, OverflowError):
        return TaskParseResult(
            title, needs_date=True, needs_time=clock is None, local_time=clock,
            error="Некорректная календарная дата. Проверьте день, месяц и год.",
        )

    if date_token is None and saved_day == local_now.date():
        return TaskParseResult(
            title, needs_time=True, local_date=saved_day,
            error="Это время сегодня уже прошло. Укажите другое время.",
        )
    message = (
        "Это время сегодня уже прошло. Укажите дату."
        if date_token is None and saved_day is None
        else "Этот срок уже прошёл. Укажите будущую дату."
    )
    return TaskParseResult(
        title, needs_date=True, needs_time=clock is None, error=message, local_time=clock
    )


def parse_task(
    text: str, *, now: datetime, timezone: str = "Asia/Bishkek", draft: TaskDraft | None = None,
    allow_time_only: bool = False,
) -> TaskParseResult:
    """Parse a task, or add a date/time answer to an existing draft."""
    if now.utcoffset() is None:
        raise ValueError("now must include a time zone")
    zone = ZoneInfo(timezone)
    local_now = now.astimezone(zone)
    source = text.strip()
    scanned = _QUOTED.sub(lambda match: "\x00" * len(match[0]), source)
    tokens = [
        token for token in _TEMPORAL.finditer(scanned)
        if not (
            token.lastgroup in _DATE_KINDS and _TITLE_DATE.search(scanned[:token.start()])
        )
    ]
    relatives = [token for token in tokens if token.lastgroup == "relative"]
    dates = [token for token in tokens if token.lastgroup in _DATE_KINDS]
    times = [token for token in tokens if token.lastgroup in _TIME_KINDS]
    bounds = [_fragment_bounds(scanned, token) for token in tokens]
    qualified = {
        token.lastgroup for token, (_, _, suspect) in zip(tokens, bounds) if suspect
    }
    relative_starts = {token.start() for token in relatives}
    unclear_relative = any(
        match.start() not in relative_starts for match in _RELATIVE_PREFIX.finditer(scanned)
    ) or any(_EXTRA_DURATION.match(scanned, token.end()) for token in relatives)
    if unclear_relative:
        return TaskParseResult(
            draft.title if draft else "",
            needs_date=draft is None or draft.local_date is None,
            needs_time=draft is None or draft.local_time is None,
            local_date=draft.local_date if draft else None,
            local_time=draft.local_time if draft else None,
            error="Срок неоднозначен. Укажите одну дату и одно точное время.",
        )

    cleaned_title = _title_without_fragments(source, [(start, end) for start, end, _ in bounds])
    remainder = cleaned_title.strip(" \t\r\n.,;:!?—–-()")
    if draft and (
        remainder or
        (not relatives and not (
            (dates or (allow_time_only and draft.local_time is None and times))
            if draft.local_date is None else times
        ))
    ):
        return TaskParseResult(
            draft.title,
            needs_date=draft.local_date is None,
            needs_time=draft.local_time is None,
            local_date=draft.local_date,
            local_time=draft.local_time,
            error="Пришлите только запрошенную дату или время.",
        )
    if not draft and not remainder:
        return TaskParseResult("", error="Добавьте название задачи.")

    title = draft.title if draft else cleaned_title
    if relatives:
        if len(tokens) != 1 or "relative" in qualified:
            return TaskParseResult(
                title,
                needs_date=draft is None or draft.local_date is None,
                needs_time=draft is None or draft.local_time is None,
                local_date=draft.local_date if draft else None,
                local_time=draft.local_time if draft else None,
                error="Срок неоднозначен. Укажите один точный срок.",
            )
        return _relative_deadline(title, relatives[0], local_now, zone)
    date_error = None
    if len(dates) > 1 or qualified & _DATE_KINDS:
        date_error = "Срок неоднозначен. Укажите одну дату."
    elif dates and dates[0].lastgroup == "unclear_date":
        date_error = "Неоднозначный формат даты. Напишите, например, «12 ноября» или «12.11.2026»."
    time_error = None
    if len(times) > 1 or qualified & _TIME_KINDS:
        time_error = "Срок неоднозначен. Укажите одно точное время."
    elif times and times[0].lastgroup == "unclear_time":
        time_error = "Уточните время в формате 15:00 или укажите часть суток."
    return _calendar_deadline(
        title,
        dates[0] if dates else None,
        times[0] if times else None,
        local_now,
        zone,
        draft=draft,
        date_error=date_error,
        time_error=time_error,
    )
