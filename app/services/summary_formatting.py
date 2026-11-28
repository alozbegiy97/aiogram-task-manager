from dataclasses import dataclass
from datetime import date, datetime
from unicodedata import category


_WEEKDAYS = ("понедельник", "вторник", "среда", "четверг", "пятница", "суббота", "воскресенье")
_MONTHS = (
    "января", "февраля", "марта", "апреля", "мая", "июня",
    "июля", "августа", "сентября", "октября", "ноября", "декабря",
)


@dataclass(frozen=True, slots=True)
class SummaryTask:
    id: int
    title: str
    due_at: datetime


def russian_date(day: date) -> str:
    return f"{day.day} {_MONTHS[day.month - 1]} {day.year}"


def russian_weekday_date(day: date) -> str:
    return f"{_WEEKDAYS[day.weekday()]}, {russian_date(day)}"


def title_in_line(title: str) -> str:
    # Preserve Unicode joiners used in emoji and natural languages.
    flattened = "".join(
        " " if character.isspace() or (
            category(character) in {"Cc", "Cf", "Cs"} and character not in {"\u200c", "\u200d"}
        ) else character
        for character in title
    )
    return " ".join(flattened.split()) or "(без названия)"
