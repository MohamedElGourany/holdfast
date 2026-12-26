"""Cron expressions with five fields: minute, hour, day of month, month, day of week."""

from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
DAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]
SEARCH_DAYS = 366 * 9  # Two leap days can be eight years apart.


class Cron:
    """Computes when a schedule is due, in a time zone.

    Two times a year the clock on the wall jumps. A job for a fixed hour still runs exactly once on those days: a
    time that is skipped runs one hour later on the wall, and a time that comes twice runs the first time. A job
    whose hour field starts with `*` follows the hours that really pass.
    """

    def __init__(self, expression: str, timezone: str = "UTC") -> None:
        fields = expression.lower().split()
        if len(fields) != 5:
            raise ValueError(f"A cron expression has five fields, and {expression!r} has {len(fields)}.")
        self.expression = expression
        self.timezone = timezone
        try:
            self._zone = ZoneInfo(timezone)
        except (ZoneInfoNotFoundError, ValueError, OSError):
            raise ValueError(f"There is no time zone {timezone!r} on this machine.") from None
        self._minutes = _parse(fields[0], 0, 59, "minute")
        self._hours = _parse(fields[1], 0, 23, "hour")
        self._days = _parse(fields[2], 1, 31, "day of month")
        self._months = _parse(fields[3], 1, 12, "month", MONTHS, 1)
        # 0 and 7 are both Sunday.
        self._weekdays = sorted({day % 7 for day in _parse(fields[4], 0, 7, "day of week", DAYS)})
        self._every_hour = fields[1].startswith("*")
        # As in every other cron: if both kinds of day are restricted, one of them is enough.
        self._either_day = not fields[2].startswith("*") and not fields[4].startswith("*")
        self.next(datetime(2024, 1, 1, tzinfo=UTC))  # Finds expressions that never come true, like February 30.

    def next(self, after: datetime) -> datetime:
        """The first due time later than `after`, in UTC."""
        first = after.astimezone(self._zone).date() - timedelta(days=1)
        for offset in range(SEARCH_DAYS):
            day = first + timedelta(days=offset)
            if self._matches(day):
                due = [moment for moment in self._moments(day) if moment > after]
                if due:
                    return min(due)
        raise ValueError(f"The cron expression {self.expression!r} never comes true.")

    def _matches(self, day: date) -> bool:
        if day.month not in self._months:
            return False
        in_month, in_week = day.day in self._days, day.isoweekday() % 7 in self._weekdays
        return in_month or in_week if self._either_day else in_month and in_week

    def _moments(self, day: date) -> Iterator[datetime]:
        for hour in self._hours:
            for minute in self._minutes:
                wall = datetime.combine(day, time(hour, minute), self._zone)
                moment = wall.astimezone(UTC)
                if not self._every_hour:
                    yield moment
                    continue
                for candidate in (moment, wall.replace(fold=1).astimezone(UTC)):
                    if candidate.astimezone(self._zone).replace(tzinfo=None) == wall.replace(tzinfo=None):
                        yield candidate


def _parse(
    field: str, low: int, high: int, what: str, names: list[str] | None = None, first_name: int = 0
) -> list[int]:
    def number(text: str) -> int:
        if names and text in names:
            return names.index(text) + first_name
        if not (text.isascii() and text.isdigit()) or not low <= int(text) <= high:
            raise ValueError(f"{text!r} is not a valid {what} in a cron expression. It goes from {low} to {high}.")
        return int(text)

    values: set[int] = set()
    for part in field.split(","):
        span, slash, step = part.partition("/")
        if slash and (not (step.isascii() and step.isdigit()) or int(step) < 1):
            raise ValueError(f"{part!r} is not a valid {what} in a cron expression.")
        if span == "*":
            start, end = low, high
        elif "-" in span:
            start, end = (number(text) for text in span.split("-", 1))
            if start > end:
                raise ValueError(f"{part!r} is not a valid {what} in a cron expression: it ends before it starts.")
        else:
            start = number(span)
            end = high if slash else start
        values.update(range(start, end + 1, int(step) if slash else 1))
    return sorted(values)
