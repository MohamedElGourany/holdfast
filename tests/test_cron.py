from datetime import UTC, datetime, timedelta
from itertools import pairwise
from zoneinfo import ZoneInfo

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from holdfast.cron import Cron


def times(expression: str, start: datetime, count: int, timezone: str = "UTC") -> list[str]:
    cron, found = Cron(expression, timezone), []
    for _ in range(count):
        start = cron.next(start)
        found.append(start.astimezone(ZoneInfo(timezone)).strftime("%m-%d %H:%M"))
    return found


START = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("*/20 * * * *", ["01-01 00:20", "01-01 00:40", "01-01 01:00"]),
        ("5 4 * * *", ["01-01 04:05", "01-02 04:05", "01-03 04:05"]),
        ("0 9 * * mon-fri", ["01-01 09:00", "01-02 09:00", "01-05 09:00"]),
        ("0 0 1,15 * *", ["01-15 00:00", "02-01 00:00", "02-15 00:00"]),
        ("0 0 13 * fri", ["01-02 00:00", "01-09 00:00", "01-13 00:00"]),  # Either kind of day is enough.
        ("0 0 * * 7", ["01-04 00:00", "01-11 00:00", "01-18 00:00"]),
        ("0 12/6 * jan *", ["01-01 12:00", "01-01 18:00", "01-02 12:00"]),
    ],
)
def test_common_expressions(expression: str, expected: list[str]) -> None:
    assert times(expression, START, 3) == expected


def test_a_leap_day_can_be_years_away() -> None:
    assert Cron("0 0 29 2 *").next(datetime(2096, 3, 1, tzinfo=UTC)) == datetime(2104, 2, 29, tzinfo=UTC)


def test_a_fixed_hour_runs_once_on_the_days_when_the_clock_changes() -> None:
    before_spring, before_autumn = datetime(2026, 3, 28, 12, tzinfo=UTC), datetime(2026, 10, 24, 12, tzinfo=UTC)
    assert times("30 2 * * *", before_spring, 2, "Europe/Zurich") == ["03-29 03:30", "03-30 02:30"]
    assert times("30 2 * * *", before_autumn, 2, "Europe/Zurich") == ["10-25 02:30", "10-26 02:30"]


def test_every_hour_means_every_hour_that_passes() -> None:
    for day in (datetime(2026, 3, 28, 22, tzinfo=UTC), datetime(2026, 10, 24, 22, tzinfo=UTC)):
        cron, found = Cron("15 * * * *", "Europe/Zurich"), [day]
        for _ in range(8):
            found.append(cron.next(found[-1]))
        assert {later - earlier for earlier, later in pairwise(found[1:])} == {timedelta(hours=1)}


@pytest.mark.parametrize(
    "expression",
    ["", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "*/0 * * * *", "5-1 * * * *", "x * * * *", "0 0 30 2 *"],
)
def test_wrong_expressions_are_refused(expression: str) -> None:
    with pytest.raises(ValueError, match="cron expression"):
        Cron(expression)


def test_an_unknown_time_zone_is_refused() -> None:
    with pytest.raises(ValueError, match="time zone"):
        Cron("* * * * *", "Mars/Olympus")


@settings(max_examples=60, deadline=None)
@given(
    minute=st.sampled_from(["0", "*/7", "10-20/5", "59"]),
    hour=st.sampled_from(["*", "*/5", "3", "0,12", "22-23"]),
    weekday=st.sampled_from(["*", "1-5", "0"]),
    start=st.datetimes(datetime(2026, 1, 1), datetime(2027, 1, 1), timezones=st.just(UTC)),
)
def test_agrees_with_checking_every_minute(minute: str, hour: str, weekday: str, start: datetime) -> None:
    cron = Cron(f"{minute} {hour} * * {weekday}")
    moment = start.replace(second=0, microsecond=0) + timedelta(minutes=1)
    while not (
        moment.minute in cron._minutes and moment.hour in cron._hours and moment.isoweekday() % 7 in cron._weekdays
    ):
        moment += timedelta(minutes=1)
    assert cron.next(start) == moment
