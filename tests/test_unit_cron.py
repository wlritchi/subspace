# vim: filetype=python
"""Unit tests for lib/cron.py: parsing, fire times in a zone, daylight saving
time, and the shortest gap."""

from datetime import datetime
from itertools import islice

import pytest

import cron

TORONTO = cron.zone("America/Toronto")


def _local(epoch: float, tz=TORONTO) -> str:
    return datetime.fromtimestamp(epoch, tz).isoformat(timespec="minutes")


def _fires(expr: str, start: datetime, count: int, tz=TORONTO) -> list[str]:
    parsed = cron.parse(expr)
    return [
        _local(at, tz)
        for at in islice(cron.fires(parsed, tz, start.timestamp()), count)
    ]


def test_parse_fields() -> None:
    parsed = cron.parse("*/15 9-17/4 1,15 * 1-5")
    assert parsed.minutes == (0, 15, 30, 45)
    assert parsed.hours == (9, 13, 17)
    assert parsed.days == {1, 15}
    assert parsed.weekdays == {1, 2, 3, 4, 5}
    assert parsed.days_restricted and parsed.weekdays_restricted
    # 7 is Sunday, as 0 is.
    assert cron.parse("0 0 * * 7").weekdays == {0}
    # "a/n" runs from a to the end of the range.
    assert cron.parse("5/20 * * * *").minutes == (5, 25, 45)


@pytest.mark.parametrize(
    "expr",
    [
        "* * * *",
        "* * * * * *",
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * * 13 *",
        "* * * * 8",
        "5-1 * * * *",
        "*/0 * * * *",
        "a * * * *",
        "1,,2 * * * *",
        # A digit outside ASCII: str.isdigit is true, int() fails.
        "² * * * *",
        "",
    ],
)
def test_parse_errors(expr: str) -> None:
    with pytest.raises(cron.CronError):
        cron.parse(expr)


def test_unknown_zone() -> None:
    for name in ("Mars/Olympus", "", "../etc/passwd", "/etc/localtime"):
        with pytest.raises(ValueError):
            cron.zone(name)


def test_weekdays_in_a_zone() -> None:
    start = datetime(2027, 1, 8, 12, 0, tzinfo=TORONTO)  # a Friday
    assert _fires("7 9 * * 1-5", start, 3) == [
        "2027-01-11T09:07-05:00",
        "2027-01-12T09:07-05:00",
        "2027-01-13T09:07-05:00",
    ]


def test_same_local_time_across_spring_forward() -> None:
    # Toronto goes from 02:00 EST to 03:00 EDT on 2027-03-14.
    start = datetime(2027, 3, 12, 12, 0, tzinfo=TORONTO)
    assert _fires("7 9 * * *", start, 3) == [
        "2027-03-13T09:07-05:00",
        "2027-03-14T09:07-04:00",
        "2027-03-15T09:07-04:00",
    ]


def test_time_in_the_gap_fires_after_the_gap() -> None:
    start = datetime(2027, 3, 13, 12, 0, tzinfo=TORONTO)
    assert _fires("30 2 * * *", start, 3) == [
        "2027-03-14T03:00-04:00",
        "2027-03-15T02:30-04:00",
        "2027-03-16T02:30-04:00",
    ]
    # Each time in the gap maps to 03:00: it fires once.
    assert _fires("*/20 2 * * *", start, 4) == [
        "2027-03-14T03:00-04:00",
        "2027-03-15T02:00-04:00",
        "2027-03-15T02:20-04:00",
        "2027-03-15T02:40-04:00",
    ]


def test_repeated_time_fires_once_at_the_first() -> None:
    # Toronto goes from 02:00 EDT back to 01:00 EST on 2027-11-07.
    start = datetime(2027, 11, 6, 12, 0, tzinfo=TORONTO)
    assert _fires("30 1 * * *", start, 3) == [
        "2027-11-07T01:30-04:00",
        "2027-11-08T01:30-05:00",
        "2027-11-09T01:30-05:00",
    ]
    # A start in the second 01:xx does not fire 01:30 again.
    second = datetime(2027, 11, 7, 1, 10, fold=1, tzinfo=TORONTO)
    assert _fires("30 1 * * *", second, 1) == ["2027-11-08T01:30-05:00"]


def test_day_fields_combine_with_or() -> None:
    utc = cron.zone("UTC")
    start = datetime(2027, 1, 1, 0, 0, tzinfo=utc)  # a Friday
    # The 13th, and each Friday.
    assert _fires("0 0 13 * 5", start, 4, utc) == [
        "2027-01-08T00:00+00:00",
        "2027-01-13T00:00+00:00",
        "2027-01-15T00:00+00:00",
        "2027-01-22T00:00+00:00",
    ]
    # Only the day of month is restricted: Fridays do not count.
    assert _fires("0 0 13 * *", start, 2, utc) == [
        "2027-01-13T00:00+00:00",
        "2027-02-13T00:00+00:00",
    ]


def test_never_matches_and_rare_dates() -> None:
    utc = cron.zone("UTC")
    now = datetime(2027, 1, 1, tzinfo=utc).timestamp()
    assert cron.next_fire(cron.parse("0 0 31 2 *"), utc, now) is None
    leap = cron.next_fire(cron.parse("0 0 29 2 *"), utc, now)
    assert leap is not None and _local(leap, utc) == "2028-02-29T00:00+00:00"


def test_shortest_gap() -> None:
    start = datetime(2027, 1, 1, tzinfo=TORONTO).timestamp()
    assert cron.shortest_gap(cron.parse("0 * * * *"), TORONTO, start) == 3600
    # Across the spring-forward change, a daily fire is 23 h after the last.
    assert cron.shortest_gap(cron.parse("30 1 * * *"), TORONTO, start) == 23 * 3600
    # One fire (2028-02-29 is out of the window): no gap.
    assert cron.shortest_gap(cron.parse("0 9 29 2 *"), TORONTO, start) is None
    # The search stops at the first gap below the floor.
    assert cron.shortest_gap(cron.parse("* * * * *"), TORONTO, start, floor=3600) == 60
