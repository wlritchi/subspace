# vim: filetype=python
"""A 5-field cron expression, and its fire times in an IANA time zone.

Fields: minute (0-59), hour (0-23), day of month (1-31), month (1-12), day of
week (0-7, where 0 and 7 are Sunday). Each field is ``*``, a number, a range
``a-b``, a step ``*/n`` or ``a-b/n``, or a comma list of these. When both day
fields are restricted, a day matches if either field matches (as in Vixie
cron).

Fire times are computed in local wall-clock time of the zone. A local time that
occurs twice (the clock goes back) fires once, at its first occurrence. A local
time that does not occur (the clock goes forward) fires at the first time after
the gap. See docs/specs/2026-12-15-scheduled-wakes.md.

stdlib only.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# The search for the next fire stops after this many days. A day-of-month 29
# in February with an unrestricted day of week can need 8 years (2096 -> 2104).
SEARCH_DAYS = 9 * 366
# A clock change moves local time by at most this many minutes.
_MAX_GAP_MINUTES = 180

_FIELDS = (
    ("minute", 0, 59),
    ("hour", 0, 23),
    ("day of month", 1, 31),
    ("month", 1, 12),
    ("day of week", 0, 7),
)


class CronError(ValueError):
    """Raised for an invalid cron expression."""


@dataclass(frozen=True)
class Cron:
    expr: str
    minutes: tuple[int, ...]
    hours: tuple[int, ...]
    days: frozenset[int]
    months: frozenset[int]
    # 0 is Sunday; 7 is stored as 0.
    weekdays: frozenset[int]
    days_restricted: bool
    weekdays_restricted: bool

    def matches_day(self, day: date) -> bool:
        if day.month not in self.months:
            return False
        in_days = day.day in self.days
        # date.weekday(): Monday is 0. Cron: Sunday is 0.
        in_weekdays = (day.weekday() + 1) % 7 in self.weekdays
        if self.days_restricted and self.weekdays_restricted:
            return in_days or in_weekdays
        return in_days and in_weekdays


def _parse_number(text: str, name: str, low: int, high: int) -> int:
    if not (text.isascii() and text.isdigit()):
        raise CronError(f"{name}: {text!r} is not a number")
    value = int(text)
    if not low <= value <= high:
        raise CronError(f"{name}: {value} is not in {low}-{high}")
    return value


def _parse_field(text: str, name: str, low: int, high: int) -> set[int]:
    values: set[int] = set()
    for part in text.split(","):
        if not part:
            raise CronError(f"{name}: empty list item in {text!r}")
        base, slash, step_text = part.partition("/")
        step = 1
        if slash:
            step = _parse_number(step_text, name, 1, high - low + 1)
        if base == "*":
            start, end = low, high
        elif "-" in base:
            first, _, last = base.partition("-")
            start = _parse_number(first, name, low, high)
            end = _parse_number(last, name, low, high)
            if start > end:
                raise CronError(f"{name}: range {base!r} goes backwards")
        else:
            start = _parse_number(base, name, low, high)
            # "5/15" means 5, 20, 35, 50, as in Vixie cron.
            end = high if slash else start
        values.update(range(start, end + 1, step))
    return values


def parse(expr: object) -> Cron:
    """Parse a 5-field cron expression. Raises CronError."""
    if not isinstance(expr, str):
        raise CronError("cron must be a string")
    fields = expr.split()
    if len(fields) != 5:
        raise CronError(
            f"cron must have 5 fields (minute hour day-of-month month "
            f"day-of-week), not {len(fields)}"
        )
    parsed = [
        _parse_field(text, name, low, high)
        for text, (name, low, high) in zip(fields, _FIELDS, strict=True)
    ]
    weekdays = {0 if d == 7 else d for d in parsed[4]}
    return Cron(
        expr=" ".join(fields),
        minutes=tuple(sorted(parsed[0])),
        hours=tuple(sorted(parsed[1])),
        days=frozenset(parsed[2]),
        months=frozenset(parsed[3]),
        weekdays=frozenset(weekdays),
        days_restricted=not fields[2].startswith("*"),
        weekdays_restricted=not fields[4].startswith("*"),
    )


def zone(name: str) -> ZoneInfo:
    """The zone for an IANA name. Raises ValueError for a name that is not
    one."""
    if not isinstance(name, str) or not name or name.startswith(("/", ".")):
        raise ValueError(f"unknown time zone {name!r}")
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        raise ValueError(f"unknown time zone {name!r}") from None


def _exists(local: datetime, tz: ZoneInfo) -> bool:
    """True if the naive wall-clock time ``local`` occurs in ``tz``."""
    aware = local.replace(tzinfo=tz)
    back = aware.astimezone(timezone.utc).astimezone(tz).replace(tzinfo=None)
    return back == local


def _instant(local: datetime, tz: ZoneInfo) -> float:
    """The epoch at which the wall-clock time ``local`` first occurs in ``tz``,
    or for a time in a gap, the first time after the gap."""
    if _exists(local, tz):
        return local.replace(tzinfo=tz, fold=0).timestamp()
    probe = local.replace(second=0, microsecond=0)
    for _ in range(_MAX_GAP_MINUTES):
        probe += timedelta(minutes=1)
        if _exists(probe, tz):
            return probe.replace(tzinfo=tz, fold=0).timestamp()
    return local.replace(tzinfo=tz, fold=0).timestamp()


def fires(cron: Cron, tz: ZoneInfo, after: float) -> Iterator[float]:
    """The fire times strictly after epoch ``after``, in order. Stops after
    SEARCH_DAYS days with no fire."""
    start = datetime.fromtimestamp(after, tz).replace(tzinfo=None)
    # A fire before the start in wall-clock time can still be after ``after``
    # when the clock went back, so start one day early.
    day = start.date() - timedelta(days=1)
    last = after
    empty_days = 0
    while empty_days <= SEARCH_DAYS:
        if not cron.matches_day(day):
            day += timedelta(days=1)
            empty_days += 1
            continue
        found = False
        for hour in cron.hours:
            for minute in cron.minutes:
                local = datetime(day.year, day.month, day.day, hour, minute)
                at = _instant(local, tz)
                # Two times in one gap map to the same instant: fire once.
                if at > last:
                    last = at
                    found = True
                    yield at
        empty_days = 0 if found else empty_days + 1
        day += timedelta(days=1)


def next_fire(cron: Cron, tz: ZoneInfo, after: float) -> float | None:
    """The first fire time strictly after epoch ``after``, or None if there is
    none in the search window."""
    return next(fires(cron, tz, after), None)


def shortest_gap(
    cron: Cron, tz: ZoneInfo, start: float, days: float = 366.0, floor: float = 0.0
) -> float | None:
    """The shortest time between two consecutive fires in the ``days`` days
    after ``start``, or None if there are fewer than two fires. Stops at the
    first gap below ``floor``."""
    end = start + days * 86400.0
    previous: float | None = None
    shortest: float | None = None
    for at in fires(cron, tz, start):
        if at > end:
            break
        if previous is not None:
            gap = at - previous
            if shortest is None or gap < shortest:
                shortest = gap
                if gap < floor:
                    break
        previous = at
    return shortest
