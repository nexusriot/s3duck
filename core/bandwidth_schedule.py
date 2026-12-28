"""Bandwidth limits by time of day.

One limit for the whole day is the wrong one for half of it: tight enough
for office hours, it wastes the night; loose enough for the night, it takes
the office's uplink. A schedule is a short list of windows, each with its own
limit, written the way the dialog's other rule lists are -- one per line::

    09:00-18:00 = 500
    22:00-06:00 = 0

The limit is in KB/s, the same unit as the plain setting, and ``0`` means
unlimited inside that window. A window whose end is not after its start runs
past midnight. Outside every window the plain limit applies, so a schedule
only ever states the exceptions.

Rules are ``(start_minute, end_minute, kbps)`` with minutes counted from
midnight.
"""

import re

MINUTES_PER_DAY = 24 * 60
# The spin box's ceiling for the plain limit; a schedule may not exceed it.
MAX_KBPS = 10 * 1024 * 1024

_LINE = re.compile(
    r"^\s*(\d{1,2}):(\d{2})\s*(?:-|–|to)\s*(\d{1,2}):(\d{2})"
    r"\s*(?:=|->|→|:)\s*(\d+|unlimited)\s*(?:kb/s|kbps)?\s*$",
    re.IGNORECASE)


def _minute(hours, minutes):
    """Minutes from midnight, or None for a time no clock shows."""
    hours, minutes = int(hours), int(minutes)
    if minutes > 59:
        return None
    if hours == 24 and minutes == 0:
        return MINUTES_PER_DAY     # "24:00", the end of the day
    if hours > 23:
        return None
    return hours * 60 + minutes


def parse_schedule_lines(text):
    """
    ``(rules, rejected_lines)`` for a schedule typed one window per line.

    Blank lines and ``#`` comments are skipped. A line that does not parse is
    returned rather than dropped in silence: a window the user believes is
    throttling the office hours and is not is worse than an error.
    """
    rules, rejected = [], []
    for raw in str(text or "").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = _LINE.match(line)
        if match is None:
            rejected.append(line)
            continue
        start = _minute(match.group(1), match.group(2))
        end = _minute(match.group(3), match.group(4))
        limit = match.group(5).lower()
        kbps = 0 if limit == "unlimited" else int(limit)
        if start is None or end is None or start == MINUTES_PER_DAY \
                or kbps > MAX_KBPS:
            rejected.append(line)
            continue
        rules.append((start, end % MINUTES_PER_DAY, kbps))
    return rules, rejected


def parse_schedule(text) -> list:
    """The rules in *text*; lines that do not parse are left out."""
    return parse_schedule_lines(text)[0]


def _clock(minute) -> str:
    return f"{minute // 60:02d}:{minute % 60:02d}"


def format_schedule(rules) -> str:
    """The text ``parse_schedule`` reads back into the same rules."""
    return "\n".join(f"{_clock(start)}-{_clock(end)} = {int(kbps)}"
                     for start, end, kbps in rules or [])


def rule_covers(rule, minute) -> bool:
    """Whether *minute* (from midnight) falls inside the rule's window."""
    start, end, _kbps = rule
    minute = int(minute) % MINUTES_PER_DAY
    if start < end:
        return start <= minute < end
    # Not after its start: the window runs past midnight (22:00-06:00), and
    # one that ends where it starts is the whole day.
    return minute >= start or minute < end


def limit_at(rules, minute, default_kbps=0) -> int:
    """
    The limit in force at *minute*, in KB/s (0 = unlimited).

    The first window that covers the minute wins, so an exception is written
    above the rule it carves a piece out of. Outside every window the plain
    limit applies.
    """
    for rule in rules or []:
        if rule_covers(rule, minute):
            return int(rule[2])
    return int(default_kbps or 0)


def minute_of_day(when) -> int:
    """Minutes from midnight for a ``datetime`` or ``time``."""
    return int(when.hour) * 60 + int(when.minute)
