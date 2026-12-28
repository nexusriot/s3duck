"""Which files of a folder a transfer takes: ordered include/exclude globs,
a size range and an age range.

The rules mean what they mean on the command line and in aws-cli: everything
starts out included, and the LAST rule that matches a path decides. The same
text the Sync dialog excludes with matches here, because each pattern goes
through the same matcher.

A filter is applied before a job is queued, to explicit rows. A queued job
therefore never carries a filter that a pause, a restart or a re-run could
forget: what it holds is already what passed.
"""

import re
import time
from dataclasses import dataclass

from core.sync_plan import build_exclude_matcher

INCLUDE, EXCLUDE = "include", "exclude"

_SIZE = re.compile(r"(\d+(?:[.,]\d+)?)\s*([kmgt]?)(?:i?b)?", re.IGNORECASE)
_SIZE_UNITS = {"": 1, "k": 1024, "m": 1024 ** 2, "g": 1024 ** 3,
               "t": 1024 ** 4}
_AGE = re.compile(r"(\d+(?:[.,]\d+)?)\s*(m|h|d|w|y)", re.IGNORECASE)
_AGE_UNITS = {"m": 60, "h": 3600, "d": 86400, "w": 7 * 86400,
              "y": 365 * 86400}


def build_filter(rules):
    """
    ``excluded(rel)`` from ordered ``("include" | "exclude", pattern)`` rules.

    aws-cli's reading: everything starts out included and the last rule that
    matches a path decides. Each pattern is matched the way the Sync dialog's
    exclude box matches it (core.sync_plan.build_exclude_matcher).
    """
    compiled = [(kind == INCLUDE, build_exclude_matcher([pattern]))
                for kind, pattern in rules or ()]
    if not compiled:
        return lambda _rel: False

    def excluded(rel):
        keep = True
        for include, match in compiled:
            if match(rel):
                keep = include
        return not keep

    return excluded


def parse_rule_lines(text) -> list:
    """
    ``[(kind, pattern), ...]`` from one rule a line: ``- *.tmp`` leaves out,
    ``+ *.jpg`` keeps. Blank lines and ``#`` comments are skipped.

    Raises ValueError on a line that says neither. Guessing would turn
    "take only the photos" into "take everything but the photos".
    """
    rules = []
    for number, raw in enumerate(str(text or "").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        kind = {"-": EXCLUDE, "+": INCLUDE}.get(line[0])
        pattern = line[1:].strip()
        if kind is None or not pattern:
            raise ValueError(
                f"Line {number}: start each rule with - to leave files out "
                f"or + to keep them, then the pattern ({line!r}).")
        rules.append((kind, pattern))
    return rules


def _amount(text) -> float:
    return float(text.replace(",", "."))


def parse_size(text):
    """Bytes from ``500``, ``10 KB``, ``1.5G``; None when blank."""
    text = str(text or "").strip()
    if not text:
        return None
    match = _SIZE.fullmatch(text)
    if not match:
        raise ValueError(f"'{text}' is not a size; write 500, 10 KB or 1.5 GB.")
    return int(_amount(match.group(1)) * _SIZE_UNITS[match.group(2).lower()])


def parse_age(text):
    """Seconds from ``30m``, ``12h``, ``7d``, ``2w``, ``1y``; None if blank."""
    text = str(text or "").strip()
    if not text:
        return None
    match = _AGE.fullmatch(text)
    if not match:
        raise ValueError(
            f"'{text}' is not an age; write 30m, 12h, 7d, 2w or 1y.")
    return int(_amount(match.group(1)) * _AGE_UNITS[match.group(2).lower()])


@dataclass(frozen=True)
class TransferFilter:
    rules: tuple = ()
    min_size: int | None = None
    max_size: int | None = None
    # Ages in seconds: changed within the last / not changed for at least.
    newer_than: int | None = None
    older_than: int | None = None

    @property
    def empty(self) -> bool:
        return not self.rules and not self.needs_time and \
            self.min_size is None and self.max_size is None

    @property
    def needs_time(self) -> bool:
        return self.newer_than is not None or self.older_than is not None

    def problem(self) -> str:
        """Why nothing could ever pass, or ""."""
        if (self.min_size is not None and self.max_size is not None
                and self.min_size > self.max_size):
            return "The smallest size is larger than the largest one."
        if (self.newer_than is not None and self.older_than is not None
                and self.older_than > self.newer_than):
            return ("No file can be both newer and older than that; the "
                    "“newer than” age must be the longer one.")
        return ""

    def matcher(self, now=None):
        """
        ``passes(rel, size, mtime)`` against one moment for the whole scan.

        *mtime* is seconds since the epoch. A file whose size or time is not
        known does not pass a test on it: the filter is a promise about what
        is transferred.
        """
        excluded = build_filter(self.rules)
        now = time.time() if now is None else now

        def passes(rel, size=None, mtime=None) -> bool:
            if excluded(rel):
                return False
            if self.min_size is not None and (
                    size is None or size < self.min_size):
                return False
            if self.max_size is not None and (
                    size is None or size > self.max_size):
                return False
            if self.newer_than is not None and (
                    mtime is None or now - mtime > self.newer_than):
                return False
            if self.older_than is not None and (
                    mtime is None or now - mtime < self.older_than):
                return False
            return True

        return passes
