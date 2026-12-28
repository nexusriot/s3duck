"""Feeding the listing tools from an inventory report instead of a listing.

A report answers "what is in this bucket" as of the moment it was made. That
is good enough to look at and never good enough to delete by, so besides
choosing a report and saying how old it is, this decides which of a stale
selection may still be acted on once the objects have been looked at live.
"""

import csv
import gzip
import io
import re
from datetime import datetime, timezone
from urllib.parse import unquote_plus

_FOLDER_STAMP = re.compile(r"/(\d{4}-\d{2}-\d{2})T(\d{2})-(\d{2})Z/manifest\.json$")

# What each tool cannot do without. Everything else it can say is missing.
USAGE_FIELDS = ("Size",)
DUPLICATE_FIELDS = ("Size", "ETag")

# The state of one object looked at again: anything but OK is not acted on.
LIVE_OK = "ok"
LIVE_MISSING = "no longer exists"
LIVE_CHANGED = "changed since the report"


def report_time(created="", key=""):
    """When a report was made, from its manifest or its folder; None if unknown."""
    text = str(created or "").strip()
    if text.isdigit():
        try:
            return datetime.fromtimestamp(int(text) / 1000, timezone.utc)
        except (OverflowError, OSError, ValueError):
            pass
    match = _FOLDER_STAMP.search("/" + str(key or ""))
    if match:
        try:
            return datetime.strptime(
                "{}T{}:{}".format(*match.groups()),
                "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return None


def age_text(when, now=None) -> str:
    """"2026-10-27 01:00 UTC (2 days old)"."""
    if when is None:
        return "an unknown date (age unknown)"
    now = now or datetime.now(timezone.utc)
    hours = max(0, int((now - when).total_seconds() // 3600))
    if hours < 1:
        age = "less than an hour old"
    elif hours < 48:
        age = f"{hours} hour{'' if hours == 1 else 's'} old"
    else:
        age = f"{hours // 24} days old"
    return f"{when.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC ({age})"


def usable_configurations(configs, prefix="", fields=USAGE_FIELDS) -> tuple:
    """
    ``(usable, reasons)``: the configurations whose reports could answer for
    *prefix*, and why each of the others cannot.
    """
    usable, reasons = [], []
    for config in configs or []:
        name = config.get("id") or "(unnamed)"
        missing = [f for f in fields if f not in (config.get("fields") or [])]
        scope = str(config.get("filter_prefix") or "")
        if str(config.get("format") or "").upper() != "CSV":
            reasons.append(f"{name} is {config.get('format') or 'unknown'}, "
                           "and only CSV reports can be read")
        elif missing:
            reasons.append(f"{name} does not include {', '.join(missing)}")
        elif not str(prefix or "").startswith(scope):
            reasons.append(f"{name} only covers {scope}")
        else:
            usable.append(config)
    return usable, reasons


def _parse_time(text):
    text = str(text or "").strip()
    if not text:
        return None
    try:
        when = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return when if when.tzinfo else when.replace(tzinfo=timezone.utc)


def iter_report_rows(body, schema, prefix="", gzipped=True):
    """
    One data file as ``(key, size, storage_class, etag, last_modified)``,
    the shape a prefix scan yields.

    Read row by row: a data file unpacks to many times its size, and only the
    current objects are wanted. A report of every version also holds the
    noncurrent ones and the delete markers, which no listing would show.
    """
    raw = io.BytesIO(body)
    stream = gzip.GzipFile(fileobj=raw) if gzipped else raw
    text = io.TextIOWrapper(stream, encoding="utf-8", newline="")
    for values in csv.reader(text):
        if not values:
            continue
        row = dict(zip(schema, values))
        key = unquote_plus(row.get("Key") or "")
        if not key or not key.startswith(prefix or ""):
            continue
        if str(row.get("IsLatest") or "true").lower() == "false" or \
                str(row.get("IsDeleteMarker") or "").lower() == "true":
            continue
        try:
            size = int(row.get("Size") or 0)
        except ValueError:
            size = 0
        storage = (row.get("StorageClass") or "STANDARD"
                   if "StorageClass" in schema else "(not in the report)")
        yield (key, size, storage, (row.get("ETag") or "").strip('"'),
               _parse_time(row.get("LastModifiedDate")))


def settle_stale_selection(groups, selected, states) -> tuple:
    """
    ``(safe, dropped)``: which of *selected* may be deleted after a re-check.

    *states* maps a key to LIVE_OK or to why it is not. A key goes only if it
    is still what the report said, and only if a copy the user meant to keep
    is too: with the survivor gone or rewritten, the "duplicate" is the last
    one. A group chosen in full has no survivor to lose; that was the user's
    explicit choice and has its own warning.
    """
    selected = set(selected or [])
    safe, dropped = [], []
    for group in groups or []:
        keys = [member[0] for member in group.get("members") or []]
        chosen = [key for key in keys if key in selected]
        kept = [key for key in keys if key not in selected]
        survivor = not kept or any(states.get(k) == LIVE_OK for k in kept)
        for key in chosen:
            state = states.get(key) or "could not be checked"
            if state != LIVE_OK:
                dropped.append((key, state))
            elif not survivor:
                dropped.append(
                    (key, "the copy to keep is gone or changed"))
            else:
                safe.append(key)
    return safe, dropped
