"""S3 server access logs: finding the right files, and reading them.

A log file is named after when it was delivered, under one of two layouts:
everything flat below the target prefix, or partitioned by account, region,
source bucket and day. A line is space-separated with quoted and bracketed
fields, and AWS adds fields at the end from time to time.
"""

import csv
import io
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

# In file order. Fields past the last one are kept, unnamed, in "extra".
FIELDS = (
    "owner", "bucket", "time", "ip", "requester", "request_id", "operation",
    "key", "request_uri", "status", "error", "bytes", "object_size",
    "total_ms", "turnaround_ms", "referer", "user_agent", "version_id",
    "host_id", "signature", "cipher", "auth", "host", "tls",
    "access_point", "acl_required",
)
# A line shorter than this is not a log record: everything the table shows
# comes before it.
MIN_FIELDS = 12
_NUMBERS = ("bytes", "object_size", "total_ms", "turnaround_ms")
# A quote only closes a field when a space or the end follows it: S3 writes a
# User-Agent as it came, stray quotes and all.
_TOKEN = re.compile(r'"((?:[^"]|"(?! |$))*)"(?= |$)|\[([^\]]*)\]|(\S+)')
_STAMP = re.compile(r"(\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2})-[0-9A-Za-z]+$")

# Delivery is best effort, usually within a few hours; files that arrive
# later than this after the window are not looked for.
DELIVERY_SLACK = timedelta(hours=6)

SIMPLE = "simple"
PARTITIONED_EVENT = "partitioned by event time"
PARTITIONED_DELIVERY = "partitioned by delivery time"

STATUS_FILTERS = (
    ("Any status", ""), ("Errors (4xx and 5xx)", "45"), ("2xx", "2"),
    ("3xx", "3"), ("4xx", "4"), ("5xx", "5"))

CSV_COLUMNS = ("time", "requester", "operation", "key", "status", "bytes",
               "ip", "error", "object_size", "total_ms", "request_uri",
               "user_agent", "referer", "version_id", "request_id", "host",
               "tls", "auth")


def summarize_target(raw) -> dict:
    """The logging target of a GetBucketLogging answer, or {} when off."""
    enabled = (raw or {}).get("LoggingEnabled") or {}
    if not enabled.get("TargetBucket"):
        return {}
    layout = SIMPLE
    # The member is present but empty for the default partition source, so
    # its presence is the answer rather than its truth.
    partitioned = (enabled.get("TargetObjectKeyFormat") or {}).get(
        "PartitionedPrefix")
    if partitioned is not None:
        layout = (PARTITIONED_EVENT
                  if partitioned.get("PartitionDateSource") == "EventTime"
                  else PARTITIONED_DELIVERY)
    return {"bucket": str(enabled["TargetBucket"]),
            "prefix": str(enabled.get("TargetPrefix") or ""),
            "layout": layout}


def file_stamp(key):
    """The time in a log file's name, or None when it is not a log file."""
    # Searched for, not matched from the start: a target prefix may end
    # mid-name ("logs-2026-…").
    match = _STAMP.search(str(key or "").rsplit("/", 1)[-1])
    if match is None:
        return None
    try:
        return datetime.strptime(match.group(1), "%Y-%m-%d-%H-%M-%S").replace(
            tzinfo=timezone.utc)
    except ValueError:
        return None


def name_window(layout, start, end) -> tuple:
    """The first and last file-name time that can hold *start*..*end*."""
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    if layout == PARTITIONED_EVENT:
        # Only the day is real there; the time in the name is all zeros.
        return start.replace(hour=0, minute=0, second=0, microsecond=0), end
    return start.replace(microsecond=0), end + DELIVERY_SLACK


def search_plan(layout, prefix, start, end) -> list:
    """
    ``[(list_prefix, start_after)]`` covering the window.

    Names begin with their time, so a listing can start at the window instead
    of walking every log ever delivered. *prefix* is the target prefix, with
    account/region/bucket already on it for a partitioned layout.
    """
    first, last = name_window(layout, start, end)
    if layout == SIMPLE:
        return [(prefix, f"{prefix}{first:%Y-%m-%d-%H-%M-%S}")]
    plan = []
    day = first.replace(hour=0, minute=0, second=0)
    while day <= last:
        folder = f"{prefix}{day:%Y/%m/%d}/"
        plan.append((folder, f"{folder}{first:%Y-%m-%d-%H-%M-%S}"
                     if day.date() == first.date() else ""))
        day += timedelta(days=1)
    return plan


def parse_time(text):
    try:
        return datetime.strptime(text, "%d/%b/%Y:%H:%M:%S %z")
    except (TypeError, ValueError):
        return None


def parse_line(line):
    """One record as a dict, or None for a line that is not one."""
    values = []
    for match in _TOKEN.finditer(str(line or "").rstrip("\r\n")):
        quoted, bracketed, bare = match.groups()
        value = next(v for v in (quoted, bracketed, bare) if v is not None)
        # "-" stands for "no value", quoted or not.
        values.append("" if value == "-" else value)
    if len(values) < MIN_FIELDS:
        return None
    when = parse_time(values[2])
    if when is None:
        return None
    record = {name: "" for name in FIELDS}
    record.update(zip(FIELDS, values))
    record["extra"] = values[len(FIELDS):]
    record["time"] = when
    record["key"] = unquote(record["key"])
    for name in _NUMBERS:
        try:
            record[name] = int(record[name])
        except ValueError:
            record[name] = None
    return record


def parse_log(text) -> tuple:
    """``(records, unreadable_lines)`` for one file."""
    records, bad = [], 0
    for line in str(text or "").split("\n"):
        if not line.strip():
            continue
        record = parse_line(line)
        if record is None:
            bad += 1
        else:
            records.append(record)
    return records, bad


def filter_records(records, text="", status="", operation="") -> list:
    """Records matching every word of *text* and the chosen status class."""
    words = str(text or "").lower().split()
    out = []
    for record in records or []:
        if status and str(record["status"])[:1] not in tuple(status):
            continue
        if operation and record["operation"] != operation:
            continue
        if words:
            hay = " ".join(str(record[name]) for name in (
                "requester", "operation", "key", "status", "ip", "error",
                "user_agent")).lower()
            if not all(word in hay for word in words):
                continue
        out.append(record)
    return out


def summarize_records(records) -> dict:
    """Counts for the line above the table."""
    records = list(records or [])
    operations, requesters, ips = {}, set(), set()
    errors = sent = 0
    for record in records:
        operations[record["operation"]] = \
            operations.get(record["operation"], 0) + 1
        requesters.add(record["requester"])
        ips.add(record["ip"])
        errors += str(record["status"])[:1] in ("4", "5")
        sent += record["bytes"] or 0
    top = sorted(operations.items(), key=lambda kv: (-kv[1], kv[0]))
    return {"requests": len(records), "errors": errors, "bytes": sent,
            "requesters": len(requesters), "ips": len(ips),
            "operations": top}


def csv_cell(value) -> str:
    """
    *value* for a spreadsheet, never a formula.

    Keys and user agents in a log are written by whoever sent the request,
    strangers included, and the export is opened by the bucket's owner.
    """
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    text = str(value)
    if text[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + text
    return text


def records_csv(records) -> str:
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(CSV_COLUMNS)
    for record in records or []:
        writer.writerow([csv_cell(record.get(name)) for name in CSV_COLUMNS])
    return out.getvalue()
