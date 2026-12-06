"""Incomplete multipart uploads: which ones S3 Duck can still resume.

Every resumable upload leaves a small JSON record in the profile's upload
state directory (s3.upload._write_upload_state) naming its bucket, key and
upload id. An incomplete upload on the server with no such record can never
be finished by this app -- a crashed transfer whose record was replaced, a
cancelled job, or another tool's leftovers -- and its parts stay billed until
someone aborts it. One *with* a record belongs to a paused, failed or running
transfer, and aborting it throws that progress away.
"""

import json
import os

from core.lifecycle import lifecycle_rule_scope

ORPHAN = "orphan"
RESUMABLE = "resumable"

# The rule S3 Duck adds when asked to clean up automatically.
ABORT_RULE_ID = "s3duck-abort-incomplete-uploads"
DEFAULT_ABORT_DAYS = 7


def saved_upload_records(directory) -> list:
    """
    ``[{path, bucket, key, upload_id}]`` for every readable resume record.

    A missing directory, an unreadable file or a record without an upload id
    is skipped: this only ever widens what is reported as orphaned, and the
    dialog asks before aborting anything.
    """
    out = []
    try:
        names = sorted(os.listdir(directory or ""))
    except OSError:
        return out
    for name in names:
        if not name.endswith(".json"):
            continue
        path = os.path.join(directory, name)
        try:
            with open(path) as handle:
                data = json.load(handle)
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict) or not data.get("upload_id"):
            continue
        out.append({"path": path, "bucket": str(data.get("bucket") or ""),
                    "key": str(data.get("key") or ""),
                    "upload_id": str(data["upload_id"])})
    return out


def classify_incomplete_uploads(uploads, records, bucket) -> list:
    """
    The *uploads* (dicts with ``key`` and ``upload_id``), each copied with
    ``state`` -- RESUMABLE when a record of *bucket* names its upload id,
    else ORPHAN -- and ``record`` (the record's path, or "").
    """
    by_id = {}
    for record in records or ():
        if record.get("bucket") == bucket:
            by_id[(record.get("key"), record.get("upload_id"))] = record
    out = []
    for upload in uploads or ():
        item = dict(upload)
        record = by_id.get((item.get("key"), item.get("upload_id")))
        item["state"] = RESUMABLE if record else ORPHAN
        item["record"] = record["path"] if record else ""
        out.append(item)
    return out


def abort_rule_days(rules):
    """
    Days after which an enabled whole-bucket rule aborts incomplete uploads,
    or None when no rule covers the whole bucket. A rule narrowed by a prefix,
    tags or sizes does not count: it leaves uploads elsewhere billed.
    """
    best = None
    for rule in rules or ():
        if (rule or {}).get("Status") != "Enabled":
            continue
        days = ((rule.get("AbortIncompleteMultipartUpload") or {})
                .get("DaysAfterInitiation"))
        if days is None or lifecycle_rule_scope(rule):
            continue
        node = rule.get("Filter") or {}
        if any(k in node for k in ("Tag", "And", "ObjectSizeGreaterThan",
                                   "ObjectSizeLessThan")):
            continue
        best = int(days) if best is None else min(best, int(days))
    return best


def with_abort_rule(rules, days):
    """*rules* plus (or with an updated) whole-bucket abort rule."""
    out = [dict(r) for r in rules or () if r.get("ID") != ABORT_RULE_ID]
    out.append({
        "ID": ABORT_RULE_ID,
        "Status": "Enabled",
        "Filter": {"Prefix": ""},
        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": int(days)},
    })
    return out
