"""Edits applied to every object of a selection: metadata, canned ACLs, legal
holds and retention -- what they mean and what would make one invalid.

An edit travels as a job row through the queue, which is stored as JSON, so
every edit here is plain dicts and strings.
"""

import re
from datetime import datetime, timezone
from email.utils import format_datetime, parsedate_to_datetime

# get_object_metadata's name for each header a rewrite can change.
HEADERS = {
    "content_type": "Content-Type",
    "cache_control": "Cache-Control",
    "content_disposition": "Content-Disposition",
    "content_encoding": "Content-Encoding",
    "content_language": "Content-Language",
    "expires": "Expires",
}
# What S3 itself stores for an object uploaded without a type.
DEFAULT_CONTENT_TYPE = "binary/octet-stream"

_META_KEY = re.compile(r"[A-Za-z0-9!#$%&'*+.^_`|~-]+")
# x-amz-meta-* names and values together, as S3 counts them.
MAX_USER_METADATA_BYTES = 2048

# Reading one of these needs a restore first, and a rewrite reads.
ARCHIVED_CLASSES = ("GLACIER", "DEEP_ARCHIVE")

CANNED_ACLS = {
    "private": "Private — only the owner",
    "bucket-owner-full-control": "Bucket owner has full control",
    "bucket-owner-read": "Bucket owner can read",
    "authenticated-read": "Any AWS account can read",
    "public-read": "Public — anyone on the internet can read",
}
PUBLIC_ACLS = ("public-read", "authenticated-read")


def parse_http_date(text):
    """An ``Expires`` value as an aware datetime. ValueError when it is not."""
    text = str(text or "").strip()
    try:
        value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        try:
            value = parsedate_to_datetime(text)
        except (TypeError, ValueError, IndexError):
            value = None
    if value is None:
        raise ValueError(
            f"'{text}' is not a date; write 2027-01-31, 2027-01-31 18:00 "
            "(UTC) or an HTTP date.")
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _header_value(name, value):
    value = str(value or "").strip()
    label = HEADERS[name]
    if not value:
        raise ValueError(f"{label}: give a value, or choose Remove.")
    if not value.isascii() or not value.isprintable():
        raise ValueError(f"{label} can hold plain ASCII text only.")
    if name == "expires":
        return format_datetime(
            parse_http_date(value).astimezone(timezone.utc), usegmt=True)
    return value


def metadata_edit(headers=None, set_metadata=None, remove_metadata=(),
                  clear_metadata=False) -> dict:
    """
    A checked edit. *headers* maps a name of HEADERS to its new value, or to
    None to remove it; a header left out is not touched. Raises ValueError.
    """
    out = {}
    for name, value in (headers or {}).items():
        if name not in HEADERS:
            raise ValueError(f"Unknown header '{name}'.")
        out[name] = None if value is None else _header_value(name, value)
    added = {}
    for raw, value in (set_metadata or {}).items():
        key = str(raw).strip().lower()
        if key.startswith("x-amz-meta-"):
            key = key[len("x-amz-meta-"):]
        if not _META_KEY.fullmatch(key):
            raise ValueError(f"'{raw}' cannot be a metadata key: use letters, "
                             "digits and - _ . only.")
        if key in added:
            raise ValueError(f"The metadata key '{key}' is given twice.")
        value = str(value or "").strip()
        if not value.isascii() or not value.isprintable():
            raise ValueError(f"The value of '{key}' can hold plain ASCII "
                             "text only.")
        added[key] = value
    if _metadata_bytes(added) > MAX_USER_METADATA_BYTES:
        raise ValueError("S3 allows 2 KB of user metadata per object.")
    removed = []
    for raw in remove_metadata or ():
        key = str(raw).strip().lower()
        if key.startswith("x-amz-meta-"):
            key = key[len("x-amz-meta-"):]
        if key in added:
            raise ValueError(f"'{key}' is both set and removed.")
        if key and key not in removed:
            removed.append(key)
    return {"headers": out, "set": added, "remove": removed,
            "clear": bool(clear_metadata)}


def is_noop(edit) -> bool:
    return not (edit.get("headers") or edit.get("set") or edit.get("remove")
                or edit.get("clear"))


def _metadata_bytes(metadata) -> int:
    return sum(len(str(k).encode()) + len(str(v).encode())
               for k, v in metadata.items())


def apply_metadata_edit(current, edit):
    """
    The arguments of set_object_metadata that turn *current* (what
    get_object_metadata returned) into the edited object, or None when the
    object already is as asked and rewriting it would change nothing.
    """
    changed = False
    result = {name: current.get(name) or None for name in HEADERS}
    for name, value in (edit.get("headers") or {}).items():
        if name == "expires" and value is not None:
            value = parse_http_date(value)
        elif name == "content_type" and value is None:
            # There is no object without a type; this is the one S3 gives.
            value = DEFAULT_CONTENT_TYPE
        if result[name] != value:
            result[name] = value
            changed = True
    before = {str(k).lower(): str(v)
              for k, v in (current.get("metadata") or {}).items()}
    after = {} if edit.get("clear") else dict(before)
    for key in edit.get("remove") or ():
        after.pop(key, None)
    after.update(edit.get("set") or {})
    if after != before:
        changed = True
        if _metadata_bytes(after) > MAX_USER_METADATA_BYTES:
            raise ValueError("over S3's 2 KB of user metadata per object")
    if not changed:
        return None
    result["metadata"] = after
    for name in ("website_redirect", "storage_class", "sse"):
        result[name] = current.get(name)
    return result


def describe_metadata_edit(edit) -> str:
    """The edit in words, one change a line."""
    lines = []
    for name, value in (edit.get("headers") or {}).items():
        lines.append(f"remove {HEADERS[name]}" if value is None
                     else f"{HEADERS[name]}: {value}")
    if edit.get("clear"):
        lines.append("remove all existing user metadata")
    for key in edit.get("remove") or ():
        lines.append(f"remove x-amz-meta-{key}")
    for key, value in (edit.get("set") or {}).items():
        lines.append(f"x-amz-meta-{key}: {value}")
    return "\n".join(lines)


def is_archived(storage_class, archive_status="") -> bool:
    """Whether an object's bytes cannot be read without a restore."""
    return str(storage_class or "") in ARCHIVED_CLASSES or bool(archive_status)
