"""Rows of a versions listing: ordering them, and what a selection of them
means when it is deleted, restored or downloaded.

A row is the dict s3's version listing yields: key, version_id,
last_modified, size, storage_class, is_latest, is_delete_marker, etag.
"""

import posixpath
from datetime import timezone


def _stamp(row) -> float:
    moment = row.get("last_modified")
    try:
        return moment.timestamp()
    except AttributeError:
        return 0.0


def sort_versions(rows) -> list:
    """By key, and within a key newest first with the current one on top."""
    return sorted(rows, key=lambda r: (r.get("key") or "",
                                       not r.get("is_latest"), -_stamp(r)))


def state_text(row) -> str:
    if row.get("is_delete_marker"):
        return ("deleted (delete marker)" if row.get("is_latest")
                else "older delete marker")
    return "current" if row.get("is_latest") else "noncurrent version"


def purge_summary(rows) -> dict:
    """What deleting exactly these rows for good comes to."""
    versions = [r for r in rows if not r.get("is_delete_marker")]
    return {
        "count": len(rows),
        "versions": len(versions),
        "markers": len(rows) - len(versions),
        "current": sum(1 for r in versions if r.get("is_latest")),
        "current_markers": sum(1 for r in rows if r.get("is_delete_marker")
                               and r.get("is_latest")),
        "bytes": sum(int(r.get("size") or 0) for r in versions),
        "keys": len({r.get("key") for r in rows}),
    }


def purge_job(rows) -> list:
    """``(key, version_id, is_marker, epoch)`` rows for the queue.

    The last two matter for the "null" version only: that id is reused by
    whatever is written next, so the worker checks it still names the same
    thing before deleting it.
    """
    return [(r["key"], r["version_id"], bool(r.get("is_delete_marker")),
             int(_stamp(r))) for r in rows]


def plan_restore(selected, loaded, more_after="") -> tuple:
    """
    ``(job, problems)`` that makes the *selected* rows current again.

    A noncurrent version is copied on top. A delete marker that hides the
    object is undone by removing it -- and every marker stacked directly
    under it, since lifting one of two leaves the object deleted. *loaded*
    is every row known; *more_after* is the last key of an unfinished
    listing, whose older versions may simply not be here yet.
    """
    by_key = {}
    for row in sort_versions(loaded):
        by_key.setdefault(row["key"], []).append(row)
    job, problems, chosen = [], [], {}
    for row in selected:
        chosen.setdefault(row["key"], []).append(row)
    for key, rows in chosen.items():
        if len(rows) > 1:
            problems.append(f"{key}: choose one version to restore, not "
                            f"{len(rows)}")
            continue
        row = rows[0]
        if not row.get("is_delete_marker"):
            if row.get("is_latest"):
                problems.append(f"{key}: that version is already current")
            else:
                job.append((key, "restore", row["version_id"]))
            continue
        if not row.get("is_latest"):
            problems.append(f"{key}: an older delete marker hides nothing")
            continue
        markers, found = [], False
        for other in by_key.get(key, [row]):
            if not other.get("is_delete_marker"):
                found = True
                break
            markers.append(other)
        if not found and key != more_after:
            problems.append(f"{key}: no version is left to bring back")
            continue
        job.extend((key, "unmark", m["version_id"]) for m in markers)
    return job, problems


def version_file_name(row) -> str:
    """A local name that tells two versions of one object apart."""
    base = posixpath.basename(str(row.get("key") or "").rstrip("/")) or "object"
    stem, ext = posixpath.splitext(base)
    moment = row.get("last_modified")
    when = (moment.astimezone(timezone.utc).strftime("%Y%m%d-%H%M%S")
            if moment is not None else "undated")
    tail = "".join(c for c in str(row.get("version_id") or "")
                   if c.isalnum())[-8:]
    return f"{stem}.{when}-{tail}{ext}"
