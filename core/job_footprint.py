"""What a queued job touches, so two jobs can be run side by side safely.

The queue used to run one job at a time, which made ordering free: a delete
queued behind an upload of the same key always ran second. Running jobs side
by side has to keep that promise for every pair that could see each other's
effects. Each job therefore declares a *footprint* -- the remote key prefixes
and local paths it reads and writes -- and two jobs may overlap in time only
when neither writes anything the other reads or writes.

The footprint is deliberately conservative:

* a key is treated as a prefix, so ``logs/a`` also covers ``logs/a.bak``;
* a job whose rows this module does not understand, or which reaches through
  another profile's connection, is *exclusive* and runs alone;
* a very long job is summarised by the common prefix of its keys rather than
  carried row by row, which widens it but keeps a check cheap.

A wider footprint only ever costs parallelism, never correctness.
"""

import os
import sys
from dataclasses import dataclass, field

from core.bucket_names import may_be_same_bucket


# Above this many spans per (bucket, mode) the job is summarised by its
# common prefix: comparing two 10 000-row jobs pairwise would be 10^8 checks
# on the UI thread for a scheduling decision.
MAX_SPANS = 64

_READ, _WRITE = "r", "w"


@dataclass(frozen=True)
class Footprint:
    exclusive: bool = False
    # (bucket, key prefix, mode) and (normalised local path, mode).
    remote: tuple = field(default_factory=tuple)
    local: tuple = field(default_factory=tuple)


EXCLUSIVE = Footprint(exclusive=True)


def _norm_local(path) -> str:
    if not path:
        return ""
    # realpath, so a symlinked folder and its target are one place; casefold
    # on macOS and Windows, whose volumes fold case by default (normcase is
    # a no-op on macOS) -- the same rule as s3.common._local_collision_key.
    path = os.path.normcase(os.path.realpath(os.path.abspath(str(path))))
    if sys.platform in ("darwin", "win32"):
        path = path.casefold()
    return path


def _folder_key(key, _is_folder) -> str:
    # Taken as it is, never with a "/" added: a folder row whose key lacks
    # one may be walked as a bare prefix, and the footprint must not be
    # narrower than what the worker touches.
    return str(key or "")


def _common_local(paths) -> str:
    try:
        return os.path.commonpath(list(paths))
    except ValueError:
        # Different drives on Windows: nothing narrower than "everything".
        return ""


def _collapse(remote, local):
    """Summarise oversized groups so a comparison stays cheap."""
    groups = {}
    for bucket, key, mode in remote:
        groups.setdefault((bucket, mode), set()).add(key)
    out_remote = []
    for (bucket, mode), keys in groups.items():
        if len(keys) > MAX_SPANS:
            keys = {os.path.commonprefix(list(keys))}
        out_remote.extend((bucket, k, mode) for k in sorted(keys))

    lgroups = {}
    for path, mode in local:
        if path:
            lgroups.setdefault(mode, set()).add(path)
    out_local = []
    for mode, paths in lgroups.items():
        if len(paths) > MAX_SPANS:
            paths = {_common_local(paths)}
        out_local.extend((p, mode) for p in sorted(paths))
    return tuple(out_remote), tuple(out_local)


def job_footprint(method, job, bucket, *, cross_profile=False) -> Footprint:
    """
    The footprint of one queued job.

    *bucket* is the bucket the job's bare keys belong to (the entry's source
    bucket, else the bucket it was queued in). ``None`` -- not known -- makes
    the job exclusive, as does *cross_profile*: a second connection's keys
    cannot be compared against this one's by name.
    """
    if cross_profile or bucket is None:
        return EXCLUSIVE
    try:
        remote, local = _spans(method, job or (), bucket)
    except (TypeError, ValueError, IndexError):
        # A row shape this module does not know: run it alone.
        return EXCLUSIVE
    if remote is None:
        return EXCLUSIVE
    remote, local = _collapse(remote, local)
    return Footprint(remote=remote, local=local)


def _spans(method, job, bucket):
    remote, local = [], []
    r = remote.append
    loc = local.append

    if method == "upload":
        for key, local_name in job:
            r((bucket, str(key or ""), _WRITE))
            if local_name:
                loc((_norm_local(local_name), _READ))
    elif method == "download":
        for key, local_name, _size, folder_path in job:
            if local_name:
                r((bucket, str(key or ""), _READ))
                loc((_norm_local(local_name), _WRITE))
            else:
                r((bucket, _folder_key(key, True), _READ))
                loc((_norm_local(folder_path), _WRITE))
    elif method == "zip_download":
        for row in job:
            # A row may carry the object's size as a fifth field.
            zip_path, _base, key, is_folder = tuple(row)[:4]
            r((bucket, _folder_key(key, is_folder), _READ))
            loc((_norm_local(zip_path), _WRITE))
    elif method == "delete":
        for row in job:
            key = row[0] if isinstance(row, (tuple, list)) else row
            r((bucket, str(key or ""), _WRITE))
    elif method in ("copy", "move"):
        for row in job:
            src_key, dst_key, is_folder, dst_bucket = tuple(row)[:4]
            src_mode = _WRITE if method == "move" else _READ
            r((bucket, _folder_key(src_key, is_folder), src_mode))
            r((dst_bucket or bucket, _folder_key(dst_key, is_folder), _WRITE))
    elif method == "sync":
        for action, _rel, local_path, key, _size in job:
            if action == "upload":
                loc((_norm_local(local_path), _READ))
                r((bucket, str(key or ""), _WRITE))
            elif action == "download":
                r((bucket, str(key or ""), _READ))
                loc((_norm_local(local_path), _WRITE))
            elif action == "delete_remote":
                r((bucket, str(key or ""), _WRITE))
            elif action == "delete_local":
                loc((_norm_local(local_path), _WRITE))
            else:
                return None, None
    elif method in ("set_tags", "set_storage_class", "set_content_type",
                    "restore", "set_metadata", "set_acl", "set_legal_hold",
                    "set_retention"):
        for row in job:
            key, is_folder = tuple(row)[:2]
            r((bucket, _folder_key(key, is_folder), _WRITE))
    elif method == "download_versions":
        for key, _version, local_path, _size in job:
            r((bucket, str(key or ""), _READ))
            loc((_norm_local(local_path), _WRITE))
    elif method in ("undelete", "restore_versions", "purge_versions"):
        for row in job:
            r((bucket, str(tuple(row)[0] or ""), _WRITE))
    elif method in ("delete_buckets", "empty_buckets"):
        for row in job:
            r((str(tuple(row)[0]), "", _WRITE))
    else:
        return None, None
    return remote, local


def _keys_overlap(a, b) -> bool:
    return a.startswith(b) or b.startswith(a)


def _paths_overlap(a, b) -> bool:
    if not a or not b:
        return True          # "" stands for "everything"
    if a == b:
        return True
    sep = os.sep
    a_dir = a if a.endswith(sep) else a + sep
    b_dir = b if b.endswith(sep) else b + sep
    return a.startswith(b_dir) or b.startswith(a_dir)


def overlap(a: Footprint, b: Footprint):
    """
    What makes the two jobs conflict, or None when they may run together.

    ``("exclusive", None)`` when either job runs alone, ``("remote",
    "bucket/prefix")`` or ``("local", path)`` for the first shared place one
    of them writes. Used to tell the user why a job is still waiting.
    """
    if a.exclusive or b.exclusive:
        return ("exclusive", None)
    for bucket_a, key_a, mode_a in a.remote:
        for bucket_b, key_b, mode_b in b.remote:
            if mode_a == _READ and mode_b == _READ:
                continue
            if (may_be_same_bucket(bucket_a, bucket_b)
                    and _keys_overlap(key_a, key_b)):
                shorter = key_a if len(key_a) <= len(key_b) else key_b
                return ("remote", f"{bucket_a}/{shorter}")
    for path_a, mode_a in a.local:
        for path_b, mode_b in b.local:
            if mode_a == _READ and mode_b == _READ:
                continue
            if _paths_overlap(path_a, path_b):
                shorter = path_a if len(path_a) <= len(path_b) else path_b
                return ("local", shorter or "(all local files)")
    return None


def conflicts(a: Footprint, b: Footprint) -> bool:
    """True when the two jobs must not run at the same time."""
    return overlap(a, b) is not None


def runnable(queued, running, limit):
    """
    Which queued entries may start now, in queue order.

    *queued* and *running* are sequences of objects with a ``footprint``
    attribute. An entry starts only when a slot is free, it does not conflict
    with anything running, and it does not conflict with anything queued
    AHEAD of it: two conflicting jobs keep the order they were queued in,
    exactly as they did when the queue ran one job at a time.
    """
    free = max(0, int(limit) - len(running))
    if free == 0:
        return []
    active = [e.footprint for e in running]
    ahead = []
    chosen = []
    for entry in queued:
        fp = entry.footprint
        blocked = (any(conflicts(fp, other) for other in active)
                   or any(conflicts(fp, other) for other in ahead))
        if not blocked:
            chosen.append(entry)
            active.append(fp)
            if len(chosen) >= free:
                break
        else:
            ahead.append(fp)
    return chosen


def _describe_block(entry, other, why) -> str:
    name = getattr(other, "label", "") or "another job"
    kind, place = why
    if kind == "exclusive":
        if entry.footprint.exclusive:
            return (f"waits for “{name}” — this job runs alone (another "
                    "connection, or rows the queue cannot check)")
        return f"waits for “{name}”, which runs alone"
    if kind == "remote":
        return f"waits for “{name}” — both touch {place or '(whole bucket)'}"
    return f"waits for “{name}” — both touch {place}"


def wait_reasons(queued, running, limit):
    """
    ``{id(entry): text}`` for every queued entry that is not about to start.

    Mirrors :func:`runnable` exactly, so the reason shown is the reason the
    scheduler applies: the first running job, or job queued ahead, that this
    one conflicts with -- or, when nothing conflicts, the slot limit.
    """
    limit = max(1, int(limit))
    active = list(running)
    ahead = []
    free = max(0, limit - len(active))
    reasons = {}
    for entry in queued:
        fp = entry.footprint
        why = None
        for other in active:
            found = overlap(fp, other.footprint)
            if found is not None:
                why = _describe_block(entry, other, found)
                break
        if why is None:
            for other in ahead:
                found = overlap(fp, other.footprint)
                if found is not None:
                    why = _describe_block(entry, other, found)
                    break
        if why is None:
            if free > 0:
                # runnable() would start it now.
                free -= 1
                active.append(entry)
                continue
            why = (f"waits for a free slot ({limit} of {limit} running; "
                   "raise “Jobs run at once” in Transfer settings)")
        reasons[id(entry)] = why
        ahead.append(entry)
    return reasons
