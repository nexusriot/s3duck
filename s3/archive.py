"""ZIP archives in a bucket: opening one, and taking files out of it."""

import os
import time
import uuid
from dataclasses import dataclass, field

from core.archive import ArchiveError, RangeFile, ZipArchive
from core.errors import TransferCancelled
from s3.common import (
    _local_collision_key, require_safe_local_destination, safe_local_path,
)
from s3.download import ObjectChangedDuringDownload, _is_per_file_write_error


@dataclass
class ExtractPlan:
    """What an extraction writes, below *root*."""
    root: str
    files: list = field(default_factory=list)     # [(entry, local path)]
    folders: list = field(default_factory=list)   # local paths
    skipped: list = field(default_factory=list)   # [(archive path, reason)]

    def total(self) -> int:
        return sum(entry.size for entry, _path in self.files)

    def existing(self) -> set:
        return {path for _entry, path in self.files if os.path.lexists(path)}


def plan_extract(entries, base, root) -> ExtractPlan:
    """Where *entries* land under *root*, named from the archive folder
    *base* on. A name that leads out of *root* is skipped, not followed."""
    plan = ExtractPlan(os.path.abspath(root))
    cut = len(base) + 1 if base else 0
    taken = set()
    for entry in entries:
        rel = entry.path[cut:]
        if not rel:
            continue
        path = safe_local_path(plan.root, rel)
        if not path:
            plan.skipped.append(
                (entry.path, "its name cannot be used as a local path"))
        elif entry.is_dir:
            plan.folders.append(path)
        elif entry.problem:
            plan.skipped.append((entry.path, entry.problem))
        elif _local_collision_key(path) in taken:
            plan.skipped.append(
                (entry.path, "another file here has the same local name"))
        else:
            taken.add(_local_collision_key(path))
            plan.files.append((entry, path))
    return plan


def _write_entry(archive, entry, path, root, stop, cancel_event, wrote):
    """One file, under a temporary name until all of it has arrived."""
    folder = os.path.dirname(path)
    require_safe_local_destination(root, path)
    os.makedirs(folder, exist_ok=True)
    part = os.path.join(folder, f".{uuid.uuid4().hex}.s3duckpart")
    try:
        with open(part, "xb") as handle:
            def _write(block):
                handle.write(block)
                wrote(len(block))
            archive.copy(entry, _write, cancel_event, stop)
        try:
            # A ZIP keeps local time, without saying whose.
            stamp = time.mktime(tuple(entry.modified) + (0, 0, -1))
            os.utime(part, (stamp, stamp))
        except (ValueError, OverflowError, OSError):
            pass
        require_safe_local_destination(root, path)
        os.replace(part, path)
    finally:
        if os.path.lexists(part):
            os.remove(part)


def extract_files(archive, plan, progress_cb=None, cancel_event=None) -> dict:
    """
    Carry out *plan*: ``{"files", "bytes", "failed": [(path, reason)]}``.

    A file that is damaged or cannot be written is reported and the rest go
    on. A lost connection or a full disk would meet every file after it, so
    those end the extraction; what was written by then stays.
    """
    total, done = plan.total(), 0
    result = {"files": 0, "bytes": 0, "failed": []}

    def _wrote(count):
        nonlocal done
        done += count
        if progress_cb is not None:
            progress_cb(done, total)

    def _failed(name, exc):
        result["failed"].append((name, str(exc)))

    for path in plan.folders:
        try:
            require_safe_local_destination(plan.root, path)
            os.makedirs(path, exist_ok=True)
        except (ValueError, OSError) as exc:
            if isinstance(exc, OSError) and not _is_per_file_write_error(exc):
                raise
            _failed(path, exc)
    paths = {id(entry): path for entry, path in plan.files}
    order = archive.reading_order([entry for entry, _path in plan.files])
    for entry, stop in order:
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")
        before = done
        try:
            _write_entry(archive, entry, paths[id(entry)], plan.root, stop,
                         cancel_event, _wrote)
        except (ArchiveError, ValueError, OSError) as exc:
            if isinstance(exc, OSError) and not _is_per_file_write_error(exc):
                raise
            _failed(entry.path, exc)
            # Counted as dealt with, or the bar would stop short.
            done = before
            _wrote(entry.size)
        else:
            result["files"] += 1
            result["bytes"] += entry.size
    return result


class ArchiveMixin:
    """Opening a ZIP where it lies."""

    def open_zip(self, key, cancel_event=None, log_fn=None) -> ZipArchive:
        """
        The contents of the ZIP at *key*, read from its last bytes.

        Every later read is pinned to the version found here: offsets taken
        from one version's contents mean nothing in another.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")

        def _head():
            return self.client.head_object(Bucket=self.bucket, Key=key)

        try:
            head = _head()
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            self.rebind_bucket(log_fn=log_fn)
            head = _head()
        etag = self.normalize_etag(head.get("ETag"))
        version = head.get("VersionId")
        if version == "null":
            version = None
        if not etag and not version:
            raise ArchiveError(
                "The server gives this object neither an ETag nor a version, "
                "so parts of it cannot be read safely. Download it instead.")

        def _fetch(start, end, cancel):
            params = {"Bucket": self.bucket, "Key": key,
                      "Range": f"bytes={start}-{end - 1}"}
            if version:
                params["VersionId"] = version
            if etag:
                params["IfMatch"] = f'"{etag}"'
            try:
                resp, data = self._read_range(
                    params, start, end - 1, cancel_event=cancel,
                    log_fn=log_fn)
            except ObjectChangedDuringDownload as exc:
                raise ObjectChangedDuringDownload(
                    f"'{key}' has changed on the server since it was opened "
                    "here. Open it again.") from exc
            self._check_ranged_reply(key, resp, start, end - 1, data)
            if self.rate_limiter is not None:
                self.rate_limiter.consume(len(data))
            return data

        return ZipArchive(
            RangeFile(_fetch, int(head.get("ContentLength") or 0)),
            cancel_event)
