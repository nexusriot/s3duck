"""Finding and reading a bucket's server access logs."""

import re
import threading

from core.access_log import (
    SIMPLE, file_stamp, name_window, parse_log, search_plan, summarize_target,
)
from core.errors import TransferCancelled
from s3.common import run_parallel

_ACCOUNT = re.compile(r"^\d{12}$")


class AccessLogsMixin:
    """The configured logging target, read for one window of time."""

    ACCESS_LOG_MAX_FILES = 1000
    ACCESS_LOG_MAX_BYTES = 64 * 1024 * 1024
    # Names looked at while finding the files; past it the window is too wide.
    ACCESS_LOG_MAX_LISTED = 50_000
    ACCESS_LOG_WORKERS = 8

    def access_log_target(self) -> dict:
        """``{"bucket", "prefix", "layout"}``, or {} when logging is off."""
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        return summarize_target(
            self._optional_document(self.client.get_bucket_logging))

    def _log_folders(self, bucket, prefix) -> list:
        pages = self.client.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix, Delimiter="/")
        return [entry["Prefix"] for page in pages
                for entry in page.get("CommonPrefixes") or []]

    def _log_roots(self, target) -> list:
        """
        Where this bucket's logs begin.

        A partitioned layout puts the account and region of the source bucket
        in the path. Neither has to be guessed or asked of STS: the folders
        are there to be read, and bucket names are unique, so the one ending
        in this bucket's name is it.
        """
        bucket, prefix = target["bucket"], target["prefix"]
        if target["layout"] == SIMPLE:
            return [prefix]
        roots = []
        for account in self._log_folders(bucket, prefix):
            if not _ACCOUNT.match(account[len(prefix):].rstrip("/")):
                continue
            for region in self._log_folders(bucket, account):
                roots.append(f"{region}{self.bucket}/")
        return roots

    def find_access_logs(self, target, start, end, cancel_event=None) -> dict:
        """
        ``{"files": [(key, size)], "listing_capped": bool}``, oldest first.
        """
        first, last = name_window(target["layout"], start, end)
        files, listed = [], 0
        paginator = self.client.get_paginator("list_objects_v2")
        for root in self._log_roots(target):
            for prefix, after in search_plan(
                    target["layout"], root, start, end):
                params = {"Bucket": target["bucket"], "Prefix": prefix}
                if after:
                    params["StartAfter"] = after
                past = False
                for page in paginator.paginate(**params):
                    if cancel_event is not None and cancel_event.is_set():
                        raise TransferCancelled("cancelled")
                    for obj in page.get("Contents") or []:
                        listed += 1
                        stamp = file_stamp(obj.get("Key"))
                        if stamp is None or stamp < first:
                            continue
                        if stamp > last:
                            # Names sort by time, so nothing later in this
                            # listing can be inside the window.
                            past = True
                            break
                        files.append((obj["Key"], int(obj.get("Size") or 0)))
                    if past:
                        break
                    if listed >= self.ACCESS_LOG_MAX_LISTED:
                        return {"files": files, "listing_capped": True}
        return {"files": files, "listing_capped": False}

    def read_access_logs(self, start, end, target=None, cancel_event=None,
                         progress_cb=None) -> dict:
        """
        This bucket's log records between *start* and *end*, newest first.

        At most ACCESS_LOG_MAX_FILES files and ACCESS_LOG_MAX_BYTES are read,
        the newest ones; ``limits`` holds a sentence for each bound that was
        reached. Returns ``{"target", "records", "files_found", "files_read",
        "bytes_read", "unreadable", "failed", "limits"}``.
        """
        target = target or self.access_log_target()
        if not target:
            raise ValueError(
                "Server access logging is off for this bucket. It is set in "
                "Bucket settings, on the Logging tab; records appear a few "
                "hours after it is turned on.")
        found = self.find_access_logs(target, start, end, cancel_event)
        limits = []
        if found["listing_capped"]:
            limits.append(
                f"More than {self.ACCESS_LOG_MAX_LISTED:,} log files are in "
                "this window; the latest part of it was not looked at. Choose "
                "a shorter one.")
        chosen, size = [], 0
        for key, length in sorted(found["files"],
                                  key=lambda f: file_stamp(f[0]), reverse=True):
            if len(chosen) >= self.ACCESS_LOG_MAX_FILES:
                limits.append(
                    f"Only the newest {self.ACCESS_LOG_MAX_FILES:,} of "
                    f"{len(found['files']):,} log files were read.")
                break
            if chosen and size + length > self.ACCESS_LOG_MAX_BYTES:
                limits.append(
                    f"Only the newest {len(chosen):,} of "
                    f"{len(found['files']):,} log files were read: the limit "
                    f"is {self.ACCESS_LOG_MAX_BYTES // 1024 ** 2} MB.")
                break
            chosen.append(key)
            size += length

        client, lock = self.client, threading.Lock()
        records, failed = [], []
        done = unreadable = 0

        def _read(key):
            nonlocal done, unreadable
            try:
                body = client.get_object(
                    Bucket=target["bucket"], Key=key)["Body"].read()
                rows, bad = parse_log(body.decode("utf-8", errors="replace"))
            except Exception as exc:
                with lock:
                    failed.append((key, str(exc)))
                    done += 1
                return
            # One target prefix may serve several buckets, and a file holds
            # requests from before it was delivered.
            rows = [r for r in rows if r["bucket"] == self.bucket
                    and start <= r["time"] <= end]
            with lock:
                records.extend(rows)
                unreadable += bad
                done += 1
                if progress_cb is not None:
                    progress_cb(done, len(chosen))

        run_parallel(chosen, _read, self.ACCESS_LOG_WORKERS,
                     cancel_event=cancel_event)
        # A cancelled pool returns what it had: a partial table would pass
        # for the whole window.
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")
        records.sort(key=lambda r: r["time"], reverse=True)
        return {"target": target, "records": records,
                "files_found": len(found["files"]),
                "files_read": len(chosen) - len(failed), "bytes_read": size,
                "unreadable": unreadable, "failed": failed, "limits": limits}
