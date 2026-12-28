"""The per-object calls behind edits of a whole selection, and the versions
browser's paged listing and purge.
"""

import itertools

import botocore.exceptions

from core.bulk_edit import CANNED_ACLS, apply_metadata_edit, is_archived
from core.errors import TransferCancelled
from core.retention import assess_retention_change, parse_retain_until
from s3.common import run_parallel
from s3.delete import _xml_safe

# A refusal that is about the bucket or the server, not about one object:
# every other object of the job would be refused the same way.
_NO_ACLS = ("AccessControlListNotSupported",)
_NO_OBJECT_LOCK = ("ObjectLockConfigurationNotFoundError",)
_NOT_IMPLEMENTED = ("NotImplemented", "MethodNotAllowed",
                    "UnsupportedOperation", "XNotImplemented")


class BulkUnsupported(RuntimeError):
    """The whole job is pointless here; the message says why."""


def _error_code(exc) -> str:
    response = getattr(exc, "response", None) or {}
    return str((response.get("Error") or {}).get("Code") or "")


def _error_message(exc) -> str:
    response = getattr(exc, "response", None) or {}
    return str((response.get("Error") or {}).get("Message") or exc)


class BulkEditMixin:
    """Edits of many objects, one call per object, and version purges."""

    # HEADs in flight while checking "null" versions before a purge.
    NULL_CHECK_WORKERS = 8

    def _with_rebind(self, fn, what, log_fn=None):
        """``fn()``, once more after a rebind when the region was wrong."""
        try:
            return fn()
        except TransferCancelled:
            raise
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error {what}: {exc}")
            self.rebind_bucket(log_fn=log_fn)
            return fn()

    def scan_up_to(self, prefix, limit=None, cancel_event=None, log_fn=None):
        """
        ``([(key, size, storage_class), ...], complete)`` under *prefix*.

        Stops as soon as more than *limit* objects are known: a caller that
        asks "is this large?" must not pay for a listing of all of it.
        Folder placeholders are returned and not counted.
        """
        rows, count = [], 0
        for key, size, storage_class, _etag, _modified in self.scan_prefix(
                prefix, cancel_event=cancel_event, log_fn=log_fn):
            rows.append((key, size, storage_class))
            if not key.endswith("/"):
                count += 1
                if limit is not None and count > limit:
                    return rows, False
        return rows, True

    def edit_object_metadata(self, key, edit, log_fn=None) -> str:
        """
        Apply a core.bulk_edit edit to one object.

        Returns "changed", "unchanged" (it already was as asked, so it was
        not rewritten) or "archived". Whatever the edit does not name is
        restated from the object's own HEAD.
        """
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        head = self._with_rebind(
            lambda: self.client.head_object(Bucket=self.bucket, Key=key),
            f"reading '{key}'", log_fn)
        if is_archived(head.get("StorageClass"), head.get("ArchiveStatus")):
            return "archived"
        # A rewrite states every header afresh. What the service could not
        # show us cannot be restated, and must not vanish quietly.
        if head.get("MissingMeta"):
            raise ValueError("it carries metadata S3 cannot return in a "
                             "header, which a rewrite would lose")
        if (head.get("ExpiresString") and not head.get("Expires")
                and "expires" not in (edit.get("headers") or {})):
            raise ValueError(
                f"its Expires header ({head['ExpiresString']}) is not a "
                "date and cannot be kept; set or remove Expires as well")
        params = apply_metadata_edit(self.metadata_from_head(head), edit)
        if params is None:
            return "unchanged"
        self.set_object_metadata(key, log_fn=log_fn, **params)
        return "changed"

    def set_object_canned_acl(self, key, acl, log_fn=None):
        """Replace one object's ACL with a canned one."""
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        if acl not in CANNED_ACLS:
            raise ValueError(f"Unknown canned ACL '{acl}'")
        try:
            self._with_rebind(
                lambda: self.client.put_object_acl(
                    Bucket=self.bucket, Key=key, ACL=acl),
                f"setting the ACL of '{key}'", log_fn)
        except botocore.exceptions.ClientError as exc:
            code = _error_code(exc)
            if code in _NO_ACLS:
                raise BulkUnsupported(
                    "This bucket's Object Ownership is BucketOwnerEnforced, "
                    "which disables ACLs entirely. Use the bucket policy "
                    "instead.") from exc
            if code in _NOT_IMPLEMENTED:
                raise BulkUnsupported(
                    "This storage backend does not support object ACLs "
                    f"({code}).") from exc
            raise

    @staticmethod
    def _raise_if_no_object_lock(exc):
        code, message = _error_code(exc), _error_message(exc)
        if code in _NOT_IMPLEMENTED:
            raise BulkUnsupported(
                f"This storage backend does not support Object Lock ({code})."
            ) from exc
        if code in _NO_OBJECT_LOCK or (
                code == "InvalidRequest"
                and "objectlockconfiguration"
                in message.replace(" ", "").lower()):
            raise BulkUnsupported(
                "Object Lock is not enabled on this bucket, so no legal hold "
                "or retention can be set.") from exc

    def bulk_legal_hold(self, key, on, log_fn=None):
        """set_object_legal_hold, telling "not here" from "not this one"."""
        try:
            self._with_rebind(
                lambda: self.set_object_legal_hold(key, on),
                f"setting the legal hold of '{key}'", log_fn)
        except botocore.exceptions.ClientError as exc:
            self._raise_if_no_object_lock(exc)
            raise

    def bulk_retention(self, key, mode, until, bypass=False, log_fn=None):
        """
        set_object_retention, with a refusal explained.

        S3 answers a change it does not allow with a bare AccessDenied. The
        object's present lock is read only then, to say what is in the way.
        """
        when = parse_retain_until(until) if isinstance(until, str) else until
        try:
            self._with_rebind(
                lambda: self.set_object_retention(
                    key, mode, when, bypass_governance=bypass),
                f"setting the retention of '{key}'", log_fn)
        except botocore.exceptions.ClientError as exc:
            self._raise_if_no_object_lock(exc)
            reason = self._retention_refusal(key, mode, when, bypass)
            if reason:
                raise ValueError(reason) from exc
            raise

    def _retention_refusal(self, key, mode, until, bypass) -> str:
        try:
            state = self.get_object_lock_state(key)
        except Exception:
            return ""
        current = parse_retain_until(state.get("retain_until"))
        problem, needs_bypass, _final = assess_retention_change(
            state.get("mode"), current, mode, until)
        if problem:
            return f"{problem} (locked until {current:%Y-%m-%d %H:%M} UTC)" \
                if current else problem
        if needs_bypass and not bypass:
            return (f"GOVERNANCE retention until {current:%Y-%m-%d %H:%M} UTC "
                    "is longer; shortening it needs the governance bypass")
        return ""

    def list_versions_page(self, prefix="", marker=None, recursive=False,
                           log_fn=None) -> dict:
        """
        One page of ListObjectVersions: ``{"rows", "folders", "next"}``.

        *marker* is the previous page's "next"; None starts over. Without
        *recursive* only this level is listed, with the sub-prefixes in
        "folders" -- including those that hold nothing but deleted objects.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        params = {"Bucket": self.bucket, "Prefix": prefix or "",
                  "MaxKeys": 1000}
        if not recursive:
            params["Delimiter"] = "/"
        if marker:
            params["KeyMarker"] = marker[0]
            if marker[1]:
                params["VersionIdMarker"] = marker[1]
        try:
            page = self._with_rebind(
                lambda: self.client.list_object_versions(**params),
                "listing versions", log_fn)
        except botocore.exceptions.ClientError as exc:
            if _error_code(exc) in _NOT_IMPLEMENTED:
                raise BulkUnsupported(
                    "This storage backend does not list object versions "
                    f"({_error_code(exc)}).") from exc
            raise
        rows = []
        for is_marker, group in ((False, "Versions"), (True, "DeleteMarkers")):
            for v in page.get(group) or []:
                rows.append({
                    "key": v.get("Key") or "",
                    "version_id": v.get("VersionId") or "null",
                    "last_modified": v.get("LastModified"),
                    "size": 0 if is_marker else int(v.get("Size") or 0),
                    "is_latest": bool(v.get("IsLatest")),
                    "is_delete_marker": is_marker,
                    "storage_class": "" if is_marker else (
                        v.get("StorageClass") or "STANDARD"),
                    "etag": self.normalize_etag(v.get("ETag")),
                })
        following = None
        if page.get("IsTruncated") and page.get("NextKeyMarker"):
            following = (page["NextKeyMarker"],
                         page.get("NextVersionIdMarker") or "")
            if marker and tuple(marker) == following:
                following = None    # a server that does not advance
        return {"rows": rows,
                "folders": [p["Prefix"] for p in page.get("CommonPrefixes")
                            or [] if p.get("Prefix")],
                "next": following}

    def version_properties(self, key, version_id) -> dict:
        """HEAD of one version."""
        return self.client.head_object(
            Bucket=self.bucket, Key=key, VersionId=version_id)

    def _null_version_changed(self, key, is_marker, stamp) -> bool:
        """
        Whether the "null" version is no longer the one that was listed.

        Every write to an unversioned or suspended bucket reuses that id, so
        deleting it by id alone would take an object uploaded since. *stamp*
        0 means its time is not known.
        """
        try:
            head = self.client.head_object(
                Bucket=self.bucket, Key=key, VersionId="null")
        except botocore.exceptions.ClientError as exc:
            status = (exc.response.get("ResponseMetadata") or {}).get(
                "HTTPStatusCode")
            code = _error_code(exc)
            if status == 405 or code in ("405", "MethodNotAllowed"):
                return not is_marker    # a delete marker answers 405
            if status == 404 or code in ("404", "NoSuchKey", "NoSuchVersion",
                                         "NotFound"):
                return False            # gone already: deleting is a no-op
            raise
        if is_marker:
            return True
        moment = head.get("LastModified")
        if not stamp or moment is None:
            return False
        return int(moment.timestamp()) != int(stamp)

    def purge_versions(self, rows, log_fn=None, cancel_event=None,
                       done_cb=None) -> list:
        """
        Permanently delete ``(key, version_id, is_marker, epoch)`` rows.

        Returns ``[(key, version_id, reason), ...]`` for the ones that could
        not be. ``done_cb(index)`` is called for each that went. Every
        request names a VersionId; none can fall back to the current object.
        """
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        rows = [tuple(r) for r in rows]
        if any(not r[0] or not r[1] for r in rows):
            raise ValueError("A purge needs a key and a version ID in every row")
        failures = []

        def _finish(index):
            if done_cb:
                done_cb(index)

        def _refuse(index, reason):
            key, version_id = rows[index][:2]
            failures.append((key, version_id, reason))
            if log_fn:
                log_fn(f"could not delete {key} ({version_id}): {reason}")

        def _one(index):
            key, version_id = rows[index][:2]
            try:
                self.delete_object_version(key, version_id, log_fn=log_fn)
            except Exception as exc:
                if _error_code(exc) in ("NoSuchVersion", "NoSuchKey"):
                    _finish(index)
                    return
                _refuse(index, str(exc))
                return
            _finish(index)

        def _batch(indexes):
            payload = {"Objects": [{"Key": rows[i][0], "VersionId": rows[i][1]}
                                   for i in indexes], "Quiet": True}
            try:
                resp = self._with_rebind(
                    lambda: self.client.delete_objects(
                        Bucket=self.bucket, Delete=payload),
                    "deleting versions", log_fn)
            except botocore.exceptions.ClientError as exc:
                if _error_code(exc) not in self.MULTI_DELETE_UNSUPPORTED_CODES:
                    raise
                self._multi_delete_unsupported(remember=True)
                run_parallel(indexes, _one,
                             getattr(self, "parallel_files", 1),
                             cancel_event=cancel_event)
                return
            refused = {}
            for error in (resp or {}).get("Errors") or []:
                if error.get("Code") in ("NoSuchVersion", "NoSuchKey"):
                    continue
                refused[(error.get("Key"), error.get("VersionId"))] = (
                    f"{error.get('Code')}: {error.get('Message') or ''}"
                    .strip(": "))
            for i in indexes:
                reason = refused.pop(rows[i][:2], None)
                if reason is None:
                    _finish(i)
                else:
                    _refuse(i, reason)
            if refused:
                # Errors that name no row of ours: something was refused and
                # cannot be told which, so it must not read as success.
                raise RuntimeError(
                    f"the server refused {len(refused)} deletion(s) without "
                    f"naming them: {next(iter(refused.values()))}")

        def _checked(indexes):
            """Drop the "null" rows that now name something else."""
            dropped = {}

            def _check(i):
                key, _version, is_marker, stamp = (rows[i] + (False, 0))[:4]
                try:
                    if self._null_version_changed(key, bool(is_marker), stamp):
                        dropped[i] = "it was replaced after it was listed"
                except botocore.exceptions.ClientError as exc:
                    dropped[i] = ("could not check it is still the listed "
                                  f"version: {exc}")

            run_parallel([i for i in indexes if rows[i][1] == "null"], _check,
                         self.NULL_CHECK_WORKERS, cancel_event=cancel_event)
            for i in sorted(dropped):
                _refuse(i, dropped[i])
            return [i for i in indexes if i not in dropped]

        order = iter(range(len(rows)))
        while True:
            chunk = list(itertools.islice(order, self.DELETE_BATCH_SIZE))
            if not chunk:
                return failures
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            chunk = _checked(chunk)
            # A key XML cannot carry would make the server refuse the batch.
            singles = [i for i in chunk if not _xml_safe(rows[i][0])]
            batch = [i for i in chunk if _xml_safe(rows[i][0])]
            if self._multi_delete_unsupported():
                singles, batch = singles + batch, []
            if singles:
                run_parallel(singles, _one,
                             getattr(self, "parallel_files", 1),
                             cancel_event=cancel_event)
            if batch:
                _batch(batch)
