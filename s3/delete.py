"""Deleting objects, versions, prefixes and whole buckets.
"""

import botocore.exceptions
import os
from core.bucket_names import ACCESS_POINT, ALIAS
from core.errors import TransferCancelled
from s3.common import run_parallel
from s3.listing import _outermost_prefixes
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime


def _xml_safe(text) -> bool:
    """Whether *text* can travel inside an XML 1.0 document at all.

    Tab, LF and CR are legal (botocore escapes them); the other C0 controls,
    U+FFFE/U+FFFF and lone surrogates are not, however they are escaped.
    """
    for ch in str(text):
        code = ord(ch)
        if code < 0x20 and ch not in "\t\n\r":
            return False
        if 0xD800 <= code <= 0xDFFF or code in (0xFFFE, 0xFFFF):
            return False
    return True


class DeleteMixin:
    """Deleting objects, versions, prefixes and whole buckets.
    """

    # Codes a backend answers DeleteObjects with when it has no multi-object
    # delete at all. Every caller falls back to one DeleteObject per key.
    # MissingContentMD5 / InvalidDigest: a backend that still insists on
    # Content-MD5 and refuses the CRC32 newer botocore sends instead.
    MULTI_DELETE_UNSUPPORTED_CODES = ("NotImplemented", "MethodNotAllowed",
                                      "MissingContentMD5", "InvalidDigest")

    # How far a delete marker may predate the recorded start of a delete and
    # still be taken as that delete's own. LastModified and the Date header
    # both have one-second resolution, and the request that wrote the marker
    # was in flight for a moment after the start was recorded.
    UNDO_SLACK = timedelta(seconds=5)

    def delete_bucket_recursive(self, bucket_name: str, *, batch_size: int = 1000,
                                cancel_event=None, log_fn=None):
        """
        Delete bucket even if non-empty: first remove all objects (recursive),
        then delete the bucket itself.

        Also aborts any in-flight multipart uploads: their orphaned parts are
        invisible to ListObjectsV2 and keep DeleteBucket failing.
        """
        self._guard_write()
        bucket_name = (bucket_name or "").strip()
        if not bucket_name:
            raise ValueError("bucket_name is empty")
        if self.location_kind(bucket_name) in (ACCESS_POINT, ALIAS):
            # Found out only after the bucket behind it had been emptied.
            raise ValueError(
                "An access point is not a bucket and cannot be deleted here; "
                "open the bucket itself to delete it.")

        # Use a client that can actually access this bucket (endpoint/style probing)
        bucket_client, _endpoint, _region, _use_path = self._try_bind_bucket(bucket_name)

        self._purge_bucket_contents(
            bucket_name, bucket_client, batch_size=batch_size,
            cancel_event=cancel_event, log_fn=log_fn,
        )

        # If we're currently "in" that bucket, reset view state first
        if self.bucket == bucket_name:
            self.bucket = ""
            self.current_folder = ""
            self.prev_folder = ""

        # Delete with the *bound* client: a profile/root client raises
        # PermanentRedirect for buckets in another region, which would leave
        # the bucket emptied but not deleted.
        bucket_client.delete_bucket(Bucket=bucket_name)

    def empty_bucket(self, bucket_name: str, *, batch_size: int = 1000,
                     cancel_event=None, log_fn=None):
        """Remove everything inside a bucket but keep the bucket itself."""
        self._guard_write()
        bucket_name = (bucket_name or "").strip()
        if not bucket_name:
            raise ValueError("bucket_name is empty")
        bucket_client, _endpoint, _region, _use_path = self._try_bind_bucket(bucket_name)
        self._purge_bucket_contents(
            bucket_name, bucket_client, batch_size=batch_size,
            cancel_event=cancel_event, log_fn=log_fn,
        )
        if self.bucket == bucket_name:
            self.current_folder = ""
            self.prev_folder = ""

    def _purge_bucket_contents(self, bucket_name, bucket_client, *,
                               batch_size=1000, cancel_event=None, log_fn=None):
        """
        Delete every object, noncurrent version, delete marker and in-flight
        multipart upload in a bucket, leaving the bucket empty.
        """
        def _check_cancel():
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")

        _check_cancel()

        paginator = bucket_client.get_paginator("list_objects_v2")

        pending = []
        deleted = 0
        # Set once the backend has refused DeleteObjects outright, so every
        # later batch goes straight to single deletes instead of being
        # refused again first. Deleting a folder already fell back like this
        # (_delete_batch); emptying the whole bucket did not, so on the same
        # backend a folder could be deleted and its bucket could not.
        one_by_one = False
        workers = getattr(self, "parallel_files", 1)

        def _singly(entries):
            # {"Key"} or {"Key", "VersionId"}: DeleteObject's own arguments.
            run_parallel(
                entries, lambda entry: bucket_client.delete_object(
                    Bucket=bucket_name, **entry),
                workers, cancel_event=cancel_event)

        def flush():
            nonlocal pending, deleted, one_by_one
            if not pending:
                return
            batch, pending = pending, []
            resp = None
            # Keys XML cannot carry would get the whole batch refused as
            # MalformedXML, and the bucket could then never be emptied;
            # see _delete_batch.
            unsendable = [e for e in batch if not _xml_safe(e["Key"])]
            _singly(unsendable)
            deleted += len(unsendable)
            batch = [e for e in batch if _xml_safe(e["Key"])]
            if not one_by_one and batch:
                try:
                    resp = bucket_client.delete_objects(
                        Bucket=bucket_name,
                        Delete={"Objects": batch, "Quiet": True},
                    )
                except botocore.exceptions.ClientError as exc:
                    code = exc.response.get("Error", {}).get("Code", "")
                    if code not in self.MULTI_DELETE_UNSUPPORTED_CODES:
                        raise
                    one_by_one = True
                    if log_fn:
                        log_fn(f"{bucket_name}: batch delete unsupported here; "
                               "deleting one by one")
            if one_by_one:
                _singly(batch)
            # Counted before the check so the log says how far the purge got;
            # a refused key would otherwise be reported as deleted and the
            # DeleteBucket that follows would fail with an unexplained
            # BucketNotEmpty.
            deleted += len(batch)
            if log_fn:
                log_fn(f"{bucket_name}: deleted {deleted} object(s)")
            self.raise_on_delete_errors(resp, log_fn=log_fn)

        def _plain_pass():
            for page in paginator.paginate(Bucket=bucket_name, Prefix=""):
                _check_cancel()
                for obj in (page.get("Contents", []) or []):
                    k = obj.get("Key")
                    if not k:
                        continue
                    pending.append({"Key": k})
                    if len(pending) >= int(batch_size or 1000):
                        flush()
            flush()

        def _versions_pass():
            # Every version and delete marker, by id. Backends that do not
            # implement the versions API (some S3-compatible stores) simply
            # report NotImplemented, which we ignore.
            try:
                vpaginator = bucket_client.get_paginator("list_object_versions")
                for page in vpaginator.paginate(Bucket=bucket_name):
                    _check_cancel()
                    for v in (page.get("Versions", []) or []):
                        if not v.get("Key") or not v.get("VersionId"):
                            continue
                        pending.append({"Key": v["Key"], "VersionId": v["VersionId"]})
                        if len(pending) >= int(batch_size or 1000):
                            flush()
                    for dm in (page.get("DeleteMarkers", []) or []):
                        if not dm.get("Key") or not dm.get("VersionId"):
                            continue
                        pending.append({"Key": dm["Key"], "VersionId": dm["VersionId"]})
                        if len(pending) >= int(batch_size or 1000):
                            flush()
                flush()
            except botocore.exceptions.ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code not in ("NotImplemented", "NoSuchBucket"):
                    raise

        # On a bucket with versioning, deleting by key first writes a delete
        # marker per object, and the versions pass then has to remove every
        # version AND every one of those markers: twice the listings and
        # twice the deletes. Going by version id first leaves nothing for
        # the plain pass but one listing that comes back empty.
        #
        # Only where versioning is known to be on (or suspended): how a
        # backend treats a "null" version id on a bucket that never had
        # versioning is not something to find out while emptying one, so
        # there the order stays as it always was.
        try:
            status = (bucket_client.get_bucket_versioning(
                Bucket=bucket_name) or {}).get("Status") or ""
        except Exception:
            status = ""
        _check_cancel()
        if status in ("Enabled", "Suspended"):
            _versions_pass()
            _plain_pass()
        else:
            _plain_pass()
            # A bucket whose versioning status could not be read may still
            # hold noncurrent versions and markers, and AWS refuses
            # DeleteBucket until they are gone.
            _versions_pass()

        # In-flight multipart uploads hold parts that ListObjectsV2 never
        # reports, and S3 refuses DeleteBucket while they exist.
        _check_cancel()

        def _abort(up):
            if log_fn:
                log_fn(f"{bucket_name}: aborting multipart upload {up['key']}")
            bucket_client.abort_multipart_upload(
                Bucket=bucket_name, Key=up["key"], UploadId=up["upload_id"])

        try:
            run_parallel(
                self.list_multipart_uploads(bucket_name=bucket_name,
                                            client_obj=bucket_client),
                _abort, workers, cancel_event=cancel_event)
        except botocore.exceptions.ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in ("NotImplemented", "NoSuchBucket"):
                raise

    def delete_bucket(self, bucket_name: str):
        """
        Delete a bucket. Must be empty.

        Probe the bucket for its real endpoint/region first (like every other
        bucket op), then use that bound client for BOTH the emptiness check and
        the DeleteBucket call. Using the profile-default client here failed for
        buckets that live in a non-default region (PermanentRedirect).
        """
        self._guard_write()
        # Bind to a client that can actually reach this bucket.
        bucket_client, _endpoint, _region, _use_path = self._try_bind_bucket(bucket_name)

        # emptiness check
        paginator = bucket_client.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=bucket_name, Prefix="", Delimiter="/")
        for page in pages:
            if page.get("Contents"):
                raise Exception(
                    f"Bucket '{bucket_name}' is not empty. Please empty it first."
                )
            if page.get("CommonPrefixes"):
                raise Exception(
                    f"Bucket '{bucket_name}' is not empty. Please empty it first."
                )

        # If we're currently "in" that bucket, reset view first
        if self.bucket == bucket_name:
            self.bucket = ""
            self.current_folder = ""
            self.prev_folder = ""

        bucket_client.delete_bucket(Bucket=bucket_name)

    def _delete_one(self, key, log_fn=None):
        try:
            self.client.delete_object(Bucket=self.bucket, Key=key)
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error deleting '{key}': {exc}")
            self.rebind_bucket(log_fn=log_fn)
            self.client.delete_object(Bucket=self.bucket, Key=key)

    def _multi_delete_unsupported(self, remember=False) -> bool:
        """
        Whether this endpoint is known to have no DeleteObjects.

        Kept in the cache every clone shares, per endpoint, so the answer one
        job found is the answer for the rest of the session.
        """
        cache = getattr(self, "account_cache", None)
        if cache is None:
            cache = self.account_cache = {}
        slot = ("no-multi-delete", getattr(self, "profile_endpoint_url", ""))
        if remember:
            cache[slot] = True
        return bool(cache.get(slot))

    def _delete_singly(self, keys, log_fn=None):
        """One DeleteObject per key, several at a time."""
        run_parallel(list(keys),
                     lambda k: self._delete_one(k, log_fn=log_fn),
                     getattr(self, "parallel_files", 1))

    def _delete_batch(self, keys, log_fn=None):
        """
        Remove up to DELETE_BATCH_SIZE keys in one DeleteObjects call, falling
        back to individual deletes on backends that don't implement it.
        """
        if not keys:
            return
        # A key S3 accepts can still hold a character XML 1.0 cannot carry
        # (U+0001, say). DeleteObjects is an XML body, so one such key made
        # the server refuse the WHOLE batch as MalformedXML: a folder holding
        # it could not be deleted at all, and a move of it copied everything
        # and then removed nothing. Those keys go one at a time; the rest
        # stay batched.
        unsendable = [k for k in keys if not _xml_safe(k)]
        if unsendable:
            self._delete_singly(unsendable, log_fn=log_fn)
            keys = [k for k in keys if _xml_safe(k)]
            if not keys:
                return
        if self._multi_delete_unsupported():
            # Already refused once on this endpoint: being refused again
            # first, for every batch of a thousand, bought nothing.
            self._delete_singly(keys, log_fn=log_fn)
            return
        payload = {"Objects": [{"Key": k} for k in keys], "Quiet": True}

        def _do():
            resp = self.client.delete_objects(
                Bucket=self.bucket, Delete=payload)
            self.raise_on_delete_errors(resp, log_fn=log_fn)

        try:
            _do()
            return
        except botocore.exceptions.ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in self.MULTI_DELETE_UNSUPPORTED_CODES:
                if log_fn:
                    log_fn("Batch delete unsupported here; deleting one by one")
                self._multi_delete_unsupported(remember=True)
                self._delete_singly(keys, log_fn=log_fn)
                return
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error batch-deleting: {exc}")
            self.rebind_bucket(log_fn=log_fn)
            _do()
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            self.rebind_bucket(log_fn=log_fn)
            _do()

    def mark_deleted(self, key):
        """
        DeleteObject on exactly *key*, never a prefix walk.

        delete() reads a trailing "/" as "everything under this folder"; a
        point-in-time restore that must remove a folder *marker* would have
        removed the folder's whole contents with it.
        """
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        self.client.delete_object(Bucket=self.bucket, Key=key)

    def delete_exact(self, keys, log_fn=None, cancel_event=None) -> bool:
        """Delete a known manifest, including folder markers, without listing."""
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        batch = []
        for key in keys:
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            batch.append(key)
            if len(batch) >= self.DELETE_BATCH_SIZE:
                self._delete_batch(batch, log_fn=log_fn)
                batch = []
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")
        self._delete_batch(batch, log_fn=log_fn)
        return True

    def delete_keys(self, keys, log_fn=None, cancel_event=None, done_cb=None):
        """
        Delete a selection: every file key in DeleteObjects batches, every
        folder key (trailing "/") as the prefix walk delete() makes.

        Deleting twenty selected files was twenty DeleteObject round trips;
        here it is one request. *done_cb(index)* is told the position in
        *keys* of each entry once it is gone, so a caller that tracks rows
        can still tell a resume which ones are finished.

        What lies in another selected folder goes with that folder. Deleted
        by both, it would end up under two delete markers on a versioned
        bucket, and undoing the delete would take away only one.
        """
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")

        def _cancelled():
            return cancel_event is not None and cancel_event.is_set()

        def _folder(row):
            index, key = row
            self.delete(key, log_fn=log_fn, cancel_event=cancel_event)
            if done_cb is not None:
                done_cb(index)

        files, folders, inside = [], [], []
        outer = tuple(_outermost_prefixes(
            key for key in keys if key and str(key).endswith("/")))
        walked = set()
        for index, key in enumerate(keys):
            if not key:
                continue
            if str(key).startswith(outer):
                if key not in outer or key in walked:
                    inside.append(index)
                    continue
                walked.add(key)
            (folders if str(key).endswith("/") else files).append((index, key))
        # Each folder is a listing of its own, and none waits on another.
        run_parallel(folders, _folder, getattr(self, "parallel_files", 1),
                     cancel_event=cancel_event)
        if done_cb is not None:
            for index in inside:
                done_cb(index)
        for start in range(0, len(files), self.DELETE_BATCH_SIZE):
            if _cancelled():
                raise TransferCancelled("cancelled")
            chunk = files[start:start + self.DELETE_BATCH_SIZE]
            self._delete_batch([key for _i, key in chunk], log_fn=log_fn)
            if done_cb is not None:
                for index, _key in chunk:
                    done_cb(index)
        return True

    def delete(self, key, log_fn=None, cancel_event=None) -> bool:
        """Delete one object, or every object under a prefix (batched)."""
        self._guard_write()
        if key.endswith("/"):
            batch = []
            for k, _ in self.get_keys(key, log_fn=log_fn):
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                if not k:
                    continue
                batch.append(k)
                if len(batch) >= self.DELETE_BATCH_SIZE:
                    self._delete_batch(batch, log_fn=log_fn)
                    batch = []
            self._delete_batch(batch, log_fn=log_fn)
        else:
            self._delete_one(key, log_fn=log_fn)
        return True

    def delete_object_version(self, key, version_id, log_fn=None):
        """Permanently delete a single object version (or a delete marker)."""
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")

        def _do():
            self.client.delete_object(
                Bucket=self.bucket, Key=key, VersionId=version_id
            )

        try:
            _do()
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error deleting version of '{key}': {exc}")
            self.rebind_bucket(log_fn=log_fn)
            _do()

    @classmethod
    def _undo_cutoff(cls, since, page):
        """
        The oldest LastModified a marker may carry and still belong to a
        delete that started at *since* (an aware datetime, a naive local one,
        or epoch seconds), on the SERVER's clock.

        *since* was read off this machine's clock and LastModified is the
        service's. The page's Date header says how far apart the two are now,
        which is what keeps a skewed clock from either missing the delete's
        own markers or sweeping in older ones.
        """
        if isinstance(since, (int, float)):
            since = datetime.fromtimestamp(since, timezone.utc)
        else:
            since = since.astimezone(timezone.utc)
        skew = timedelta(0)
        headers = ((page or {}).get("ResponseMetadata") or {}).get(
            "HTTPHeaders") or {}
        if headers.get("date"):
            try:
                skew = (parsedate_to_datetime(headers["date"])
                        - datetime.now(timezone.utc))
            except (TypeError, ValueError):
                skew = timedelta(0)
        return since + skew - cls.UNDO_SLACK

    def undelete(self, key: str, log_fn=None, since=None) -> int:
        """Undo the delete of one key or prefix; see undelete_rows."""
        return self.undelete_rows([(key, since)], log_fn=log_fn)

    # Keys whose markers are looked for at the same time.
    UNDO_SCAN_WORKERS = 8

    def undelete_rows(self, rows, log_fn=None, cancel_event=None) -> int:
        """
        Undo deletes on a versioning-enabled bucket by removing the delete
        markers they left behind. Returns how many objects came back.

        Each row is ``(key, since)``; *since* is when the delete being undone
        started. Only markers written at or after it are removed: for a
        prefix ('foo/') the newest marker of EVERY key underneath used to go,
        so undoing today's folder delete also resurrected whatever had been
        deliberately deleted from that folder a year ago. Without *since*
        nothing tells the two apart and every newest marker is still removed.

        On a bucket without versioning there are no markers and the delete was
        permanent, so this reports 0 rather than pretending to succeed.

        A marker whose version id is "null" is left alone and not counted.
        That is a delete made while versioning was suspended, and S3 removes
        the object's unversioned copy outright when it writes one: dropping
        the marker cannot bring that copy back, only promote whatever older
        version happens to sit beneath it, under a "restored" that would not
        be true.
        """
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        rows = list(dict.fromkeys(tuple(row) for row in rows if row[0]))
        try:
            found = self._with_rebind(
                lambda: self._find_markers(rows, cancel_event),
                "reading delete markers", log_fn)
        except botocore.exceptions.ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code != "NotImplemented":
                raise
            if log_fn:
                log_fn("Backend does not support versions; nothing to undo")
            return 0

        unrecoverable = [key for key, version in found if version == "null"]
        if unrecoverable and log_fn:
            shown = ", ".join(unrecoverable[:5])
            if len(unrecoverable) > 5:
                shown += f" and {len(unrecoverable) - 5} more"
            log_fn(f"cannot restore {len(unrecoverable)} object(s): {shown} -- "
                   "deleted while versioning was suspended, which removes the "
                   "unversioned copy outright. Any older versions are listed "
                   "under Versions.")
        return self._remove_markers(
            [row for row in found if row[1] != "null"], log_fn=log_fn)

    def _find_markers(self, rows, cancel_event=None) -> list:
        """
        ``[(key, version id), ...]`` of the newest markers *rows* name.

        Selected files mostly sit side by side, so from three on one listing
        of what their names share is tried, for at most half the requests
        asking about each would take. What it does not reach is asked about
        by name.
        """
        found = []
        together = {}
        for key, since in rows:
            if not key.endswith("/"):
                together.setdefault(since, []).append(key)
        settled = set()
        for since, keys in together.items():
            if len(keys) >= self.SHARED_LISTING_MIN:
                markers, seen = self._scan_markers(
                    os.path.commonprefix(keys), since, set(keys),
                    cancel_event, max_pages=len(keys) // 2)
                found.extend(markers)
                settled.update((key, since) for key in seen)

        def _one(row):
            key, since = row
            markers, _seen = self._scan_markers(
                key, since, None if key.endswith("/") else {key},
                cancel_event)
            found.extend(markers)

        run_parallel([row for row in rows if row not in settled], _one,
                     self.UNDO_SCAN_WORKERS, cancel_event=cancel_event)
        # One key may be named by its own row and by its folder's.
        return sorted(set(found))

    def _scan_markers(self, prefix, since, wanted, cancel_event=None,
                      max_pages=None):
        """
        ``(markers, settled keys)`` from the version listing of *prefix*.

        *wanted* is the set of exact keys asked about, None for everything
        under the prefix. The listing stops once all of them are settled, or
        after *max_pages*.
        """
        markers, cutoff = [], None
        pending = set(wanted or ())
        pages = self.client.get_paginator("list_object_versions").paginate(
            Bucket=self.bucket, Prefix=prefix)
        for number, page in enumerate(pages, 1):
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            if since is not None and cutoff is None:
                cutoff = self._undo_cutoff(since, page)
            for dm in page.get("DeleteMarkers") or []:
                key, version_id = dm.get("Key"), dm.get("VersionId")
                # Only the newest marker resurrects the object; older ones
                # belong to earlier delete/restore cycles.
                if not key or not version_id or not dm.get("IsLatest"):
                    continue
                if wanted is not None and key not in wanted:
                    continue
                pending.discard(key)
                if cutoff is not None:
                    written = dm.get("LastModified")
                    if written is None:
                        continue    # cannot be shown to be this delete's
                    if written.tzinfo is None:
                        written = written.replace(tzinfo=timezone.utc)
                    if written < cutoff:
                        continue
                markers.append((key, version_id))
            if wanted is None:
                continue
            listed = (page.get("Versions") or []) + (
                page.get("DeleteMarkers") or [])
            pending -= {row.get("Key") for row in listed
                        if row.get("IsLatest")}
            # Names come in order and an exact key sorts first under itself,
            # so past it there are only longer names.
            if not pending or (len(wanted) == 1 and any(
                    row.get("Key") not in wanted for row in listed)):
                break
            if max_pages is not None and number >= max_pages:
                return markers, wanted - pending
        return markers, set(wanted or ())

    def _remove_markers(self, markers, log_fn=None) -> int:
        """
        Delete ``[(key, version_id), ...]`` and return how many went.

        One DeleteObjects per batch rather than a DeleteObject per marker:
        undoing the delete of a folder of a thousand files was a thousand
        requests. A key XML cannot carry, or a backend with no multi-object
        delete, takes the single route; so does a batch the server answers
        entry by entry, for the entries it refused.
        """
        restored = 0

        def _single(pairs):
            def _one(pair):
                self.client.delete_object(
                    Bucket=self.bucket, Key=pair[0], VersionId=pair[1])
                if log_fn:
                    log_fn(f"restored {pair[0]}")

            run_parallel(pairs, _one, getattr(self, "parallel_files", 1))
            return len(pairs)

        sendable = [m for m in markers if _xml_safe(m[0])]
        restored += _single([m for m in markers if not _xml_safe(m[0])])
        for start in range(0, len(sendable), self.DELETE_BATCH_SIZE):
            batch = sendable[start:start + self.DELETE_BATCH_SIZE]
            payload = {"Objects": [{"Key": k, "VersionId": v}
                                   for k, v in batch], "Quiet": True}
            try:
                resp = self.client.delete_objects(
                    Bucket=self.bucket, Delete=payload)
            except botocore.exceptions.ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code not in self.MULTI_DELETE_UNSUPPORTED_CODES:
                    raise
                restored += _single(batch)
                continue
            refused = {(e.get("Key"), e.get("VersionId"))
                       for e in (resp or {}).get("Errors") or []}
            for marker_key, version_id in batch:
                if (marker_key, version_id) in refused:
                    continue
                restored += 1
                if log_fn:
                    log_fn(f"restored {marker_key}")
            if refused:
                first = next(e for e in resp["Errors"])
                raise RuntimeError(
                    f"{len(refused)} delete marker(s) could not be removed "
                    f"(first: {first.get('Key')}: {first.get('Code')} "
                    f"{first.get('Message', '')})")
        return restored
