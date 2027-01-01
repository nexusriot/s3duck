"""Getting bytes out, and proving they arrived intact.
"""

import botocore.client
import botocore.exceptions
import errno
import hashlib
import json
import os
import socket
import ssl
import threading
import time
from boto3.exceptions import RetriesExceededError
from boto3.s3.transfer import (
    BaseSubscriber, ProgressCallbackInvoker, S3TransferRetriesExceededError,
    TransferManager,
)
from core.errors import (
    DownloadIncomplete, TransferCancelled, is_transient_error)
from core.integrity import etag_is_opaque
from s3.common import (
    CHECKSUM_DIGESTS, _BotoProgressAdapter, plan_prefix_download,
    precondition_failed, prefix_of, require_safe_local_destination,
    run_parallel,
)


class ObjectChangedDuringDownload(Exception):
    """The object was replaced while its ranges were being fetched."""


# OSError is also what a dropped connection or a timeout is: the builtin
# ConnectionError and TimeoutError derive from it, and so do botocore's
# connect and read timeouts, through the requests exceptions they inherit.
# None of those is about one key's local name -- the next file would meet
# them too -- so they still end the job, as themselves, where the transient
# retry can recognise them.
_NOT_A_LOCAL_WRITE = (ConnectionError, TimeoutError, socket.gaierror,
                      ssl.SSLError, botocore.exceptions.BotoCoreError)
# A full or read-only disk refuses every file after this one too. Carrying
# on would fetch each remaining object only to throw its bytes away.
_DISK_WIDE_ERRNOS = {code for code in (errno.ENOSPC, errno.EROFS,
                                       getattr(errno, "EDQUOT", None))
                     if code is not None}


def _is_per_file_write_error(exc) -> bool:
    """True for a local write refused because of THIS file and nothing else."""
    return (isinstance(exc, OSError)
            and not isinstance(exc, _NOT_A_LOCAL_WRITE)
            and exc.errno not in _DISK_WIDE_ERRNOS)


def _known_size(size):
    """*size* as an int when it is one, else None (unknown)."""
    if size is None or isinstance(size, bool):
        return None
    try:
        value = int(size)
    except (TypeError, ValueError):
        return None
    return value if value >= 0 else None


class _KnownSize(BaseSubscriber):
    """
    An s3transfer subscriber that tells the transfer what the listing knew.

    s3transfer skips its HeadObject only when both the size and an ETag are
    provided. The ETag is used solely to pin ranged GETs, so for an object
    below the multipart threshold -- one plain GET -- an empty one is enough
    to say "no HEAD needed". Above it, the real one has to be given.
    """

    def __init__(self, size, etag=""):
        self.size = int(size)
        self.etag = etag

    def on_queued(self, future, **_kwargs):
        future.meta.provide_transfer_size(self.size)
        provide_etag = getattr(future.meta, "provide_object_etag", None)
        if provide_etag is not None:
            provide_etag(self.etag)


class DownloadMixin:
    """Getting bytes out, and proving they arrived intact.
    """

    @staticmethod
    def _discard_files(*paths):
        """Remove whatever of *paths* exists; a file already gone is fine."""
        for path in paths:
            try:
                os.remove(path)
            except OSError:
                pass

    @staticmethod
    def _check_ranged_reply(key, resp, start, end, data):
        """
        Refuse a ranged reply that is not the range that was asked for.

        The bytes are written at *start* whatever they are. A proxy or
        backend that ignores Range and answers with the whole object, or a
        reply that is short, was therefore written as if it were the chunk —
        a 4 KiB object came out as a 7 KiB file — and the result reported as
        a finished download.
        """
        wanted = end - start + 1
        if len(data) != wanted:
            raise Exception(
                f"Ranged read of '{key}' returned {len(data)} bytes for "
                f"bytes={start}-{end} ({wanted} expected); the server did "
                "not honour the range, so nothing was written")
        content_range = str((resp or {}).get("ContentRange") or "")
        if content_range:
            # "bytes 0-1023/4096"
            spec = content_range.split(" ", 1)[-1].split("/", 1)[0]
            first = spec.split("-", 1)[0].strip()
            if first.isdigit() and int(first) != start:
                raise Exception(
                    f"Ranged read of '{key}' returned {content_range!r} for "
                    f"bytes={start}-{end}; nothing was written")

    @staticmethod
    def _skip_range_response_checksum(params=None, context=None, **_kwargs):
        """
        Take response-checksum validation off a ranged GET.

        botocore 1.36 and newer put ChecksumMode=ENABLED on every GetObject
        and then compare the body they receive against the checksum the
        service returned. AWS omits that header on a partial response — a
        whole-object digest cannot describe a slice of the object — but a
        backend that returns it anyway makes botocore compare the slice
        against the whole and raise FlexibleChecksumError every time. Every
        ranged read then fails, which is every download past the resume
        threshold: on such a backend no large file could be fetched at all.

        Only the ranged reads are narrowed. A whole-object GET is still
        validated, because there the comparison means something.
        """
        headers = (params or {}).get("headers") or {}
        if not any(str(name).lower() == "range" for name in headers):
            return
        checksum = (context or {}).get("checksum")
        if checksum:
            checksum.pop("response_algorithms", None)

    def download_file(self, key: str, local_name: str, folder_path: str,
                      progress_cb=None, cancel_event=None, log_fn=None,
                      size=None, entries=None, mtime=None):
        """
        Download a single file or a whole prefix.
        - If local_name is truthy: single object -> local_name
        - Else: prefix -> recreate directory tree under folder_path/<basename(prefix)>/

        *size* is the object's size when the caller's listing already knows
        it: a small object then costs one GET instead of a HEAD and a GET.
        *entries* is the ``[(key, size), ...]`` listing of the prefix when
        the caller has just made it, so a folder is not listed twice.
        Supports cancellation via cancel_event (threading.Event).
        Automatically retries once per file on region/endpoint errors.
        """

        def _download_one(bucket, k, out_path, size):
            """Download a single object, retrying once on region errors."""
            def _do():
                require_safe_local_destination(
                    folder_path or os.path.dirname(out_path), out_path)
                self._managed_download(
                    bucket, k, out_path, size,
                    _BotoProgressAdapter(
                        size, k, progress_cb, cancel_event=cancel_event,
                        limiter=self.rate_limiter))
            try:
                _do()
            except TransferCancelled:
                raise
            except Exception as exc:
                if not self._is_region_error(exc):
                    raise
                if log_fn:
                    log_fn(f"Region error downloading '{k}': {exc}")
                self.rebind_bucket(log_fn=log_fn)
                _do()

        if not local_name:
            if entries is None:
                entries = []
                for k, entry_size in self.get_keys(prefix_of(key),
                                                   log_fn=log_fn):
                    if cancel_event is not None and cancel_event.is_set():
                        raise TransferCancelled("cancelled")
                    entries.append((k, entry_size))

            plan = plan_prefix_download(key, folder_path, entries)
            if os.path.abspath(plan.base_dir) != os.path.abspath(folder_path):
                require_safe_local_destination(folder_path, plan.base_dir)
            os.makedirs(plan.base_dir, exist_ok=True)
            # Everything that will not be on disk at the end, and why: the
            # plan's refusals now, the filesystem's own as they happen.
            failed = [(k, plan.reasons[k]) for k in plan.unsafe]
            failed_lock = threading.Lock()
            if log_fn:
                for k, why in failed:
                    log_fn(f"skipped unsafe key {k}: {why}")

            def _record_failure(name, path, exc):
                if log_fn:
                    log_fn(f"could not write {name} to {path}: {exc}")
                with failed_lock:
                    failed.append((name, str(exc)))

            for out_path in plan.dirs:
                # Re-checked here, not just in the plan: the check is only
                # as old as the last listing, and a symlink can appear under
                # the root in between.
                require_safe_local_destination(folder_path, out_path)
                try:
                    os.makedirs(out_path, exist_ok=True)
                except OSError as exc:
                    # A local FILE already in the way, from an earlier
                    # download. An empty folder is not worth the rest.
                    if not _is_per_file_write_error(exc):
                        raise
                    rel = os.path.relpath(out_path, plan.base_dir)
                    _record_failure(
                        prefix_of(key) + rel.replace(os.sep, "/") + "/",
                        out_path, exc)

            def _fetch_one(item):
                k, out_path, size = item
                # The plan rules out what it can see coming; this is for what
                # it cannot -- a local folder or a read-only file already
                # where this object goes, a case-only clash on macOS, a name
                # an NTFS or FAT drive mounted on Linux refuses. Each costs
                # its own object. The parent folder is made by
                # _download_object, so a clash there lands here too.
                try:
                    self._download_object(
                        k, out_path, size=size, progress_cb=progress_cb,
                        cancel_event=cancel_event, log_fn=log_fn,
                        fetch=_download_one, local_root=folder_path)
                except OSError as exc:
                    if not _is_per_file_write_error(exc):
                        raise
                    _record_failure(k, out_path, exc)

            # Whole-prefix downloads are one job entry, so without this the
            # parallel-files setting would do nothing for "download a folder".
            # Cancellation and every other error still stop it at once.
            run_parallel(plan.files, _fetch_one, self.parallel_files,
                         cancel_event=cancel_event)
            if failed:
                raise DownloadIncomplete(
                    failed, total=len(plan.files) + len(plan.unsafe))
            return

        # A whole-prefix download is filtered by plan_prefix_download above;
        # a single object arrives with its destination already chosen, so the
        # same containment rule is enforced here rather than trusted to every
        # caller that builds one.
        if folder_path:
            require_safe_local_destination(folder_path, local_name)

        self._download_object(key, local_name, size=_known_size(size),
                              progress_cb=progress_cb,
                              cancel_event=cancel_event, log_fn=log_fn,
                              fetch=_download_one, local_root=folder_path,
                              mtime=mtime)

    def _managed_download(self, bucket, key, out_path, size, callback,
                          etag="", extra_args=None):
        """
        One object through s3transfer, without its HEAD when we can spare it.

        ``client.download_file`` always opens with a HeadObject to learn the
        size, so every small file of a folder download cost two requests
        while the listing it came from had already said how big it was.
        A size we already know, for an object small enough to be fetched
        with one GET, is handed to the transfer instead; s3transfer then
        goes straight to the GetObject. Above the multipart threshold the
        HEAD stays: it is what pins the ranged GETs to one ETag -- unless the
        caller has made it and hands its *etag* over.
        """
        config = self.transfer_cfg_download
        known = _known_size(size)
        if (known is None
                or (known >= int(config.multipart_threshold) and not etag)
                or not isinstance(self.client, botocore.client.BaseClient)):
            extra = {"ExtraArgs": extra_args} if extra_args else {}
            self.client.download_file(bucket, key, out_path,
                                      Callback=callback, Config=config,
                                      **extra)
            return
        with TransferManager(self.client, config) as manager:
            future = manager.download(
                bucket, key, out_path, extra_args=extra_args,
                subscribers=[_KnownSize(known, etag),
                             ProgressCallbackInvoker(callback)])
            try:
                future.result()
            except S3TransferRetriesExceededError as exc:
                # What client.download_file raises, so the transient-error
                # handling downstream sees the same type on both routes.
                raise RetriesExceededError(exc.last_exception) from exc

    def _download_object(self, key, out_path, size=None, progress_cb=None,
                         cancel_event=None, log_fn=None, fetch=None,
                         local_root=None, mtime=None):
        """
        Download one object the way every download should behave: resumable
        when it is large, verified when verification is on.

        Both callers go through here. They used to not: a single object got
        the ranged path and the digest check, while each file of a whole
        folder went straight to the managed transfer — so the setting that
        exists to catch a corrupt download did nothing for a folder, and the
        large file most likely to be interrupted was the one that could not
        resume.

        *size*, when a listing already supplied it, is what decides whether
        the object is large. The HEAD that fetches the stored digest is only
        paid for when something will actually use it.
        """
        etag = ""
        local_root = local_root or os.path.dirname(out_path) or "."
        require_safe_local_destination(local_root, out_path)
        head = None
        ranged = size is None or int(size) >= int(self.resume_threshold)
        # A small object of known size is one GET, and that GET's own reply
        # carries everything a HEAD would have said.
        direct = not ranged and self._can_download_directly(size)

        if ranged or (self.verify_downloads and not direct):
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            for attempt in (1, 2):
                try:
                    head = self.head_with_checksum(key)
                    size = head.get("ContentLength")
                    etag = self.normalize_etag(head.get("ETag"))
                    break
                except TransferCancelled:
                    raise
                except Exception as exc:
                    if attempt == 2 or not self._is_region_error(exc):
                        break  # non-fatal; proceed without size
                    if log_fn:
                        log_fn(f"Region error on head_object for '{key}': {exc}")
                    self.rebind_bucket(log_fn=log_fn)

        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")

        # ensure parent dir exists (cheap safety)
        try:
            parent = os.path.dirname(out_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
        except Exception:
            pass

        # Large downloads take the ranged path so an interruption can resume
        # instead of starting over; small ones stay on the managed transfer.
        # Only with something to pin the ranges to, though: an ETag (sent as
        # IfMatch) or a version id. A HEAD that failed leaves neither, and an
        # unpinned ranged download could splice two versions together — the
        # managed transfer, which does its own HEAD and pins its own ranges,
        # is the safe route then.
        version_id = (head or {}).get("VersionId")
        if (size is not None and int(size) >= int(self.resume_threshold)
                and (etag or version_id not in (None, "", "null"))):
            self._download_ranged(
                key, out_path, size, etag, progress_cb=progress_cb,
                cancel_event=cancel_event, log_fn=log_fn, head=head,
                local_root=local_root,
            )
            self._stamp_mtime(out_path, head, mtime)
            return

        # With verification on, the bytes land beside the destination and are
        # only moved into place once they are proven: a failed or interrupted
        # download must not replace a good local file with a bad one.
        staged = (self._resume_paths(out_path)[0] if self.verify_downloads
                  else out_path)
        require_safe_local_destination(local_root, staged)
        digests = None
        try:
            if direct:
                head, digests = self._direct_download_with_rebind(
                    key, staged, size, progress_cb=progress_cb,
                    cancel_event=cancel_event, log_fn=log_fn)
                etag = self.normalize_etag(head.get("ETag"))
            else:
                fetch(self.bucket, key, staged, size)

            # Verified while it is still the staged file. A mismatch found
            # after the file is under its final name leaves the bad bytes
            # there, where the next sync — same size, newer mtime — calls
            # them up to date and never repairs them.
            if self.verify_downloads and not (etag or head):
                # The HEAD above failed on something transient and the GET
                # then succeeded. Without a second look the file was moved
                # into place unchecked and nothing said so -- with the
                # setting that exists to catch a corrupt download on.
                try:
                    head = self.head_with_checksum(key)
                    etag = self.normalize_etag(head.get("ETag"))
                except TransferCancelled:
                    raise
                except Exception as exc:
                    head = None
                    if log_fn:
                        log_fn(f"'{key}' was downloaded but NOT verified: "
                               f"its stored digest could not be read ({exc})")
            if self.verify_downloads and (etag or head):
                if not self.verify_download(staged, etag, head=head,
                                            log_fn=log_fn, key=key,
                                            digests=digests):
                    raise Exception(
                        f"Checksum mismatch after downloading '{key}'; the "
                        "local file did not match the object's stored digest "
                        "and was discarded"
                    )
        except BaseException:
            # Nothing resumes this path, so a staged file left behind is junk
            # next to the user's file -- and a stale one a later ranged
            # attempt would find in place of its own partial download.
            if staged != out_path:
                self._discard_files(staged)
            raise
        if staged != out_path:
            require_safe_local_destination(local_root, out_path)
            os.replace(staged, out_path)
        self._stamp_mtime(out_path, head, mtime)

    def _stamp_mtime(self, path, head=None, mtime=None):
        """
        Give a downloaded file the object's LastModified as its mtime.

        Left at "now", the file is newer than the object it is a copy of, so
        the next upload sync sends every one of them back; and the object,
        written by that upload, is then newer than the file, so the next
        download sync fetches them all again. The same instant on both sides
        is what lets a sync see that nothing changed.

        Best effort: a filesystem that will not take the time still has the
        file.
        """
        if not getattr(self, "preserve_mtime", True):
            return
        when = mtime if mtime is not None else (head or {}).get("LastModified")
        if when is None:
            return
        try:
            stamp = when.timestamp() if hasattr(when, "timestamp") else float(when)
            os.utime(path, (stamp, stamp))
        except (OSError, ValueError, TypeError, OverflowError):
            pass

    def _can_download_directly(self, size) -> bool:
        """Whether one plain GET is the right way to fetch an object."""
        known = _known_size(size)
        return (known is not None
                and known < int(self.transfer_cfg_download.multipart_threshold)
                and isinstance(self.client, botocore.client.BaseClient))

    def _direct_download_with_rebind(self, key, out_path, size,
                                     progress_cb=None, cancel_event=None,
                                     log_fn=None):
        """_direct_download, retried once after a region error."""
        try:
            return self._direct_download(
                key, out_path, size, progress_cb=progress_cb,
                cancel_event=cancel_event, log_fn=log_fn)
        except TransferCancelled:
            raise
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error downloading '{key}': {exc}")
            self.rebind_bucket(log_fn=log_fn)
            return self._direct_download(
                key, out_path, size, progress_cb=progress_cb,
                cancel_event=cancel_event, log_fn=log_fn)

    def _direct_download(self, key, out_path, size, progress_cb=None,
                         cancel_event=None, log_fn=None):
        """
        One object with one GetObject, written through a temporary sibling.

        Returns ``(reply, digests)``: the GET's reply without its body, which
        has every field a HeadObject has, and — when verification is on —
        the digests of the bytes as they were written.

        The managed transfer spends a thread pool per file on this, and
        verification on top of it spent a HEAD before and a second read of
        the file after. Here the reply that brings the bytes also brings the
        ETag, the stored checksum and the modification time, and the bytes
        are hashed on their way to the disk.
        """
        verify = bool(self.verify_downloads)
        params = dict(Bucket=self.bucket, Key=key)
        total = max(1, int(size or 0))
        reported = 0            # high-water mark: a retry re-reads, not re-bills
        staged = f"{out_path}.{os.urandom(4).hex()}.s3ducktmp"
        try:
            for attempt in range(1, self.RANGE_READ_ATTEMPTS + 1):
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                try:
                    reply = self._get_for_download(params, verify)
                    hashers = self._download_hashers(reply) if verify else {}
                    body = reply.pop("Body")
                    written = 0
                    try:
                        with open(staged, "wb") as handle:
                            while True:
                                if (cancel_event is not None
                                        and cancel_event.is_set()):
                                    raise TransferCancelled("cancelled")
                                block = body.read(256 * 1024)
                                if not block:
                                    break
                                handle.write(block)
                                for hasher in hashers.values():
                                    hasher.update(block)
                                written += len(block)
                                fresh = written - reported
                                if fresh > 0:
                                    reported = written
                                    if self.rate_limiter is not None:
                                        self.rate_limiter.consume(fresh)
                                    if progress_cb is not None:
                                        progress_cb(total, min(written, total),
                                                    key)
                    finally:
                        body.close()
                    expected = reply.get("ContentLength")
                    if expected is not None and int(expected) != written:
                        raise botocore.exceptions.IncompleteReadError(
                            actual_bytes=written, expected_bytes=int(expected))
                    break
                except TransferCancelled:
                    raise
                except Exception as exc:
                    # The network's failures are worth another GET; the
                    # disk's and the service's own answers are not.
                    retryable = (is_transient_error(exc) or isinstance(
                        exc, (ConnectionError, TimeoutError, ssl.SSLError,
                              botocore.exceptions.HTTPClientError,
                              botocore.exceptions.IncompleteReadError,
                              botocore.exceptions.ResponseStreamingError)))
                    if not retryable or attempt == self.RANGE_READ_ATTEMPTS:
                        raise
                    if log_fn:
                        log_fn(f"download of '{key}' interrupted ({exc}); "
                               f"retry {attempt} of "
                               f"{self.RANGE_READ_ATTEMPTS - 1}")
                delay = min(8.0, 0.5 * (2 ** (attempt - 1)))
                if cancel_event is not None:
                    if cancel_event.wait(delay):
                        raise TransferCancelled("cancelled")
                else:
                    time.sleep(delay)
            os.replace(staged, out_path)
        finally:
            if os.path.lexists(staged):
                self._discard_files(staged)
        digests = {}
        for name, hasher in hashers.items():
            digests[name] = (hasher.hexdigest() if name == "MD5"
                             else hasher.b64())
        return reply, digests

    def _get_for_download(self, params, verify):
        """GetObject, asking for the stored checksum when it will be used."""
        if not verify:
            return self.client.get_object(**params)
        try:
            return self.client.get_object(ChecksumMode="ENABLED", **params)
        except TransferCancelled:
            raise
        except botocore.exceptions.ClientError as exc:
            code = (exc.response.get("Error") or {}).get("Code", "")
            # Only a backend that does not know the parameter is asked again
            # without it; a missing key or a refusal is the answer.
            if (self._is_region_error(exc)
                    or code not in ("InvalidArgument", "NotImplemented",
                                    "InvalidRequest", "MalformedXML")):
                raise
            return self.client.get_object(**params)

    def _download_hashers(self, reply) -> dict:
        """
        Digest objects for what verify_download will want of this object:
        an MD5 for a plain ETag, and the stored checksum's own algorithm when
        it is one this machine can compute over the whole object.
        """
        hashers = {}
        if (not etag_is_opaque(reply)
                and self.etag_is_md5(self.normalize_etag(reply.get("ETag")))):
            hashers["MD5"] = hashlib.md5()
        algorithm, expected = self.stored_checksum(reply)
        factory = CHECKSUM_DIGESTS.get(algorithm) if algorithm else None
        if (factory is not None and expected
                and not self.checksum_is_composite(expected)):
            hashers[algorithm] = factory()
        return hashers

    @staticmethod
    def _digest_range(handle, length, algorithm) -> tuple:
        """
        Digest ``length`` bytes from the open handle.

        Returns ``(base64_checksum, md5_bytes)`` — the caller needs the raw
        MD5 to rebuild a composite ETag and the base64 form to compare an S3
        checksum, and reading the range twice for that would double the I/O.
        """
        name = str(algorithm or "").upper()
        md5 = hashlib.md5()
        factory = CHECKSUM_DIGESTS.get(name)
        digest = factory() if factory is not None else None
        remaining = int(length)
        while remaining > 0:
            block = handle.read(min(1024 * 1024, remaining))
            if not block:
                break
            remaining -= len(block)
            md5.update(block)
            if digest is not None:
                digest.update(block)
        checksum = digest.b64() if digest is not None else ""
        return checksum, md5.digest()

    def verify_download(self, path, etag, head=None, log_fn=None,
                        key="", digests=None) -> bool:
        """
        False when a downloaded file is not the object it came from. One that
        nothing could be compared with passes; digest_verdict tells it apart.
        """
        return self.digest_verdict(path, etag, head=head, log_fn=log_fn,
                                   key=key, digests=digests) is not False

    def digest_verdict(self, path, etag, head=None, log_fn=None,
                       key="", digests=None):
        """
        Check a local file against the object's stored digest: True, False,
        or None when the two cannot be compared.

        Prefers an additional checksum, which — unlike an ETag — stays
        comparable for multipart objects when it is a full-object one. A
        per-part checksum or a multipart ETag is settled by asking the service
        for the object's real part boundaries; only when that is unavailable
        too does this report "not comparable".

        *digests* are ones the caller computed while it wrote the file
        (``{"MD5": hex, "<ALGORITHM>": base64}``); the file is only read
        here for a digest that is not among them.
        """
        digests = digests or {}
        version_id = str((head or {}).get("VersionId") or "")
        if version_id == "null":
            version_id = ""
        algorithm, expected = self.stored_checksum(head)
        if algorithm and algorithm not in CHECKSUM_DIGESTS:
            # Stored with an algorithm this build cannot reproduce. Falling
            # through to the ETag compares something real; pretending the
            # checksum matched would not.
            if log_fn:
                log_fn(f"checksum skipped ({algorithm} needs the awscrt "
                       f"module): {path}")
            algorithm, expected = "", ""
        # Under SSE-KMS, DSSE-KMS and SSE-C the ETag is not a digest of the
        # bytes at all, single-part or multipart. Comparing it reported every
        # intact download of such an object as corrupt, so it takes no part
        # in the verdict; a stored checksum still does.
        opaque = etag_is_opaque(head)
        comparable_etag = "" if opaque else etag
        if algorithm and expected:
            if self.checksum_is_composite(expected):
                verdict = self._verify_by_parts(
                    path, key, comparable_etag, algorithm, log_fn=log_fn,
                    version_id=version_id)
                if verdict is not None:
                    return verdict
                if log_fn:
                    log_fn(f"checksum skipped (per-part {algorithm}): {path}")
            else:
                actual = (digests.get(algorithm)
                          or self.file_checksum(path, algorithm))
                if actual != expected:
                    if log_fn:
                        log_fn(f"CHECKSUM MISMATCH for {path}: "
                               f"{algorithm} {actual} != {expected}")
                    return False
                if log_fn:
                    log_fn(f"checksum ok ({algorithm}): {path}")
                return True

        if opaque or getattr(self, "sse_c_key", b""):
            # Under SSE-C the key set on the window means the object is
            # encrypted even when the HEAD it was given did not say so.
            if getattr(self, "sse_c_key", b"") or (head or {}).get(
                    "SSECustomerAlgorithm"):
                encrypted_by = "SSE-C"
            elif (head or {}).get("StorageClass") == "EXPRESS_ONEZONE":
                encrypted_by = "S3 Express"
            else:
                encrypted_by = "SSE-KMS"
            if log_fn:
                log_fn(f"checksum skipped ({encrypted_by} ETag is not an "
                       f"MD5): {path}")
            return None
        if not self.etag_is_md5(etag):
            verdict = self._verify_by_parts(path, key, etag, "", log_fn=log_fn,
                                            version_id=version_id)
            if verdict is not None:
                return verdict
            if log_fn:
                log_fn(f"checksum skipped (multipart ETag): {path}")
            return None
        actual = digests.get("MD5") or self.file_md5(path)
        expected = self.normalize_etag(etag)
        if actual != expected:
            if log_fn:
                log_fn(f"CHECKSUM MISMATCH for {path}: {actual} != {expected}")
            return False
        if log_fn:
            log_fn(f"checksum ok: {path}")
        return True

    # How often a ranged download makes its progress durable: after this
    # many chunks or this many seconds, whichever comes first.
    RESUME_CHECKPOINT_CHUNKS = 16
    RESUME_CHECKPOINT_SECONDS = 1.0
    # Tries per range before the download fails (the first one included).
    RANGE_READ_ATTEMPTS = 4

    def _read_range(self, params, start, end, cancel_event=None,
                    log_fn=None):
        """
        One range's bytes, retried when the connection lets go.

        botocore retries a request that fails to start; a body that
        stops half way is the caller's problem, and a single dropped
        stream used to fail a download that was hours in.
        """
        key = params["Key"]
        for attempt in range(1, self.RANGE_READ_ATTEMPTS + 1):
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            try:
                try:
                    resp = self.client.get_object(**params)
                except botocore.exceptions.ClientError as exc:
                    if params.get("IfMatch") and precondition_failed(exc):
                        raise ObjectChangedDuringDownload(
                            f"'{key}' changed on the server while it was "
                            "being downloaded; the partial download was "
                            "discarded. Download it again to get the new "
                            "version.") from exc
                    raise
                body = resp["Body"]
                try:
                    # Refused before it is read: all of a large object would
                    # otherwise go into memory to be thrown away.
                    sent = resp.get("ContentLength")
                    if isinstance(sent, int) and sent > end - start + 1:
                        self._check_ranged_reply(
                            key, resp, start, end, range(sent))
                    data = body.read()
                finally:
                    body.close()
                return resp, data
            except (ObjectChangedDuringDownload, TransferCancelled):
                raise
            except Exception as exc:
                retryable = (is_transient_error(exc) or isinstance(
                    exc, (ConnectionError, TimeoutError, ssl.SSLError,
                          botocore.exceptions.HTTPClientError,
                          botocore.exceptions.ResponseStreamingError)))
                if not retryable or attempt == self.RANGE_READ_ATTEMPTS:
                    raise
                if log_fn:
                    log_fn(f"bytes {start}-{end} of '{key}' failed "
                           f"({exc}); retry {attempt} of "
                           f"{self.RANGE_READ_ATTEMPTS - 1}")
                delay = min(8.0, 0.5 * (2 ** (attempt - 1)))
                if cancel_event is not None:
                    if cancel_event.wait(delay):
                        raise TransferCancelled("cancelled")
                else:
                    time.sleep(delay)

    def _download_ranged(self, key, out_path, size, etag, progress_cb=None,
                         cancel_event=None, log_fn=None, head=None,
                         local_root=None):
        """
        Download in fixed-size ranges into a '.s3duckpart' file, recording which
        chunks landed. An interrupted transfer resumes from the sidecar instead
        of restarting, and the chunks still download in parallel.

        Every range is pinned to *etag* with If-Match, so a part file only
        ever holds bytes of one version of the object. *head* is the HEAD
        that ETag came from: it carries the stored checksum, which is what
        verifies a large multipart or encrypted object the ETag cannot.
        """
        size = int(size)
        # Follows the configured part size, so one setting governs how both
        # uploads and resumable downloads are chunked. A sidecar written with a
        # different size is discarded below rather than misread.
        chunk_size = int(self.resume_chunk_size)
        total_chunks = max(1, (size + chunk_size - 1) // chunk_size)
        part_path, meta_path = self._resume_paths(out_path)
        etag = self.normalize_etag(etag)
        version = (head or {}).get("VersionId")
        if version == "null":
            version = None
        if not etag and not version:
            raise ValueError("A ranged download needs an ETag or version ID")
        root = local_root or os.path.dirname(out_path) or "."
        for path in (out_path, part_path, meta_path, meta_path + ".tmp"):
            require_safe_local_destination(root, path)
        identity = {"bucket": self.bucket, "key": key,
                    "endpoint": self.profile_endpoint_url, "version": version}

        done = set()
        if os.path.exists(part_path) and os.path.exists(meta_path):
            try:
                with open(meta_path) as handle:
                    saved = json.load(handle)
                # An empty ETag matches nothing on its own: a record keyed
                # on one would resume against whatever the key holds by the
                # next attempt. The identity carries the version id, which
                # pins a versioned object just as well, so either will do.
                if ((etag or version)
                        and saved.get("identity") == identity
                        and saved.get("etag") == etag
                        and int(saved.get("size", -1)) == size
                        and int(saved.get("chunk_size", -1)) == chunk_size
                        and os.path.getsize(part_path) == size):
                    done = {int(i) for i in saved.get("chunks", [])
                            if 0 <= int(i) < total_chunks}
                    if log_fn and done:
                        log_fn(
                            f"resuming {key}: {len(done)}/{total_chunks} chunks "
                            "already local"
                        )
                else:
                    # The object changed under us; the partial file is useless.
                    os.remove(part_path)
                    os.remove(meta_path)
            except Exception:
                done = set()

        if not os.path.exists(part_path):
            with open(part_path, "wb") as handle:
                handle.truncate(size)
            done = set()
        else:
            # A partial file whose sidecar is gone (a failed meta write, a
            # half-cleaned directory) is kept — every chunk is re-fetched
            # anyway — but it is NOT trusted to be the right length. One left
            # by a larger object would otherwise keep its tail past `size`,
            # and os.replace below would hand that over as the finished file.
            try:
                with open(part_path, "r+b") as handle:
                    handle.truncate(size)
            except OSError:
                pass

        state_lock = threading.Lock()
        transferred = sum(min(chunk_size, size - i * chunk_size) for i in done)
        # Chunks written to the part file but not yet recorded. A chunk is
        # only ever RECORDED after an fsync that followed its write: after a
        # crash a chunk marked done but still zeros would be skipped on
        # resume and renamed into place as a "success". Doing the fsync and
        # the sidecar rewrite once per chunk, though, made every chunk wait
        # on the disk under one lock; a crash now costs at most the last
        # interval's chunks, which are simply fetched again.
        landed = set()
        checkpoint = {"at": time.monotonic()}

        def _save_meta():
            if not etag and not version:
                return      # never a resumable record without a version
            tmp = meta_path + ".tmp"
            require_safe_local_destination(root, tmp)
            with open(tmp, "w") as handle:
                json.dump({"etag": etag, "size": size,
                           "identity": identity,
                           "chunk_size": chunk_size,
                           "chunks": sorted(done)}, handle)
            os.replace(tmp, meta_path)

        def _checkpoint_locked():
            """Make the landed chunks durable, then say so. Lock held."""
            if not landed:
                return
            handle.flush()
            os.fsync(handle.fileno())
            done.update(landed)
            landed.clear()
            _save_meta()
            checkpoint["at"] = time.monotonic()

        changed = None
        handle = open(part_path, "r+b")
        try:
            def _fetch(index):
                nonlocal transferred
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                start = index * chunk_size
                end = min(size, start + chunk_size) - 1
                params = dict(Bucket=self.bucket, Key=key,
                              Range=f"bytes={start}-{end}")
                # Pinned to the version the HEAD described. Without a pin an
                # object replaced mid-download came back as the old one's
                # first chunks followed by the new one's last: the right
                # size, a "success", and a file that never existed on the
                # server. The managed transfer has always done this.
                if version:
                    params["VersionId"] = version
                if etag:
                    params["IfMatch"] = f'"{etag}"'
                resp, data = self._read_range(
                    params, start, end, cancel_event, log_fn)
                self._check_ranged_reply(key, resp, start, end, data)
                if self.rate_limiter is not None:
                    self.rate_limiter.consume(len(data))
                with state_lock:
                    require_safe_local_destination(root, part_path)
                    handle.seek(start)
                    handle.write(data)
                    landed.add(index)
                    if (len(landed) >= self.RESUME_CHECKPOINT_CHUNKS
                            or (time.monotonic() - checkpoint["at"])
                            >= self.RESUME_CHECKPOINT_SECONDS):
                        _checkpoint_locked()
                    transferred += len(data)
                    current = transferred
                if progress_cb is not None:
                    progress_cb(size, min(current, size), key)

            pending = [i for i in range(total_chunks) if i not in done]
            try:
                # Connections per file, as uploads and copies use. This used
                # the files-in-flight setting, so "one file at a time" made
                # every large download single-stream whatever the other
                # setting said, and a folder download fanned out by its
                # square.
                run_parallel(pending, _fetch, self.transfer_concurrency,
                             cancel_event=cancel_event)
            except ObjectChangedDuringDownload as exc:
                changed = exc
            except BaseException:
                # What landed is kept for the resume, if the disk allows;
                # the failure that ended the download is the one to report.
                with state_lock:
                    try:
                        _checkpoint_locked()
                    except OSError:
                        pass
                raise
            else:
                # Not forgiven here: bytes the disk refused must not be
                # renamed into place as a finished download.
                with state_lock:
                    _checkpoint_locked()
        finally:
            handle.close()

        if changed is not None:
            # The chunks already on disk belong to a version that is gone, so
            # resuming from them could only splice it with the new one.
            self._discard_files(part_path, meta_path)
            raise changed

        # Verified while it is still the partial file. A mismatch found after
        # os.replace left the bad bytes under the final name, where the next
        # sync — same size, newer mtime — called them up to date. Every chunk
        # is marked done, so the partial is useless too and goes with it.
        if self.verify_downloads and not self.verify_download(
                part_path, etag, head=head, log_fn=log_fn, key=key):
            self._discard_files(part_path, meta_path)
            raise Exception(
                f"Checksum mismatch after downloading '{key}'; the download "
                "did not match the object's stored digest and was discarded"
            )

        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")
        require_safe_local_destination(root, out_path)
        os.replace(part_path, out_path)
        if os.path.exists(meta_path):
            os.remove(meta_path)

    def download_object_version(self, key, version_id, local_path,
                                progress_cb=None, cancel_event=None,
                                log_fn=None, size=None):
        """
        Download one specific version of an object to local_path.

        *size* is what the version listing said; a small version then costs
        one GET.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        parent = os.path.dirname(local_path)
        if parent:
            os.makedirs(parent, exist_ok=True)

        size, etag = _known_size(size), ""
        if size is None:
            try:
                head = self.client.head_object(
                    Bucket=self.bucket, Key=key, VersionId=version_id
                )
                size, etag = head.get("ContentLength"), head.get("ETag") or ""
            except Exception:
                pass  # non-fatal; proceed without a known size

        def _do():
            self._managed_download(
                self.bucket, key, local_path, size,
                _BotoProgressAdapter(
                    size, key, progress_cb, cancel_event=cancel_event,
                    limiter=self.rate_limiter),
                etag=etag, extra_args={"VersionId": version_id})

        try:
            _do()
        except TransferCancelled:
            raise
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error downloading version of '{key}': {exc}")
            self.rebind_bucket(log_fn=log_fn)
            _do()

    def stream_object(self, key: str, chunk_size: int = 1024 * 1024,
                      cancel_event=None):
        """
        Yield an object's bytes in chunks without buffering it whole — used to
        feed a zip archive directly. Honours the shared bandwidth limit.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        resp = self.client.get_object(Bucket=self.bucket, Key=key)
        body = resp["Body"]
        try:
            while True:
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                block = body.read(chunk_size)
                if not block:
                    return
                if self.rate_limiter is not None:
                    self.rate_limiter.consume(len(block))
                yield block
        finally:
            try:
                body.close()
            except Exception:
                pass

    def get_object_preview(self, key: str, max_bytes: int = 1024 * 1024,
                           version_id: str = "") -> dict:
        """
        Fetch up to max_bytes of an object for in-app preview.

        Returns a dict:
          {content_type, size (total, may be None), data (bytes),
           truncated (bool)}
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")

        def _do():
            kwargs = {"Bucket": self.bucket, "Key": key}
            if version_id:
                kwargs["VersionId"] = version_id
            if max_bytes and max_bytes > 0:
                kwargs["Range"] = f"bytes=0-{int(max_bytes) - 1}"
            try:
                resp = self.client.get_object(**kwargs)
            except botocore.exceptions.ClientError as exc:
                # An empty object (size 0) cannot satisfy a byte range; retry
                # unranged to preview it as empty rather than error out.
                code = exc.response.get("Error", {}).get("Code", "")
                if code in ("InvalidRange", "416") and "Range" in kwargs:
                    kwargs.pop("Range")
                    resp = self.client.get_object(**kwargs)
                else:
                    raise
            body = resp["Body"].read()

            # Prefer the total from Content-Range (present on a ranged reply);
            # fall back to Content-Length (the length of *this* body).
            total = None
            cr = resp.get("ContentRange") or ""
            if cr and "/" in cr:
                tail = cr.rsplit("/", 1)[1]
                if tail.isdigit():
                    total = int(tail)
            if total is None:
                cl = resp.get("ContentLength")
                total = int(cl) if cl is not None else None

            truncated = total is not None and len(body) < total
            return {
                "content_type": resp.get("ContentType", "") or "",
                "size": total,
                "data": body,
                "truncated": bool(truncated),
                # Carried so an edit can be written back conditionally: the
                # body the user is looking at is only safe to replace while
                # the object still has this ETag.
                "etag": self.normalize_etag(resp.get("ETag")),
            }

        try:
            return _do()
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            self.rebind_bucket()
            return _do()
