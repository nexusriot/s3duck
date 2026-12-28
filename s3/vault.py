"""Reading and writing an encrypted vault (core.vault) under a prefix.

Bodies are encrypted while they are sent and decrypted while they arrive, so
neither direction needs room for a second copy. Names in failures and progress
are the decrypted ones: they are for the dialog, never for the log.
"""

import copy
import os
import tempfile
import threading
from typing import NamedTuple

from core.errors import TransferCancelled, is_transient_error
from core.trash import TRASH_PREFIX, in_trash
from core.vault import (
    BLOCK_SIZE, BLOCK_TAG_SIZE, HEADER_SIZE, VaultDataError, VaultError,
    VaultNameError, decrypted_size, encrypted_size,
)
from core.vault_check import (
    CONTENT_BAD, CONTENT_NONE, CONTENT_OK, judge, readable_path,
)
from s3.common import (
    _BotoProgressAdapter, _CopySourceReader, precondition_failed, prefix_of,
    require_safe_local_destination, run_parallel,
)

# S3's own limit on a key, which an encrypted name reaches 1.6 times sooner.
MAX_KEY_BYTES = 1024
VAULT_CONTENT_TYPE = "application/octet-stream"


class VaultEntry(NamedTuple):
    name: str            # decrypted, or the stored name when *problem* is set
    key: str             # as stored; a folder's ends in "/"
    is_dir: bool
    size: int = 0        # plaintext bytes
    modified: object = None
    problem: str = ""


class VaultTree(NamedTuple):
    files: list          # (path below the walked folder, key, plaintext size)
    folders: list        # paths of folder markers
    unreadable: list     # (key, why)
    keys: list           # every key found, readable or not
    stored_bytes: int


class VaultOutcome(NamedTuple):
    done: int
    failed: list         # (decrypted path, exception)


class VaultMixin:
    """Browse, upload to and download from an rclone-compatible vault."""

    # One listing page is enough evidence, and enough to wait for.
    VAULT_PROBE_KEYS = 1000
    # Bodies tried before "the content does not decrypt" is the answer; more
    # than one, because a single object may simply be damaged.
    VAULT_PROBE_BODIES = 6
    # Ciphertext one streamed upload may hold for its parts in flight.
    VAULT_UPLOAD_WINDOW_BYTES = 64 * 1024 * 1024
    # How often a body that stopped arriving is asked for again, counted
    # since it last made progress.
    VAULT_READ_RETRIES = 3
    VAULT_READ_BYTES = 256 * 1024

    def _vault_call(self, fn, log_fn=None):
        """Run *fn*, once more after a rebind if the region was wrong."""
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        try:
            return fn()
        except TransferCancelled:
            raise
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error reading the vault: {exc}")
            self.rebind_bucket(log_fn=log_fn)
            return fn()

    @staticmethod
    def _vault_check_cancel(cancel_event):
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")

    def vault_sample(self, prefix, log_fn=None) -> list:
        """One page of ``(key relative to the vault, size)``.

        Without what is in the trash: a vault at the root of the bucket has
        ``.trash/`` beside it, and that plain folder name would speak against
        the option to encrypt them.
        """
        base = prefix_of(prefix)

        def _page(**after):
            return self.client.list_objects_v2(
                Bucket=self.bucket, Prefix=base,
                MaxKeys=self.VAULT_PROBE_KEYS, **after)

        page = self._vault_call(_page, log_fn)
        found = page.get("Contents") or []
        if (not base and page.get("IsTruncated") and found
                and in_trash(found[-1].get("Key"))
                and not self.in_directory_bucket()):
            # The trash sorts before encrypted names and may fill the page;
            # go on behind it ("0" is the character after "/").
            page = self._vault_call(
                lambda: _page(StartAfter=TRASH_PREFIX[:-1] + "0"), log_fn)
            found = found + (page.get("Contents") or [])
        out = []
        for obj in found:
            rel = str(obj.get("Key") or "")[len(base):]
            # Nor the folder marker of the vault itself.
            if rel and (base or not in_trash(rel)):
                out.append((rel, int(obj.get("Size") or 0)))
        return out

    def vault_probe(self, cipher, prefix, sample=None, cancel_event=None,
                    log_fn=None):
        """Whether *cipher* fits what is stored under *prefix*.

        *sample* is a vault_sample() result, so that a second candidate key
        does not list again.
        """
        if sample is None:
            sample = self.vault_sample(prefix, log_fn=log_fn)
        base = prefix_of(prefix)
        bodies = [(rel, size) for rel, size in sample
                  if size > HEADER_SIZE + BLOCK_TAG_SIZE
                  and not rel.endswith("/")]
        # Those whose names decrypt speak for the vault; the rest may be
        # something else that lives under the same prefix.
        bodies.sort(key=lambda row: (not readable_path(cipher, row[0]),
                                     row[1]))
        content, refusal = CONTENT_NONE, None
        for rel, size in bodies[:self.VAULT_PROBE_BODIES]:
            self._vault_check_cancel(cancel_event)
            try:
                opened = self._vault_first_block_opens(cipher, base + rel, size)
            except TransferCancelled:
                raise
            except Exception as exc:
                # Archived, or not ours to read: says nothing about the key.
                refusal = exc
                continue
            if opened:
                content = CONTENT_OK
                break
            content = CONTENT_BAD
        if content == CONTENT_NONE and refusal is not None:
            raise refusal
        return judge(cipher, [rel for rel, _size in sample], content)

    def _vault_first_block_opens(self, cipher, key, size) -> bool:
        end = min(int(size), HEADER_SIZE + BLOCK_SIZE) - 1
        resp = self._vault_call(lambda: self.client.get_object(
            Bucket=self.bucket, Key=key, Range=f"bytes=0-{end}"))
        body = resp["Body"]
        try:
            # Bounded even when the backend ignores Range.
            data = body.read(end + 1)
        finally:
            body.close()
        decryptor = cipher.decryptor()
        try:
            decryptor.feed(data)
            decryptor.finish()
        except VaultDataError:
            return False
        return True

    def vault_list(self, cipher, folder_key, cancel_event=None,
                   log_fn=None) -> list:
        """The entries directly under *folder_key* (a stored prefix)."""
        base = prefix_of(folder_key)

        def _fetch():
            out = []
            pages = self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=base, Delimiter="/")
            for page in pages:
                self._vault_check_cancel(cancel_event)
                for row in page.get("CommonPrefixes") or []:
                    out.append(self._vault_dir_entry(
                        cipher, base, str(row.get("Prefix") or "")))
                for obj in page.get("Contents") or []:
                    if obj.get("Key") != base:
                        out.append(self._vault_file_entry(cipher, base, obj))
            return out

        entries = self._vault_call(_fetch, log_fn)
        entries.sort(key=lambda e: (not e.is_dir, bool(e.problem),
                                    e.name.casefold(), e.key))
        return entries

    @staticmethod
    def _vault_dir_entry(cipher, base, key) -> VaultEntry:
        stored = key[len(base):-1]
        try:
            name = cipher.decrypt_dir_name(stored)
        except VaultNameError as exc:
            return VaultEntry(stored, key, True, problem=str(exc))
        if not name:
            return VaultEntry(stored, key, True, problem="it has no name")
        return VaultEntry(name, key, True)

    @staticmethod
    def _vault_file_entry(cipher, base, obj) -> VaultEntry:
        key = str(obj.get("Key") or "")
        stored, size = key[len(base):], int(obj.get("Size") or 0)
        name, problem = stored, ""
        try:
            name = cipher.decrypt_file_name(stored)
            size = decrypted_size(size)
        except VaultError as exc:
            problem = str(exc)
        return VaultEntry(name, key, False, size, obj.get("LastModified"),
                          problem)

    def vault_walk(self, cipher, folder_key, cancel_event=None,
                   log_fn=None) -> VaultTree:
        """Everything below *folder_key*, however deep."""
        base = prefix_of(folder_key)

        def _fetch():
            tree = VaultTree([], [], [], [], 0)
            stored = 0
            pages = self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=base)
            for page in pages:
                self._vault_check_cancel(cancel_event)
                for obj in page.get("Contents") or []:
                    key = str(obj.get("Key") or "")
                    size = int(obj.get("Size") or 0)
                    tree.keys.append(key)
                    stored += size
                    rel = key[len(base):]
                    if not rel:
                        continue
                    try:
                        path = cipher.decrypt_path(rel)
                        if rel.endswith("/"):
                            tree.folders.append(path)
                        else:
                            tree.files.append(
                                (path, key, decrypted_size(size)))
                    except VaultError as exc:
                        tree.unreadable.append((key, str(exc)))
            return tree._replace(stored_bytes=stored)

        return self._vault_call(_fetch, log_fn)

    @staticmethod
    def vault_key(cipher, folder_key, rel) -> str:
        """Where the plaintext path *rel* is stored below *folder_key*."""
        key = prefix_of(folder_key) + cipher.encrypt_path(rel)
        try:
            length = len(key.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise VaultNameError("the name is not valid UTF-8") from exc
        if length > MAX_KEY_BYTES:
            raise VaultNameError(
                "the encrypted path is longer than the "
                f"{MAX_KEY_BYTES} bytes S3 allows")
        return key

    def vault_make_folder(self, cipher, folder_key, name, log_fn=None) -> str:
        self._guard_write()
        key = self.vault_key(cipher, folder_key, f"{name}/")
        self.create_folder(key, log_fn=log_fn)
        return key

    def _vault_upload_config(self, size):
        """The upload config for *size* bytes that cannot be rewound.

        s3transfer keeps every part of such a stream in memory until it is
        sent, ten of them by default, which at a large part size is
        gigabytes per file.
        """
        config = copy.copy(self._sized_transfer_config(
            self.transfer_cfg_upload, size))
        window = self.VAULT_UPLOAD_WINDOW_BYTES
        part = int(config.multipart_chunksize)
        config.multipart_threshold = max(
            part, min(int(config.multipart_threshold), window))
        config.max_in_memory_upload_chunks = max(1, min(10, window // part))
        return config

    def vault_upload_file(self, cipher, local_file, key, progress_cb=None,
                          cancel_event=None, log_fn=None):
        """Encrypt *local_file* into *key* (from vault_key) as it is sent."""
        self._guard_write()

        def _send():
            self._vault_check_cancel(cancel_event)
            with open(local_file, "rb") as handle:
                before = os.fstat(handle.fileno())

                def _unchanged():
                    now = os.fstat(handle.fileno())
                    return (now.st_size, now.st_mtime_ns) == (
                        before.st_size, before.st_mtime_ns)

                total = encrypted_size(before.st_size)
                # The options an ordinary upload would get, except the type:
                # guessed from the file, it would say what was encrypted.
                extra = dict(self.upload_args_for(local_file, key) or {})
                extra["ContentType"] = VAULT_CONTENT_TYPE
                # A fresh reader each time round: see EncryptingReader on why
                # an attempt never reuses the previous one's nonce.
                reader = cipher.encrypting_reader(
                    handle, before.st_size, _unchanged)
                self.client.upload_fileobj(
                    _CopySourceReader(reader, cancel_event), self.bucket, key,
                    ExtraArgs=extra,
                    Callback=_BotoProgressAdapter(
                        total, key, progress_cb, cancel_event=cancel_event,
                        limiter=self.rate_limiter),
                    Config=self._vault_upload_config(total))

        self._vault_call(_send, log_fn)

    def vault_upload_many(self, cipher, items, progress_cb=None,
                          cancel_event=None, log_fn=None) -> VaultOutcome:
        """Upload ``(local path, key, name, size)``; one failure is not all.

        *progress_cb* gets ``(bytes done, bytes in all, files done)``.
        """
        self._guard_write()
        return self._vault_each(
            items, encrypted_size,
            lambda item, cb: self.vault_upload_file(
                cipher, item[0], item[1], progress_cb=cb,
                cancel_event=cancel_event, log_fn=log_fn),
            progress_cb, cancel_event)

    def _vault_each(self, items, weigh, work, progress_cb, cancel_event):
        items = list(items)
        total = sum(weigh(item[3]) for item in items)
        lock = threading.Lock()
        moved, failed = {}, []
        state = {"done": 0, "sum": 0}

        def _report(index, current):
            # An object replaced since it was listed may be larger.
            current = min(current, weigh(items[index][3]))
            with lock:
                state["sum"] += current - moved.get(index, 0)
                moved[index] = current
                snapshot = state["sum"], total, state["done"]
            if progress_cb is not None:
                progress_cb(*snapshot)

        def _one(numbered):
            index, item = numbered
            try:
                work(item, lambda _total, current, _key:
                     _report(index, current))
            except TransferCancelled:
                raise
            except Exception as exc:
                with lock:
                    failed.append((item[2], exc))
            else:
                with lock:
                    state["done"] += 1
            # A failed file counts as passed, or the bar never fills.
            _report(index, weigh(item[3]))

        run_parallel(list(enumerate(items)), _one, self.parallel_files,
                     cancel_event=cancel_event)
        return VaultOutcome(state["done"], failed)

    def _vault_open_body(self, key, decryptor, etag):
        """GET the rest of *key*, from where *decryptor* got to."""
        params = {"Bucket": self.bucket, "Key": key}
        start = decryptor.fed
        if start:
            params["Range"] = f"bytes={start}-"
            if etag:
                params["IfMatch"] = etag
        try:
            resp = self._vault_call(lambda: self.client.get_object(**params))
        except Exception as exc:
            if start and precondition_failed(exc):
                raise VaultDataError(
                    "the object was replaced while it was being "
                    "downloaded") from exc
            raise
        if start and not str(resp.get("ContentRange") or "").startswith(
                f"bytes {start}-"):
            resp["Body"].close()
            raise VaultDataError("the download broke off and this service "
                                 "cannot continue one")
        return resp

    def vault_download_file(self, cipher, key, out_path, local_root=None,
                            progress_cb=None, cancel_event=None, log_fn=None):
        """Decrypt *key* into *out_path*, which appears only when complete.

        Every block is authenticated before it is written, and the file is
        renamed into place after the last one, so what is at *out_path* is
        either the whole plaintext or whatever was there before.
        """
        self._vault_check_cancel(cancel_event)
        folder = os.path.dirname(out_path) or "."
        root = local_root or folder
        require_safe_local_destination(root, out_path)
        os.makedirs(folder, exist_ok=True)
        # Private to the user from the first byte and afterwards: mkstemp's
        # mode, and right for something that was worth encrypting.
        fd, partial = tempfile.mkstemp(suffix=self.PART_SUFFIX, prefix=".vault-",
                                       dir=folder)
        try:
            with os.fdopen(fd, "wb") as out:
                head = self._vault_read_into(
                    cipher, key, out, progress_cb, cancel_event)
            require_safe_local_destination(root, out_path)
            os.replace(partial, out_path)
        except BaseException:
            try:
                os.remove(partial)
            except OSError:
                pass
            raise
        self._stamp_mtime(out_path, head)

    def _vault_read_into(self, cipher, key, out, progress_cb, cancel_event):
        decryptor = cipher.decryptor()
        head, total, retries = None, None, 0
        while True:
            self._vault_check_cancel(cancel_event)
            started = decryptor.fed
            try:
                resp = self._vault_open_body(
                    key, decryptor, (head or {}).get("ETag"))
                if head is None:
                    head = resp
                    if resp.get("ContentLength") is not None:
                        total = int(resp["ContentLength"])
                        decrypted_size(total)
                        decryptor.expect(total)
                self._vault_pump(resp["Body"], decryptor, out, total, key,
                                 progress_cb, cancel_event)
            except (TransferCancelled, VaultError):
                raise
            except Exception as exc:
                if not (is_transient_error(exc) or type(exc).__name__ in (
                        "ResponseStreamingError", "ProtocolError")):
                    raise
                retries = 1 if decryptor.fed > started else retries + 1
                if retries > self.VAULT_READ_RETRIES:
                    raise
                continue
            if total is not None and decryptor.fed < total:
                # The connection ended early without saying so.
                retries = 1 if decryptor.fed > started else retries + 1
                if retries <= self.VAULT_READ_RETRIES:
                    continue
            out.write(decryptor.finish())
            return head

    def _vault_pump(self, body, decryptor, out, total, key, progress_cb,
                    cancel_event):
        try:
            while True:
                self._vault_check_cancel(cancel_event)
                block = body.read(self.VAULT_READ_BYTES)
                if not block:
                    return
                if self.rate_limiter is not None:
                    self.rate_limiter.consume(len(block))
                out.write(decryptor.feed(block))
                if progress_cb is not None:
                    progress_cb(total or decryptor.fed, decryptor.fed, key)
        finally:
            body.close()

    def vault_download_many(self, cipher, items, local_root, progress_cb=None,
                            cancel_event=None, log_fn=None) -> VaultOutcome:
        """Download ``(key, local path, name, plaintext size)``."""
        return self._vault_each(
            items, encrypted_size,
            lambda item, cb: self.vault_download_file(
                cipher, item[0], item[1], local_root=local_root,
                progress_cb=cb, cancel_event=cancel_event, log_fn=log_fn),
            progress_cb, cancel_event)
