"""Every background transfer: upload, download, copy, move, sync and the rest.

One QObject per job, moved onto a QThread by the window. Progress is emitted
on a throttle because a byte-accurate signal per chunk is enough to make the
UI thread the bottleneck.
"""

import functools
import os
import tempfile
import threading
import time
import zipfile
from PyQt6.QtCore import QObject, pyqtSignal, pyqtSlot
from core.locations import move_overlap, same_store
from model import (
    DownloadIncomplete, ObjectExists, TransferCancelled, run_parallel,
)
from s3.common import require_safe_local_destination
from utils import describe_client_error, is_transient_error


PROGRESS_EMIT_INTERVAL_SEC = 0.6   # ~1.6 updates/sec
PROGRESS_MIN_BYTE_DELTA = 1 * 1024 * 1024  # also emit if at least 1MB progressed


def job_runner(label):
    """Wrap one background operation in the contract every one of them had.

    Sixteen operations each spelled this out: set ``cancelled = False``, run
    the work in a try, and in the handler decide whether the exception was a
    cancellation or a real failure -- reporting the failure three ways if it
    was -- then emit ``finished`` from a finally. That is nine identical lines
    per operation, and the one line that actually differed was the label in
    the failure message.

    Spelling it out sixteen times is not only repetition: ``finished`` is what
    releases the worker's thread and re-enables the toolbar, so an operation
    that was added without the finally would hang the UI with no error
    anywhere. Here it cannot be left out.

    Cancellation is deliberately not a failure. The user asked for it, so it
    reports nothing and only tells ``finished`` what happened.

    It is recognised by TYPE. The test used to be the word "cancelled"
    anywhere in str(exc), and that test can only ever err one way: towards
    silence. A delete refused on "cancelled-orders.csv", or a backend whose
    error body says "request cancelled by peer", was reported to the user as
    their own cancellation -- no dialog, no red row, no log line about what
    actually went wrong. The reverse mistake is harmless by comparison, so
    anything that is not a TransferCancelled is now a failure.
    """
    def decorate(operation):
        @functools.wraps(operation)
        def run(self):
            cancelled = False
            try:
                operation(self)
            except Exception as exc:
                msg = str(exc) or exc.__class__.__name__
                if isinstance(exc, TransferCancelled):
                    cancelled = True
                else:
                    self.progress.emit(f"{label} failed: {msg}")
                    self.details.emit(describe_client_error(exc),
                                      is_transient_error(exc))
                    self.error.emit(msg)
            finally:
                self.finished.emit(cancelled)
        return run
    return decorate


class Worker(QObject):
    finished = pyqtSignal(bool)
    progress = pyqtSignal(str)
    batch_progress = pyqtSignal(object, object)

    error = pyqtSignal(str)
    # The same failure with its request id and HTTP status attached — what a
    # provider's support desk asks for, and what str(exc) throws away — plus
    # whether the service was asking for patience rather than saying no.
    details = pyqtSignal(str, bool)
    # The index of a job row that has finished for good. The window drops
    # those rows when a paused or interrupted job is resumed, so the work
    # already done is not done twice.
    item_done = pyqtSignal(int)

    def __init__(self, data_model, job, dest_model=None, if_none_match=False):
        super().__init__()
        self.data_model = data_model
        self.job = job
        self.dest_model = dest_model
        # Ask the service to refuse an upload whose key is already taken.
        # Set when the user chose to skip existing objects, so that choice
        # survives an object appearing between the check and the write.
        self.if_none_match = bool(if_none_match)
        self._cancel_event = threading.Event()

    @property
    def _file_workers(self) -> int:
        """How many files to move at once (1 keeps ordering deterministic)."""
        return int(getattr(self.data_model, "parallel_files", 1) or 1)

    def _tracked(self, fn):
        """
        ``fn`` over ``(index, row)`` pairs, reporting each row it finishes.

        A row whose ``fn`` returns False failed without raising (so the rest
        of the job carried on) and is not reported: a resume runs it again.
        """
        def run(pair):
            index, item = pair
            if fn(item) is not False:
                self.item_done.emit(index)
        return run

    @pyqtSlot()
    def cancel(self):
        self._cancel_event.set()
        self.progress.emit("cancel requested…")

    @job_runner("download")
    def download(self):
        # total bytes across everything in this batch, including dirs
        total_bytes_all = 0
        # The listing made here for the byte total is the one the download
        # itself uses: listing every folder twice doubled its LIST requests.
        listings = {}
        for index, (key, local_name, size, folder_path) in enumerate(self.job):
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")

            if local_name is not None:
                total_bytes_all += int(size or 0)
            else:
                entries = []
                for k, s in self.data_model.get_keys(key, log_fn=self.progress.emit):
                    if self._cancel_event.is_set():
                        raise TransferCancelled("cancelled")
                    entries.append((k, s))
                    if k and not k.endswith("/"):
                        total_bytes_all += int(s or 0)
                listings[index] = entries
        total_bytes_all = max(1, int(total_bytes_all))

        done_all = 0
        done_all_lock = threading.Lock()
        throttle_state = {"t": 0.0, "b": 0}

        def emit_throttled(current_total, file_cur, file_total, key):
            now = time.time()
            should_emit = False
            if (now - throttle_state["t"]) >= PROGRESS_EMIT_INTERVAL_SEC:
                should_emit = True
            elif (current_total - throttle_state["b"]) >= PROGRESS_MIN_BYTE_DELTA:
                should_emit = True
            elif current_total >= total_bytes_all:
                should_emit = True

            if should_emit:
                throttle_state["t"] = now
                throttle_state["b"] = current_total
                self.batch_progress.emit(int(current_total), int(total_bytes_all))

        def make_cb():
            last_sent_per_key = {}

            def _cb(total_file, cur_file, key):
                nonlocal done_all
                if self._cancel_event.is_set():
                    raise TransferCancelled("cancelled")

                key = str(key or "")
                with done_all_lock:
                    prev = int(last_sent_per_key.get(key, 0))
                    cur = int(cur_file)
                    if cur > prev:
                        delta = cur - prev
                        last_sent_per_key[key] = cur
                        done_all += delta
                    current_total = done_all

                emit_throttled(current_total, int(cur_file), int(total_file or 1), key)

            return _cb

        def _download_one(pair):
            index, (key, local_name, size, folder_path) = pair
            if local_name:
                msg = "downloading %s -> %s (%s)" % (key, local_name, size)
            else:
                msg = "downloading directory: %s -> %s" % (key, folder_path)
            self.progress.emit(msg)
            try:
                self.data_model.download_file(
                    key, local_name, folder_path,
                    progress_cb=make_cb(),
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit,
                    **({"size": size} if local_name else
                       {"entries": listings.get(index)}),
                )
            except DownloadIncomplete as exc:
                # The rest of that folder is already on disk; raising here
                # would make run_parallel abandon the job's OTHER folders
                # for one name this filesystem cannot hold. Reported with
                # theirs at the end instead.
                with incomplete_lock:
                    incomplete.append(exc)
                # Not finished: a resume after a pause must run it again.
                return False

        incomplete = []
        incomplete_lock = threading.Lock()
        # Each item carries its own index, which is what finds its listing.
        run_parallel(list(enumerate(enumerate(self.job))),
                     self._tracked(_download_one),
                     self._file_workers,
                     cancel_event=self._cancel_event)

        self.batch_progress.emit(int(done_all), int(total_bytes_all))
        if incomplete:
            # Each folder counts only its own objects. With other entries in
            # the job, "1 of 5" would describe the folders that came up
            # short and read as the whole job, so the count is left out.
            raise DownloadIncomplete(
                [f for exc in incomplete for f in exc.failures],
                total=incomplete[0].total if len(self.job) == 1 else 0)

    @job_runner("delete")
    def delete(self):
        if self._cancel_event.is_set():
            raise TransferCancelled("cancelled")
        for key in self.job:
            self.progress.emit("moving %s -> /dev/null" % key)
        # One DeleteObjects per thousand selected files rather than one
        # DeleteObject each; folders are still walked a batch at a time.
        # The event goes all the way down: deleting a prefix is one call per
        # batch of a thousand keys, so without it Cancel did nothing until a
        # whole folder had been walked.
        self.data_model.delete_keys(list(self.job), log_fn=self.progress.emit,
                                    cancel_event=self._cancel_event,
                                    done_cb=self.item_done.emit)

    @job_runner("upload")
    def upload(self):
        total_bytes_all = 0
        for key, local_name in self.job:
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            if local_name:
                try:
                    total_bytes_all += int(os.path.getsize(local_name))
                except Exception:
                    pass
        total_bytes_all = max(1, int(total_bytes_all))

        done_all = 0
        done_all_lock = threading.Lock()
        throttle_state = {"t": 0.0, "b": 0}

        def emit_throttled(current_total, file_cur, file_total, key):
            now = time.time()
            should_emit = False
            if (now - throttle_state["t"]) >= PROGRESS_EMIT_INTERVAL_SEC:
                should_emit = True
            elif (current_total - throttle_state["b"]) >= PROGRESS_MIN_BYTE_DELTA:
                should_emit = True
            elif current_total >= total_bytes_all:
                should_emit = True

            if should_emit:
                throttle_state["t"] = now
                throttle_state["b"] = current_total
                self.batch_progress.emit(int(current_total), int(total_bytes_all))

        def make_cb():
            last_sent_per_key = {}

            def _cb(total_file, cur_file, key):
                nonlocal done_all
                if self._cancel_event.is_set():
                    raise TransferCancelled("cancelled")

                key = str(key or "")
                with done_all_lock:
                    prev = int(last_sent_per_key.get(key, 0))
                    cur = int(cur_file)
                    if cur > prev:
                        delta = cur - prev
                        last_sent_per_key[key] = cur
                        done_all += delta
                    current_total = done_all

                emit_throttled(current_total, int(cur_file), int(total_file or 1), key)

            return _cb

        skipped = []
        skipped_lock = threading.Lock()

        def _upload_one(item):
            key, local_name = item
            if local_name is not None:
                msg = "uploading %s -> %s" % (local_name, key)
            else:
                msg = "creating folder %s" % key
            self.progress.emit(msg)
            callback = make_cb() if local_name else None
            try:
                self.data_model.upload_file(
                    local_name, key,
                    progress_cb=callback,
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit,
                    if_none_match=self.if_none_match,
                )
            except ObjectExists:
                # The key was taken between the destination check and the
                # write. Skipping is what the user asked for, so this is
                # an outcome to report, not a failure to abort the batch
                # over.
                with skipped_lock:
                    skipped.append(key)
                self.progress.emit(
                    f"skipped {key}: it already exists")
                # Its bytes went into the batch total, so without this the
                # bar stops short of the end and a job that did exactly
                # what was asked looks like one that died. The callback
                # credits the difference, which matters because a
                # conditional write is refused only after the body has
                # partly gone out and been counted already.
                if callback is not None:
                    try:
                        size = int(os.path.getsize(local_name))
                        callback(max(1, size), size, key)
                    except OSError:
                        pass

        run_parallel(list(enumerate(self.job)), self._tracked(_upload_one),
                     self._file_workers,
                     cancel_event=self._cancel_event)

        if skipped:
            self.progress.emit(
                f"skipped {len(skipped)} object(s) that appeared at the "
                f"destination during the upload")
        self.batch_progress.emit(int(done_all), int(total_bytes_all))

    @job_runner("sync to profile")
    def sync_to_profile(self):
        # job = [(operation, src_key, dst_key)] against self.dest_model
        if self.dest_model is None:
            raise Exception("no destination profile for this sync")
        for operation, src_key, dst_key in self.job:
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            if operation == "copy":
                self.progress.emit(
                    f"copying {src_key} -> {self.dest_model.bucket}/{dst_key}")
                self.data_model.copy_to_model(
                    src_key, self.dest_model, dst_key,
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit)
            elif operation == "delete":
                self.progress.emit(
                    f"deleting {self.dest_model.bucket}/{dst_key}")
                self.dest_model.delete(
                    dst_key, log_fn=self.progress.emit,
                    cancel_event=self._cancel_event)

    @job_runner("copy to profile")
    def copy_to_profile(self):
        # job = [(src_key, dst_key, is_folder)] into self.dest_model
        self._copy_rows_to_profile()

    @job_runner("move to profile")
    def move_to_profile(self):
        """
        Copy into another profile, then delete the originals here.

        The deletes wait for every copy, exactly as a same-account move does:
        a failure half way leaves both copies of some objects, never neither.

        Two profiles may point at the same bucket of the same account, and
        then the destination can lie inside the source: copying ``data/`` to
        ``data/data/`` and deleting ``data/`` deleted both. That is refused
        before anything is written, as the same-account move refuses it.
        """
        if self.dest_model is not None and same_store(self.data_model,
                                                      self.dest_model):
            overlap = move_overlap(self.job)
            if overlap is not None:
                raise ValueError(
                    f"Move destination '{overlap[1]}' overlaps source "
                    f"'{overlap[0]}': both profiles point at the same "
                    "bucket. Use a temporary name first.")
        copied_sources = self._copy_rows_to_profile(require_manifest=True)
        for src_key, manifest in copied_sources:
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            self.progress.emit(f"removing {src_key}")
            if manifest is None:
                self.data_model.delete(src_key, log_fn=self.progress.emit,
                                       cancel_event=self._cancel_event)
            else:
                self.data_model.delete_exact(manifest, log_fn=self.progress.emit,
                                             cancel_event=self._cancel_event)

    def _copy_rows_to_profile(self, require_manifest=False):
        if self.dest_model is None:
            raise Exception("no destination profile for this copy")
        where = f"{self.dest_model.bucket}"
        copied_sources = []
        for src_key, dst_key, is_folder in self.job:
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            if is_folder:
                self.progress.emit(
                    f"copying folder {src_key} -> {where}/{dst_key}")
                manifest = self.data_model.copy_prefix_to_model(
                    src_key, self.dest_model, dst_key,
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit)
                if require_manifest and manifest is None:
                    raise RuntimeError("Folder copy returned no source manifest; sources kept")
                copied_sources.append((src_key, manifest))
            else:
                self.progress.emit(f"copying {src_key} -> {where}/{dst_key}")
                self.data_model.copy_to_model(
                    src_key, self.dest_model, dst_key,
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit)
                copied_sources.append((src_key, None))
        return copied_sources

    @staticmethod
    def _copy_row(row):
        """
        One copy/move job row as
        ``(src_key, dst_key, is_folder, dst_bucket_or_None, storage_class)``.

        The fifth field is what the listing the row was built from already
        knew, so the copy need not spend a HEAD rediscovering it. Rows
        without one are read as "unknown", not as STANDARD: a job replayed
        from a history written before rows carried the class must still land
        in the class it finds, and the model asks the source when nobody
        tells it. A folder row carries no class at all -- the recursive copy
        reads one per object out of its own listing.
        """
        src_key, dst_key, is_folder, dst_bucket = row[:4]
        storage_class = row[4] if len(row) > 4 else None
        return src_key, dst_key, is_folder, dst_bucket, storage_class or None

    @job_runner("copy")
    def copy(self):
        # job = [(src_key, dst_key, is_folder, dst_bucket_or_None,
        #         storage_class)]
        for index, row in enumerate(self.job):
            (src_key, dst_key, is_folder, dst_bucket,
             storage_class) = self._copy_row(row)
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            where = f" in {dst_bucket}" if dst_bucket else ""
            if is_folder:
                self.progress.emit(
                    f"copying folder {src_key} -> {dst_key}{where}")
                self.data_model.copy_prefix(
                    src_key, dst_key, dst_bucket=dst_bucket,
                    log_fn=self.progress.emit,
                    cancel_event=self._cancel_event,
                )
            else:
                self.progress.emit(f"copying {src_key} -> {dst_key}{where}")
                self.data_model.copy_object(
                    src_key, dst_key, dst_bucket=dst_bucket,
                    log_fn=self.progress.emit,
                    storage_class=storage_class,
                    cancel_event=self._cancel_event)
            self.item_done.emit(index)

    @job_runner("move")
    def move(self):
        # job = [(src_key, dst_key, is_folder, dst_bucket_or_None,
        #         storage_class)]
        clash = self._move_clash()
        if clash:
            # Checked before anything is copied. When one row writes onto
            # another row's source -- renaming img1->img2 alongside
            # img2->img3 -- the copy pass overwrites img2 before it has been
            # moved, and the delete pass then removes the copies it just
            # made: three objects in, one out. Refusing is the only order
            # that loses nothing; the user can rename in two steps.
            src_key, dst_key = clash
            if src_key == dst_key:
                what = (f"'{dst_key}' is both a source and a destination "
                        f"of this move")
            else:
                what = (f"this move writes '{dst_key}', which overlaps "
                        f"'{src_key}' that it still has to carry")
            raise ValueError(
                f"Nothing was moved: {what}, so copying onto it would "
                f"destroy the original before it was moved. Move or rename "
                f"in two steps (via temporary names) instead.")
        copied_sources = []
        for row in self.job:
            (src_key, dst_key, is_folder, dst_bucket,
             storage_class) = self._copy_row(row)
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            where = f" in {dst_bucket}" if dst_bucket else ""
            if is_folder:
                self.progress.emit(
                    f"moving folder {src_key} -> {dst_key}{where}")
                manifest = self.data_model.copy_prefix(
                    src_key, dst_key, dst_bucket=dst_bucket,
                    log_fn=self.progress.emit,
                    cancel_event=self._cancel_event,
                )
                if manifest is None:
                    raise RuntimeError("Folder copy returned no source manifest; sources kept")
                copied_sources.append((src_key, manifest))
            else:
                self.progress.emit(f"moving {src_key} -> {dst_key}{where}")
                try:
                    self.data_model.copy_object(
                        src_key, dst_key, dst_bucket=dst_bucket,
                        log_fn=self.progress.emit,
                        storage_class=storage_class,
                        cancel_event=self._cancel_event)
                except Exception as exc:
                    if not self._already_moved(exc, dst_key, dst_bucket):
                        raise
                    # A resume or retry of a move that was stopped in its
                    # delete pass: this row was copied and its source removed
                    # last time. Failing here kept every later row (whose
                    # source still exists) from ever being finished.
                    self.progress.emit(
                        f"{src_key} is already at {dst_key}{where}; skipped")
                    continue
                copied_sources.append((src_key, None))
        # Sources are removed only after every copy succeeded, so a failure
        # mid-way never leaves the data deleted-but-not-copied. Single files
        # and folder manifests alike go out as DeleteObjects batches: a move
        # of twenty selected files used to end in twenty DeleteObject calls.
        doomed = []
        for src_key, manifest in copied_sources:
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            self.progress.emit(f"removing {src_key}")
            doomed.extend([src_key] if manifest is None else manifest)
        self.data_model.delete_exact(doomed, log_fn=self.progress.emit,
                                     cancel_event=self._cancel_event)

    def _already_moved(self, exc, dst_key, dst_bucket) -> bool:
        """
        Whether a copy refused for a missing source failed because an earlier
        run of this move already carried it: the source is gone and the
        destination is there.
        """
        response = getattr(exc, "response", None) or {}
        code = str((response.get("Error") or {}).get("Code") or "")
        if code not in ("NoSuchKey", "404", "NotFound"):
            return False
        try:
            self.data_model.client.head_object(
                Bucket=dst_bucket or self.data_model.bucket, Key=dst_key)
        except Exception:
            return False
        return True

    def _move_clash(self):
        """
        ``(src_key, dst_key)`` when some row would write onto, or inside, a
        source of this same move in the same bucket; else None.

        A destination in another bucket is a different object even under the
        same key, so only rows landing in the model's own bucket count.
        """
        here = getattr(self.data_model, "bucket", None)
        written = []
        for row in self.job:
            _src, dst_key, _is_folder, dst_bucket, _cls = self._copy_row(row)
            if not dst_bucket or dst_bucket == here:
                written.append(dst_key)
        for row in self.job:
            for dst_key in written:
                if self._keys_overlap(row[0], dst_key):
                    return row[0], dst_key
        return None

    @staticmethod
    def _keys_overlap(src_key, dst_key) -> bool:
        """
        True when writing *dst_key* can touch *src_key*'s data: the same key,
        a folder source holding the destination, or a destination folder the
        source sits inside.
        """
        src_key, dst_key = str(src_key or ""), str(dst_key or "")
        if not src_key or not dst_key:
            return False
        if src_key == dst_key:
            return True
        if src_key.endswith("/") and dst_key.startswith(src_key):
            return True
        return dst_key.endswith("/") and src_key.startswith(dst_key)

    @job_runner("bucket delete")
    def delete_buckets(self):
        # job = [(bucket_name, recursive)]
        failures = []
        for bucket_name, recursive in self.job:
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            try:
                if recursive:
                    self.progress.emit(f"deleting bucket {bucket_name} (recursive)")
                    self.data_model.delete_bucket_recursive(
                        bucket_name,
                        cancel_event=self._cancel_event,
                        log_fn=self.progress.emit,
                    )
                else:
                    self.progress.emit(f"deleting bucket {bucket_name}")
                    self.data_model.delete_bucket(bucket_name)
                self.progress.emit(f"deleted bucket {bucket_name}")
            except TransferCancelled:
                raise
            except Exception as exc:
                # One bad bucket must not abandon the rest of the batch.
                failures.append(f"{bucket_name}: {exc}")
                self.progress.emit(f"delete failed for {bucket_name}: {exc}")
        if failures:
            self.error.emit(
                "Some buckets could not be deleted:\n\n" + "\n".join(failures)
            )

    @job_runner("sync")
    def sync(self):
        """
        job = [(action, rel, local_path, key, size)] — already filtered to the
        actions the user approved in the dry-run plan.
        """
        total_bytes_all = max(1, sum(
            int(size or 0) for action, _rel, _lp, _k, size in self.job
            if action in ("upload", "download")
        ))
        done_all = 0
        done_lock = threading.Lock()
        throttle = {"t": 0.0, "b": 0}

        def _emit(current):
            now = time.time()
            if ((now - throttle["t"]) >= PROGRESS_EMIT_INTERVAL_SEC
                    or (current - throttle["b"]) >= PROGRESS_MIN_BYTE_DELTA
                    or current >= total_bytes_all):
                throttle["t"] = now
                throttle["b"] = current
                self.batch_progress.emit(int(current), int(total_bytes_all))

        def _make_cb():
            seen = {}

            def _cb(_total_file, cur_file, key):
                nonlocal done_all
                if self._cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                key = str(key or "")
                with done_lock:
                    prev = int(seen.get(key, 0))
                    cur = int(cur_file)
                    if cur > prev:
                        seen[key] = cur
                        done_all += cur - prev
                    current = done_all
                _emit(current)

            return _cb

        def _sync_one(item):
            action, rel, local_path, key, size = item
            # Recover the chosen root from the relative path carried in the
            # job, rather than trusting a parent that may now be a symlink.
            if action in ("download", "delete_local"):
                local_root = local_path
                relative = os.path.normpath(rel.replace("\\", "/").lstrip("/"))
                for _component in relative.split(os.sep):
                    local_root = os.path.dirname(local_root)
                require_safe_local_destination(local_root, local_path)
            if action == "upload":
                self.progress.emit(f"sync upload {rel}")
                self.data_model.upload_file(
                    local_path, key, progress_cb=_make_cb(),
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit,
                )
            elif action == "download":
                self.progress.emit(f"sync download {rel}")
                parent = os.path.dirname(local_path)
                if parent:
                    os.makedirs(parent, exist_ok=True)
                # The plan's size came from the listing it was built on;
                # passing it spares each small file its HEADs.
                self.data_model.download_file(
                    key, local_path, local_root, progress_cb=_make_cb(),
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit, size=size,
                )
            elif action == "delete_local":
                self.progress.emit(f"sync delete local {rel}")
                try:
                    os.remove(local_path)
                except FileNotFoundError:
                    # Already gone is what was asked for (a re-run, or the
                    # user deleted it meanwhile).
                    pass
                except OSError as exc:
                    # Anything else -- permission, a file held open on
                    # Windows -- leaves the folder NOT matching the source.
                    # It used to be logged and the job reported "done".
                    # Collected rather than raised so one locked file does
                    # not abandon the rest of the plan.
                    self.progress.emit(f"could not delete {local_path}: {exc}")
                    with local_failures_lock:
                        local_failures.append(f"{local_path}: {exc}")
                    return False

        local_failures = []
        local_failures_lock = threading.Lock()
        rows = list(enumerate(self.job))
        # Remote deletions are batched into DeleteObjects calls instead of a
        # DeleteObject per file; everything else runs in parallel as before.
        remote_deletes = [(index, item) for index, item in rows
                          if item[0] == "delete_remote"]
        run_parallel([pair for pair in rows if pair[1][0] != "delete_remote"],
                     self._tracked(_sync_one),
                     self._file_workers,
                     cancel_event=self._cancel_event)
        if remote_deletes:
            for _index, item in remote_deletes:
                self.progress.emit(f"sync delete remote {item[1]}")
            self.data_model.delete_keys(
                [item[3] for _index, item in remote_deletes],
                log_fn=self.progress.emit, cancel_event=self._cancel_event,
                done_cb=lambda pos: self.item_done.emit(remote_deletes[pos][0]))

        self.batch_progress.emit(int(done_all), int(total_bytes_all))
        if local_failures:
            self.error.emit(
                f"{len(local_failures)} local file(s) could not be "
                "deleted:\n\n" + "\n".join(local_failures[:10]))

    @job_runner("tagging")
    def set_tags(self):
        # job = [(key, is_folder, add_dict, remove_list, replace_bool)]
        changed = 0
        failures = []
        for index, (key, is_folder, add, remove, replace) in enumerate(
                self.job):
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            for k in self._iter_object_keys(key, is_folder):
                if self._cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                try:
                    self.data_model.update_object_tags(
                        k, add=add, remove=remove, replace=replace)
                except TransferCancelled:
                    raise
                except Exception as exc:
                    # One object over the 10-tag limit (or otherwise refused)
                    # used to abort the job with the folder half-tagged.
                    failures.append(f"{k}: {exc}")
                    self.progress.emit(f"could not tag {k}: {exc}")
                    continue
                changed += 1
                self.progress.emit(f"tagged {k}")
            self.item_done.emit(index)
        self.progress.emit(f"tagging done: {changed} object(s)")
        if failures:
            self.error.emit(
                f"{len(failures)} object(s) could not be tagged:\n\n"
                + "\n".join(failures[:10]))

    @job_runner("zip download")
    def zip_download(self):
        """
        job = [(zip_path, base_prefix, key, is_folder)] — every row carries the
        same archive path and base prefix. Objects stream straight into the zip
        so nothing is staged on disk twice.
        """
        archive = None
        staged = None
        staged_file = None
        try:
            zip_path = self.job[0][0]
            base_prefix = self.job[0][1]

            # Expand folders and total the bytes before opening the archive.
            entries = []
            total_bytes_all = 0
            for _zp, _bp, key, is_folder in self.job:
                if self._cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                if is_folder:
                    for k, size in self.data_model.get_keys(
                            key, log_fn=self.progress.emit):
                        if not k or k.endswith("/"):
                            continue
                        entries.append((k, int(size or 0)))
                        total_bytes_all += int(size or 0)
                else:
                    size = self.data_model.get_size(key)
                    entries.append((key, int(size or 0)))
                    total_bytes_all += int(size or 0)
            total_bytes_all = max(1, total_bytes_all)

            done = 0
            throttle = {"t": 0.0, "b": 0}

            def _emit(current):
                now = time.time()
                if ((now - throttle["t"]) >= PROGRESS_EMIT_INTERVAL_SEC
                        or (current - throttle["b"]) >= PROGRESS_MIN_BYTE_DELTA
                        or current >= total_bytes_all):
                    throttle["t"] = now
                    throttle["b"] = current
                    self.batch_progress.emit(int(current), int(total_bytes_all))

            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            # Publish only a fully closed ZIP. Failure, even during listing
            # or writing the central directory, must preserve an existing
            # archive the user chose to replace.
            fd, staged = tempfile.mkstemp(
                prefix=".s3duck-zip-", suffix=".tmp",
                dir=os.path.dirname(os.path.abspath(zip_path)))
            staged_file = os.fdopen(fd, "w+b")
            archive = zipfile.ZipFile(
                staged_file, "w", compression=zipfile.ZIP_DEFLATED, allowZip64=True)
            for key, _size in entries:
                if self._cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                arcname = key[len(base_prefix):] if key.startswith(base_prefix) else key
                arcname = arcname.lstrip("/") or os.path.basename(key)
                self.progress.emit(f"archiving {key}")
                with archive.open(arcname, "w") as target:
                    for block in self.data_model.stream_object(
                            key, cancel_event=self._cancel_event):
                        target.write(block)
                        done += len(block)
                        _emit(done)
            archive.close()
            archive = None
            staged_file.close()
            staged_file = None
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            os.replace(staged, zip_path)
            staged = None
            self.batch_progress.emit(int(done), int(total_bytes_all))
            self.progress.emit(f"wrote {len(entries)} object(s) to {zip_path}")
        finally:
            if archive is not None:
                try:
                    archive.close()
                except Exception:
                    pass
            if staged_file is not None:
                staged_file.close()
            if staged is not None:
                try:
                    os.remove(staged)
                except OSError:
                    pass

    @job_runner("undo")
    def undelete(self):
        # job = [(key,)] or [(key, since)]: *since* is when the delete being
        # undone started, so only the markers it wrote are removed.
        restored = 0
        for row in self.job:
            key = row[0]
            since = row[1] if len(row) > 1 else None
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            self.progress.emit(f"restoring {key}")
            restored += self.data_model.undelete(
                key, log_fn=self.progress.emit, since=since)
        if restored:
            self.progress.emit(f"restored {restored} object(s)")
        else:
            self.progress.emit(
                "nothing to restore — no delete markers from that delete were "
                "found (without versioning a delete is permanent)"
            )

    @job_runner("empty bucket")
    def empty_buckets(self):
        # job = [(bucket_name,)]
        failures = []
        for (bucket_name,) in self.job:
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            try:
                self.progress.emit(f"emptying bucket {bucket_name}")
                self.data_model.empty_bucket(
                    bucket_name,
                    cancel_event=self._cancel_event,
                    log_fn=self.progress.emit,
                )
                self.progress.emit(f"emptied bucket {bucket_name}")
            except TransferCancelled:
                raise
            except Exception as exc:
                failures.append(f"{bucket_name}: {exc}")
                self.progress.emit(f"emptying failed for {bucket_name}: {exc}")
        if failures:
            self.error.emit(
                "Some buckets could not be emptied:\n\n" + "\n".join(failures)
            )

    def _iter_object_keys(self, key, is_folder):
        """Yield each concrete object key for a job target (recursing folders)."""
        if is_folder:
            for k, _ in self.data_model.get_keys(key, log_fn=self.progress.emit):
                if self._cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                if k and not k.endswith("/"):
                    yield k
        else:
            yield key

    @job_runner("storage-class change")
    def set_storage_class(self):
        # job = [(key, is_folder, storage_class)]
        changed = 0
        unchanged = 0
        failures = []
        for index, (key, is_folder, storage_class) in enumerate(self.job):
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            failed_before = len(failures)
            for k in self._iter_object_keys(key, is_folder):
                self.progress.emit(f"storage-class {storage_class}: {k}")
                try:
                    if self.data_model.change_storage_class(
                            k, storage_class,
                            log_fn=self.progress.emit):
                        changed += 1
                    else:
                        unchanged += 1
                except TransferCancelled:
                    raise
                except Exception as exc:
                    # One object the service will not move must not
                    # abandon the rest of the selection — the same
                    # bargain restore and delete_buckets already make.
                    # A backend that rejects the class outright (MinIO
                    # answers InvalidStorageClass) would otherwise fail
                    # the whole batch on its first object.
                    failures.append(f"{k}: {exc}")
                    self.progress.emit(
                        f"storage-class failed for {k}: {exc}")
            # A row with a failure is not finished: a pause would otherwise
            # drop it, and the resumed job end "done" with it unchanged.
            if len(failures) == failed_before:
                self.item_done.emit(index)
        self.progress.emit(
            f"storage class: {changed} changed, {unchanged} already "
            f"there, {len(failures)} failed")
        if failures:
            self.error.emit(
                f"{len(failures)} object(s) could not be changed:\n\n"
                + "\n".join(failures[:10]))

    @job_runner("content-type fix")
    def set_content_type(self):
        # job = [(key, is_folder)]
        fixed = 0
        skipped = 0
        for index, (key, is_folder) in enumerate(self.job):
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            for k in self._iter_object_keys(key, is_folder):
                changed, content_type = self.data_model.retype_object(
                    k, log_fn=self.progress.emit)
                if changed:
                    fixed += 1
                    self.progress.emit(f"content-type {content_type}: {k}")
                else:
                    skipped += 1
            self.item_done.emit(index)
        self.progress.emit(
            f"content-type done: {fixed} updated, {skipped} unchanged")

    @job_runner("point-in-time restore")
    def restore_versions(self):
        """
        Apply a point-in-time plan: ``(key, "restore"|"delete", version_id)``.

        Both actions add history rather than remove it -- a restore copies
        the old version back on top, a delete writes a marker -- so the run
        can be rolled back by the same means.
        """
        restored = 0
        doomed = []
        for index, (key, action, version_id) in enumerate(self.job):
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            if action == "restore":
                self.progress.emit(f"restoring {key} to version {version_id}")
                self.data_model.make_version_current(
                    key, version_id, log_fn=self.progress.emit)
                restored += 1
                self.item_done.emit(index)
            elif action == "delete":
                doomed.append((index, key))
            else:
                self.item_done.emit(index)
        # Rolling a folder back past files added since was one DeleteObject
        # per file. delete_exact sends the exact keys (folder markers too,
        # never a prefix walk) in DeleteObjects batches; without a VersionId
        # each entry writes a delete marker, as mark_deleted's call did.
        if doomed:
            for _, key in doomed:
                self.progress.emit(f"marking {key} deleted")
            self.data_model.delete_exact(
                [key for _, key in doomed], log_fn=self.progress.emit,
                cancel_event=self._cancel_event)
            for index, _ in doomed:
                self.item_done.emit(index)
        deleted = len(doomed)
        self.progress.emit(
            f"point-in-time restore: {restored} restored, {deleted} marked "
            "deleted")

    @job_runner("restore")
    def restore(self):
        # job = [(key, is_folder, days, tier)]
        initiated = 0
        skipped = 0
        failures = []
        for index, (key, is_folder, days, tier) in enumerate(self.job):
            if self._cancel_event.is_set():
                raise TransferCancelled("cancelled")
            failed_before = len(failures)
            for k in self._iter_object_keys(key, is_folder):
                ok, reason = self.data_model.restore_object(
                    k, days=days, tier=tier
                )
                if ok:
                    initiated += 1
                    self.progress.emit(f"restore initiated: {k}")
                elif self._restore_refusal_is_a_skip(reason):
                    skipped += 1
                    self.progress.emit(f"restore skipped ({reason}): {k}")
                else:
                    # AccessDenied, a throttle, a dropped connection: the
                    # restore was not started. Counted as "skipped", a job
                    # in which every request was refused ended "done".
                    failures.append(f"{k}: {reason}")
                    self.progress.emit(f"restore failed ({reason}): {k}")
            # As in set_storage_class: a row with a failure is not finished.
            if len(failures) == failed_before:
                self.item_done.emit(index)
        self.progress.emit(
            f"restore done: {initiated} initiated, {skipped} skipped, "
            f"{len(failures)} failed"
        )
        if failures:
            self.error.emit(
                f"{len(failures)} object(s) could not be restored:\n\n"
                + "\n".join(failures[:10]))

    @staticmethod
    def _restore_refusal_is_a_skip(reason) -> bool:
        """
        Whether a refused restore means "nothing to do" rather than "failed".

        Already in progress, and an object that is not archived at all --
        which a whole-folder restore meets on every STANDARD object in it.
        """
        text = str(reason or "")
        return (text.startswith("Restore is already in progress")
                or text.startswith("InvalidObjectState"))
