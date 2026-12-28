"""The transfer queue: what is running, what is waiting, what failed."""

import diagnostics
import hashlib
import json
import os
import time
from PyQt6.QtCore import QThread, QTimer, Qt, pyqtSlot
from PyQt6.QtWidgets import QApplication, QDialog, QMessageBox, QSystemTrayIcon
from core.formatting import format_completion_notification
from core.job_footprint import EXCLUSIVE, job_footprint, runnable, wait_reasons
from core.locations import CROSS_PROFILE_METHODS
from core.queue_state import (
    ITEM_RESUMABLE_METHODS, describe_pending, parse_pending, remaining_job,
    restore_rows, serialize_pending, split_restorable, sse_c_md5,
)
from core.naming import _human_bytes
from core.request_meter import RequestMeter, format_counts, merge_counts
from datetime import datetime
from model import plan_prefix_download, prefix_of
from ui.constants import (
    AUTO_RETRY_DELAY_MS, DEFAULT_PARALLEL_JOBS, EMA_ALPHA, MAX_PARALLEL_JOBS,
    RATE_WINDOW_SEC, STALL_DECAY_INTERVAL_SEC,
)
from ui.dialogs.history import OverwriteDialog, TransferHistoryDialog
from ui.widgets.queue_panel import _QEntry
from utils import release_worker_on_finish
from version import __VERSION__
from workers.transfer import Worker

try:
    from PyQt6 import sip
except ImportError:
    sip = None


# Jobs whose worker reports bytes; the rest only count rows.
BYTE_METHODS = ("upload", "download", "sync", "zip_download",
                "download_versions")
_PROGRESS_PREFIX = {
    "download": "Downloading…", "upload": "Uploading…",
    "sync": "Syncing…", "zip_download": "Archiving…",
    "download_versions": "Downloading…",
}


def _priced(model) -> bool:
    """Whether AWS list prices mean anything for this model's endpoint."""
    is_aws = getattr(model, "is_aws_endpoint", None)
    return bool(is_aws is not None and is_aws())


class TransferQueueMixin:
    """The transfer queue: what is running, what is waiting, what failed."""

    # How soon finished rows are written down after a worker reports one.
    PERSIST_DONE_INTERVAL_MS = 2000

    def _transfer_origin(self):
        """
        Which account a job was queued against, without naming its secret.

        The access key identifies a profile with fixed keys. A profile whose
        keys are minted -- by its credential_process or from a ~/.aws
        profile -- gets a new key id with every session, so it is identified
        by where the keys come from instead; otherwise every restart of an
        SSO profile threw its saved and paused jobs away as "foreign".
        """
        model = self.data_model
        source = (getattr(self, "credential_process", "")
                  or getattr(self, "aws_profile", ""))
        identity = f"minted:{source}" if source else str(model.access_key or "")
        if model.credential_source is not None:
            # An assumed role is the role on top of the above.
            identity = model.credential_source.identity
        return {"profile": self.profile_name,
                "endpoint": model.profile_endpoint_url,
                "region": model.profile_region,
                "credential_id": hashlib.sha256(identity.encode()).hexdigest()}

    @staticmethod
    def _transfer_thread_alive(th) -> bool:
        if th is None:
            return False
        if sip is not None:
            try:
                if sip.isdeleted(th):
                    return False
            except Exception:
                pass
        try:
            return bool(th.isRunning())
        except RuntimeError:
            return False

    def _running_entries(self) -> list:
        """The jobs running now, oldest first, minus any whose thread died."""
        running = self.__dict__.setdefault("_running", {})
        for eid, entry in list(running.items()):
            if not self._transfer_thread_alive(entry.thread):
                running.pop(eid, None)
        return list(running.values())

    def _sync_active_refs(self):
        """
        Keep ``thread``, ``worker`` and ``_active_entry`` naming the newest
        running job. They were the whole queue's state when it ran one job at
        a time; code that only asks "is anything running?" still reads them.
        """
        running = list(self.__dict__.get("_running", {}).values())
        newest = running[-1] if running else None
        self._active_entry = newest
        self.thread = newest.thread if newest is not None else None
        self.worker = newest.worker if newest is not None else None

    def transfers_active(self) -> bool:
        if self._running_entries():
            return True
        if self.thread is None:
            return False
        if not self._transfer_thread_alive(self.thread):
            self.thread = None
            self.worker = None
            return False
        return True

    def max_parallel_jobs(self) -> int:
        """How many queued jobs may run side by side (1 = one at a time)."""
        try:
            n = int(self.store.get("parallel_jobs", DEFAULT_PARALLEL_JOBS))
        except (TypeError, ValueError):
            n = DEFAULT_PARALLEL_JOBS
        return max(1, min(n, MAX_PARALLEL_JOBS))

    def _on_entry_bytes(self, entry, done, total):
        """
        One job's byte progress, folded into the status bar's single bar.

        The bar shows everything that has moved since it appeared: a job that
        finishes stays in the sum, so the bar never runs backwards while its
        neighbours carry on.
        """
        entry.bytes_done = max(0, int(done))
        entry.bytes_total = max(0, int(total))
        progress = self.__dict__.setdefault("_bar_progress", {})
        # A resumed job reports from zero again; what its earlier run moved
        # is kept underneath it (frozen by _freeze_bar_slot) so the bar does
        # not jump backwards. A fresh bar has no slot and no base.
        base = (getattr(entry, "_bar_base", 0)
                if entry.entry_id in progress else 0)
        entry._bar_base = base
        progress[entry.entry_id] = (base + entry.bytes_done,
                                    base + entry.bytes_total)
        self._smooth_done = sum(d for d, _t in progress.values())
        self._smooth_total = max(1, sum(t for _d, t in progress.values()))

    def _freeze_bar_slot(self, entry):
        """
        A job that stopped (done, failed, cancelled or paused) while others
        still own the bar: its unsent bytes leave the total, so the bar and
        the ETA stop counting work that will never happen.
        """
        progress = self.__dict__.setdefault("_bar_progress", {})
        if entry.entry_id not in progress:
            return
        done, _total = progress[entry.entry_id]
        progress[entry.entry_id] = (done, done)
        entry._bar_base = done
        self._smooth_done = sum(d for d, _t in progress.values())
        self._smooth_total = max(1, sum(t for _d, t in progress.values()))

    def _bar_prefix(self, running_byte_entries) -> str:
        if len(running_byte_entries) == 1:
            return _PROGRESS_PREFIX.get(running_byte_entries[0].method,
                                        "Transferring…")
        return f"{len(running_byte_entries)} transfers…"

    def _on_tick(self):
        now = time.time()

        if not hasattr(self, "_rate_samples"):
            self._rate_samples = []
        self._rate_samples.append((now, self._smooth_done))
        cutoff = now - RATE_WINDOW_SEC
        self._rate_samples = [p for p in self._rate_samples if p[0] >= cutoff]

        inst_rate_bps = 0.0
        if len(self._rate_samples) >= 2:
            t0, b0 = self._rate_samples[0]
            t1, b1 = self._rate_samples[-1]
            dt = max(1e-6, t1 - t0)
            db = max(0, b1 - b0)
            inst_rate_bps = db / dt  # bytes/sec over recent window

        alpha = EMA_ALPHA
        self._smooth_rate_bps = (
            alpha * inst_rate_bps + (1 - alpha) * self._smooth_rate_bps
        )

        if self._last_tick_time == 0.0:
            # first tick init
            self._last_tick_time = now
            self._last_tick_bytes = self._smooth_done
        else:
            dt_long = now - self._last_tick_time
            if dt_long >= STALL_DECAY_INTERVAL_SEC:
                # if no new bytes lately, bleed off displayed rate
                if self._smooth_done <= self._last_tick_bytes:
                    self._smooth_rate_bps *= 0.5
                self._last_tick_time = now
                self._last_tick_bytes = self._smooth_done

        # avoid tiny random noise
        display_rate_bps = self._smooth_rate_bps
        if display_rate_bps < 1:
            display_rate_bps = 0.0

        pct = 0
        if self._smooth_total > 0:
            pct = int((self._smooth_done / self._smooth_total) * 100)
            pct = min(100, max(0, pct))
        # A job beside the others that has not reported its size yet is not
        # in the total, so a full bar would claim "Done" while it is waiting
        # for its first bytes.
        unsized = any(e.method in BYTE_METHODS and not e.bytes_total
                      for e in self._running_entries())
        if unsized:
            pct = min(pct, 99)

        self.pb.setMaximum(100)
        self.pb.setValue(pct)

        remaining = max(0, self._smooth_total - self._smooth_done)
        eta_txt = ""
        if display_rate_bps > 1 and remaining > 0 and pct < 100:
            eta_sec = int(remaining / display_rate_bps)
            m, s = divmod(eta_sec, 60)
            h, m = divmod(m, 60)
            eta_txt = f"  ETA {h:02d}:{m:02d}:{s:02d}"
        elif pct >= 100:
            eta_txt = "  Done"

        self.status_text.setText(
            f"{self._status_prefix} "
            f"{_human_bytes(self._smooth_done)} / {_human_bytes(self._smooth_total)}"
            f"  ({_human_bytes(display_rate_bps)}/s){eta_txt}"
        )

    def _resolve_overwrites(self, job, conflicts, *, what, index_of):
        """
        Apply the user's overwrite choice to *job*.

        Returns the job to run (possibly filtered), or None to cancel.
        ``index_of(entry)`` yields the destination identifying an entry.
        """
        if not conflicts:
            return job
        dlg = OverwriteDialog(self, sorted(conflicts), total=len(job), what=what)
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return None
        if dlg.choice() == OverwriteDialog.OVERWRITE:
            return job
        remaining = [e for e in job if index_of(e) not in conflicts]
        skipped = len(job) - len(remaining)
        if skipped:
            self.log(f"Skipped {skipped} existing {what}(s)")
        if not remaining:
            self.statusBar().showMessage("Nothing left to do", 2000)
            return None
        return remaining

    def assign_thread_operation(self, method, job, need_refresh=True,
                                source_bucket="", dest_model=None,
                                source_model=None, if_none_match=False,
                                origin=None, bucket=None, auto_retries=0,
                                start_paused=False, prelisted=None,
                                label=""):
        """
        Queue *job* and return its entry, or None when nothing was queued.

        *bucket* is the bucket the job's keys belong to. A new job leaves it
        out and gets the one that is open now -- the job was just built from
        it. A retry or a history replay passes the bucket the job was made
        in, because by then the user may be looking at another one.

        *origin* is the connection the job was queued against (profile,
        endpoint, region and a hash of the key). A replay carries the
        recorded one so it can be checked against the connection open now.

        *start_paused* queues it as a paused row (a restored job that must
        not restart unasked).

        *prelisted* is ``{row_index: [(key, size), ...]}``: what a pre-flight
        check already listed under a row, handed to the worker so it does
        not list the same prefix again. It goes with the first run only and
        is never stored -- a retried or restored job lists for itself.
        """
        if not job:
            return None
        if not self._credentials_ok_for_transfer():
            self.log(f"{method} not started: credentials")
            return None

        # Capture the account and bucket when the user queues the work, not
        # when a later retry happens to start it.
        source_bucket = source_bucket or (
            source_model.bucket if source_model is not None
            else self.data_model.bucket)
        if source_model is None:
            source_model = self.data_model.clone_for_worker()
            if source_bucket != self.data_model.bucket:
                source_model.bucket = source_bucket
                source_model.current_folder = ""
                source_model.prev_folder = ""
                source_model.endpoint_url = source_model.profile_endpoint_url
                source_model.use_path = source_model.profile_use_path
                source_model.region_name = source_model.profile_region
                source_model._client = None
        # Navigation clones normally share discoveries, but a transfer can
        # be retried after a profile switch replaces that shared cache.
        source_model.binding_cache = dict(getattr(source_model, "binding_cache", {}))

        # A job that outlives an MFA session waits for whoever answers here.
        for model in (source_model, dest_model):
            self.watch_credentials(model)

        label = label or self._queue_build_label(method, job)
        entry = _QEntry(
            entry_id=self._queue_next_id,
            method=method,
            job=job,
            need_refresh=need_refresh,
            label=label,
            source_bucket=source_bucket,
            dest_model=dest_model,
            source_model=source_model,
            if_none_match=if_none_match,
            origin=origin or self._transfer_origin(),
            bucket=((self.data_model.bucket or "") if bucket is None
                    else bucket),
            profile=self.profile_name,
        )
        entry.auto_retries = int(auto_retries or 0)
        entry.prelisted = dict(prelisted) if prelisted else None
        entry.footprint = job_footprint(
            method, job, entry.source_bucket or entry.bucket,
            cross_profile=(dest_model is not None
                           or method in CROSS_PROFILE_METHODS))
        self._queue_next_id += 1
        # Kept so a failed/cancelled row can be re-run from the queue panel.
        self._queue_entries[entry.entry_id] = entry

        self._wire_queue_panel()
        self._queue_panel.add_entry(entry)

        if start_paused:
            entry.status = "paused"
            self._queue_panel.update_status(entry)
            self.log(f"paused {method}: {label}")
        else:
            self._transfer_queue.append(entry)
            self._schedule_queue()
            if entry.status == "queued":
                self.log(f"queued {method}: {label}")
        self._persist_queue()
        return entry

    def _wire_queue_panel(self):
        """
        Forget the jobs whose rows "Clear done" removes.

        Connected on first use rather than where the panel is built: a row
        can only be cleared after one was added, and add_entry is reached
        from assign_thread_operation alone, so this runs before it matters.
        """
        if getattr(self, "_queue_panel_wired", False):
            return
        self._queue_panel.rows_cleared.connect(self._on_queue_rows_cleared)
        self._queue_panel_wired = True

    def _on_queue_rows_cleared(self, entry_ids):
        for entry_id in entry_ids:
            self._queue_entries.pop(entry_id, None)

    def _queue_build_label(self, method: str, job) -> str:
        n = len(job)
        verb = {
            "upload": "Upload", "download": "Download", "delete": "Delete",
            "copy": "Copy", "move": "Move",
            "restore": "Restore", "set_storage_class": "Set storage class",
            "delete_buckets": "Delete bucket",
            "empty_buckets": "Empty bucket",
            "sync": "Sync",
            "undelete": "Undo delete of",
            "set_tags": "Tag",
            "zip_download": "Zip",
            "copy_to_profile": "Copy to profile",
            "move_to_profile": "Move to profile",
            "restore_versions": "Restore to a point in time",
            "sync_to_profile": "Sync to profile",
            "set_content_type": "Fix content type of",
            "set_metadata": "Edit metadata of",
            "set_acl": "Set ACL of",
            "set_legal_hold": "Set legal hold on",
            "set_retention": "Set retention on",
            "purge_versions": "Permanently delete versions of",
            "download_versions": "Download versions of",
        }.get(method, method.capitalize())
        return f"{verb} {n} item(s)"

    def _start_transfer(self, entry: '_QEntry'):
        method = entry.method
        mutates = method not in ("download", "zip_download",
                                 "download_versions")
        if mutates:
            # Only the listings this job can change, not all of them.
            self.invalidate_listing_cache_for_job(entry)
        job = entry.job
        need_refresh = entry.need_refresh

        self.log(f"starting {method}")
        if entry.started_at is None:
            entry.started_at = time.time()
        entry.status = "running"
        entry.pause_requested = False
        entry.bytes_done = 0
        entry.bytes_total = 0
        self._queue_panel.update_status(entry)

        thread = QThread(self)
        # Its own boto3 client, so a region rebind inside the transfer cannot
        # race whatever the main thread reads from the shared model. The
        # binding cache is still shared, so discoveries are not lost.
        run_model = self._worker_model_for(entry)
        meter = RequestMeter()
        for metered in (run_model, entry.dest_model):
            if metered is not None:
                metered.job_meter = meter
        worker = Worker(run_model, job,
                        dest_model=entry.dest_model,
                        if_none_match=entry.if_none_match)
        # The listing the pre-flight already paid for, by job row. Taken off
        # the entry as it is handed over: it describes the rows of the job as
        # first queued, and a resume drops finished rows and renumbers the
        # rest, so any later run lists for itself.
        prelisted = getattr(entry, "prelisted", None)
        entry.prelisted = None
        if prelisted:
            worker.prelisted = prelisted
        worker.moveToThread(thread)

        entry.thread = thread
        entry.worker = worker
        self._persist_queue()

        m = getattr(worker, method)
        thread.started.connect(m)

        worker.progress.connect(self.report_logger_progress)
        worker.error.connect(self._on_transfer_error)

        entry.error = None
        entry.error_details = ""
        entry.error_transient = False

        def _record_error(msg: str, _entry=entry):
            _entry.error = msg

        def _record_details(text: str, transient: bool, _entry=entry):
            _entry.error_details = text
            _entry.error_transient = bool(transient)

        worker.error.connect(_record_error)
        worker.details.connect(_record_details)
        worker.item_done.connect(
            lambda index, _entry=entry: self._on_item_done(_entry, index))

        def _other_byte_jobs():
            return [e for e in self._running_entries()
                    if e is not entry and e.method in BYTE_METHODS]

        def _transfer_ui_start():
            others = _other_byte_jobs()
            if not others:
                # The bar appears: it starts from nothing.
                self.pb.reset()
                self.pb.setValue(0)
                self.pb.show()
                self.status_text.setText("Preparing…")
                self._bar_progress = {}
                self._smooth_total = 1
                self._smooth_done = 0
                self._rate_samples = []
                self._smooth_rate_bps = 0.0
                self._last_tick_time = 0.0
                self._last_tick_bytes = 0
                self._tick_timer.start()
            self._status_prefix = self._bar_prefix(others + [entry])

        def _transfer_ui_stop():
            if self._closing:
                return
            others = _other_byte_jobs()
            if others:
                # Someone else still owns the bar.
                self._freeze_bar_slot(entry)
                self._status_prefix = self._bar_prefix(others)
                return
            try:
                self._on_tick()
            except Exception:
                pass
            try:
                self._tick_timer.stop()
            except Exception:
                pass
            self.pb.hide()
            self._bar_progress = {}

        if method in BYTE_METHODS:
            _transfer_ui_start()
            thread.finished.connect(_transfer_ui_stop)
            eid = entry.entry_id

            def _on_queue_bytes(done, total, _eid=eid, _entry=entry):
                if self._closing:
                    return
                self._on_entry_bytes(_entry, done, total)
                self._queue_panel.update_byte_progress(_eid, done, total)

            worker.batch_progress.connect(_on_queue_bytes)

        def _reenable_after_thread():
            if not self._closing:
                QTimer.singleShot(0, self.enable_action_buttons)

        def _clear_thread_refs():
            self.__dict__.get("_running", {}).pop(entry.entry_id, None)
            self._sync_active_refs()
            if self._closing:
                return
            try:
                if getattr(self, "btnCancel", None) is not None:
                    self.btnCancel.setEnabled(self.transfers_active())
            except Exception:
                pass
            QTimer.singleShot(0, self._queue_start_next)
            _reenable_after_thread()

        def _on_worker_finished(cancelled: bool):
            # Includes partial failures/cancellation and jobs whose caller
            # does not refresh the visible folder (e.g. storage-class edits).
            if mutates:
                self.invalidate_listing_cache_for_job(entry)
            if self._closing:
                return
            entry.requests = merge_counts(entry.requests, meter.snapshot())
            entry.requests_text = format_counts(
                entry.requests, priced=_priced(run_model))
            if entry.requests_text:
                self.log(f"{method} sent {entry.requests_text}")
            if entry.pause_requested and not cancelled and not entry.error:
                # The pause arrived too late to stop anything: the worker
                # ran to the end. That is a finished job, not a parked one;
                # parking it re-ran a completed move on Resume.
                entry.pause_requested = False
            if entry.pause_requested:
                # Not an outcome: the job is parked, keeps its queue row and
                # is not written to history until it really ends. Also when
                # the cancellation surfaced as an error (a connection reset
                # by the abort): treated as a failure, it was retried
                # automatically and ran to the end the user had paused.
                entry.pause_requested = False
                entry.error = None
                entry.error_details = ""
                entry.error_transient = False
                entry.status = "paused"
                self.log(f"{method} paused")
                self._queue_panel.update_status(entry)
                self._persist_queue()
                return
            if cancelled:
                self.log(f"{method} cancelled")
                entry.status = "cancelled"
            elif entry.error:
                # A failed job used to be reported as "done".
                self.log(f"{method} failed")
                if entry.error_details:
                    # One line so it stays greppable in the log view.
                    self.log(entry.error_details.replace("\n", " | "))
                entry.status = "error"
                self._maybe_auto_retry(entry)
            else:
                self.log(f"{method} completed")
                entry.status = "done"
            self._batch_stats[entry.status] = (
                self._batch_stats.get(entry.status, 0) + 1)
            self._queue_panel.update_status(entry)
            self._persist_queue()
            # Follow-up work a feature hung on the job: a two-way sync
            # records what both sides now agree on, however the run ended.
            if mutates:
                self.cdn_after_job(entry)
            finished = getattr(entry, "on_finished", None)
            if finished is not None:
                try:
                    finished(entry)
                except Exception as exc:
                    self.log(f"{method}: follow-up failed: {exc}")

            # _smooth_done only tracks byte-progress methods; for the rest it
            # still holds the previous transfer's total.
            if method in BYTE_METHODS:
                self._record_history(
                    entry, done_bytes=getattr(entry, "bytes_done", 0))
            else:
                self._record_history(entry)

            # Only under the profile the delete ran in: undo resolves the
            # bucket by name through this window's connection, which after a
            # profile switch is another account's bucket of the same name.
            if (method == "delete" and entry.status == "done"
                    and entry.profile in (None, self.profile_name)):
                self._record_undoable_delete(
                    entry.full_job, since=entry.started_at, bucket=entry.bucket)

            if need_refresh:
                # Patched into the rows on screen when the job's outcome is
                # fully known; otherwise one relist, shared by every job
                # that ends within the same few hundred milliseconds.
                self.refresh_after_job(entry)

        worker.finished.connect(_on_worker_finished)
        worker.finished.connect(thread.quit)
        release_worker_on_finish(thread, worker)
        thread.finished.connect(_clear_thread_refs)
        thread.finished.connect(thread.deleteLater)
        thread.finished.connect(_reenable_after_thread)

        thread.start()
        # Registered only once the thread runs: _running_entries drops any
        # entry whose thread is not running, which before start() is all.
        self.__dict__.setdefault("_running", {})[entry.entry_id] = entry
        self._sync_active_refs()
        self.disable_action_buttons()

    def _worker_model_for(self, entry: '_QEntry'):
        """
        The model clone a transfer runs against.

        Copy/move workers resolve CopySource — and move's delete pass —
        against their model's bucket, so a cross-bucket paste must run on a
        model bound to the SOURCE bucket. The clone inherits the destination
        bucket's endpoint binding (possibly a virtual-host of the wrong
        bucket), so navigation and connection state are reset to the profile
        root and the usual probing rebinds the source on first use.

        Every other job is bound to the bucket it was MADE in, the same way.
        Binding to the open bucket was only right while the job ran straight
        away: a retry, "Retry failed" or a history replay starts after the
        user may have browsed elsewhere, and job rows are bare keys.
        """
        if entry.source_model is not None:
            return entry.source_model
        model = self.data_model.clone_for_worker()
        current = self.data_model.bucket or ""
        target = entry.source_bucket or entry.bucket
        if entry.source_bucket or (target is not None and target != current):
            model.bucket = target
            model.current_folder = ""
            model.prev_folder = ""
            model.endpoint_url = model.profile_endpoint_url
            model.use_path = model.profile_use_path
            model.region_name = model.profile_region
            model._client = None
        return model

    def _schedule_queue(self):
        """
        Start every queued job that may run now, and return how many did.

        A job starts when a slot is free and it touches nothing a running
        job, or a job queued ahead of it, writes (core.job_footprint). Jobs
        that do conflict keep their queue order, as when one ran at a time.
        """
        if self._closing:
            return 0
        running = self._running_entries()
        if not running and self.transfers_active():
            # A transfer this queue does not track holds the slot.
            self._refresh_wait_reasons(outside=True)
            return 0
        for entry in self._transfer_queue:
            if getattr(entry, "footprint", None) is None:
                entry.footprint = EXCLUSIVE
        chosen = runnable(self._transfer_queue, running,
                          self.max_parallel_jobs())
        for entry in chosen:
            self._transfer_queue.remove(entry)
            self._start_transfer(entry)
        self._refresh_wait_reasons()
        return len(chosen)

    def _refresh_wait_reasons(self, outside=False):
        """Tell each waiting row what it waits for (core.job_footprint)."""
        panel = getattr(self, "_queue_panel", None)
        show = getattr(panel, "set_wait_reason", None)
        if outside:
            reasons = {id(e): "waits for a transfer started outside the queue"
                       for e in self._transfer_queue}
        else:
            reasons = wait_reasons(self._transfer_queue,
                                   self._running_entries(),
                                   self.max_parallel_jobs())
        for entry in self._queue_entries.values():
            queued = getattr(entry, "status", "") == "queued"
            text = reasons.get(id(entry), "") if queued else ""
            entry.wait_reason = text
            if show is not None:
                show(entry.entry_id, text)

    def move_queued_entry(self, entry_id, where):
        """
        Reorder a waiting job: *where* is "first" (Run next), "up", "down"
        or "last". Order decides which of two conflicting jobs runs first
        and who gets a free slot; running jobs are not affected.
        """
        queue = self._transfer_queue
        index = next((i for i, e in enumerate(queue)
                      if e.entry_id == int(entry_id)), None)
        if index is None:
            return False
        target = {"first": 0, "up": index - 1, "down": index + 1,
                  "last": len(queue) - 1}.get(where)
        if target is None:
            return False
        target = max(0, min(len(queue) - 1, target))
        if target == index:
            return False
        entry = queue.pop(index)
        queue.insert(target, entry)
        self._queue_panel.sync_queued_order([e.entry_id for e in queue])
        if where == "first":
            self.log(f"run next: {entry.label}")
        self._schedule_queue()
        self._persist_queue()
        return True

    def _on_item_done(self, entry, index):
        """
        Record a finished row and write the queue down soon after.

        Throttled: a 10 000-file upload reports every file, and the queue is
        one settings value. Without this a crash mid-job lost the record of
        everything finished since the job started, and a restore redid it.
        """
        entry.done_items.add(index)
        timer = getattr(self, "_persist_soon_timer", None)
        if timer is None:
            timer = QTimer(self)
            timer.setSingleShot(True)
            timer.setInterval(self.PERSIST_DONE_INTERVAL_MS)
            timer.timeout.connect(self._persist_queue)
            self._persist_soon_timer = timer
        if not timer.isActive():
            timer.start()

    def _queue_start_next(self):
        self._schedule_queue()
        if not self._transfer_queue and not self.transfers_active():
            # Queue drained — report the batch once, not once per job.
            self._notify_transfers_finished()

    def _notify_transfers_finished(self):
        stats = self._batch_stats
        if not any(stats.values()):
            return
        self._batch_stats = {"done": 0, "cancelled": 0, "error": 0}
        title, body = format_completion_notification(stats)
        self.log(f"{title}: {body}")
        self.statusBar().showMessage(f"{title} — {body}", 6000)

        enabled = self.store.get("notify_on_complete", "true")
        if str(enabled).lower() not in ("true", "1"):
            return
        # A desktop notification only helps when the window is not in front.
        if self.isActiveWindow():
            return
        tray = self._ensure_tray_icon()
        if tray is None:
            return
        try:
            tray.showMessage(
                title, body, QSystemTrayIcon.MessageIcon.Information, 8000)
        except Exception:
            pass

    def _on_queue_cancel_requested(self, entry_id: int):
        running = {e.entry_id: e for e in self._running_entries()}
        if entry_id in running:
            # Cancel only this running entry; the others carry on and queued
            # entries start as slots free. (cancel_transfers aborts the whole
            # queue and stays on Esc / the toolbar Cancel button.)
            target = running[entry_id]
            self.statusBar().showMessage("Canceling…", 2000)
            # A Cancel pressed while it was pausing is still a Cancel.
            target.pause_requested = False
            try:
                if target.worker is not None:
                    target.worker.cancel()
            except Exception:
                pass
            return
        for i, e in enumerate(self._transfer_queue):
            if e.entry_id == entry_id:
                e.status = "cancelled"
                self._transfer_queue.pop(i)
                self._queue_panel.update_status(e)
                self._persist_queue()
                # Something queued behind it may have been waiting on it.
                self._schedule_queue()
                return
        entry = self._queue_entries.get(entry_id)
        if entry is not None and entry.status == "paused":
            entry.status = "cancelled"
            self._queue_panel.update_status(entry)
            self.log(f"{entry.method} cancelled while paused")
            self._persist_queue()

    def pause_entry(self, entry_id):
        """
        Park a job without losing what it has done.

        A running job is stopped through the ordinary cancellation, which
        already leaves a resumable upload's parts and a ranged download's
        ``.s3duckpart`` in place; the rows the worker reported finished are
        dropped when it resumes. A queued job simply stops waiting.
        """
        entry = self._queue_entries.get(int(entry_id))
        if entry is None:
            return False
        if entry in self._running_entries() and entry.status == "running":
            entry.pause_requested = True
            entry.status = "pausing"
            self._queue_panel.update_status(entry)
            try:
                if entry.worker is not None:
                    entry.worker.cancel()
            except Exception:
                pass
            return True
        if entry.status == "queued" and entry in self._transfer_queue:
            self._transfer_queue.remove(entry)
            entry.status = "paused"
            self._queue_panel.update_status(entry)
            self.log(f"{entry.method} paused")
            self._persist_queue()
            if not getattr(self, "_pausing_all", False):
                self._schedule_queue()
            return True
        return False

    def resume_entry(self, entry_id):
        """Put a paused job back in line, minus the rows it finished."""
        entry = self._queue_entries.get(int(entry_id))
        if entry is None or entry.status != "paused":
            return False
        if entry.profile is not None and entry.profile != self.profile_name:
            # Kept on the panel by a profile switch (too large to park). Its
            # rows are bare keys of that account, as for a retry.
            self.statusBar().showMessage(
                f"That job belongs to profile '{entry.profile}'", 4000)
            self.log(f"not resuming {entry.method}: it belongs to profile "
                     f"'{entry.profile}'")
            return False
        if entry.sse_c_md5:
            current = getattr(self.data_model, "sse_c_key", b"") or b""
            if sse_c_md5(current) != entry.sse_c_md5:
                self.statusBar().showMessage(
                    "Set the SSE-C key this job was queued with first", 6000)
                self.log(f"{entry.label}: not resumed, the SSE-C key does "
                         "not match the one it was queued with")
                return False
            if entry.source_model is not None:
                entry.source_model.set_sse_c_key(current)
        if entry.method in ITEM_RESUMABLE_METHODS and entry.done_items:
            entry.job = remaining_job(entry.job, entry.done_items)
            entry.done_items = set()
        entry.status = "queued"
        self._queue_panel.update_status(entry)
        self.log(f"resuming {entry.method}: {entry.label}")
        self._transfer_queue.append(entry)
        self._schedule_queue()
        self._persist_queue()
        return True

    def pause_all_transfers(self):
        """Pause the queued jobs first, so none starts as the running one stops."""
        # An automatic retry waiting on its timer is about to start a job;
        # "Pause all" that let it run would not pause all. It stays a failed
        # row the user can retry by hand.
        held, self._pending_retries = self._pending_retries, []
        if held:
            self._retry_timer.stop()
            for entry in held:
                self._set_retried(entry, False)
            self.log(f"held back {len(held)} pending automatic retry(ies)")
        self._pausing_all = True
        try:
            for entry in list(self._transfer_queue):
                self.pause_entry(entry.entry_id)
            for entry in self._running_entries():
                self.pause_entry(entry.entry_id)
        finally:
            self._pausing_all = False

    def resume_all_transfers(self):
        for entry in sorted(self._queue_entries.values(),
                            key=lambda e: e.entry_id):
            if entry.status == "paused":
                self.resume_entry(entry.entry_id)

    def paused_entries(self) -> list:
        return [entry for entry in
                sorted(self._queue_entries.values(), key=lambda e: e.entry_id)
                if entry.status == "paused"]

    def _pending_queue_key(self):
        return self.store.profile_key("pending_queue")

    def _persist_queue(self):
        """
        Write every unfinished job down, so a close or a crash loses nothing.

        Frozen while the window shuts down: teardown marks the waiting jobs
        cancelled and stops the running one, and recording *that* would
        erase exactly the state this exists to keep.
        """
        if self._closing:
            return
        records, skipped = serialize_pending(
            self._queue_entries.values(),
            order=[e.entry_id for e in self._transfer_queue])
        # The last session's jobs stay written down until the user answers
        # the restore bar. Writing only the live queue erased them the moment
        # any job of this session started, finished or was cancelled.
        records = list(getattr(self, "_pending_restore", None) or []) + records
        # Once per job: this runs on every queue change.
        reported = self.__dict__.setdefault("_unpersisted_reported", set())
        for label in skipped:
            if label not in reported:
                reported.add(label)
                self.log(f"not kept across a restart (too large, a sync "
                         f"plan, or another profile's connection): {label}")
        key = self._pending_queue_key()
        if records:
            self.store.set(key, json.dumps(records))
        else:
            self.store.remove(key)
        try:
            self.settings.sync()
        except Exception:
            pass

    def load_pending_queue(self) -> list:
        return parse_pending(self.store.get_str(self._pending_queue_key(), ""))

    def offer_pending_restore(self):
        """Show the restore bar if the last session left work behind."""
        records = self.load_pending_queue()
        if not records:
            self._queue_panel.hide_restore_offer()
            return False
        restorable, foreign = split_restorable(records, self._transfer_origin())
        if foreign:
            # Not offered -- replaying them against this connection could
            # write to another account -- and not kept either: once the
            # profile points elsewhere, nothing can ever restore them.
            self.log(
                f"dropped {len(foreign)} unfinished transfer(s) queued "
                "against a different connection for this profile")
        if not restorable:
            self.store.remove(self._pending_queue_key())
            self._queue_panel.hide_restore_offer()
            return False
        self._pending_restore = restorable
        self._queue_panel.show_restore_offer(
            describe_pending(restorable) + ".")
        self.log(describe_pending(restorable))
        return True

    def restore_pending_queue(self):
        """Queue the last session's unfinished jobs again."""
        records = getattr(self, "_pending_restore", None) or []
        self._pending_restore = []
        self._queue_panel.hide_restore_offer()
        if not records:
            return 0
        restored = 0
        refused = []
        for record in records:
            needs_key = record.get("sse_c_md5", "")
            entry = self.assign_thread_operation(
                record["method"], restore_rows(record["job"]),
                need_refresh=bool(record.get("need_refresh", True)),
                source_bucket=record.get("source_bucket") or "",
                if_none_match=bool(record.get("if_none_match")),
                origin=record.get("origin"),
                # Records written before the bucket was kept: the job was
                # queued against its source bucket.
                bucket=record.get("bucket") or record.get("source_bucket"),
                # A job queued under an SSE-C key comes back paused: the key
                # was never stored, and running it without one would write
                # unencrypted objects or fail every read.
                start_paused=bool(record.get("paused") or needs_key))
            if entry is not None:
                entry.sse_c_md5 = needs_key
                restored += 1
                if needs_key:
                    self.log(f"{entry.label} needs the SSE-C key it was "
                             f"queued with (MD5 {needs_key}); set it, then "
                             "resume")
            else:
                refused.append(record)
        if refused:
            # A job that could not be queued just now -- the credentials
            # prompt was declined, say -- is still unfinished work. Dropped
            # here, the next queue write erased it from disk as well.
            self._pending_restore = refused
            self._queue_panel.show_restore_offer(
                describe_pending(refused) + ".")
            self.log(f"{len(refused)} unfinished transfer(s) could not be "
                     "queued and are still offered")
        self.log(f"restored {restored} unfinished transfer(s)")
        return restored

    def discard_pending_queue(self):
        self._pending_restore = []
        self._queue_panel.hide_restore_offer()
        # Only what this session has not queued itself is thrown away.
        self._persist_queue()
        self.log("discarded the last session's unfinished transfers")

    def _park_paused_for_profile_switch(self):
        """
        Save this profile's paused jobs and take them off the panel.

        They hold this account's connection; resuming one after the switch
        would be correct, but a queue that mixes two accounts invites the
        user to believe the visible profile is the one being written to.
        They come back when this profile is opened again.
        """
        self._persist_queue()
        parked = []
        for entry in self.paused_entries():
            records, _skipped = serialize_pending([entry])
            if not records:
                # Too large or holding another profile's connection, so not
                # written down: taking it off the panel would delete it. It
                # stays, still bound to the account it was queued against.
                self.log(f"{entry.label} stays paused in the queue: it "
                         "cannot be saved with the profile")
                continue
            parked.append(entry)
            self._queue_entries.pop(entry.entry_id, None)
            self._queue_panel.remove_entry(entry.entry_id)
        if parked:
            self.log(
                f"{len(parked)} paused transfer(s) saved with profile "
                f"{self.profile_name}")
        return len(parked)

    def load_transfer_history(self) -> list:
        with self.store.group():
            raw = self.settings.value("transfer_history", "") or ""
        try:
            entries = json.loads(raw) if raw else []
        except Exception:
            entries = []
        return entries if isinstance(entries, list) else []

    def _save_transfer_history(self, entries):
        with self.store.group():
            self.settings.setValue(
                "transfer_history", json.dumps(entries[:self.HISTORY_LIMIT]))

    def _record_history(self, entry, done_bytes=0):
        """Append a finished job to the persisted history, newest first."""
        job = entry.full_job or entry.job or []
        record = {
            "when": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "method": entry.method,
            "label": entry.label,
            "items": len(job),
            "bytes": int(done_bytes or 0),
            "status": entry.status,
            # Both are what the job was queued against, so a replay cannot
            # inherit whichever profile and bucket the window shows now.
            "origin": entry.origin or self._transfer_origin(),
            "source_bucket": entry.source_bucket or self.data_model.bucket,
        }
        # Recorded for "Run again": the rows are bare keys, and a replay
        # against whatever bucket and profile are open by then would act on
        # the wrong objects.
        if getattr(entry, "requests_text", ""):
            record["requests"] = entry.requests_text
        if entry.bucket is not None:
            record["bucket"] = entry.bucket
        if entry.profile is not None:
            record["profile"] = entry.profile
        # Big jobs would bloat the settings file; those simply are not re-runnable.
        if len(job) <= self.HISTORY_JOB_LIMIT:
            try:
                record["job"] = json.loads(json.dumps(job))
            except (TypeError, ValueError):
                pass
            else:
                if entry.if_none_match:
                    # Stored with the job: re-running an upload the user
                    # asked to skip existing objects for must still skip
                    # them, however long afterwards it is replayed.
                    record["if_none_match"] = True
        entries = self.load_transfer_history()
        entries.insert(0, record)
        self._save_transfer_history(entries)

    def request_usage_text(self) -> str:
        """Every request of this session by operation, and what they cost."""
        counts = self.data_model.request_meter.snapshot()
        if not counts:
            return "No requests have been sent in this session."
        priced = _priced(self.data_model)
        lines = [format_counts(counts, priced=priced), ""]
        lines += [f"{count:,}  {operation}" for operation, count in
                  sorted(counts.items(), key=lambda item: (-item[1], item[0]))]
        if priced:
            lines += ["", "The amount is an estimate at S3 Standard list "
                          "prices in us-east-1. Data transfer and storage "
                          "are not included."]
        return "\n".join(lines)

    def show_request_usage(self):
        QMessageBox.information(
            self, "Requests this session", self.request_usage_text())

    def clear_transfer_history(self):
        self._save_transfer_history([])
        self.log("transfer history cleared")

    def show_transfer_history(self):
        TransferHistoryDialog(self, self, self.load_transfer_history()).exec()

    def rerun_history_entry(self, entry):
        job = entry.get("job") or []
        method = entry.get("method")
        if not job or not method:
            return
        if method in CROSS_PROFILE_METHODS:
            # History is JSON; another profile's live credentials were never in
            # it, so this could only queue a job destined to fail.
            QMessageBox.information(
                self, "Transfer history",
                f"'{method}' cannot be re-run from history because it needs "
                "the other profile's connection. Start it again from the "
                "Tools menu.")
            return
        if method == "sync":
            # A sync job is a plan: what to send, fetch and DELETE, decided by
            # comparing the two sides when it was made. Replayed later it
            # deletes whatever has appeared under those names since, and
            # overwrites edits made since, without anything being compared.
            self._refuse_history_rerun(
                "A sync cannot be re-run from history: its plan was worked "
                "out from both sides as they were then, and replaying it now "
                "could delete or overwrite files changed since. Open Sync "
                "again to compare and review a fresh plan.")
            return
        if method == "purge_versions":
            # A "null" version is whatever was written last; by now it may
            # name an object nobody asked to delete.
            self._refuse_history_rerun(
                "A permanent delete of versions cannot be re-run from "
                "history. Open Tools → Versions and deleted objects… and "
                "choose the versions again.")
            return
        if entry.get("profile") not in (None, self.profile_name):
            # The clearer half of the origin check below, worth its own
            # message: the name alone already says where this belongs.
            self._refuse_history_rerun(
                f"This entry belongs to profile '{entry.get('profile')}'. "
                "Switch to that profile to re-run it.")
            return
        if ("bucket" not in entry or "source_bucket" not in entry
                or not entry.get("origin")):
            # Recorded before history kept them. Guessing "the bucket that is
            # open now" is exactly how a replay deleted the wrong objects.
            self._refuse_history_rerun(
                "This entry was recorded without its bucket and connection, "
                "so it cannot be re-run safely. Start the operation again "
                "from where it belongs.")
            return
        if entry["origin"] != self._transfer_origin():
            # Same profile name, different connection behind it -- the
            # endpoint, region or access key was edited since. The job's bare
            # keys would resolve against an account it was never meant for.
            self._refuse_history_rerun(
                "This job's original connection cannot be verified. "
                "Open its original profile and start the operation again.")
            return
        # JSON turned the tuples into lists; the workers unpack either.
        self.log(f"re-running {method} from history ({len(job)} item(s))")
        self.assign_thread_operation(
            method,
            [tuple(i) if isinstance(i, list) else i for i in job],
            source_bucket=entry.get("source_bucket") or "",
            if_none_match=bool(entry.get("if_none_match")),
            origin=entry["origin"],
            bucket=entry.get("bucket") or "",
        )

    def _refuse_history_rerun(self, text):
        """
        Say why "Run again" did nothing.

        Opened rather than exec'd: the history dialog has already closed and
        nothing waits on the answer, so there is no reason to block in a
        nested event loop while it is read.
        """
        self.log(f"history: {text}")
        box = QMessageBox(QMessageBox.Icon.Information, "Transfer history",
                          text, QMessageBox.StandardButton.Ok, self)
        box.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        box.open()

    def auto_retry_enabled(self) -> bool:
        raw = self.store.get("auto_retry", "true")
        return str(raw).lower() in ("true", "1")

    def _maybe_auto_retry(self, entry):
        """
        Re-queue a job the service asked us to try again, once.

        Only the service's own "try again" answers qualify, and only once:
        a job retried forever on a timer is a queue that never drains, and
        an AccessDenied retried is just a slower AccessDenied.
        """
        if not entry.error_transient or entry.auto_retries >= 1:
            return False
        if not self.auto_retry_enabled():
            return False
        entry.auto_retries += 1
        self.log(
            f"{entry.method} hit a transient failure; retrying once in "
            f"{AUTO_RETRY_DELAY_MS // 1000}s")
        # Already spoken for: "Retry failed" or the row's own button pressed
        # during the wait would otherwise queue the same job a second time.
        self._set_retried(entry, True)
        # An owned timer, not QTimer.singleShot: a static one keeps firing
        # after the window is gone, and its callback would then start a
        # transfer against a torn-down model. A parented QTimer dies with us.
        self._pending_retries.append(entry)
        self._retry_timer.start(AUTO_RETRY_DELAY_MS)
        return True

    def _run_pending_retries(self):
        """Re-queue whatever the retry timer was holding."""
        pending, self._pending_retries = self._pending_retries, []
        if self._closing:
            return
        for entry in pending:
            if self._requeue(entry, automatic=True) is None:
                # Nothing was queued (refused credentials, another profile):
                # the row is the user's to retry again.
                self._set_retried(entry, False)

    def _set_retried(self, entry, retried):
        entry.retried = bool(retried)
        self._queue_panel.set_retried(entry.entry_id, entry.retried)

    def _requeue(self, entry, automatic=False):
        """
        Queue the same job again as a fresh entry, and return it.

        Returns None when nothing was queued. The job goes back to the bucket
        it was made in, and is refused outright when it was made under
        another profile: its keys mean nothing -- or something else -- in
        that account.
        """
        if entry.profile is not None and entry.profile != self.profile_name:
            self.log(
                f"not retrying {entry.method}: it belongs to profile "
                f"'{entry.profile}'")
            self.statusBar().showMessage(
                f"That job belongs to profile '{entry.profile}'", 4000)
            return None
        if automatic:
            self.log(f"retrying {entry.method}: {entry.label}")
        # if_none_match travels with the job: it is the user's answer to the
        # overwrite prompt, and a retry that drops it is a retry that quietly
        # overwrites what they asked to skip. An automatic retry also hands
        # on its count, so the retry of a retry is not "the first" again.
        # Only what did not finish: a delete run again on a versioned bucket
        # stacks a second marker on rows already deleted, and undo, which
        # lifts one, then reports them restored while they stay deleted.
        job = entry.job
        if entry.method in ITEM_RESUMABLE_METHODS and entry.done_items:
            job = remaining_job(entry.job, entry.done_items)
        fresh = self.assign_thread_operation(
            entry.method, job, need_refresh=entry.need_refresh,
            source_bucket=entry.source_bucket, dest_model=entry.dest_model,
            source_model=entry.source_model,
            if_none_match=entry.if_none_match, origin=entry.origin,
            bucket=entry.bucket,
            auto_retries=entry.auto_retries if automatic else 0)
        if fresh is not None:
            self._set_retried(entry, True)
            # A partial first attempt left markers too; undo must cover them.
            fresh.started_at = entry.started_at
            fresh.full_job = list(entry.full_job or entry.job or [])
            # The follow-up belongs to the work, not to the attempt: without
            # it a two-way sync that succeeded on its retry never recorded
            # its state, and the next run called every file it had just
            # transferred a conflict.
            fresh.on_finished = getattr(entry, "on_finished", None)
        return fresh

    def failed_entries(self) -> list:
        """Every failed job not yet queued again, oldest first."""
        return [entry for entry in
                sorted(self._queue_entries.values(),
                       key=lambda e: e.entry_id)
                if entry.status == "error" and not entry.retried]

    def retry_failed_transfers(self):
        """Re-queue every failed job in one go."""
        failed = self.failed_entries()
        if not failed:
            self.statusBar().showMessage("Nothing has failed", 2000)
            return
        self.log(f"retrying {len(failed)} failed job(s)")
        for entry in failed:
            self._requeue(entry)
        self.statusBar().showMessage(
            f"Re-queued {len(failed)} failed job(s)", 4000)

    def _on_queue_retry_requested(self, entry_id: int):
        """Re-queue a failed or cancelled job as a fresh entry."""
        entry = self._queue_entries.get(entry_id)
        if entry is None or entry.status not in ("cancelled", "error"):
            return
        if entry.retried:
            # Its retry is queued, running or done already; a second press
            # would run the same job twice.
            return
        self.log(f"retrying {entry.method}: {entry.label}")
        # Through _requeue, so the cross-profile models and the overwrite
        # answer travel with the job exactly as they do on an auto-retry.
        self._requeue(entry)

    def _toggle_queue_panel(self):
        if self._queue_panel.isVisible():
            self._queue_panel.hide()
        else:
            self._queue_panel.show()

    def cancel_transfers(self):
        for e in list(self._transfer_queue):
            e.status = "cancelled"
            self._queue_panel.update_status(e)
        self._transfer_queue.clear()
        self._persist_queue()

        # An automatic retry waiting on its timer is queued work too, just not
        # in the queue yet. Left armed, the job the user had just cancelled
        # with everything else started again a few seconds later. Before the
        # early return below: the wait is exactly when nothing is running.
        dropped, self._pending_retries = self._pending_retries, []
        self._retry_timer.stop()
        for e in dropped:
            # Still a failure, and still theirs to retry by hand.
            self._set_retried(e, False)
        if dropped:
            self.log(f"dropped {len(dropped)} pending automatic retry(ies)")

        running = self._running_entries()
        if not running:
            return

        self.statusBar().showMessage("Canceling…", 2000)

        for entry in running:
            # A Cancel pressed while it was pausing is still a Cancel (as the
            # per-row cancel already says): parked, it came back next session.
            entry.pause_requested = False
            try:
                if entry.worker is not None:
                    entry.worker.cancel()
            except Exception:
                pass
            try:
                if entry.thread is not None:
                    entry.thread.requestInterruption()
            except Exception:
                pass
        try:
            self.btnCancel.setEnabled(False)
        except Exception:
            pass

    def report_logger_progress(self, msg):
        self.log(msg)

    @pyqtSlot(str)
    def _on_transfer_error(self, msg: str):
        self.statusBar().showMessage(f"Transfer failed: {msg}", 6000)
        # One non-modal box for however many jobs fail: with several running
        # when the network drops, a modal box per failure stacked nested
        # event loops and kept Pause/Cancel out of reach until all closed.
        box = getattr(self, "_transfer_error_box", None)
        try:
            if box is not None and box.isVisible():
                count = int(box.property("failures") or 1) + 1
                box.setProperty("failures", count)
                box.setText(f"{count} transfers failed. Latest:")
                box.setInformativeText(msg)
                return
        except RuntimeError:
            pass    # the previous box was deleted on close
        box = QMessageBox(QMessageBox.Icon.Critical, "Transfer failed", msg,
                          QMessageBox.StandardButton.Ok, self)
        box.setProperty("failures", 1)
        box.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        self._transfer_error_box = box
        box.open()

    def _download_target(self, entry):
        """The local path an entry writes to — a file, or a folder's root."""
        key, local_name, _size, folder_path = entry
        if local_name:
            return local_name
        return os.path.join(
            folder_path, os.path.basename(str(key).rstrip("/")))

    def _folder_download_conflicts(self, folder_entries):
        """
        Local roots whose contents a folder download would overwrite.

        Reported per folder rather than per file: a folder is one job entry,
        so Skip can only drop the whole folder. Returns a set, or None if the
        scan failed or was cancelled and the caller should abort.
        """
        # Whatever an earlier check left behind is not this download's.
        self._folder_listings = {}
        if not folder_entries:
            return set()
        clone = self.data_model.clone_for_worker()
        listings = {}

        def _scan(_w):
            hits = set()
            for entry in folder_entries:
                key, _local, _size, folder_path = entry
                listed = list(clone.get_keys(prefix_of(key)))
                # Kept only when it is the very listing the worker would
                # make: the worker lists the row's key as written.
                if prefix_of(key) == key:
                    listings[tuple(entry)] = listed
                plan = plan_prefix_download(key, folder_path, listed)
                if any(os.path.exists(path) for _k, path, _s in plan.files):
                    hits.add(plan.base_dir)
            return hits

        result, exc = self._run_with_progress("Checking local folder…", _scan)
        if exc is None and result is not None:
            # Only a scan that ran to the end: a failed or cancelled one
            # leaves listings that stop part-way through a folder.
            self._folder_listings = listings
        if exc is not None:
            if QMessageBox.question(
                self, "Checking local folder",
                f"Could not check the destination for existing files:\n{exc}\n\n"
                "Continue anyway (existing files would be overwritten)?",
            ) != QMessageBox.StandardButton.Yes:
                return None
            return set()
        if result is None:
            return None  # cancelled
        return set(result)

    def _take_folder_listings(self, job) -> dict:
        """
        ``{row_index: [(key, size), ...]}`` for the folder rows of *job* that
        the overwrite check just listed -- the worker's ``prelisted``.

        The check has to list every folder to learn what it would write, and
        the download then listed each one again: two LISTs per thousand
        objects where one answers both. The listing is as old as the
        confirmation dialog it fed and is used by the first run only.
        Taken, not read: nothing may hand the same listing to a later job.
        """
        listings = self.__dict__.pop("_folder_listings", None) or {}
        if not listings:
            return {}
        return {index: listings[tuple(row)]
                for index, row in enumerate(job)
                if tuple(row) in listings}

    def _destination_conflicts(self, dst_keys, dst_bucket=None, dest_model=None):
        """
        Which of dst_keys already exist. Uses one listing per destination
        prefix (not a HEAD per key) on a worker thread.

        Returns a set, or None if the lookup failed/was cancelled and the
        caller should abort.
        """
        keys = [k for k in dst_keys if k]
        if not keys:
            return set()
        # A cross-profile paste writes through the other profile's model, so
        # the check has to be made on that connection, not the open one.
        clone = (dest_model or self.data_model).clone_for_worker()
        # Compared against the clone's own bucket, not the open one, so a
        # cross-profile destination is judged on the connection it will
        # actually be listed through. Same bucket: the binding it already
        # carries is the right one and is left alone.
        if dst_bucket and dst_bucket != (clone.bucket or ""):
            # Back to the profile root, as _worker_model_for does: the clone
            # carries the open bucket's endpoint, which may be a virtual host
            # of THAT bucket, and listing through it answered for the wrong
            # bucket -- "nothing exists there" -- and the copy overwrote.
            clone.bucket = dst_bucket
            clone.endpoint_url = clone.profile_endpoint_url
            clone.use_path = clone.profile_use_path
            clone.region_name = clone.profile_region
            clone._client = None

        def _scan(_w):
            return clone.existing_keys(keys)

        result, exc = self._run_with_progress("Checking destination…", _scan)
        if exc is not None:
            if QMessageBox.question(
                self, "Checking destination",
                f"Could not check the destination for existing objects:\n{exc}\n\n"
                "Continue anyway (existing objects would be overwritten)?",
            ) != QMessageBox.StandardButton.Yes:
                return None
            return set()
        if result is None:
            return None  # cancelled
        return set(result)

    def build_problem_report(self, log_lines=200) -> str:
        """
        Everything worth attaching to a bug report, in one place.

        Assembled rather than asked for: nobody reconstructs a Qt plugin list
        and the last failure's request id from memory.
        """
        sections = [
            diagnostics.format_report(diagnostics.collect(
                self.current_dir, version=__VERSION__,
                model=self.data_model, profile_name=self.profile_name)),
        ]
        failures = [entry for entry in self._queue_entries.values()
                    if entry.status == "error" and entry.error_details]
        if failures:
            latest = max(failures, key=lambda entry: entry.entry_id)
            sections.append(
                "== Last failure ==\n"
                f"{latest.method}: {latest.label}\n{latest.error_details}")
        # What the log timer has not shown yet belongs in the report too.
        self.flush_log()
        tail = self.log_file.tail(log_lines)
        if not tail:
            tail = "\n".join(
                self.logview.toPlainText().splitlines()[-log_lines:])
        sections.append(f"== Log (last {log_lines} lines) ==\n{tail}")
        return "\n\n".join(sections)

    def show_failure_details(self, entry_id):
        """
        What the service actually said about a failed job.

        The log only ever kept ``str(exc)``, so a report of "it failed" could
        never be traced back to a request on the provider's side.
        """
        entry = self._queue_entries.get(int(entry_id))
        if entry is None:
            return
        text = entry.error_details or entry.error or "No details were recorded."
        header = f"{entry.method}: {entry.label}"
        box = QMessageBox(self)
        box.setWindowTitle("Failure details")
        box.setIcon(QMessageBox.Icon.Warning)
        box.setText(header)
        box.setDetailedText(text)
        copy_btn = box.addButton("Copy", QMessageBox.ButtonRole.ActionRole)
        box.addButton(QMessageBox.StandardButton.Close)
        box.exec()
        if box.clickedButton() is copy_btn:
            QApplication.clipboard().setText(f"{header}\n{text}")
            self.statusBar().showMessage("Failure details copied", 3000)

    def _credentials_ok_for_transfer(self) -> bool:
        """
        Guard the queue against credentials that will not outlive the job.

        A transfer that dies half way through an expired session leaves parts
        on the server and a confusing error, so this offers the refresh first.
        """
        state, label = self.credential_state()
        if state in ("none", "ok") or self.credentials_renew_themselves():
            return True
        if self.can_refresh_credentials():
            question = (
                f"This profile's credentials {label or 'have expired'}. "
                "Refresh them before starting?")
            answer = QMessageBox.question(
                self, "Credentials", question,
                QMessageBox.StandardButton.Yes
                | QMessageBox.StandardButton.No
                | QMessageBox.StandardButton.Cancel)
            if answer == QMessageBox.StandardButton.Cancel:
                return False
            if answer == QMessageBox.StandardButton.Yes:
                return self.refresh_credentials()
            return True
        if state == "expired":
            answer = QMessageBox.question(
                self, "Credentials",
                "This profile's credentials have expired and cannot be "
                "refreshed from here. Start anyway?",
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No)
            return answer == QMessageBox.StandardButton.Yes
        self.log(f"warning: credentials {label}")
        return True
