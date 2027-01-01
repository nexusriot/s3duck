"""Asking what a bucket holds, and showing the answer."""

import threading
import time
from PyQt6.QtCore import QModelIndex, QThread
from PyQt6.QtWidgets import QMessageBox
from core.usage_history import (
    REPORT, SCAN, history_dir, make_snapshot, save_snapshot,
)
from model import FSObjectType, TransferCancelled
from ui.constants import UP_ENTRY_LABEL
from ui.dialogs.usage import BucketUsageDialog, SizeExplorerDialog
from ui.dialogs.usage_history import UsageHistoryDialog
from utils import release_worker_on_finish
from workers.usage import UsageSourcesWorker, UsageWorker


class UsageMixin:
    """Asking what a bucket holds, and showing the answer."""

    def _show_bucket_usage_dialog(self, bucket_name: str, prefix: str = ""):
        if self._bucket_usage_dialog is None:
            self._bucket_usage_dialog = BucketUsageDialog(bucket_name, prefix, self)
            self._bucket_usage_dialog.cancel_requested.connect(
                self.cancel_bucket_usage)
            self._bucket_usage_dialog.scan_requested.connect(
                self.rescan_bucket_usage)
            self._bucket_usage_dialog.report_requested.connect(
                self.usage_from_report)
            self._bucket_usage_dialog.history_requested.connect(
                self.open_usage_history)
        self._bucket_usage_dialog.set_calculating(bucket_name, prefix)
        self._bucket_usage_dialog.show()
        self._bucket_usage_dialog.raise_()
        self._bucket_usage_dialog.activateWindow()

    def cancel_bucket_usage(self):
        """Stop the usage calculation that is running, if one is."""
        cancel = getattr(self, "_bucket_usage_cancel", None)
        if cancel is not None:
            cancel.set()

    def prefix_scan_stamp(self):
        """
        What a kept prefix scan is valid against: it changes whenever this
        window drops its cached listings, which is every time the app itself
        has changed what a bucket holds.
        """
        return getattr(self, "_listing_cache_generation", 0)

    def _usage_target_from_selection(self):
        """
        Returns (bucket_name, prefix_for_usage) according to container rules:

        Bucket list:
          - bucket row -> (bucket, "")

        Inside a bucket:
          - [..] at bucket root -> (bucket, "")
          - [..] inside folder -> (bucket, parent_prefix(current_folder))
          - folder selected -> (bucket, current_folder + folder + "/")
          - file selected -> (bucket, current_folder)
          - no/invalid selection -> (bucket, current_folder)
        """
        sel = self.listview.selectionModel()
        if sel is None:
            return "", ""

        if self.in_bucket_list_mode():
            ix = sel.currentIndex()
            if not ix.isValid():
                return "", ""
            primary_item, name, t = self.get_row_primary_item(ix)
            if primary_item is None or not name:
                return "", ""
            if name == UP_ENTRY_LABEL:
                return "", ""
            if t != FSObjectType.BUCKET:
                return "", ""
            return name, ""

        if not self.data_model.bucket:
            return "", ""

        cur_folder = (self.data_model.current_folder or "")

        ix = sel.currentIndex()
        if not ix.isValid():
            return self.data_model.bucket, cur_folder

        primary_item, name, t = self.get_row_primary_item(ix)
        if primary_item is None or not name:
            return self.data_model.bucket, cur_folder

        if name == UP_ENTRY_LABEL:
            if not cur_folder:
                return self.data_model.bucket, ""
            return self.data_model.bucket, cur_folder

        if t == FSObjectType.FOLDER:
            prefix = cur_folder + name + "/"
            return self.data_model.bucket, prefix

        return self.data_model.bucket, cur_folder

    def request_bucket_usage(self):
        bucket_name, prefix = self._usage_target_from_selection()
        if not bucket_name:
            self.statusBar().showMessage("Select a bucket first", 2000)
            return

        existing = getattr(self, "_bucket_usage_thread", None)
        if existing is not None:
            try:
                if existing.isRunning():
                    self.statusBar().showMessage("Usage calculation already running…", 2000)
                    return
            except Exception:
                pass
            # Drop the stale reference; the QThread is parented to self and
            # will deleteLater itself via its finished signal.
            self._bucket_usage_thread = None
            self._bucket_usage_worker = None

        self._show_bucket_usage_dialog(bucket_name, prefix)
        self._bucket_usage_dialog.reset_sources()
        self._usage_sources = {"origin": self._transfer_origin(),
                               "bucket": bucket_name, "prefix": prefix,
                               "report": None}
        if self.data_model.is_aws_endpoint():
            self._look_up_usage_sources(bucket_name, prefix)
        else:
            self._start_usage_scan(bucket_name, prefix)

    def rescan_bucket_usage(self):
        """Usage's own "Scan the bucket": list the target it is showing."""
        self._start_usage_from(None)

    def usage_from_report(self):
        """Usage's "Use inventory report": total the report it found."""
        report = getattr(self, "_usage_sources", {}).get("report")
        if report is not None:
            self._start_usage_from(report)

    def _start_usage_from(self, report):
        sources = getattr(self, "_usage_sources", None)
        if not sources or self._bucket_usage_thread is not None:
            return
        if sources["origin"] != self._transfer_origin():
            # The same bucket name there may be another account's.
            QMessageBox.information(
                self, "Bucket usage",
                "The window has switched to another profile or connection "
                "since this was opened. Ask for the usage again.")
            return
        self._show_bucket_usage_dialog(sources["bucket"], sources["prefix"])
        self._start_usage_scan(sources["bucket"], sources["prefix"], report)

    def _run_usage_worker(self, worker, cancel, then=None):
        """
        Run one usage worker on its own thread; *then* runs once it is gone.

        The thread is kept where closeEvent looks for it, and the Σ button is
        off for as long as it lives.
        """
        self.btnBucketUsage.setEnabled(False)
        self._bucket_usage_cancel = cancel
        t = QThread(self)
        worker.moveToThread(t)

        def _done():
            self._bucket_usage_thread = None
            self._bucket_usage_worker = None
            if getattr(self, "_bucket_usage_cancel", None) is cancel:
                self._bucket_usage_cancel = None
            if self._closing:
                return
            self.btnBucketUsage.setEnabled(True)
            if then is not None:
                then()

        worker.finished.connect(t.quit)
        release_worker_on_finish(t, worker)
        t.finished.connect(t.deleteLater)
        t.finished.connect(_done)
        t.started.connect(worker.run)
        self._bucket_usage_thread = t
        self._bucket_usage_worker = worker
        t.start()

    def _next_usage_token(self) -> int:
        self._bucket_usage_token = getattr(self, "_bucket_usage_token", 0) + 1
        return self._bucket_usage_token

    def _look_up_usage_sources(self, bucket_name, prefix):
        """
        On AWS, ask what is known without a listing before starting one.

        With an answer in hand the scan waits for the user to want it; with
        none it starts by itself, as it always has.
        """
        token = self._next_usage_token()
        self.statusBar().showMessage("Looking up bucket totals…", 2000)
        cancel = threading.Event()
        w = UsageSourcesWorker(self.data_model.clone_for_worker(),
                               bucket_name, prefix, cancel_event=cancel)
        state = {"figures": False, "scan": False, "note": ""}

        def current():
            return (not self._closing and token == self._bucket_usage_token
                    and self._bucket_usage_dialog is not None)

        def show_metrics(figures):
            if not current():
                return
            if isinstance(figures, Exception):
                self.log(f"bucket metrics for {bucket_name}: {figures}")
            elif figures:
                state["figures"] = True
                self._bucket_usage_dialog.set_metrics(
                    bucket_name, prefix, figures)

        def show_report(report, reason):
            if not current():
                return
            dialog = self._bucket_usage_dialog
            if isinstance(reason, TransferCancelled):
                if not state["figures"]:
                    dialog.set_cancelled(bucket_name, prefix)
                dialog.set_sources()
                return
            if reason:
                self.log(f"inventory report for {bucket_name}: {reason}")
            if report is None and not state["figures"]:
                state["scan"] = True
                return
            self._usage_sources["report"] = report
            if not state["figures"]:
                dialog.set_waiting()
            dialog.set_sources(
                self.data_model.report_age(report) if report else "")

        def scan_if_unanswered():
            if state["scan"] and current():
                self._start_usage_scan(bucket_name, prefix)

        w.metrics.connect(show_metrics)
        w.finished.connect(show_report)
        self._run_usage_worker(w, cancel, then=scan_if_unanswered)

    def _start_usage_scan(self, bucket_name, prefix, report=None):
        """Total *bucket_name* by listing it, or from an inventory report."""
        token = self._next_usage_token()
        self.statusBar().showMessage("Calculating usage…", 2000)
        cancel = threading.Event()
        w = UsageWorker(self.data_model.clone_for_worker(), bucket_name, prefix,
                        cancel_event=cancel, stamp=self.prefix_scan_stamp(),
                        report=report)
        endpoint = self.data_model.profile_endpoint_url
        source = ""
        if report is not None:
            source = (f"From the inventory report of "
                      f"{self.data_model.report_age(report)}: what the bucket "
                      "held then, not now.")

        def show_progress(count, total):
            if self._closing or token != self._bucket_usage_token:
                return
            if self._bucket_usage_dialog is not None:
                self._bucket_usage_dialog.set_progress(count, total)

        def apply_result(bname, pref, result):
            if self._closing or token != self._bucket_usage_token:
                return

            if isinstance(result, TransferCancelled):
                self.statusBar().showMessage("Usage cancelled", 2000)
                if self._bucket_usage_dialog is not None:
                    self._bucket_usage_dialog.set_cancelled(bname, pref)
                return

            if isinstance(result, Exception):
                self.statusBar().showMessage(f"Usage failed: {result}", 4000)
                if self._bucket_usage_dialog is not None:
                    self._bucket_usage_dialog.set_error(bname, pref, result)
                return

            total = int(result.get("total", 0) or 0)
            by_cat = dict(result.get("by_cat", {}) or {})
            by_top = dict(result.get("by_top", {}) or {})

            self.statusBar().showMessage("Usage calculated", 2000)
            self._remember_usage(endpoint, bname, pref, result, report)
            if self._bucket_usage_dialog is not None:
                self._bucket_usage_dialog.set_result(
                    bname, pref, total, by_cat, by_top,
                    count=int(result.get("count", 0) or 0),
                    by_class=dict(result.get("by_class", {}) or {}),
                    largest=list(result.get("largest", []) or []),
                    cost=result.get("cost"),
                    colder=list(result.get("colder", []) or []),
                    source=source,
                )

        w.progress.connect(show_progress)
        w.finished.connect(apply_result)
        self._run_usage_worker(w, cancel)

    def _on_current_changed_for_usage(self, current: QModelIndex, previous: QModelIndex):
        # enable/disable Σ based on whether we can compute a target
        try:
            b, _p = self._usage_target_from_selection()
            thread = getattr(self, "_bucket_usage_thread", None)
            self.btnBucketUsage.setEnabled(
                bool(b) and not self.transfers_active()
                and not (thread is not None and self._thread_is_running(thread)))
        except Exception:
            pass

        # Calculations are explicit: changing the highlighted row must never
        # start a recursive bucket scan, even with the usage window open.

    def _remember_usage(self, endpoint, bucket, prefix, result, report=None):
        """Add a finished count to the location's history. A report goes in
        under the day it describes. CloudWatch's totals are not kept: they
        include old versions, and next to a scan would read as growth."""
        directory = history_dir()
        if not directory:
            return
        if report and not report.get("when"):
            self.log("usage history: this report has no date, so not saved")
            return
        try:
            at = report["when"].timestamp() if report else time.time()
            save_snapshot(directory, endpoint, bucket, prefix, make_snapshot(
                at, REPORT if report else SCAN, result["total"],
                result["count"], result["folders"]))
        except Exception as exc:
            # The figures themselves are on the screen either way.
            self.log(f"usage history was not saved: {exc}")

    def open_usage_history(self, bucket=None, prefix=""):
        """Chart earlier counts of a location; starts none itself."""
        if bucket is None:
            bucket, prefix = self._usage_target_from_selection()
        UsageHistoryDialog(
            self, history_dir(), self.data_model.profile_endpoint_url,
            bucket, prefix).exec()

    def open_size_explorer(self):
        """Drill into the bucket by prefix, sized by what it holds."""
        if self.in_bucket_list_mode() or not self.data_model.bucket:
            self.statusBar().showMessage("Open a bucket first", 2000)
            return
        SizeExplorerDialog(self, self, self.data_model,
                           self.data_model.current_folder or "").exec()
