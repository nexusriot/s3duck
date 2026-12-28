"""Keeping a CloudFront distribution in step with what the queue changes."""

import threading
import time

from PyQt6.QtCore import QObject, QTimer, pyqtSignal
from PyQt6.QtWidgets import QDialog, QMessageBox

from core.cdn import changed_keys
from ui.dialogs.cdn import CdnInvalidateDialog


class _CdnReports(QObject):
    """Carries a background thread's outcome to the window's log."""

    line = pyqtSignal(str)

    def report(self, text):
        try:
            self.line.emit(text)
        except RuntimeError:
            # The window went away first.
            pass


class CdnWindowMixin:
    """CloudFront invalidations after a job, and by hand."""

    # Jobs that end close together are cleared with one invalidation; a
    # steady stream of them still gets one at least this often.
    CDN_SETTLE_MS = 3000
    CDN_LONGEST_WAIT_SEC = 30

    def cdn_after_job(self, entry):
        """Queue the invalidation of what a finished job changed."""
        job = entry.full_job or entry.job
        here = entry.source_model or self.data_model
        bucket = entry.source_bucket or entry.bucket or ""
        self.cdn_changed(here, changed_keys(entry.method, job, bucket))
        there = entry.dest_model
        if there is not None:
            self.cdn_changed(there, [
                (there.bucket, key, is_prefix) for _bucket, key, is_prefix
                in changed_keys(entry.method, job, bucket,
                                cross_profile=True)])

    def cdn_changed(self, model, changes):
        """
        Have *changes* (``core.cdn.changed_keys`` rows) cleared soon.

        Never in the way of the change itself: whatever goes wrong here is a
        line in the log.
        """
        if not changes or not getattr(model, "cdn_distribution", ""):
            return
        pending = self.__dict__.setdefault("_cdn_pending", {})
        where = (model.cdn_distribution, model.cdn_path_map,
                 model.credential_identity)
        if where not in pending:
            pending[where] = (model.clone_for_worker(), [], time.monotonic())
        _model, rows, since = pending[where]
        rows.extend(changes)
        timer = self.__dict__.get("_cdn_timer")
        if timer is None:
            timer = self._cdn_timer = QTimer(self)
            timer.setSingleShot(True)
            timer.timeout.connect(self.flush_cdn)
        if (not timer.isActive()
                or time.monotonic() - since < self.CDN_LONGEST_WAIT_SEC):
            timer.start(self.CDN_SETTLE_MS)

    def flush_cdn(self):
        """Send what is waiting, one invalidation per distribution."""
        pending, self._cdn_pending = self.__dict__.get("_cdn_pending", {}), {}
        timer = self.__dict__.get("_cdn_timer")
        if timer is not None:
            timer.stop()
        for model, changes, _since in pending.values():
            try:
                paths = model.cdn_paths(changes)
            except ValueError as exc:
                self.log(f"CDN: {exc}")
                continue
            if paths:
                self._send_invalidation(model, paths)

    def _send_invalidation(self, model, paths):
        reports = self.__dict__.get("_cdn_reports")
        if reports is None:
            reports = self._cdn_reports = _CdnReports(self)
            reports.line.connect(self.log)
        shown = ", ".join(paths[:3]) + (", …" if len(paths) > 3 else "")

        def send():
            try:
                ident = model.invalidate_cdn(paths)
            except Exception as exc:
                reports.report(
                    f"CDN: {model.cdn_distribution} was not invalidated "
                    f"({shown}): {exc}")
            else:
                reports.report(
                    f"CDN: invalidating {len(paths)} path(s) on "
                    f"{model.cdn_distribution}: {shown} ({ident})")

        # Not a daemon: closing the window right after an upload must not
        # leave the old file in the cache for a day.
        thread = threading.Thread(target=send, name="cdn-invalidation")
        self._cdn_thread = thread
        thread.start()

    def invalidate_cdn_ui(self):
        """Clear the selection, or the open folder, out of the CDN cache."""
        title = "Invalidate CDN cache"
        if self.is_read_only():
            self.statusBar().showMessage("Read-only profile", 3000)
            return
        if self.in_bucket_list_mode() or not self.data_model.bucket:
            self.statusBar().showMessage("Open a bucket first", 2000)
            return
        reason = self.data_model.cdn_unavailable_reason()
        if reason:
            QMessageBox.information(self, title, reason)
            return
        bucket = self.data_model.bucket
        changes = [(bucket, key, bool(is_folder)) for _name, key, is_folder
                   in self._collect_selected_targets()]
        if not changes:
            changes = [(bucket, self.data_model.current_folder or "", True)]
        paths = self.data_model.cdn_paths(changes)
        if not paths:
            QMessageBox.information(
                self, title, "The profile's CloudFront path map does not "
                "cover the selection, so the distribution does not serve it.")
            return
        dialog = CdnInvalidateDialog(
            self, self.data_model.cdn_distribution, paths)
        if dialog.exec() != QDialog.DialogCode.Accepted:
            return
        self._send_invalidation(
            self.data_model.clone_for_worker(), dialog.paths())
