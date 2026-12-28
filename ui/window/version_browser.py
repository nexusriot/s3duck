"""Opening the versions browser and doing what its buttons ask for."""

import os

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QDialog, QFileDialog, QMessageBox

from core.naming import _human_bytes
from core.object_versions import (
    plan_restore, purge_job, purge_summary, state_text, version_file_name,
)
from model import safe_local_path
from ui.dialogs.typed_confirm import TypedConfirmDialog
from ui.dialogs.version_browser import VersionBrowserDialog

PURGE_WORD = "DELETE"


def purge_text(rows, versioning) -> str:
    """What a permanent delete of *rows* does, for the confirmation."""
    total = purge_summary(rows)
    lines = [
        f"Permanently delete {total['count']:,} item(s) of "
        f"{total['keys']:,} object(s): {total['versions']:,} version(s), "
        f"{_human_bytes(total['bytes'])}, and {total['markers']:,} delete "
        "marker(s).", ""]
    lines.extend(f"  {row['key']}  ({state_text(row)}, {row['version_id']})"
                 for row in rows[:8])
    if len(rows) > 8:
        lines.append(f"  … and {len(rows) - 8:,} more")
    lines.append("")
    if total["current"]:
        lines.append(
            f"{total['current']:,} of them are CURRENT objects. " + (
                "What is deleted here is gone; the newest older version, if "
                "any is left, becomes the object." if versioning else
                "This bucket has no versioning, so the objects themselves "
                "are deleted."))
    if total["current_markers"]:
        lines.append(
            f"Removing {total['current_markers']:,} current delete marker(s) "
            "brings those objects back if an older version is left.")
    lines.append("There is no undo and no trash for this.")
    return "\n".join(lines)


class VersionBrowserMixin:
    """The versions browser, and what its buttons ask the queue to do."""

    def open_version_browser(self, prefix=None):
        """Browse versions and deleted objects under the open folder."""
        if self.in_bucket_list_mode() or not self.data_model.bucket:
            self.statusBar().showMessage("Open a bucket first", 2000)
            return None
        if prefix is None:
            prefix = self.data_model.current_folder or ""
        dlg = VersionBrowserDialog(
            self, self.data_model.clone_for_worker(), prefix)
        dlg.origin = self._transfer_origin()
        browsers = self.__dict__.setdefault("_version_browsers", [])
        browsers.append(dlg)
        dlg.finished.connect(
            lambda _r: browsers.remove(dlg) if dlg in browsers else None)
        dlg.show()
        return dlg

    def close_version_browsers(self):
        for dlg in list(self.__dict__.get("_version_browsers", [])):
            dlg.close()

    def _version_job_refusal(self, dlg, writes=True) -> str:
        if dlg.origin != self._transfer_origin():
            # The queue runs on this window's connection. The same bucket and
            # key names there may be another account's.
            return ("The window has switched to another profile or connection "
                    "since this was opened. Close it and open it again.")
        if writes and self.is_read_only():
            return "This profile is read-only."
        return ""

    def _queue_versions(self, dlg, method, job, label, need_refresh=True):
        entry = self.assign_thread_operation(
            method, job, need_refresh=need_refresh,
            source_bucket=dlg.bucket, bucket=dlg.bucket, label=label)
        if entry is not None and need_refresh:
            def _finished(_entry):
                if not dlg.closed:
                    dlg.reload()
            entry.on_finished = _finished
        return entry

    def purge_version_rows(self, dlg, rows):
        """Delete exactly these versions and markers, for good."""
        if not rows:
            return None
        title = "Delete versions permanently"
        refusal = self._version_job_refusal(dlg)
        if refusal:
            QMessageBox.information(dlg, title, refusal)
            return None
        confirm = TypedConfirmDialog(
            dlg, title, purge_text(rows, dlg.versioning), PURGE_WORD,
            f"Delete {len(rows):,} permanently")
        if confirm.exec() != QDialog.DialogCode.Accepted:
            return None
        return self._queue_versions(
            dlg, "purge_versions", purge_job(rows),
            f"Permanently delete {len(rows):,} version(s)")

    def restore_version_rows(self, dlg, rows):
        """Make the chosen versions current, or lift the delete markers."""
        if not rows:
            return None
        title = "Restore versions"
        refusal = self._version_job_refusal(dlg)
        if refusal:
            QMessageBox.information(dlg, title, refusal)
            return None
        job, problems = plan_restore(rows, dlg.rows, dlg.more_after)
        skipped = ""
        if problems:
            skipped = "Left out:\n" + "\n".join(problems[:10])
            if len(problems) > 10:
                skipped += f"\n… and {len(problems) - 10} more"
        if not job:
            QMessageBox.information(dlg, title,
                                    skipped or "Nothing to restore.")
            return None
        copied = sum(1 for row in job if row[1] == "restore")
        lifted = len({row[0] for row in job if row[1] == "unmark"})
        parts = []
        if copied:
            parts.append(f"{copied:,} older version(s) will be copied on top "
                         "as the new current version")
        if lifted:
            parts.append(f"{lifted:,} deleted object(s) will come back by "
                         "removing their delete markers")
        text = "; ".join(parts) + "."
        if skipped:
            text += f"\n\n{skipped}"
        if QMessageBox.question(
                dlg, title, f"{text}\n\nGo on?",
        ) != QMessageBox.StandardButton.Yes:
            return None
        return self._queue_versions(
            dlg, "restore_versions", job,
            f"Restore {copied + lifted:,} object version(s)")

    def download_version_rows(self, dlg, rows):
        """Save the chosen versions under names that tell them apart."""
        rows = [r for r in rows if not r["is_delete_marker"]
                and not r["key"].endswith("/")]
        if not rows:
            return None
        title = "Download versions"
        refusal = self._version_job_refusal(dlg, writes=False)
        if refusal:
            QMessageBox.information(dlg, title, refusal)
            return None
        if len(rows) == 1:
            row = rows[0]
            path, _ = QFileDialog.getSaveFileName(
                dlg, "Save version as", version_file_name(row))
            if not path:
                return None
            job = [(row["key"], row["version_id"], path, row["size"])]
        else:
            folder = QFileDialog.getExistingDirectory(dlg, "Select Folder")
            if not folder:
                return None
            job, unsafe, taken = [], [], set()
            for row in rows:
                below = os.path.dirname(row["key"][len(dlg.prefix):])
                name = version_file_name(row)
                local = safe_local_path(
                    folder, f"{below}/{name}" if below else name)
                if not local or os.path.normcase(local) in taken:
                    unsafe.append(f"{row['key']} ({row['version_id']})")
                    continue
                taken.add(os.path.normcase(local))
                job.append((row["key"], row["version_id"], local, row["size"]))
            if unsafe:
                QMessageBox.warning(
                    dlg, title,
                    f"{len(unsafe)} version(s) are left out because they "
                    "have no safe or unique local name:\n\n"
                    + "\n".join(unsafe[:10]))
            conflicts = {row[2] for row in job if os.path.exists(row[2])}
            job = self._resolve_overwrites(
                job, conflicts, what="file", index_of=lambda row: row[2])
            if not job:
                return None
        return self._queue_versions(
            dlg, "download_versions", job,
            f"Download {len(job):,} version(s)", need_refresh=False)

    def show_version_properties(self, dlg, rows):
        """What S3 stores with one version."""
        if len(rows) != 1:
            return None
        row = rows[0]
        lines = [f"Key: {row['key']}", f"Version ID: {row['version_id']}",
                 f"State: {state_text(row)}",
                 f"Modified: {row['last_modified'] or ''}"]
        if not row["is_delete_marker"]:
            clone = dlg._worker_model()
            head, exc = self._run_with_progress(
                "Reading the version…",
                lambda _w: clone.version_properties(
                    row["key"], row["version_id"]))
            if head is None and exc is None:
                return None
            lines.append(f"Size: {_human_bytes(row['size'])} "
                         f"({row['size']:,} bytes)")
            lines.append(f"Storage class: {row['storage_class']}")
            if exc is not None:
                lines.append(f"\nThe rest could not be read: {exc}")
            else:
                for field in ("ETag", "ContentType", "CacheControl",
                              "ContentDisposition", "ContentEncoding",
                              "ContentLanguage", "Expires",
                              "ServerSideEncryption", "SSEKMSKeyId",
                              "Restore", "ObjectLockMode",
                              "ObjectLockRetainUntilDate",
                              "ObjectLockLegalHoldStatus"):
                    if head.get(field):
                        lines.append(f"{field}: {head[field]}")
                for name, value in (head.get("Metadata") or {}).items():
                    lines.append(f"x-amz-meta-{name}: {value}")
        box = QMessageBox(QMessageBox.Icon.Information, "Version properties",
                          "\n".join(lines), QMessageBox.StandardButton.Ok, dlg)
        # Metadata is written by whoever uploaded the object.
        box.setTextFormat(Qt.TextFormat.PlainText)
        box.exec()
        return lines
