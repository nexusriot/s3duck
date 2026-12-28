"""Uploading or downloading only the files of a folder that pass a filter.

The filter is applied here, before the job is queued, and the queue gets
explicit rows. So a pause, a restart or a re-run from history cannot lose it,
and the overwrite check asks only about files that will really be written.
"""

import os
import threading

from PyQt6.QtWidgets import QDialog, QFileDialog, QMessageBox

from core.errors import TransferCancelled
from core.naming import _human_bytes
from core.transfer_jobs import _build_upload_job_for_path
from model import plan_prefix_download, safe_local_path
from ui.dialogs.transfer_filter import TransferFilterDialog
from ui.widgets.listing import MODIFIED_COLUMN, SORT_KEY_ROLE


def filter_upload_rows(rows, root, passes) -> tuple:
    """
    ``(kept, bytes, total)`` of upload rows under *root*. Folder markers are
    dropped: a folder nothing passed in would appear in S3 all the same.
    """
    kept, size_kept, total = [], 0, 0
    for key, local in rows:
        if local is None:
            continue
        total += 1
        try:
            stat = os.stat(local)
        except OSError:
            continue
        rel = os.path.relpath(local, root).replace(os.sep, "/")
        if passes(rel, stat.st_size, stat.st_mtime):
            kept.append((key, local))
            size_kept += stat.st_size
    return kept, size_kept, total


class FilteredTransferMixin:
    """Uploads and downloads of only what passes a filter."""

    def _ask_filter(self, title):
        dlg = TransferFilterDialog(self, title)
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return None
        return dlg.filter()

    def _confirm_filtered(self, title, verb, count, total, size) -> bool:
        if not count:
            QMessageBox.information(
                self, title, f"None of the {total:,} file(s) pass the filter.")
            return False
        return QMessageBox.question(
            self, title,
            f"{count:,} of {total:,} file(s) pass the filter, "
            f"{_human_bytes(size)}.\n\n{verb} them?",
        ) == QMessageBox.StandardButton.Yes

    def _filter_scan(self, title, fn):
        """``fn(cancel_event)`` off the GUI thread; None when it ended early."""
        cancel = threading.Event()
        result, exc = self._run_with_progress(
            "Applying the filter…", lambda _w: fn(cancel))
        if exc is not None:
            QMessageBox.warning(self, title, f"Could not list the files:\n{exc}")
            return None
        if result is None:
            cancel.set()
        return result

    def upload_folder_filtered(self, folder=None):
        """Upload the files of a local folder that pass a filter."""
        title = "Upload folder with filter"
        if self.in_bucket_list_mode():
            self.statusBar().showMessage("Open a bucket first", 2000)
            return None
        if self.is_read_only():
            self.statusBar().showMessage("Profile is read-only", 2000)
            return None
        # Read before the dialogs: the prefix the user was looking at.
        bucket = self.data_model.bucket
        dest = folder if isinstance(folder, str) else \
            self.data_model.current_folder
        path = QFileDialog.getExistingDirectory(self, "Select folder to upload")
        if not path:
            return None
        wanted = self._ask_filter(title)
        if wanted is None:
            return None
        root = os.path.normpath(path)

        def _scan(cancel):
            passes = wanted.matcher()

            def _rows():
                for row in _build_upload_job_for_path(path, dest):
                    if cancel.is_set():
                        raise TransferCancelled("cancelled")
                    yield row

            return filter_upload_rows(_rows(), root, passes)

        found = self._filter_scan(title, _scan)
        if found is None:
            return None
        job, size, total = found
        if not self._confirm_filtered(title, "Upload", len(job), total, size):
            return None
        if self.data_model.bucket != bucket:
            self.statusBar().showMessage("The bucket changed; not uploaded",
                                         4000)
            return None
        job, if_none_match = self._guard_upload(job)
        if not job:
            return None
        return self.assign_thread_operation("upload", job,
                                            if_none_match=if_none_match)

    def _row_epoch(self, index):
        """The Modified time of a listing row in epoch seconds, or None."""
        source = self.proxy.mapToSource(index)
        model = source.model()
        cell = model.itemFromIndex(model.index(source.row(), MODIFIED_COLUMN))
        key = cell.data(SORT_KEY_ROLE) if cell is not None else None
        return (key[1] or None) if key and len(key) > 2 else None

    def download_filtered(self):
        """Download the files of the selection that pass a filter."""
        title = "Download with filter"
        if self.in_bucket_list_mode():
            return None
        # Read before the dialogs, as download() does: a refresh landing
        # behind them would change the selection.
        picked = [(key, name, is_folder, getattr(item, "size", None),
                   None if is_folder else self._row_epoch(ix))
                  for ix, item, name, key, is_folder
                  in self._selected_row_items()]
        if not picked:
            self.statusBar().showMessage("Select what to download first", 2000)
            return None
        bucket = self.data_model.bucket
        clone = self.data_model.clone_for_worker()
        folder_path = QFileDialog.getExistingDirectory(self, "Select Folder")
        if not folder_path:
            return None
        wanted = self._ask_filter(title)
        if wanted is None:
            return None

        def _scan(cancel):
            passes = wanted.matcher()
            job, unsafe, total = [], [], 0
            for key, name, is_folder, size, epoch in picked:
                if not is_folder:
                    total += 1
                    if not passes(name, size, epoch):
                        continue
                    local = safe_local_path(folder_path, name)
                    if local:
                        job.append((key, local, size, folder_path))
                    else:
                        unsafe.append(key)
                    continue
                entries = []
                for k, k_size, _class, _etag, modified in clone.scan_prefix(
                        key, cancel_event=cancel):
                    if k.endswith("/"):
                        continue
                    total += 1
                    mtime = modified.timestamp() if modified else None
                    if passes(k[len(key):], k_size, mtime):
                        entries.append((k, k_size))
                plan = plan_prefix_download(key, folder_path, entries)
                job.extend((k, local, k_size, folder_path)
                           for k, local, k_size in plan.files)
                unsafe.extend(plan.unsafe)
            taken = {row[1] for row in job if os.path.exists(row[1])}
            return job, unsafe, total, taken

        found = self._filter_scan(title, _scan)
        if found is None:
            return None
        job, unsafe, total, taken = found
        if unsafe:
            QMessageBox.warning(
                self, title,
                f"{len(unsafe)} object(s) are left out because their key "
                "cannot be a local file here:\n\n" + "\n".join(unsafe[:10]))
        if not self._confirm_filtered(
                title, "Download", len(job), total,
                sum(int(row[2] or 0) for row in job)):
            return None
        job = self._resolve_overwrites(
            job, taken, what="file", index_of=lambda row: row[1])
        if not job:
            return None
        return self.assign_thread_operation(
            "download", job, need_refresh=False, source_bucket=bucket,
            bucket=bucket)
