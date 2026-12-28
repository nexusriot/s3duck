"""Editing every object of a selection: metadata, ACLs, legal holds and
retention, and offering S3 Batch Operations for very large ones.
"""

import threading
from dataclasses import dataclass, field

from PyQt6.QtWidgets import QDialog, QMessageBox

from core.batch_offer import (
    BATCH_OFFER_THRESHOLD, offer_text, prefix_is_expressible,
)
from core.bulk_edit import describe_metadata_edit, is_archived
from core.naming import _human_bytes
from core.retention import COMPLIANCE
from ui.dialogs.bulk_edit import (
    BulkAclDialog, BulkLegalHoldDialog, BulkMetadataDialog,
    BulkRetentionDialog,
)
from ui.dialogs.typed_confirm import TypedConfirmDialog


@dataclass
class BulkScope:
    """A selection that has been counted."""
    items: list
    # {row index: [(key, size, class), ...]} of its folders: the listing the
    # count was made from, handed on so the job does not make it again.
    listings: dict = field(default_factory=dict)
    objects: int = 0
    bytes: int = 0
    archived: int = 0

    def describe(self) -> str:
        folders = len(self.listings)
        text = f"{self.objects:,} object(s)"
        if self.bytes:
            text += f", {_human_bytes(self.bytes)}"
        if folders:
            text += f", including everything under {folders} folder(s)"
        return text


class BulkEditWindowMixin:
    """Editing every object of a selection."""

    def _scan_folders(self, title, items, limit=None):
        """
        ``({index: rows}, {indexes cut short})`` for the folders of *items*,
        or None when cancelled. Raises what the listing raised.
        """
        clone = self.data_model.clone_for_worker()
        cancel = threading.Event()

        def _scan(_w):
            listings, partial = {}, set()
            for index, (_name, key, is_folder) in enumerate(items):
                if not is_folder:
                    continue
                rows, complete = clone.scan_up_to(
                    key, limit=limit, cancel_event=cancel)
                if complete:
                    listings[index] = rows
                else:
                    partial.add(index)
            return listings, partial

        result, exc = self._run_with_progress(title, _scan)
        if exc is not None:
            raise exc
        if result is None:
            cancel.set()
        return result

    def _bulk_scope(self, items, title):
        """The selection, counted -- or None when there is nothing to do."""
        if self.in_bucket_list_mode():
            return None
        if self.is_read_only():
            self.statusBar().showMessage("Profile is read-only", 2000)
            return None
        classes, sizes = {}, {}
        if items is None:
            classes = self._selected_storage_classes()
            sizes = self._selected_sizes()
            items = self._collect_selected_targets()
        items = list(items)
        if not items:
            self.statusBar().showMessage("Select object(s) first", 2000)
            return None
        scope = BulkScope(items)
        if any(is_folder for _n, _k, is_folder in items):
            try:
                scanned = self._scan_folders("Counting objects…", items)
            except Exception as exc:
                QMessageBox.warning(self, title,
                                    f"Could not list the selection:\n{exc}")
                return None
            if scanned is None:
                return None
            scope.listings = scanned[0]
        for index, (_name, key, is_folder) in enumerate(items):
            rows = (scope.listings.get(index, []) if is_folder else
                    [(key, sizes.get(key, 0), classes.get(key, ""))])
            for k, size, storage_class in rows:
                if k.endswith("/"):
                    continue
                scope.objects += 1
                scope.bytes += int(size or 0)
                scope.archived += is_archived(storage_class)
        if not scope.objects:
            self.statusBar().showMessage("No objects in the selection", 3000)
            return None
        return scope

    def _queue_bulk(self, method, scope, *args, need_refresh=False):
        job = [(key, is_folder, *args) for _n, key, is_folder in scope.items]
        entry = self.assign_thread_operation(
            method, job, need_refresh=need_refresh, prelisted=scope.listings)
        if entry is not None:
            self.statusBar().showMessage(
                f"Queued: {entry.label} ({scope.describe()})", 4000)
        return entry

    def bulk_metadata(self, items=None):
        """Set or remove headers and user metadata across the selection."""
        scope = self._bulk_scope(items, "Edit metadata")
        if scope is None:
            return None
        dlg = BulkMetadataDialog(self, scope.describe(), scope.archived)
        if dlg.exec() != QDialog.DialogCode.Accepted or not dlg.edit():
            return None
        edit = dlg.edit()
        self.log("metadata edit: "
                 + describe_metadata_edit(edit).replace("\n", "; "))
        # A rewrite changes the listed date, so the listing is read again.
        return self._queue_bulk("set_metadata", scope, edit,
                                need_refresh=True)

    def bulk_acl(self, items=None):
        """Put one canned ACL on every object of the selection."""
        scope = self._bulk_scope(items, "Set ACL")
        if scope is None:
            return None
        dlg = BulkAclDialog(self, scope.describe())
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return None
        return self._queue_bulk("set_acl", scope, dlg.acl())

    def bulk_legal_hold(self, items=None):
        """Place or release a legal hold on every object of the selection."""
        scope = self._bulk_scope(items, "Legal hold")
        if scope is None:
            return None
        dlg = BulkLegalHoldDialog(self, scope.describe())
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return None
        return self._queue_bulk("set_legal_hold", scope, dlg.on())

    def bulk_retention(self, items=None):
        """Lock every object of the selection until a date."""
        scope = self._bulk_scope(items, "Retention")
        if scope is None:
            return None
        dlg = BulkRetentionDialog(self, scope.describe())
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return None
        mode, until, bypass = dlg.chosen()
        if mode == COMPLIANCE:
            confirm = TypedConfirmDialog(
                self, "COMPLIANCE retention",
                f"{scope.describe()} will be locked until "
                f"{until:%Y-%m-%d %H:%M} UTC.\n\nUntil then nobody can "
                "delete these object versions or shorten the lock: not you, "
                "not the account root, not AWS Support. This cannot be "
                "undone.", COMPLIANCE, "Lock the objects")
            if confirm.exec() != QDialog.DialogCode.Accepted:
                return None
        return self._queue_bulk("set_retention", scope, mode,
                                until.isoformat(), bypass)

    def offer_batch(self, items, preset, warning=""):
        """
        Offer a batch job for each folder of *items* too large to do from
        here; ``(items, prelisted)`` left for the ordinary job, or None when
        the user backed out.

        *preset* fills in the batch dialog; None means no batch job does
        what was asked. Counting stops at the threshold, and a folder that
        turned out to be below it hands its listing to the ordinary job, so
        asking costs that job no request.
        """
        items = list(items)
        if preset is None or self.is_read_only() or not any(
                is_folder and prefix_is_expressible(key)
                for _n, key, is_folder in items):
            return items, {}
        if self.data_model.batch_unavailable_reason():
            return items, {}
        # Only folders a job could be made for are worth counting.
        asked = [(name, key, is_folder and prefix_is_expressible(key))
                 for name, key, is_folder in items]
        try:
            scanned = self._scan_folders(
                "Counting objects…", asked, limit=BATCH_OFFER_THRESHOLD)
        except Exception as exc:
            # The ordinary job lists for itself and reports its own errors.
            self.log(f"could not count the selection: {exc}")
            return items, {}
        if scanned is None:
            return None
        listings, large = scanned
        to_batch = []
        for index in sorted(large):
            choice = self._ask_batch(items[index][1], warning)
            if choice is None:
                return None
            if choice:
                to_batch.append(index)
        for index in to_batch:
            prefix = items[index][1]
            dlg = self.open_batch_job(dict(preset, prefix=prefix))
            if not getattr(dlg, "job_id", ""):
                self.log(f"no batch job was created for {prefix}; its "
                         "objects were not changed")
                self.statusBar().showMessage(
                    f"No batch job was created for {prefix}", 5000)
        rest, prelisted = [], {}
        for index, item in enumerate(items):
            if index in to_batch:
                continue
            if index in listings:
                prelisted[len(rest)] = listings[index]
            rest.append(item)
        return rest, prelisted

    def _ask_batch(self, prefix, warning):
        """True for a batch job, False for the ordinary one, None to stop."""
        box = QMessageBox(self)
        box.setIcon(QMessageBox.Icon.Question)
        box.setWindowTitle("Large selection")
        box.setText(offer_text(prefix, warning))
        batch = box.addButton("Batch job…", QMessageBox.ButtonRole.ActionRole)
        ordinary = box.addButton("Ordinary job",
                                 QMessageBox.ButtonRole.AcceptRole)
        box.addButton(QMessageBox.StandardButton.Cancel)
        box.setDefaultButton(ordinary)
        box.exec()
        clicked = box.clickedButton()
        if clicked is batch:
            return True
        return False if clicked is ordinary else None
