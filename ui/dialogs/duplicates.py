"""Finding objects that hold the same bytes, and choosing what to drop.
"""

import threading
from PyQt6.QtCore import QThread, Qt
from PyQt6.QtWidgets import (
    QAbstractItemView, QCheckBox, QComboBox, QDialog, QHBoxLayout, QLabel,
    QLineEdit, QMessageBox, QPushButton, QTreeWidget, QTreeWidgetItem,
    QVBoxLayout,
)
from core.dedup import (
    find_duplicate_groups, select_redundant_keys, summarize_duplicate_groups,
)
from core.naming import _human_bytes
from core.report_source import DUPLICATE_FIELDS, settle_stale_selection
from model import Model as DataModel, TransferCancelled, run_parallel
from ui.dialogs.report_source import choose_inventory_report
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
)


class DuplicateFinderDialog(DialogDismissMixin, QDialog):
    """
    Find objects holding the same content and delete the redundant copies.

    Grouping uses size + ETag, which ListObjectsV2 already returns, so a scan
    costs no more than a listing. Groups whose ETags cannot settle the question
    are shown separately and are never auto-selected.
    """

    SIZE_UNITS = (("B", 1), ("KB", 1024), ("MB", 1024 ** 2), ("GB", 1024 ** 3))
    # GetObjectAttributes calls in flight while confirming candidates.
    CONFIRM_WORKERS = 12

    def __init__(self, parent, main_window, model, prefix):
        super().__init__(parent)
        self._mw = main_window
        self._model = model
        self._prefix = prefix or ""
        self._groups = []
        self._thread = None
        self._worker = None
        self._cancel = None
        # The inventory report the groups came from, or None for a live scan,
        # and what it said of each grouped object: {key: (size, etag)}.
        self._report = None
        self._reported = {}

        self.setWindowTitle(f"Find duplicates — {model.bucket}/{self._prefix}")
        self.resize(900, 600)

        self._scope = QCheckBox(
            f"Search the whole bucket (not just {self._prefix or '/'})")
        self._scope.setEnabled(bool(self._prefix))

        self._min_size = QLineEdit("1")
        self._min_size.setMaximumWidth(90)
        self._min_unit = QComboBox()
        for label, factor in self.SIZE_UNITS:
            self._min_unit.addItem(label, factor)
        self._min_unit.setCurrentIndex(2)  # MB — tiny files are mostly noise

        self._btn_scan = QPushButton("Scan")
        self._btn_scan.clicked.connect(lambda: self._scan())
        self._btn_report = QPushButton("From inventory report…")
        self._btn_report.setToolTip(
            "Look for duplicates in the latest S3 Inventory report instead "
            "of listing the bucket; whatever is deleted is checked live first")
        self._btn_report.clicked.connect(lambda: self.scan_report())

        top = QHBoxLayout()
        top.addWidget(QLabel("Ignore files smaller than"))
        top.addWidget(self._min_size)
        top.addWidget(self._min_unit)
        top.addStretch(1)
        top.addWidget(self._btn_report)
        top.addWidget(self._btn_scan)

        self._info = QLabel("Scan to look for duplicate objects.")
        self._info.setWordWrap(True)

        self._tree = QTreeWidget()
        self._tree.setHeaderLabels(["Object", "Size", "Modified", "ETag"])
        self._tree.setColumnWidth(0, 420)
        self._tree.setSelectionMode(
            QAbstractItemView.SelectionMode.ExtendedSelection)
        self._tree.itemChanged.connect(self._on_item_changed)

        self._btn_keep_newest = QPushButton("Select all but newest")
        self._btn_keep_oldest = QPushButton("Select all but oldest")
        self._btn_confirm = QPushButton("Confirm candidates")
        self._btn_confirm.setToolTip(
            "Ask the service for each candidate's stored digest — settles a "
            "group without downloading either copy, where the backend "
            "supports it")
        self._btn_confirm.clicked.connect(self._confirm_candidates)
        self._btn_clear = QPushButton("Clear selection")
        self._btn_delete = QPushButton("Delete selected…")
        close_btn = QPushButton("Close")
        self._btn_keep_newest.clicked.connect(
            lambda: self._auto_select("newest"))
        self._btn_keep_oldest.clicked.connect(
            lambda: self._auto_select("oldest"))
        self._btn_clear.clicked.connect(self._clear_selection)
        self._btn_delete.clicked.connect(self._delete_selected)
        close_btn.clicked.connect(self.reject)

        row = QHBoxLayout()
        row.addWidget(self._btn_keep_newest)
        row.addWidget(self._btn_keep_oldest)
        row.addWidget(self._btn_confirm)
        row.addWidget(self._btn_clear)
        row.addStretch(1)
        row.addWidget(self._btn_delete)
        row.addWidget(close_btn)

        lay = QVBoxLayout(self)
        lay.addLayout(top)
        lay.addWidget(self._scope)
        lay.addWidget(self._info)
        lay.addWidget(self._tree, 1)
        lay.addLayout(row)

        self._update_buttons()

    def stop_threads(self):
        if self._cancel is not None:
            self._cancel.set()
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)

    def unconfirmed_groups(self) -> list:
        return [group for group in self._groups if not group.get("confirmed")]

    @staticmethod
    def confirm_groups(model, groups, cancel_event=None) -> list:
        """
        Settle each candidate group from stored digests alone.

        Returns the verdicts in the same order: "same" (a real duplicate),
        "different" (ruled out) or "unknown" (the backend cannot say without
        the bytes). Run off the UI thread — it is one request per member,
        CONFIRM_WORKERS of them at a time: no member's answer depends on
        another's, and one after the other they are what made confirming a
        few thousand candidates a matter of minutes.
        """
        groups = list(groups or [])
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")
        memberships = [list(group.get("members") or []) for group in groups]
        # One slot per member, written only by the call that asked about it.
        answers = [[("", "")] * len(members) for members in memberships]

        def _fingerprint(slot):
            index, position = slot
            try:
                answers[index][position] = model.object_fingerprint(
                    memberships[index][position][0])
            except Exception:
                # Unreadable is "cannot say", for this member only.
                answers[index][position] = ("", "")

        try:
            # A clone builds its client on first use; have that happen once
            # here rather than once in every thread of the pool.
            getattr(model, "client", None)
        except Exception:
            pass   # each member's own call reports it
        run_parallel(
            [(index, position)
             for index, members in enumerate(memberships)
             for position in range(len(members))],
            _fingerprint, DuplicateFinderDialog.CONFIRM_WORKERS,
            cancel_event=cancel_event)

        verdicts = []
        for members, fingerprints in zip(memberships, answers):
            verdict = DataModel.compare_fingerprints(fingerprints)
            if verdict == "different" and len(members) > 2:
                # "Different" only says the whole group is not one set of
                # copies; members sharing a full digest are still proven
                # duplicates of each other and must not be thrown out with it.
                by_value = {}
                for member, (_kind, value) in zip(members, fingerprints):
                    by_value.setdefault(value, []).append(member)
                matched = [m for m in by_value.values() if len(m) >= 2]
                if matched:
                    verdict = ("split", matched)
            verdicts.append(verdict)
        return verdicts

    def _confirm_candidates(self):
        if self._thread is not None:
            return
        pending = self.unconfirmed_groups()
        if not pending:
            return
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel
        self._info.setText(
            f"Confirming {len(pending)} candidate group(s) from stored "
            "digests…")
        self._btn_scan.setEnabled(False)
        self._btn_confirm.setEnabled(False)

        def _run(_w):
            return self.confirm_groups(clone, pending, cancel_event=cancel)

        self._thread = QThread(self)
        self._worker = FuncWorker(_run)
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(
            lambda result, exc: self._on_confirmed(pending, result, exc))
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()

    def _on_confirmed(self, pending, verdicts, exc):
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)
        self._btn_scan.setEnabled(True)
        if exc is not None:
            self._info.setText(f"Could not confirm: {exc}")
            self._update_buttons()
            return
        confirmed = 0
        ruled_out = 0
        replacements = {}
        for group, verdict in zip(pending, list(verdicts or [])):
            if isinstance(verdict, tuple) and verdict[0] == "split":
                size = group.get("size", 0)
                replacements[id(group)] = [{
                    "size": size,
                    "etag": "",
                    "members": sorted(members, key=lambda m: m[0]),
                    "count": len(members),
                    "wasted": size * (len(members) - 1),
                    "confirmed": True,
                } for members in verdict[1]]
                confirmed += len(verdict[1])
                continue
            if verdict == "same":
                group["confirmed"] = True
                confirmed += 1
            elif verdict == "different":
                group["ruled_out"] = True
                ruled_out += 1
        if replacements:
            regrouped = []
            for group in self._groups:
                regrouped.extend(replacements.get(id(group), [group]))
            self._groups = regrouped
        if ruled_out:
            # A group proven to hold different bytes is not a finding.
            self._groups = [group for group in self._groups
                            if not group.get("ruled_out")]
        self._render()
        still = len(self.unconfirmed_groups())
        self._info.setText(
            f"{self._info.text()}  —  confirmed {confirmed}, ruled out "
            f"{ruled_out}, still undecidable {still}")

    def min_size_bytes(self) -> int:
        raw = (self._min_size.text() or "").strip()
        factor = self._min_unit.currentData() or 1
        try:
            value = int(float(raw) * factor)
        except ValueError:
            value = 1
        return max(1, value)

    def scan_report(self):
        """Group the objects of the latest inventory report."""
        if self._thread is not None:
            return False
        report = choose_inventory_report(
            self, self._model, "" if self._scope.isChecked() else self._prefix,
            fields=DUPLICATE_FIELDS)
        if report is None:
            return False
        self._scan(report)
        return True

    @staticmethod
    def groups_from_report(model, report, prefix, min_size, cancel=None):
        """``(groups, {key: (size, etag)})`` for one report."""
        rows = [(key, size, etag, modified)
                for key, size, _storage, etag, modified in
                model.inventory_scan(report, prefix, cancel_event=cancel)
                if size >= min_size]
        groups = find_duplicate_groups(rows, min_size=min_size)
        grouped = {key for group in groups for key, _m in group["members"]}
        return groups, {key: (size, etag) for key, size, etag, _m in rows
                        if key in grouped}

    def _scan(self, report=None):
        if self._thread is not None:
            return
        self._report = report
        self._reported = {}
        prefix = "" if self._scope.isChecked() else self._prefix
        min_size = self.min_size_bytes()
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel
        self._groups = []
        self._tree.clear()
        self._info.setText("Reading the inventory report…" if report
                           else "Scanning…")
        self._btn_scan.setEnabled(False)
        self._update_buttons()

        stamp = getattr(self._mw, "prefix_scan_stamp", lambda: None)()

        def _run(_w):
            if report:
                return self.groups_from_report(
                    clone, report, prefix, min_size, cancel)
            # Shared with Usage and the size explorer: after one of them on
            # this prefix the first Scan costs no listing. A second Scan here
            # is the same consumer asking again, which always reads the
            # bucket.
            rows = clone.list_object_digests(
                prefix, cancel_event=cancel, shared_as="duplicates",
                stamp=stamp)
            return find_duplicate_groups(rows, min_size=min_size), {}

        self._thread = QThread(self)
        self._worker = FuncWorker(_run)
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(self._on_scanned)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()

    def _on_scanned(self, result, exc):
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)
        self._btn_scan.setEnabled(True)
        if exc is not None:
            self._info.setText(f"Scan failed: {exc}")
            self._update_buttons()
            return
        self._groups, self._reported = result or ([], {})
        self._render()

    def _render(self):
        self._tree.blockSignals(True)
        self._tree.clear()
        for index, group in enumerate(self._groups):
            confirmed = group["confirmed"]
            title = (
                f"{group['count']} copies · {_human_bytes(group['size'])} each "
                f"· {_human_bytes(group['wasted'])} reclaimable"
            )
            if not confirmed:
                title += "  — same size, ETags cannot confirm"
            parent = QTreeWidgetItem([title, "", "", group["etag"]])
            parent.setFirstColumnSpanned(False)
            parent.setData(0, Qt.ItemDataRole.UserRole, ("group", index))
            self._tree.addTopLevelItem(parent)
            for key, modified in group["members"]:
                child = QTreeWidgetItem([
                    key,
                    _human_bytes(group["size"]),
                    "" if modified is None else str(modified),
                    group["etag"],
                ])
                child.setFlags(child.flags() | Qt.ItemFlag.ItemIsUserCheckable)
                child.setCheckState(0, Qt.CheckState.Unchecked)
                child.setData(0, Qt.ItemDataRole.UserRole, ("key", key))
                parent.addChild(child)
            parent.setExpanded(True)
        self._tree.blockSignals(False)

        summary = summarize_duplicate_groups(self._groups)
        if not self._groups:
            self._info.setText("No duplicates found.")
        else:
            self._info.setText(
                f"{summary['groups']} group(s), {summary['redundant']} "
                f"redundant copy(ies), {_human_bytes(summary['wasted'])} "
                "reclaimable from confirmed matches. Nothing is selected until "
                "you choose — review before deleting."
            )
        if self._report:
            self._info.setText(
                f"From the inventory report of "
                f"{self._model.report_age(self._report)}. "
                f"{self._info.text()} Deleting checks each object live first.")
        self._update_buttons()

    def _on_item_changed(self, _item, _column):
        self._update_buttons()

    def _iter_key_items(self):
        for i in range(self._tree.topLevelItemCount()):
            parent = self._tree.topLevelItem(i)
            for j in range(parent.childCount()):
                yield parent.child(j)

    def selected_keys(self) -> list:
        out = []
        for item in self._iter_key_items():
            if item.checkState(0) == Qt.CheckState.Checked:
                kind, key = item.data(0, Qt.ItemDataRole.UserRole)
                if kind == "key":
                    out.append(key)
        return out

    def _auto_select(self, keep):
        chosen = select_redundant_keys(self._groups, keep=keep)
        self._tree.blockSignals(True)
        for item in self._iter_key_items():
            _kind, key = item.data(0, Qt.ItemDataRole.UserRole)
            item.setCheckState(
                0,
                Qt.CheckState.Checked if key in chosen else Qt.CheckState.Unchecked,
            )
        self._tree.blockSignals(False)
        self._update_buttons()

    def _clear_selection(self):
        self._tree.blockSignals(True)
        for item in self._iter_key_items():
            item.setCheckState(0, Qt.CheckState.Unchecked)
        self._tree.blockSignals(False)
        self._update_buttons()

    def _selection_would_empty_a_group(self) -> bool:
        """True if every copy in some group is checked — that deletes the
        content outright rather than de-duplicating it."""
        checked = set(self.selected_keys())
        for group in self._groups:
            keys = [k for k, _m in group["members"]]
            if keys and all(k in checked for k in keys):
                return True
        return False

    def _update_buttons(self):
        busy = self._thread is not None
        has_groups = bool(self._groups)
        writable = not self._mw.is_read_only()
        self._btn_keep_newest.setEnabled(has_groups and not busy)
        self._btn_keep_oldest.setEnabled(has_groups and not busy)
        self._btn_clear.setEnabled(has_groups and not busy)
        self._btn_confirm.setEnabled(
            bool(self.unconfirmed_groups()) and not busy)
        self._btn_report.setEnabled(not busy)
        self._btn_delete.setEnabled(
            bool(self.selected_keys()) and not busy and writable)

    def _delete_selected(self):
        keys = self.selected_keys()
        if not keys:
            return
        if self._report:
            self._recheck_selection(keys)
            return
        self._confirm_delete(keys)

    def _recheck_selection(self, keys):
        """
        Look at the selected objects, and the copies being kept, as they are
        now: the report is hours or days old, and a "duplicate" whose other
        copy has since been deleted is the only one left.
        """
        if self._thread is not None:
            return
        chosen = set(keys)
        groups = [group for group in self._groups
                  if any(key in chosen for key, _m in group["members"])]
        expected = {key: self._reported[key] for group in groups
                    for key, _m in group["members"] if key in self._reported}
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel
        self._info.setText(
            f"Checking {len(expected)} object(s) against the bucket…")
        self._thread = QThread(self)
        self._worker = FuncWorker(
            lambda _w: clone.recheck_objects(expected, cancel_event=cancel))
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(
            lambda states, exc: self._on_rechecked(keys, groups, states, exc))
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._btn_scan.setEnabled(False)
        # What was asked about must be what is deleted.
        self._tree.setEnabled(False)
        self._update_buttons()
        self._thread.start()

    def _on_rechecked(self, keys, groups, states, exc):
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)
        if self._dismissing:
            return
        self._btn_scan.setEnabled(True)
        self._tree.setEnabled(True)
        self._update_buttons()
        if exc is not None:
            self._info.setText(f"Nothing was deleted: {exc}")
            return
        safe, dropped = settle_stale_selection(groups, keys, states)
        self._info.setText(
            f"{len(safe)} of {len(keys)} selected object(s) are still what "
            "the report said.")
        note = ""
        if dropped:
            shown = "\n".join(f"  {key}: {why}" for key, why in dropped[:5])
            more = len(dropped) - 5
            note = (f"\n\n{len(dropped)} selected object(s) will be left "
                    f"alone:\n{shown}"
                    + (f"\n  … and {more} more" if more > 0 else ""))
        if not safe:
            QMessageBox.information(
                self, "Delete duplicates",
                "Nothing to delete: the bucket has changed since the "
                f"report.{note}")
            return
        self._confirm_delete(safe, note)

    def _confirm_delete(self, keys, note=""):
        doomed = set(keys)
        total = 0
        for group in self._groups:
            for key, _m in group["members"]:
                if key in doomed:
                    total += group["size"]
        warning = ""
        if self._selection_would_empty_a_group():
            warning = (
                "\n\nWARNING: every copy in at least one group is selected — "
                "that deletes the content entirely, not just the duplicates."
            )
        if QMessageBox.question(
            self, "Delete duplicates",
            f"Permanently delete {len(keys)} object(s), freeing about "
            f"{_human_bytes(total)}?{warning}{note}",
        ) != QMessageBox.StandardButton.Yes:
            return
        self.accept()
        self._mw.delete_duplicate_keys(keys)
