"""Multipart uploads that were started and never finished.
"""

import os
import threading
from PyQt6.QtCore import QThread
from PyQt6.QtWidgets import (
    QAbstractItemView, QCheckBox, QDialog, QHBoxLayout, QInputDialog, QLabel,
    QMessageBox, QPushButton, QTableWidget, QTableWidgetItem, QVBoxLayout,
)
from core.errors import TransferCancelled
from core.multipart import (
    ABORT_RULE_ID, DEFAULT_ABORT_DAYS, ORPHAN, RESUMABLE, abort_rule_days,
    classify_incomplete_uploads, saved_upload_records, with_abort_rule,
)
from core.naming import _human_bytes
from datetime import datetime, timedelta, timezone
from s3.common import run_parallel
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
)


class IncompleteUploadsDialog(DialogDismissMixin, QDialog):
    """List and abort in-flight multipart uploads.

    Orphaned uploads (from a cancelled or crashed transfer) keep their already
    uploaded parts stored and billed, are invisible in normal object listings,
    and make DeleteBucket fail."""

    def __init__(self, parent, main_window, model, prefix=""):
        super().__init__(parent)
        self._mw = main_window
        self._model = model
        self._prefix = prefix or ""
        # The rows on screen, and everything the last scan found. The scan's
        # scope is kept with it: ticking the prefix box narrows what is
        # already held, and aborting takes rows out of it, so neither needs
        # the uploads listed and sized again.
        self._uploads = []
        self._held = []
        self._held_prefix = None
        self._scan_prefix = ""
        self._thread = None
        self._worker = None
        self._cancel = None

        self.setWindowTitle(f"Incomplete uploads — {model.bucket}")
        self.resize(820, 460)

        self._info = QLabel("")
        self._info.setWordWrap(True)

        self._scope = QCheckBox(
            f"Only under current prefix ({self._prefix or '/'})"
        )
        self._scope.setChecked(bool(self._prefix))
        self._scope.setEnabled(bool(self._prefix))
        self._scope.toggled.connect(self._scope_changed)

        self._table = QTableWidget(0, 5)
        self._table.setHorizontalHeaderLabels(
            ["Key", "Initiated", "Size", "State", "Upload ID"]
        )
        self._table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows
        )
        self._table.setSelectionMode(
            QAbstractItemView.SelectionMode.ExtendedSelection
        )
        self._table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self._table.verticalHeader().setVisible(False)
        self._table.horizontalHeader().setStretchLastSection(True)
        self._table.itemSelectionChanged.connect(self._update_buttons)

        self._btn_refresh = QPushButton("Refresh")
        self._btn_abort = QPushButton("Abort selected")
        self._btn_abort_old = QPushButton("Abort older than…")
        self._btn_abort_orphans = QPushButton("Abort orphaned")
        self._btn_abort_orphans.setToolTip(
            "Abort every upload S3 Duck has no resume record for: no transfer "
            "here can ever finish it")
        self._btn_rule = QPushButton("Auto-clean rule…")
        self._btn_rule.setToolTip(
            "Add a lifecycle rule so S3 aborts incomplete uploads by itself")
        # Days the bucket's lifecycle already aborts uploads after; None when
        # no whole-bucket rule does, "?" when the rules could not be read.
        self._rule_days = "?"
        self._rules = None
        close_btn = QPushButton("Close")
        self._btn_refresh.clicked.connect(self._reload)
        self._btn_abort.clicked.connect(self._abort_selected)
        self._btn_abort_old.clicked.connect(self._abort_older_than)
        self._btn_abort_orphans.clicked.connect(self._abort_orphans)
        self._btn_rule.clicked.connect(self._add_abort_rule)
        close_btn.clicked.connect(self.reject)

        row = QHBoxLayout()
        row.addWidget(self._btn_refresh)
        row.addWidget(self._btn_abort)
        row.addWidget(self._btn_abort_orphans)
        row.addWidget(self._btn_abort_old)
        row.addWidget(self._btn_rule)
        row.addStretch(1)
        row.addWidget(close_btn)

        lay = QVBoxLayout(self)
        lay.addWidget(self._info)
        lay.addWidget(self._scope)
        lay.addWidget(self._table, 1)
        lay.addLayout(row)

        self._reload()

    def stop_threads(self):
        self._stop_thread(cancel=True)

    def _stop_thread(self, cancel: bool = False):
        # Sizing every upload costs one ListParts call, so a scan can run for
        # minutes. When the dialog is closing, signal cancellation first —
        # otherwise the join times out and the dialog is destroyed with its
        # thread still running. On the completion path there is nothing left to
        # cancel, so the flag stays untouched.
        if cancel and self._cancel is not None:
            self._cancel.set()
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)

    def _busy(self, busy: bool):
        self._btn_refresh.setEnabled(not busy)
        self._btn_abort_old.setEnabled(not busy)
        self._btn_abort_orphans.setEnabled(
            not busy and any(u.get("state") == ORPHAN for u in self._uploads))
        self._btn_rule.setEnabled(not busy and self._rules is not None)
        self._scope.setEnabled(not busy and bool(self._prefix))
        if busy:
            self._btn_abort.setEnabled(False)
        else:
            self._update_buttons()

    def _wanted_prefix(self) -> str:
        return self._prefix if self._scope.isChecked() else ""

    def _scope_changed(self, _checked=False):
        """Show the other scope from what is held, scanning only when the
        last scan did not cover it."""
        if self._thread is not None:
            return
        if self._held_prefix is None or \
                not self._wanted_prefix().startswith(self._held_prefix):
            # Widening past what was scanned: those uploads were never sized.
            self._reload()
            return
        self._render()

    def _reload(self):
        if self._thread is not None:
            return
        self._info.setText("Scanning for incomplete uploads…")
        self._table.setRowCount(0)
        self._uploads = []
        self._held = []
        self._held_prefix = None
        self._busy(True)
        prefix = self._wanted_prefix()
        self._scan_prefix = prefix
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel

        state_dir = getattr(self._model, "upload_state_dir", "") or ""

        def _fetch(_w):
            uploads = clone.list_multipart_uploads(
                prefix, with_sizes=True, cancel_event=cancel
            )
            records = saved_upload_records(state_dir)
            rules = None
            reader = getattr(clone, "get_bucket_lifecycle", None)
            if reader is not None:
                try:
                    rules = list(reader())
                except Exception:
                    rules = None    # no permission, or not supported
            return {"uploads": uploads, "records": records, "rules": rules}

        self._run(_fetch, self._on_loaded)

    def _run(self, fn, slot):
        self._thread = QThread(self)
        self._worker = FuncWorker(fn)
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(slot)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()

    def _on_loaded(self, result, exc):
        self._stop_thread()
        if exc is not None:
            self._busy(False)
            self._info.setText(f"Could not list incomplete uploads: {exc}")
            return
        if isinstance(result, dict):
            uploads = result.get("uploads") or []
            records = result.get("records") or []
            self._rules = result.get("rules")
        else:
            uploads, records, self._rules = result or [], [], None
        self._rule_days = ("?" if self._rules is None
                           else abort_rule_days(self._rules))
        self._held = classify_incomplete_uploads(
            uploads, records, self._model.bucket)
        self._held_prefix = self._scan_prefix
        self._render()

    def _render(self):
        """Draw the held uploads that fall under the chosen scope."""
        wanted = self._wanted_prefix()
        self._uploads = [u for u in self._held
                         if str(u.get("key") or "").startswith(wanted)]
        self._table.setRowCount(0)
        self._busy(False)
        wasted = sum(int(u["size"] or 0) for u in self._uploads)
        for u in self._uploads:
            r = self._table.rowCount()
            self._table.insertRow(r)
            when = "" if u["initiated"] is None else str(u["initiated"])
            size = "?" if u["size"] is None else _human_bytes(u["size"])
            state = ("resumable here" if u["state"] == RESUMABLE
                     else "orphaned")
            cells = [u["key"], when, size, state, u["upload_id"]]
            for c, txt in enumerate(cells):
                item = QTableWidgetItem(txt)
                if u["state"] == RESUMABLE:
                    item.setToolTip(
                        "A paused, failed or running transfer in S3 Duck can "
                        "still finish this upload; aborting it discards that "
                        "progress.")
                self._table.setItem(r, c, item)
        if self._uploads:
            orphans = [u for u in self._uploads if u["state"] == ORPHAN]
            orphan_bytes = sum(int(u["size"] or 0) for u in orphans)
            self._info.setText(
                f"{len(self._uploads)} incomplete upload(s) — "
                f"{_human_bytes(wasted)} of stored parts still billed. "
                f"{len(orphans)} orphaned ({_human_bytes(orphan_bytes)}): "
                "no transfer here can finish them."
                + self._rule_text()
            )
        else:
            self._info.setText(
                "No incomplete multipart uploads. 🎉" + self._rule_text())
        self._table.resizeColumnsToContents()
        self._table.horizontalHeader().setStretchLastSection(True)
        self._update_buttons()

    def _update_buttons(self):
        self._btn_abort.setEnabled(
            self._thread is None and bool(self._selected_uploads())
        )

    def _selected_uploads(self):
        rows = {ix.row() for ix in self._table.selectedIndexes()}
        return [self._uploads[r] for r in sorted(rows)
                if 0 <= r < len(self._uploads)]

    def _abort_selected(self):
        self._abort(self._selected_uploads())

    def _rule_text(self) -> str:
        if self._rule_days == "?":
            return ""
        if self._rule_days is None:
            return ("\nThis bucket has no lifecycle rule that aborts "
                    "incomplete uploads — “Auto-clean rule…” adds one.")
        return (f"\nThe bucket's lifecycle aborts incomplete uploads after "
                f"{self._rule_days} day(s).")

    def _abort_orphans(self):
        orphans = [u for u in self._uploads if u.get("state") == ORPHAN]
        active = getattr(self._mw, "transfers_active", None)
        if callable(active) and active():
            # A transfer running now may hold an upload without a resume
            # record (a small or non-resumable one): leave the recent ones.
            cutoff = datetime.now(timezone.utc) - timedelta(hours=24)

            def _old(u):
                started = u.get("initiated")
                if not isinstance(started, datetime):
                    return False
                if started.tzinfo is None:
                    started = started.replace(tzinfo=timezone.utc)
                return started < cutoff

            kept = [u for u in orphans if not _old(u)]
            orphans = [u for u in orphans if _old(u)]
            if kept:
                self._mw.log(f"left {len(kept)} orphaned upload(s) from the "
                             "last 24 hours: transfers are running")
            if not orphans:
                QMessageBox.information(
                    self, "Abort orphaned",
                    "Transfers are running, so uploads started in the last "
                    "24 hours are left alone — and there are no older "
                    "orphaned ones.")
                return
        self._abort(orphans)

    def _add_abort_rule(self):
        if self._rules is None or self._thread is not None:
            return
        current = self._rule_days if isinstance(self._rule_days, int) else None
        days, ok = QInputDialog.getInt(
            self, "Auto-clean rule",
            "Have S3 abort incomplete uploads this many days after they "
            "start\n(whole bucket; a paused transfer older than this loses "
            "its uploaded parts):",
            current or DEFAULT_ABORT_DAYS, 1, 3650,
        )
        if not ok:
            return
        rules = with_abort_rule(self._rules, days)
        replacing = any(r.get("ID") == ABORT_RULE_ID for r in self._rules)
        if QMessageBox.question(
            self, "Auto-clean rule",
            f"{'Update' if replacing else 'Add'} the lifecycle rule "
            f"“{ABORT_RULE_ID}” on {self._model.bucket}: abort incomplete "
            f"uploads {days} day(s) after they start?\n\n"
            "The bucket's other lifecycle rules are kept as they are.",
        ) != QMessageBox.StandardButton.Yes:
            return
        self._info.setText("Saving the lifecycle rule…")
        self._busy(True)
        clone = self._model.clone_for_worker()

        def _put(_w):
            clone.put_bucket_lifecycle(rules)
            return days

        self._run(_put, self._on_rule_saved)

    def _on_rule_saved(self, result, exc):
        self._stop_thread()
        self._busy(False)
        if exc is not None:
            QMessageBox.warning(
                self, "Auto-clean rule",
                f"Could not save the lifecycle rule:\n{exc}")
        else:
            self._mw.log(f"lifecycle: incomplete uploads in "
                         f"{self._model.bucket} abort after {result} day(s)")
        self._reload()

    def _abort_older_than(self):
        days, ok = QInputDialog.getInt(
            self, "Abort older than",
            "Abort uploads started more than N days ago:", 7, 0, 3650,
        )
        if not ok:
            return
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        targets = []
        for u in self._uploads:
            started = u["initiated"]
            # Only real datetimes are comparable; a backend returning something
            # else must not raise inside this slot.
            if not isinstance(started, datetime):
                continue
            if started.tzinfo is None:
                started = started.replace(tzinfo=timezone.utc)
            if started < cutoff:
                targets.append(u)
        if not targets:
            QMessageBox.information(
                self, "Abort older than",
                f"No incomplete uploads are older than {days} day(s).",
            )
            return
        self._abort(targets)

    def _abort(self, uploads):
        if not uploads or self._thread is not None:
            return
        wasted = sum(int(u["size"] or 0) for u in uploads)
        resumable = sum(1 for u in uploads if u.get("state") == RESUMABLE)
        warn = (f"\n\n{resumable} of them can still be resumed by a paused "
                "or failed transfer here, which will start those files over."
                if resumable else "")
        if QMessageBox.question(
            self, "Abort uploads",
            f"Abort {len(uploads)} incomplete upload(s), freeing about "
            f"{_human_bytes(wasted)}?\n\n"
            "Their uploaded parts are discarded permanently. Any transfer "
            "still running for them will fail." + warn,
        ) != QMessageBox.StandardButton.Yes:
            return

        self._info.setText(f"Aborting {len(uploads)} upload(s)…")
        self._busy(True)
        targets = [(u["key"], u["upload_id"], u.get("record") or "")
                   for u in uploads]
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel

        def _run(_w):
            failures = []
            aborted = []

            def _one(target):
                key, upload_id, record = target
                try:
                    clone.abort_multipart_upload(key, upload_id)
                except Exception as exc:
                    failures.append(f"{key}: {exc}")
                    return
                aborted.append((key, upload_id))
                if record:
                    # The resume record would only point a retry at a dead
                    # upload id.
                    try:
                        os.remove(record)
                    except OSError:
                        pass

            try:
                run_parallel(targets, _one,
                             getattr(clone, "parallel_files", 1),
                             cancel_event=cancel)
            except TransferCancelled:
                pass    # what went through by then is still reported
            return {"failures": failures, "aborted": aborted}

        self._run(_run, self._on_aborted)

    def _on_aborted(self, result, exc):
        self._stop_thread()
        self._busy(False)
        if exc is not None:
            QMessageBox.warning(self, "Abort uploads", f"Failed:\n{exc}")
            # Which aborts went through is not known, so look again.
            self._reload()
            return
        else:
            result = dict(result or {})
            failures = result.get("failures") or []
            self._mw.log(
                f"aborted incomplete uploads ({len(failures)} failure(s))"
            )
            if failures:
                QMessageBox.warning(
                    self, "Abort uploads",
                    "Some uploads could not be aborted:\n\n"
                    + "\n".join(failures[:20]),
                )
        # The uploads that were aborted are gone and nothing else changed:
        # take those rows out rather than listing and sizing the rest again.
        # One that failed, or was not reached before a cancel, stays.
        gone = {tuple(pair) for pair in result.get("aborted") or []}
        self._held = [u for u in self._held
                      if (u.get("key"), u.get("upload_id")) not in gone]
        self._render()
