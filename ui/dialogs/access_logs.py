"""A bucket's server access logs, as a table that can be filtered.
"""

import threading
from datetime import datetime, timedelta, timezone

from PyQt6.QtCore import (
    QAbstractTableModel, QDateTime, QModelIndex, Qt, QThread,
)
from PyQt6.QtWidgets import (
    QAbstractItemView, QComboBox, QDateTimeEdit, QDialog, QFileDialog,
    QHBoxLayout, QLabel, QLineEdit, QMessageBox, QPushButton, QTableView,
    QVBoxLayout,
)

from core.access_log import (
    STATUS_FILTERS, filter_records, records_csv, summarize_records,
)
from core.naming import _human_bytes
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
)

COLUMNS = (("Time (UTC)", "time", 150), ("Requester", "requester", 170),
           ("Operation", "operation", 150), ("Key", "key", 260),
           ("Status", "status", 60), ("Bytes", "bytes", 80),
           ("IP", "ip", 110), ("Error", "error", 120))
WINDOWS = (("Last hour", 1), ("Last 6 hours", 6), ("Last 24 hours", 24),
           ("Last 7 days", 24 * 7), ("Custom", 0))


class AccessLogTable(QAbstractTableModel):
    """The filtered records. A model, not items: a day can be 100,000 rows."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.records = []

    def set_records(self, records):
        self.beginResetModel()
        self.records = list(records or [])
        self.endResetModel()

    def rowCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self.records)

    def columnCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(COLUMNS)

    def headerData(self, section, orientation,
                   role=Qt.ItemDataRole.DisplayRole):
        if (role == Qt.ItemDataRole.DisplayRole
                and orientation == Qt.Orientation.Horizontal):
            return COLUMNS[section][0]
        return None

    def data(self, index, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid():
            return None
        record = self.records[index.row()]
        name = COLUMNS[index.column()][1]
        if role == Qt.ItemDataRole.DisplayRole:
            value = record[name]
            if name == "time":
                return value.astimezone(timezone.utc).strftime(
                    "%Y-%m-%d %H:%M:%S")
            if name == "requester":
                return value or "(anonymous)"
            return "" if value is None else str(value)
        if role == Qt.ItemDataRole.ToolTipRole:
            return (f"{record['request_uri']}\n{record['user_agent']}\n"
                    f"Request ID: {record['request_id']}")
        if role == Qt.ItemDataRole.TextAlignmentRole and name == "bytes":
            return int(Qt.AlignmentFlag.AlignRight
                       | Qt.AlignmentFlag.AlignVCenter)
        return None

    def sort(self, column, order=Qt.SortOrder.AscendingOrder):
        if not 0 <= column < len(COLUMNS):
            return
        name = COLUMNS[column][1]
        self.layoutAboutToBeChanged.emit()
        # A record with no figure goes below every one that has it.
        self.records.sort(
            key=lambda r: (r[name] is not None,
                           r[name] if r[name] is not None else 0),
            reverse=order == Qt.SortOrder.DescendingOrder)
        self.layoutChanged.emit()


class AccessLogDialog(DialogDismissMixin, QDialog):
    """
    Who asked the bucket for what, from the logs it delivers elsewhere.

    The filters work on what was read; only the window of time decides what
    that is, because every file read is a request.
    """

    def __init__(self, parent, model):
        super().__init__(parent)
        self._model = model
        self._thread = None
        self._worker = None
        self._cancel = None
        self._result = None
        self.setWindowTitle(f"Access logs — {model.bucket}")
        self.resize(1080, 620)

        self.window_choice = QComboBox()
        for label, hours in WINDOWS:
            self.window_choice.addItem(label, hours)
        self.window_choice.setCurrentIndex(2)
        self.window_choice.currentIndexChanged.connect(self._sync_window)
        now = QDateTime.currentDateTimeUtc()
        self.start = QDateTimeEdit(now.addDays(-1))
        self.end = QDateTimeEdit(now)
        for edit in (self.start, self.end):
            edit.setTimeSpec(Qt.TimeSpec.UTC)
            edit.setDisplayFormat("yyyy-MM-dd HH:mm 'UTC'")
            edit.setCalendarPopup(True)
        self.load_btn = QPushButton("Load")
        self.load_btn.clicked.connect(lambda: self.load())
        self.cancel_btn = QPushButton("Cancel")
        self.cancel_btn.setEnabled(False)
        self.cancel_btn.clicked.connect(lambda: self.cancel())
        top = QHBoxLayout()
        top.addWidget(QLabel("Requests from"))
        top.addWidget(self.window_choice)
        top.addWidget(self.start)
        top.addWidget(QLabel("to"))
        top.addWidget(self.end)
        top.addStretch(1)
        top.addWidget(self.load_btn)
        top.addWidget(self.cancel_btn)

        self.search = QLineEdit()
        self.search.setPlaceholderText(
            "Filter by requester, operation, key, IP, error, user agent…")
        self.search.textChanged.connect(lambda: self.apply_filter())
        self.status_choice = QComboBox()
        for label, value in STATUS_FILTERS:
            self.status_choice.addItem(label, value)
        self.status_choice.currentIndexChanged.connect(
            lambda: self.apply_filter())
        self.operation = QComboBox()
        self.operation.addItem("Any operation", "")
        self.operation.setMinimumWidth(190)
        self.operation.currentIndexChanged.connect(
            lambda: self.apply_filter())
        filters = QHBoxLayout()
        filters.addWidget(self.search, 1)
        filters.addWidget(self.status_choice)
        filters.addWidget(self.operation)

        self.status = QLabel(
            "Logs are delivered a few hours after the requests, and not "
            "every request is guaranteed to be in them. Choose a window and "
            "press Load.")
        self.status.setWordWrap(True)
        self.summary = QLabel("")
        self.summary.setWordWrap(True)
        self.table_model = AccessLogTable(self)
        self.table = QTableView()
        self.table.setModel(self.table_model)
        self.table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.verticalHeader().setVisible(False)
        for index, (_title, _name, width) in enumerate(COLUMNS):
            self.table.setColumnWidth(index, width)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.horizontalHeader().setSortIndicator(
            0, Qt.SortOrder.DescendingOrder)
        self.table.setSortingEnabled(True)

        self.export_btn = QPushButton("Export CSV…")
        self.export_btn.setEnabled(False)
        self.export_btn.clicked.connect(lambda: self.export_csv())
        close = QPushButton("Close")
        close.clicked.connect(self.reject)
        bottom = QHBoxLayout()
        bottom.addWidget(self.export_btn)
        bottom.addStretch(1)
        bottom.addWidget(close)

        lay = QVBoxLayout(self)
        lay.addLayout(top)
        lay.addWidget(self.status)
        lay.addLayout(filters)
        lay.addWidget(self.table, 1)
        lay.addWidget(self.summary)
        lay.addLayout(bottom)
        self._sync_window()

    def stop_threads(self):
        self.cancel()
        thread, self._thread, self._worker = self._thread, None, None
        join_qthread(thread)

    def _sync_window(self):
        custom = not self.window_choice.currentData()
        self.start.setEnabled(custom)
        self.end.setEnabled(custom)

    def time_window(self) -> tuple:
        hours = self.window_choice.currentData()
        if hours:
            now = datetime.now(timezone.utc)
            return now - timedelta(hours=hours), now
        return tuple(datetime.fromtimestamp(
            edit.dateTime().toSecsSinceEpoch(), timezone.utc)
            for edit in (self.start, self.end))

    def cancel(self):
        if self._cancel is not None:
            self._cancel.set()
        self.cancel_btn.setEnabled(False)

    def load(self):
        if self._thread is not None:
            return False
        start, end = self.time_window()
        if start >= end:
            QMessageBox.warning(self, "Access logs",
                                "The window must end after it starts.")
            return False
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel
        self.status.setText("Finding the log files…")
        self.load_btn.setEnabled(False)
        self.cancel_btn.setEnabled(True)
        self._thread = QThread(self)
        self._worker = FuncWorker(lambda worker: clone.read_access_logs(
            start, end, cancel_event=cancel,
            progress_cb=worker.progress.emit))
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.progress.connect(self._on_progress)
        self._worker.done.connect(self._on_loaded)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()
        return True

    def _on_progress(self, done, total):
        if self._thread is not None:
            self.status.setText(f"Reading log file {done} of {total}…")

    def _on_loaded(self, result, exc):
        thread, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(thread)
        self.load_btn.setEnabled(True)
        self.cancel_btn.setEnabled(False)
        if exc is not None:
            # What was loaded before stays on show, and still says what it is.
            self.status.setText(f"Could not read the logs: {exc}")
            return
        self._result = result
        self.status.setText(self.describe(result))
        chosen = self.operation.currentData()
        self.operation.blockSignals(True)
        self.operation.clear()
        self.operation.addItem("Any operation", "")
        for name, count in summarize_records(result["records"])["operations"]:
            self.operation.addItem(f"{name} ({count})", name)
        self.operation.setCurrentIndex(
            max(0, self.operation.findData(chosen)))
        self.operation.blockSignals(False)
        self.apply_filter()

    @staticmethod
    def describe(result) -> str:
        """What was read, from where, and what was left out."""
        target = result["target"]
        parts = [
            f"{result['files_read']} of {result['files_found']} log file(s), "
            f"{_human_bytes(result['bytes_read'])}, from "
            f"{target['bucket']}/{target['prefix']} ({target['layout']})."]
        if not result["files_found"]:
            parts.append("No log was delivered for this window yet.")
        parts += result["limits"]
        if result["failed"]:
            key, why = result["failed"][0]
            parts.append(f"{len(result['failed'])} file(s) could not be read "
                         f"(first: {key}: {why}).")
        if result["unreadable"]:
            parts.append(
                f"{result['unreadable']} line(s) were not log records.")
        return " ".join(parts)

    def apply_filter(self):
        if self._result is None:
            return
        rows = filter_records(
            self._result["records"], self.search.text(),
            self.status_choice.currentData(), self.operation.currentData())
        self.table_model.set_records(rows)
        header = self.table.horizontalHeader()
        self.table_model.sort(header.sortIndicatorSection(),
                              header.sortIndicatorOrder())
        totals = summarize_records(rows)
        top = ", ".join(f"{name} {count}"
                        for name, count in totals["operations"][:3])
        self.summary.setText(
            f"{totals['requests']} of {len(self._result['records'])} "
            f"request(s) · {totals['errors']} error(s) · "
            f"{_human_bytes(totals['bytes'])} sent · "
            f"{totals['requesters']} requester(s) from {totals['ips']} IP(s)"
            + (f" · {top}" if top else ""))
        self.export_btn.setEnabled(bool(rows))

    def export_csv(self):
        """Write the rows on show, in the order they are shown."""
        path, _filter = QFileDialog.getSaveFileName(
            self, "Export access log", f"{self._model.bucket}-access-log.csv",
            "CSV files (*.csv)")
        if not path:
            return False
        try:
            with open(path, "w", encoding="utf-8", newline="") as handle:
                handle.write(records_csv(self.table_model.records))
        except OSError as exc:
            QMessageBox.critical(self, "Export access log", str(exc))
            return False
        self.status.setText(
            f"Exported {len(self.table_model.records)} request(s) to {path}.")
        return True
