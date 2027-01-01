"""The saved sync jobs of a profile: run, copy as a command, delete."""

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QAbstractItemView, QApplication, QDialog, QHBoxLayout, QHeaderView,
    QLabel, QMessageBox, QPushButton, QTableWidget, QTableWidgetItem,
    QVBoxLayout,
)
from core.sync_jobs import job_command, job_options, job_remote

ARROWS = {"upload": "→", "download": "←", "both": "↔"}


class SyncJobsDialog(QDialog):
    """Accepted with ``chosen`` set when a job is to be previewed."""

    def __init__(self, parent, main_window):
        super().__init__(parent)
        self._mw = main_window
        self._jobs = []
        self.chosen = None
        self.setWindowTitle(f"Saved sync jobs — {main_window.profile_name}")
        self.resize(860, 380)

        self._table = QTableWidget(0, 5)
        self._table.setHorizontalHeaderLabels(
            ["Name", "Local folder", "", "Bucket", "Options"])
        self._table.verticalHeader().setVisible(False)
        self._table.setEditTriggers(
            QAbstractItemView.EditTrigger.NoEditTriggers)
        self._table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows)
        self._table.setSelectionMode(
            QAbstractItemView.SelectionMode.SingleSelection)
        self._table.itemSelectionChanged.connect(self._update_buttons)
        self._table.itemDoubleClicked.connect(lambda _item: self._run())

        self._info = QLabel()
        self._info.setTextFormat(Qt.TextFormat.PlainText)
        self._info.setWordWrap(True)
        self._info.setTextInteractionFlags(
            Qt.TextInteractionFlag.TextSelectableByMouse)

        self._btn_run = QPushButton("Preview…")
        self._btn_run.setToolTip("Compare both sides now; nothing changes "
                                 "until you press Run sync")
        self._btn_run.clicked.connect(self._run)
        self._btn_copy = QPushButton("Copy command")
        self._btn_copy.setToolTip("The s3duck-cli command that runs this job "
                                  "without the window, for cron or a script")
        self._btn_copy.clicked.connect(self._copy)
        self._btn_delete = QPushButton("Delete")
        self._btn_delete.clicked.connect(self._delete)
        close = QPushButton("Close")
        close.clicked.connect(self.reject)

        row = QHBoxLayout()
        for button in (self._btn_run, self._btn_copy, self._btn_delete):
            row.addWidget(button)
        row.addStretch(1)
        row.addWidget(close)

        lay = QVBoxLayout(self)
        lay.addWidget(self._table, 1)
        lay.addWidget(self._info)
        lay.addLayout(row)
        self.reload()

    def reload(self):
        self._jobs = self._mw.load_sync_jobs()
        self._table.setRowCount(len(self._jobs))
        for row, job in enumerate(self._jobs):
            for column, text in enumerate((
                    job["name"], job["local"], ARROWS[job["direction"]],
                    job_remote(job), ", ".join(job_options(job)))):
                self._table.setItem(row, column, QTableWidgetItem(text))
        self._table.resizeColumnsToContents()
        self._table.horizontalHeader().setSectionResizeMode(
            4, QHeaderView.ResizeMode.Stretch)
        if self._jobs:
            self._table.selectRow(0)
        self._update_buttons()

    def selected(self):
        row = self._table.currentRow()
        return self._jobs[row] if 0 <= row < len(self._jobs) else None

    def _update_buttons(self):
        job = self.selected()
        for button in (self._btn_run, self._btn_copy, self._btn_delete):
            button.setEnabled(job is not None)
        self._info.setText(
            job_command(self._mw.profile_name, job["name"]) if job else
            "No saved jobs. Open Sync with local folder… (Ctrl+E), set it "
            "up, and press Save as job….")

    def _run(self):
        self.chosen = self.selected()
        if self.chosen is not None:
            self.accept()

    def _copy(self):
        job = self.selected()
        if job is not None:
            QApplication.clipboard().setText(
                job_command(self._mw.profile_name, job["name"]))

    def _delete(self):
        job = self.selected()
        if job is None or QMessageBox.question(
                self, "Delete sync job",
                f"Delete the saved job “{job['name']}”? Files are not "
                "touched, but a scheduled command that runs it will fail.",
                ) != QMessageBox.StandardButton.Yes:
            return
        self._mw.delete_sync_job(job["name"])
        self.reload()
