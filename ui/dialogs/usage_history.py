"""What a location held at each count, and which folders grew since."""

import time

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QAbstractItemView, QComboBox, QDialog, QHBoxLayout, QHeaderView, QLabel,
    QMessageBox, QPushButton, QTableWidget, QTableWidgetItem, QVBoxLayout,
)
from core.naming import _human_bytes
from core.usage_history import (
    DAY, DIRECT, REPORT, compare_snapshots, default_baseline, delete_history,
    load_history, nearest_location, saved_locations,
)
from ui.widgets.usage_chart import UsageChart

# What each column shows is also what it sorts by.
COLUMNS = (("Folder", "folder"), ("Before", "before"), ("After", "after"),
           ("Change", "growth"), ("%", "percent"), ("Objects", "objects"))


def folder_label(name) -> str:
    return "(files directly here)" if name == DIRECT else name


def signed_size(amount) -> str:
    sign = "+" if amount > 0 else "-" if amount < 0 else ""
    return sign + _human_bytes(abs(amount))


def _when(snapshot) -> str:
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(snapshot.at))


class UsageHistoryDialog(QDialog):

    def __init__(self, parent, directory, endpoint, bucket="", prefix=""):
        super().__init__(parent)
        self._directory = directory
        self._endpoint = endpoint
        self._snapshots = []
        self._rows = []
        self._folder = None
        self._sort = (3, True)
        self.setWindowTitle("Usage history")
        self.resize(820, 640)

        self.place = QComboBox()
        self.place.setSizeAdjustPolicy(
            QComboBox.SizeAdjustPolicy.AdjustToMinimumContentsLengthWithIcon)
        self._delete_btn = QPushButton("Delete history…")
        self._delete_btn.clicked.connect(self._delete)
        where = QHBoxLayout()
        where.addWidget(QLabel("Location"))
        where.addWidget(self.place, 1)
        where.addWidget(self._delete_btn)

        self.chart_title = QLabel()
        self.chart_title.setTextFormat(Qt.TextFormat.PlainText)
        self.total_btn = QPushButton("Show total")
        self.total_btn.clicked.connect(self._show_total)
        heading = QHBoxLayout()
        heading.addWidget(self.chart_title, 1)
        heading.addWidget(self.total_btn)
        self.chart = UsageChart()

        self.before, self.after = QComboBox(), QComboBox()
        span = QHBoxLayout()
        span.addWidget(QLabel("Compare"))
        span.addWidget(self.before)
        span.addWidget(QLabel("with"))
        span.addWidget(self.after)
        span.addStretch(1)
        self.summary = QLabel()
        self.summary.setTextFormat(Qt.TextFormat.PlainText)
        self.summary.setWordWrap(True)

        self.table = QTableWidget(0, len(COLUMNS))
        self.table.setHorizontalHeaderLabels([name for name, _ in COLUMNS])
        self.table.verticalHeader().setVisible(False)
        self.table.setEditTriggers(
            QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(
            QAbstractItemView.SelectionMode.SingleSelection)
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        header.setSortIndicatorShown(True)
        header.setSectionsClickable(True)
        header.setSortIndicator(3, Qt.SortOrder.DescendingOrder)
        header.sortIndicatorChanged.connect(self._sort_by)
        self.table.itemSelectionChanged.connect(self._folder_chosen)

        close = QPushButton("Close")
        close.clicked.connect(self.reject)
        # Enter must not land on the first button, which is the delete one.
        close.setDefault(True)
        self._delete_btn.setAutoDefault(False)
        bottom = QHBoxLayout()
        bottom.addStretch(1)
        bottom.addWidget(close)

        lay = QVBoxLayout(self)
        lay.addLayout(where)
        lay.addLayout(heading)
        lay.addWidget(self.chart, 2)
        lay.addLayout(span)
        lay.addWidget(self.summary)
        lay.addWidget(self.table, 3)
        lay.addLayout(bottom)

        self._fill_places(bucket, prefix)
        self.place.currentIndexChanged.connect(lambda _i: self._load())
        for box in (self.before, self.after):
            box.currentIndexChanged.connect(lambda _i: self._compare())
        self._load()

    def _fill_places(self, bucket, prefix):
        places = saved_locations(self._directory, self._endpoint)
        wanted = nearest_location(places, bucket, prefix)
        if wanted is None and bucket:
            # Asked about a place never counted: say so, and not by showing
            # another bucket's figures.
            wanted = (bucket, prefix)
            places.insert(0, wanted)
        for place in places:
            self.place.addItem(f"s3://{place[0]}/{place[1]}", place)
        if wanted is not None:
            self.place.setCurrentIndex(places.index(wanted))

    def location(self):
        return self.place.currentData() or ("", "")

    def _load(self):
        self._snapshots = load_history(
            self._directory, self._endpoint, *self.location())
        self._folder = None
        for box in (self.before, self.after):
            box.blockSignals(True)
            box.clear()
            for snap in self._snapshots:
                box.addItem(f"{_when(snap)} — {_human_bytes(snap.total)}"
                            + (" (report)" if snap.source == REPORT else ""))
        if self._snapshots:
            self.before.setCurrentIndex(default_baseline(self._snapshots))
            self.after.setCurrentIndex(len(self._snapshots) - 1)
        for box in (self.before, self.after):
            box.blockSignals(False)
            box.setEnabled(len(self._snapshots) > 1)
        self._delete_btn.setEnabled(bool(self._snapshots))
        self._compare()

    def _compare(self):
        self._rows = []
        if not self._snapshots:
            self.summary.setText(
                "This location has not been counted yet. Each bucket usage "
                "scan (Ctrl+S) adds to its history, and so does "
                "s3duck-cli du --save.")
        elif len(self._snapshots) == 1:
            only = self._snapshots[0]
            self._rows = compare_snapshots(only, only)
            self.summary.setText(
                "Counted once so far; there is something to compare after "
                "the next count.")
        else:
            old = self._snapshots[self.before.currentIndex()]
            new = self._snapshots[self.after.currentIndex()]
            self._rows = compare_snapshots(old, new)
            self.summary.setText(self._describe(old, new))
        self._render()

    @staticmethod
    def _describe(old, new) -> str:
        growth = new.total - old.total
        share = f" ({100 * growth / old.total:+.1f}%)" if old.total else ""
        days = (new.at - old.at) / DAY
        text = (f"{signed_size(growth)}{share} and "
                f"{new.count - old.count:+,} object(s) over "
                f"{days:,.1f} day(s).")
        hidden = max(old.rest[2], new.rest[2])
        if hidden:
            text += (f" {hidden:,} of the smallest folders were counted in "
                     "the total but not by name.")
        return text

    def _sort_by(self, column, order):
        self._sort = (column, order == Qt.SortOrder.DescendingOrder)
        self._render()

    def _render(self):
        column, descending = self._sort
        name = COLUMNS[column][1]
        known = [row for row in self._rows if getattr(row, name) is not None]
        unknown = [row for row in self._rows if getattr(row, name) is None]
        known.sort(key=lambda row: getattr(row, name), reverse=descending)
        self._rows = known + unknown
        self.table.blockSignals(True)
        self.table.clearSelection()
        self.table.setRowCount(len(self._rows))
        for index, row in enumerate(self._rows):
            for at, text in enumerate(self._texts(row)):
                item = QTableWidgetItem(text)
                if at:
                    item.setTextAlignment(Qt.AlignmentFlag.AlignRight
                                          | Qt.AlignmentFlag.AlignVCenter)
                self.table.setItem(index, at, item)
            if row.folder == self._folder:
                self.table.selectRow(index)
        self.table.blockSignals(False)
        for at in range(1, len(COLUMNS)):
            self.table.resizeColumnToContents(at)
        self._draw()

    @staticmethod
    def _texts(row) -> list:
        def size(value):
            return "?" if value is None else _human_bytes(value)

        percent = "" if row.percent is None else f"{row.percent:+.1f}%"
        if row.before == 0 and row.after:
            percent = "new"
        return [folder_label(row.folder), size(row.before), size(row.after),
                "?" if row.growth is None else signed_size(row.growth),
                percent, "?" if row.objects is None else f"{row.objects:+,}"]

    def _folder_chosen(self):
        rows = self.table.selectionModel().selectedRows()
        if rows:
            self._folder = self._rows[rows[0].row()].folder
            self._draw()

    def _show_total(self):
        self._folder = None
        self.table.clearSelection()
        self._draw()

    def _draw(self):
        bucket, prefix = self.location()
        where = f"s3://{bucket}/{prefix}"
        if self._folder is None:
            points = [(snap.at, snap.total) for snap in self._snapshots]
            title = f"Total size of {where}"
        else:
            points = [(snap.at, snap.size_of(self._folder))
                      for snap in self._snapshots]
            title = f"Size of {where}{self._folder}" if self._folder \
                else f"Size of the files directly in {where}"
        self.chart_title.setText(title if bucket else "")
        self.chart.set_points(points, title)
        self.total_btn.setEnabled(self._folder is not None)

    def _delete(self):
        bucket, prefix = self.location()
        if QMessageBox.question(
                self, "Delete history",
                f"Delete the {len(self._snapshots)} saved count(s) of "
                f"s3://{bucket}/{prefix}? This cannot be undone. Nothing in "
                "the bucket changes.") != QMessageBox.StandardButton.Yes:
            return
        try:
            delete_history(self._directory, self._endpoint, bucket, prefix)
        except OSError as exc:
            QMessageBox.warning(self, "Delete history", str(exc))
        self._load()
