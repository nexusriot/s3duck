"""A read-only table of text with a filter box over every column."""

import csv
import html
import io

from PyQt6.QtCore import (
    QAbstractTableModel, QEvent, QModelIndex, Qt, QTimer, pyqtSignal,
)
from PyQt6.QtGui import QKeySequence, QShortcut
from PyQt6.QtWidgets import (
    QAbstractItemView, QApplication, QHeaderView, QLabel, QLineEdit,
    QTableView, QVBoxLayout, QWidget,
)
from core.table import visible_rows

FILTER_TIP = (
    "Show only rows whose cell contains this text.\n"
    ">10  >=10  <10  <=10   compare numbers, or dates like 2026-01-31\n"
    "=text  !=text   the whole cell is, or is not, this\n"
    "=  !=   the cell is empty, or is not")
# A cell can hold a whole document; the view needs only its beginning.
CELL_CHARS = 300
TIP_CHARS = 4000
MAX_COLUMN_WIDTH = 360


class DataTableModel(QAbstractTableModel):
    """The rows of a core.table.Table that pass the filters, in order."""

    def __init__(self, parent=None):
        super().__init__(parent)
        self.table = None
        self.order = []
        self._filters = {}
        self._sort = (-1, False)

    def set_table(self, table):
        self.beginResetModel()
        self.table = table
        self._filters, self._sort = {}, (-1, False)
        self.order = list(range(len(table.rows))) if table else []
        self.endResetModel()

    def set_filters(self, filters):
        self._filters = dict(filters)
        self._refresh()

    def sort(self, column, order=Qt.SortOrder.AscendingOrder):
        self._sort = (column, order == Qt.SortOrder.DescendingOrder)
        self._refresh()

    def _refresh(self):
        if self.table is None:
            return
        order = visible_rows(self.table, self._filters, *self._sort)
        # Rows out and in, not a reset: that would forget the column widths.
        if self.order:
            self.beginRemoveRows(QModelIndex(), 0, len(self.order) - 1)
            self.order = []
            self.endRemoveRows()
        if order:
            self.beginInsertRows(QModelIndex(), 0, len(order) - 1)
            self.order = order
            self.endInsertRows()

    def rowCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() else len(self.order)

    def columnCount(self, parent=QModelIndex()):
        return 0 if parent.isValid() or self.table is None \
            else len(self.table.columns)

    def text(self, index) -> str:
        return self.table.cell(self.order[index.row()], index.column())

    def data(self, index, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid():
            return None
        if role == Qt.ItemDataRole.DisplayRole:
            text = self.text(index)
            shown = text[:CELL_CHARS].replace("\r\n", "\n").replace("\n", " ⏎ ")
            return shown + "…" if len(text) > CELL_CHARS else shown
        if role == Qt.ItemDataRole.ToolTipRole:
            text = self.text(index)
            if len(text) < 40 and "\n" not in text:
                return None
            # Escaped: a tooltip that looks like markup is rendered as it.
            return ('<div style="white-space: pre-wrap">'
                    f"{html.escape(text[:TIP_CHARS])}</div>")
        if role == Qt.ItemDataRole.TextAlignmentRole and \
                self.table.number(self.text(index)) is not None:
            return Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter
        return None

    def headerData(self, section, orientation,
                   role=Qt.ItemDataRole.DisplayRole):
        if self.table is None or role != Qt.ItemDataRole.DisplayRole:
            return None
        if orientation == Qt.Orientation.Horizontal:
            return self.table.columns[section][:CELL_CHARS] \
                if section < len(self.table.columns) else None
        return str(self.table.numbers[self.order[section]]) \
            if section < len(self.order) else None


class FilterHeader(QHeaderView):
    """A horizontal header with a line edit under each section."""

    changed = pyqtSignal()

    def __init__(self, parent):
        super().__init__(Qt.Orientation.Horizontal, parent)
        self.editors = []
        self.setSectionsClickable(True)
        # A third click gives the file's own order back.
        self.setSortIndicatorClearable(True)
        self.sectionResized.connect(self._place)
        parent.horizontalScrollBar().valueChanged.connect(self._place)

    def rebuild(self, names):
        for editor in self.editors:
            editor.hide()
            editor.deleteLater()
        self.editors = []
        for name in names:
            editor = QLineEdit(self)
            editor.setPlaceholderText("filter")
            editor.setAccessibleName(f"Filter {name}")
            editor.setToolTip(FILTER_TIP)
            editor.setClearButtonEnabled(True)
            editor.textChanged.connect(lambda _text: self.changed.emit())
            editor.installEventFilter(self)
            editor.show()
            self.editors.append(editor)
        self.updateGeometries()

    def filters(self) -> dict:
        return {column: editor.text()
                for column, editor in enumerate(self.editors)
                if editor.text().strip()}

    def _editor_height(self) -> int:
        return self.editors[0].sizeHint().height() if self.editors else 0

    def sizeHint(self):
        size = super().sizeHint()
        size.setHeight(size.height() + self._editor_height())
        return size

    def updateGeometries(self):
        # The sections are painted in what the editors leave of the height.
        self.setViewportMargins(0, 0, 0, self._editor_height())
        super().updateGeometries()
        self._place()

    def _place(self, *_args):
        height = self._editor_height()
        for column, editor in enumerate(self.editors):
            editor.setGeometry(self.sectionViewportPosition(column),
                               self.height() - height,
                               self.sectionSize(column), height)

    def eventFilter(self, source, event):
        if event.type() == QEvent.Type.FocusIn and source in self.editors:
            self._reveal(self.editors.index(source))
        return super().eventFilter(source, event)

    def _reveal(self, column):
        """Scroll to the box that Tab went to; it may be off the edge."""
        bar = self.parent().horizontalScrollBar()
        left = self.sectionPosition(column)
        right = left + self.sectionSize(column) - self.viewport().width()
        bar.setValue(min(left, max(bar.value(), right)))


class DataTable(QWidget):
    """The table, its filters and a line that says what is shown."""

    FILTER_DELAY_MS = 250

    def __init__(self, parent=None):
        super().__init__(parent)
        self._note = ""
        self.model = DataTableModel(self)
        self.view = QTableView()
        self.view.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.view.setHorizontalScrollMode(
            QAbstractItemView.ScrollMode.ScrollPerPixel)
        self.view.setAlternatingRowColors(True)
        self.view.setWordWrap(False)
        self.header = FilterHeader(self.view)
        self.view.setHorizontalHeader(self.header)
        # After that call, which turns it off for a view that does not sort.
        self.header.setSortIndicatorShown(True)
        self.view.setModel(self.model)
        self.header.sortIndicatorChanged.connect(self._sort)
        # Filtering goes over every row, so not on every key.
        self._timer = QTimer(self)
        self._timer.setSingleShot(True)
        self._timer.setInterval(self.FILTER_DELAY_MS)
        self._timer.timeout.connect(self.apply_filters)
        self.header.changed.connect(self._timer.start)
        self.info = QLabel()
        self.info.setTextFormat(Qt.TextFormat.PlainText)
        self.info.setWordWrap(True)
        copy = QShortcut(QKeySequence(QKeySequence.StandardKey.Copy),
                         self.view)
        copy.setContext(Qt.ShortcutContext.WidgetShortcut)
        copy.activated.connect(self.copy_selection)

        lay = QVBoxLayout(self)
        lay.setContentsMargins(0, 0, 0, 0)
        lay.addWidget(self.view, 1)
        lay.addWidget(self.info)

    def show_table(self, table, note=""):
        self._timer.stop()
        self._note = note
        self.header.blockSignals(True)
        self.header.setSortIndicator(-1, Qt.SortOrder.AscendingOrder)
        self.header.blockSignals(False)
        self.model.set_table(table)
        self.header.rebuild(table.columns)
        self.view.resizeColumnsToContents()
        for column in range(len(table.columns)):
            # Room for the filter's own text, and no column of documents.
            self.header.resizeSection(column, min(
                MAX_COLUMN_WIDTH, max(90, self.header.sectionSize(column))))
        self._describe()

    def _sort(self, column, order):
        self.model.sort(column, order)

    def apply_filters(self):
        self._timer.stop()
        self.model.set_filters(self.header.filters())
        self._describe()

    def _describe(self):
        table, shown = self.model.table, len(self.model.order)
        total = len(table.rows)
        count = f"{total:,} rows" if shown == total and \
            not self.header.filters() else f"{shown:,} of {total:,} rows"
        text = f"{count}, {len(table.columns):,} columns"
        if table.skipped:
            text += f"; {table.skipped:,} line(s) that are not JSON left out"
        self.info.setText(f"{text}. {self._note}".strip())

    def copy_selection(self):
        """The selected cells, whole, as tab-separated text."""
        cells = {(index.row(), index.column()): self.model.text(index)
                 for index in self.view.selectedIndexes()}
        if not cells:
            return
        columns = sorted({column for _row, column in cells})
        out = io.StringIO()
        writer = csv.writer(out, delimiter="\t", lineterminator="\n")
        for row in sorted({row for row, _column in cells}):
            writer.writerow([cells.get((row, column), "")
                             for column in columns])
        text = out.getvalue()
        QApplication.clipboard().setText(
            next(iter(cells.values())) if len(cells) == 1 else text)
