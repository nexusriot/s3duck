"""Looking into a ZIP in the bucket, and taking files out of it.

A window of its own rather than a folder of the listing: nothing in here has
a key, so none of what the listing does to a row could be done to one.
"""

import os
import threading

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QAbstractItemView, QDialog, QFileDialog, QHBoxLayout, QLabel, QLineEdit,
    QMessageBox, QProgressBar, QPushButton, QTreeWidget, QTreeWidgetItem,
    QVBoxLayout,
)

from core.errors import TransferCancelled
from core.naming import _human_bytes
from s3.archive import extract_files, plan_extract
from ui.dialogs.history import OverwriteDialog
from ui.dialogs.preview import PreviewDialog
from ui.dialogs.tags import _BackgroundCallMixin

_NODE = Qt.ItemDataRole.UserRole
# Rows drawn at once; past this the filter is the way to a file.
MAX_ROWS = 5000
STEPS = 1000


def _modified(entry) -> str:
    return "{:04d}-{:02d}-{:02d} {:02d}:{:02d}".format(*entry.modified)


class _Row(QTreeWidgetItem):
    """Sorts by value, folders above files either way round."""

    def __init__(self, node):
        entry = node.entry
        super().__init__([
            node.name + ("/" if node.is_dir else ""),
            _human_bytes(node.size), _human_bytes(node.packed),
            _modified(entry) if entry else "",
            (entry.problem if entry else f"{node.files:,} file(s)")])
        self.setData(0, _NODE, node)
        self.setToolTip(0, "")
        for column in (1, 2):
            self.setTextAlignment(column, Qt.AlignmentFlag.AlignRight
                                  | Qt.AlignmentFlag.AlignVCenter)

    def _value(self, column):
        node = self.data(0, _NODE)
        return {1: node.size, 2: node.packed}.get(
            column, self.text(column).casefold())

    def __lt__(self, other):
        mine, theirs = self.data(0, _NODE), other.data(0, _NODE)
        header = self.treeWidget().header()
        if mine.is_dir != theirs.is_dir:
            ascending = (header.sortIndicatorOrder()
                         == Qt.SortOrder.AscendingOrder)
            return mine.is_dir == ascending
        column = header.sortIndicatorSection()
        return self._value(column) < other._value(column)


class _MemberModel:
    """What a PreviewDialog asks of its model, answered from the archive."""

    read_only = True

    def __init__(self, archive, entry):
        self.archive = archive
        self.entry = entry
        self.cancel = threading.Event()

    def clone_for_worker(self):
        return self

    def get_object_preview(self, _key, max_bytes):
        data = self.archive.read_start(self.entry, max_bytes, self.cancel)
        return {"content_type": "", "size": self.entry.size, "data": data,
                "truncated": len(data) < self.entry.size, "etag": ""}

    def download_file(self, _key, out_path, folder, progress_cb=None,
                      cancel_event=None):
        plan = plan_extract([self.entry], os.path.dirname(self.entry.path),
                            folder)
        # Under the name the preview is going to open.
        plan.files = [(self.entry, out_path)]
        result = extract_files(
            self.archive, plan, cancel_event=cancel_event,
            progress_cb=lambda done, total: progress_cb(total, done, ""))
        if result["failed"]:
            raise OSError(result["failed"][0][1])


class ArchivePreviewDialog(PreviewDialog):
    """The preview, for a file that is not an object of its own: there is no
    link to stream it from and nothing for S3 Select to query."""

    def __init__(self, main_window, archive, entry):
        super().__init__(main_window, _MemberModel(archive, entry),
                         entry.path)
        self._select_btn.hide()

    def media_kind(self, _content_type=""):
        return ""

    def stop_threads(self):
        self._model.cancel.set()
        super().stop_threads()


class ArchiveDialog(_BackgroundCallMixin, QDialog):
    """Browse one archive; preview a file, extract some or all."""

    def __init__(self, main_window, model, key):
        super().__init__(main_window)
        self.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        self.setModal(False)
        self._mw = main_window
        # Its own binding: the window may move to another bucket meanwhile.
        self._model = model
        self._key = key
        self._archive = None
        self._folder = ""
        self._cancel = threading.Event()
        self.setWindowTitle(f"Archive — {os.path.basename(key)}")
        self.resize(860, 560)

        self.up = QPushButton("Up")
        self.up.clicked.connect(self.go_up)
        self.where = QLabel("")
        self.where.setTextFormat(Qt.TextFormat.PlainText)
        self.filter = QLineEdit()
        self.filter.setPlaceholderText("Find in this folder and below")
        self.filter.setClearButtonEnabled(True)
        self.filter.textChanged.connect(lambda _text: self._render())
        top = QHBoxLayout()
        top.addWidget(self.up)
        top.addWidget(self.where, 1)
        top.addWidget(self.filter, 1)

        self.tree = QTreeWidget()
        self.tree.setHeaderLabels(
            ["Name", "Size", "Packed", "Modified", "Notes"])
        self.tree.setRootIsDecorated(False)
        self.tree.setUniformRowHeights(True)
        self.tree.setSelectionMode(
            QAbstractItemView.SelectionMode.ExtendedSelection)
        for column, width in enumerate((380, 90, 90, 140)):
            self.tree.setColumnWidth(column, width)
        self.tree.setSortingEnabled(True)
        self.tree.sortByColumn(0, Qt.SortOrder.AscendingOrder)
        self.tree.itemActivated.connect(self._on_activated)
        self.tree.itemSelectionChanged.connect(self._sync)

        self.info = QLabel("")
        self.info.setTextFormat(Qt.TextFormat.PlainText)
        self.info.setWordWrap(True)
        self.bar = QProgressBar()
        self.bar.hide()

        self.preview = QPushButton("Preview")
        self.preview.clicked.connect(self._preview_selected)
        self.extract = QPushButton("Extract selected…")
        self.extract.clicked.connect(self._extract_selected)
        self.extract_all = QPushButton("Extract all…")
        self.extract_all.setToolTip(
            "Into a new folder named after the archive")
        self.extract_all.clicked.connect(self._extract_all)
        self.stop = QPushButton("Cancel")
        self.stop.clicked.connect(self._cancel_run)
        close = QPushButton("Close")
        close.clicked.connect(self.reject)
        for button in (self.up, self.preview, self.extract, self.extract_all,
                       self.stop, close):
            # Enter in the list or the filter is not a press of one of these.
            button.setAutoDefault(False)
        bottom = QHBoxLayout()
        for button in (self.preview, self.extract, self.extract_all):
            bottom.addWidget(button)
        bottom.addStretch(1)
        bottom.addWidget(self.stop)
        bottom.addWidget(close)

        lay = QVBoxLayout(self)
        lay.addLayout(top)
        lay.addWidget(self.tree, 1)
        lay.addWidget(self.info)
        lay.addWidget(self.bar)
        lay.addLayout(bottom)
        self._open()

    def _begin(self, text, fn, slot, steps=0):
        """Run *fn(worker, cancel_event)*; Cancel and closing stop it."""
        self._cancel = cancel = threading.Event()
        self.info.setText(text)
        self.bar.setRange(0, steps)
        self.bar.setValue(0)
        self.bar.show()
        self._run(lambda worker: fn(worker, cancel), slot)
        self._worker.progress.connect(lambda at, _of: self.bar.setValue(at))
        self._sync()

    def _finish(self):
        self._stop_thread()
        self.bar.hide()
        self._sync()

    def _cancel_run(self):
        self._cancel.set()
        self.stop.setEnabled(False)

    def stop_threads(self):
        self._cancel.set()
        super().stop_threads()

    def _open(self):
        self._begin(
            "Reading the table of contents…",
            lambda _worker, cancel: self._model.open_zip(self._key, cancel),
            self._on_opened)

    def _on_opened(self, archive, exc):
        self._finish()
        if exc is not None:
            self.info.setText(
                "Cancelled." if isinstance(exc, TransferCancelled)
                else f"Could not open this archive: {exc}")
            return
        self._archive = archive
        self._render()

    def go_up(self):
        self._go(self._folder.rpartition("/")[0], self._folder)

    def _go(self, folder, select=""):
        self._folder = folder
        self.filter.blockSignals(True)
        self.filter.clear()
        self.filter.blockSignals(False)
        self._render(select)

    def _render(self, select=""):
        if self._archive is None:
            return
        text = self.filter.text().strip()
        nodes = (self._archive.find(text, self._folder) if text
                 else self._archive.children(self._folder))
        self.where.setText("/" + self._folder)
        self.tree.setSortingEnabled(False)
        self.tree.clear()
        rows = [_Row(node) for node in nodes[:MAX_ROWS]]
        self.tree.addTopLevelItems(rows)
        self.tree.setSortingEnabled(True)
        for row in rows:
            if select and row.data(0, _NODE).path == select:
                self.tree.setCurrentItem(row)
        if not self.busy():
            self._describe(nodes)
        self._sync()

    def _describe(self, nodes):
        files = sum(node.files for node in nodes)
        text = (f"{files:,} file(s), "
                f"{_human_bytes(sum(node.size for node in nodes))}, packed "
                f"into {_human_bytes(sum(node.packed for node in nodes))}")
        if len(nodes) > MAX_ROWS:
            text += (f". The first {MAX_ROWS:,} of {len(nodes):,} rows are "
                     "shown; type a name to find the rest")
        self.info.setText(text + ".")

    def selected(self) -> list:
        return [row.data(0, _NODE) for row in self.tree.selectedItems()]

    def _sync(self):
        free = self._archive is not None and not self.busy()
        nodes = self.selected()
        self.up.setEnabled(bool(self._folder))
        self.filter.setEnabled(self._archive is not None)
        self.preview.setEnabled(
            free and len(nodes) == 1 and not nodes[0].is_dir
            and not nodes[0].entry.problem)
        self.extract.setEnabled(free and bool(nodes))
        self.extract_all.setEnabled(free and bool(self._archive.entries))
        self.stop.setVisible(self.busy())
        self.stop.setEnabled(not self._cancel.is_set())

    def _on_activated(self, row, _column):
        node = row.data(0, _NODE)
        if node.is_dir:
            self._go(node.path)
        elif self.preview.isEnabled():
            self._preview_selected()

    def _preview_selected(self):
        ArchivePreviewDialog(
            self._mw, self._archive, self.selected()[0].entry).exec()

    def _extract_selected(self):
        entries = {}
        for node in self.selected():
            for entry in ([node.entry] if node.entry
                          else self._archive.under(node.path)):
                entries[id(entry)] = entry
        folder = self._ask_folder()
        if folder:
            self.extract_to(list(entries.values()), self._folder, folder)

    def _extract_all(self):
        folder = self._ask_folder()
        if folder:
            stem = os.path.splitext(os.path.basename(self._key))[0]
            self.extract_to(self._archive.entries, "",
                            os.path.join(folder, stem or "archive"))

    def _ask_folder(self) -> str:
        return QFileDialog.getExistingDirectory(self, "Extract to")

    def extract_to(self, entries, base, folder):
        plan = plan_extract(entries, base, folder)
        existing = plan.existing()
        if existing:
            ask = OverwriteDialog(self, sorted(existing),
                                  total=len(plan.files), what="file")
            if ask.exec() != QDialog.DialogCode.Accepted:
                return
            if ask.choice() != OverwriteDialog.OVERWRITE:
                plan.files = [(entry, path) for entry, path in plan.files
                              if path not in existing]
        if not plan.files and not plan.folders:
            self._report(plan, {"files": 0, "bytes": 0, "failed": []})
            return

        def _work(worker, cancel):
            shown = -1

            def _progress(done, total):
                # In steps: bytes would not fit the signal's 32-bit numbers.
                nonlocal shown
                step = done * STEPS // max(1, total)
                if step != shown:
                    shown = step
                    worker.progress.emit(step, STEPS)
            return extract_files(self._archive, plan, _progress, cancel)

        self._begin(
            f"Extracting {len(plan.files):,} file(s), "
            f"{_human_bytes(plan.total())}, to {plan.root}…", _work,
            lambda result, exc: self._on_extracted(plan, result, exc), STEPS)

    def _on_extracted(self, plan, result, exc):
        self._finish()
        if isinstance(exc, TransferCancelled):
            self.info.setText(
                f"Cancelled. Files finished by then are in {plan.root}.")
        elif exc is not None:
            self.info.setText("The extraction stopped.")
            QMessageBox.warning(
                self, "Extract", f"The extraction stopped: {exc}\n\nFiles "
                f"finished by then are in {plan.root}.")
        else:
            self._report(plan, result)

    def _report(self, plan, result):
        text = (f"Extracted {result['files']:,} file(s), "
                f"{_human_bytes(result['bytes'])}, to {plan.root}.")
        self.info.setText(text)
        self._mw.log(f"{self._key}: {text}")
        left = plan.skipped + result["failed"]
        for name, reason in left:
            self._mw.log(f"not extracted: {name}: {reason}")
        if left:
            lines = [f"{name}: {reason}" for name, reason in left[:10]]
            if len(left) > 10:
                lines.append(f"… and {len(left) - 10:,} more, in the log")
            box = QMessageBox(self)
            box.setIcon(QMessageBox.Icon.Warning)
            box.setWindowTitle("Extract")
            box.setTextFormat(Qt.TextFormat.PlainText)
            box.setText(f"{text}\n\n{len(left):,} not extracted:\n"
                        + "\n".join(lines))
            box.exec()
