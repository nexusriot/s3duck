"""Old versions and deleted objects under a prefix, several at a time.

A window of its own rather than rows in the listing. Every action of the
listing -- delete, rename, drag, a shortcut, the second pane -- resolves a
row to a key and acts on the current object of that key. A version row in
there would make each of them act on the wrong thing unless every one was
taught the difference; here there is nothing to teach.
"""

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QAbstractItemView, QCheckBox, QComboBox, QDialog, QHBoxLayout, QLabel,
    QPushButton, QTreeWidget, QTreeWidgetItem, QVBoxLayout,
)

from core.naming import _human_bytes
from core.object_versions import purge_summary, sort_versions, state_text
from ui.dialogs.tags import _BackgroundCallMixin

_ROW_ROLE = Qt.ItemDataRole.UserRole + 1
_FOLDER_ROLE = Qt.ItemDataRole.UserRole + 2

SHOW_ALL, SHOW_DELETED, SHOW_OLD = "all", "deleted", "old"


class VersionBrowserDialog(_BackgroundCallMixin, QDialog):
    """Browse versions and delete markers; act on many of them at once."""

    def __init__(self, main_window, model, prefix=""):
        super().__init__(main_window)
        self.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        self.setModal(False)
        self._mw = main_window
        # Its own binding: the window may move to another bucket meanwhile.
        self._model = model
        self.bucket = model.bucket
        self.prefix = prefix or ""
        self.rows = []          # every version row loaded so far
        self._folders = []
        self._next = None
        self.versioning = None  # the bucket's status, None until asked
        self._load_all = False
        # Raised to disown an answer still on its way.
        self._generation = 0
        self.closed = False
        self.resize(980, 560)

        self.where = QLabel("")
        self.where.setTextFormat(Qt.TextFormat.PlainText)
        self.up = QPushButton("Up")
        self.up.clicked.connect(self.go_up)
        self.show_rows = QComboBox()
        self.show_rows.addItem("Everything", SHOW_ALL)
        self.show_rows.addItem("Deleted objects", SHOW_DELETED)
        self.show_rows.addItem("Old versions and delete markers", SHOW_OLD)
        self.show_rows.currentIndexChanged.connect(lambda _i: self._render())
        self.recursive = QCheckBox("Include subfolders")
        self.recursive.toggled.connect(lambda _on: self.reload())
        top = QHBoxLayout()
        top.addWidget(self.up)
        top.addWidget(self.where, 1)
        top.addWidget(self.recursive)
        top.addWidget(QLabel("Show"))
        top.addWidget(self.show_rows)

        self.info = QLabel("")
        self.info.setWordWrap(True)
        self.info.setTextFormat(Qt.TextFormat.PlainText)

        self.tree = QTreeWidget()
        self.tree.setHeaderLabels(
            ["Name", "State", "Modified", "Size", "Storage", "Version ID"])
        self.tree.setRootIsDecorated(False)
        self.tree.setUniformRowHeights(True)
        self.tree.setSelectionMode(
            QAbstractItemView.SelectionMode.ExtendedSelection)
        self.tree.setColumnWidth(0, 320)
        self.tree.setColumnWidth(1, 160)
        self.tree.setColumnWidth(2, 180)
        self.tree.itemActivated.connect(self._on_activated)
        self.tree.itemSelectionChanged.connect(self._sync)

        self.more = QPushButton("Load more")
        self.more.clicked.connect(lambda: self._fetch())
        self.everything = QPushButton("Load all")
        self.everything.clicked.connect(self.load_all)
        self.stop = QPushButton("Stop")
        self.stop.clicked.connect(self.stop_loading)
        self.refresh = QPushButton("Refresh")
        self.refresh.clicked.connect(lambda: self.reload())
        self.selection = QLabel("")
        pages = QHBoxLayout()
        pages.addWidget(self.more)
        pages.addWidget(self.everything)
        pages.addWidget(self.stop)
        pages.addWidget(self.refresh)
        pages.addStretch(1)
        pages.addWidget(self.selection)

        self.download = QPushButton("Download…")
        self.restore = QPushButton("Restore")
        self.restore.setToolTip(
            "Make the selected version current again, or bring a deleted "
            "object back by removing its delete marker")
        self.purge = QPushButton("Delete permanently…")
        self.properties = QPushButton("Properties")
        close = QPushButton("Close")
        self.download.clicked.connect(
            lambda: main_window.download_version_rows(
                self, self.selected_rows()))
        self.restore.clicked.connect(
            lambda: main_window.restore_version_rows(
                self, self.selected_rows()))
        self.purge.clicked.connect(
            lambda: main_window.purge_version_rows(
                self, self.selected_rows()))
        self.properties.clicked.connect(
            lambda: main_window.show_version_properties(
                self, self.selected_rows()))
        close.clicked.connect(self.reject)
        for button in (self.up, self.more, self.everything, self.stop,
                       self.refresh, self.download, self.restore, self.purge,
                       self.properties, close):
            # Enter opens a folder row; it must never press a button.
            button.setAutoDefault(False)
        actions = QHBoxLayout()
        for button in (self.download, self.restore, self.purge,
                       self.properties):
            actions.addWidget(button)
        actions.addStretch(1)
        actions.addWidget(close)

        lay = QVBoxLayout(self)
        lay.addLayout(top)
        lay.addWidget(self.info)
        lay.addWidget(self.tree, 1)
        lay.addLayout(pages)
        lay.addLayout(actions)
        self.reload()

    def stop_threads(self):
        self.closed = True
        self._generation += 1
        super().stop_threads()

    def reload(self):
        """List this level again from its first page."""
        if self.closed:
            return
        self._generation += 1
        self._stop_thread()
        self.rows, self._folders, self._next = [], [], None
        self._load_all = False
        self.setWindowTitle(
            f"Versions and deleted objects — {self.bucket}/{self.prefix}")
        self.where.setText(f"{self.bucket}/{self.prefix}")
        self._render()
        self._fetch(first=True)

    def open_prefix(self, prefix):
        self.prefix = prefix
        self.reload()

    def go_up(self):
        parent = self.prefix.rstrip("/").rpartition("/")[0]
        self.open_prefix(parent + "/" if parent else "")

    def load_all(self):
        self._load_all = True
        self._fetch()

    def stop_loading(self):
        """Keep what is here; an answer still on its way is not used."""
        self._load_all = False
        self._generation += 1
        self._stop_thread()
        self._describe("Stopped. ")
        self._sync()

    def _fetch(self, first=False):
        if self.busy() or self.closed or (not first and self._next is None):
            return
        generation = self._generation
        model, prefix = self._worker_model(), self.prefix
        marker, recursive = self._next, self.recursive.isChecked()
        ask_status = self.versioning is None

        def _work(_w):
            try:
                page = model.list_versions_page(
                    prefix, marker=marker, recursive=recursive)
                status = (model.get_bucket_versioning_status()
                          if ask_status else None)
            except Exception as exc:
                return generation, None, None, exc
            return generation, page, status, None

        # A bound method, not a lambda: only a slot of a QObject is brought
        # back to the thread the widgets live in.
        self._run(_work, self._on_page)
        self._describe("Loading… ")
        self._sync()

    def _on_page(self, result, _exc):
        generation, page, status, exc = result
        if generation != self._generation or self.closed:
            return
        self._stop_thread()
        if exc is not None:
            # The marker is kept, so Load more tries this page again. A
            # first page that failed has none; Refresh is the way back.
            self._load_all = False
            self.info.setText(f"Could not list versions: {exc}")
            self._sync()
            return
        if status is not None:
            self.versioning = status
        added = sort_versions(page["rows"])
        self.rows.extend(added)
        self._folders.extend(page["folders"])
        self._next = page["next"]
        self._append(page["folders"], added)
        self._describe()
        self._sync()
        if self._load_all and self._next is not None:
            self._fetch()
        else:
            self._load_all = False

    def _describe(self, lead=""):
        text = f"{lead}{len(self.rows):,} version(s) and marker(s) loaded"
        if self._next is not None:
            text += ", more to come"
        if self.versioning == "":
            text += (". Versioning is not enabled on this bucket (or could "
                     "not be read): rows marked “current” are the objects "
                     "themselves, and nothing deleted can be brought back")
        elif self.versioning:
            text += f". Bucket versioning: {self.versioning}"
        self.info.setText(text + ".")

    def _shown(self, row) -> bool:
        show = self.show_rows.currentData()
        if show == SHOW_DELETED:
            return row["is_delete_marker"] and row["is_latest"]
        if show == SHOW_OLD:
            return row["is_delete_marker"] or not row["is_latest"]
        return True

    def _render(self):
        self.tree.clear()
        self._append(self._folders, self.rows)
        self._sync()

    def _append(self, folders, rows):
        items = []
        for folder in folders:
            item = QTreeWidgetItem(
                [folder[len(self.prefix):], "folder", "", "", "", ""])
            item.setData(0, _FOLDER_ROLE, folder)
            items.append(item)
        for row in rows:
            if not self._shown(row):
                continue
            marker = row["is_delete_marker"]
            item = QTreeWidgetItem([
                row["key"][len(self.prefix):] or "(this folder)",
                state_text(row),
                "" if row["last_modified"] is None
                else str(row["last_modified"]),
                "" if marker else _human_bytes(row["size"]),
                row["storage_class"], row["version_id"]])
            item.setData(0, _ROW_ROLE, row)
            item.setToolTip(0, row["key"])
            if marker or not row["is_latest"]:
                font = item.font(0)
                font.setItalic(True)
                font.setStrikeOut(marker)
                item.setFont(0, font)
            items.append(item)
        self.tree.addTopLevelItems(items)

    def _on_activated(self, item, _column=0):
        folder = item.data(0, _FOLDER_ROLE)
        if folder:
            self.open_prefix(folder)

    def selected_rows(self) -> list:
        """The selected versions and markers; folders are not among them."""
        rows = [item.data(0, _ROW_ROLE) for item in self.tree.selectedItems()]
        return [row for row in rows if row]

    @property
    def more_after(self) -> str:
        """The key the next page may still have older versions of."""
        return self.rows[-1]["key"] if self._next and self.rows else ""

    def _sync(self):
        busy = self.busy()
        self.up.setEnabled(bool(self.prefix))
        self.more.setEnabled(not busy and self._next is not None)
        self.everything.setEnabled(not busy and self._next is not None)
        self.stop.setEnabled(busy)
        rows = self.selected_rows()
        writable = not self._mw.is_read_only()
        self.download.setEnabled(any(
            not r["is_delete_marker"] and not r["key"].endswith("/")
            for r in rows))
        self.restore.setEnabled(writable and bool(rows))
        self.purge.setEnabled(writable and bool(rows))
        self.properties.setEnabled(len(rows) == 1)
        if not rows:
            self.selection.setText("")
            return
        total = purge_summary(rows)
        self.selection.setText(
            f"{total['count']:,} selected: {total['versions']:,} version(s), "
            f"{_human_bytes(total['bytes'])}, {total['markers']:,} delete "
            "marker(s)")
