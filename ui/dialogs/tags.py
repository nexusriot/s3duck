"""Object tags, and the metadata beside them.
"""

from PyQt6.QtCore import QThread, Qt
from PyQt6.QtWidgets import (
    QAbstractItemView, QDialog, QDialogButtonBox, QFormLayout,
    QHBoxLayout, QHeaderView, QLabel, QLineEdit, QMessageBox, QPushButton,
    QTableWidget, QTableWidgetItem, QVBoxLayout,
)
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
)


class _BackgroundCallMixin(DialogDismissMixin):
    """
    One request at a time on a QThread, for a dialog that loads and saves.

    Both dialogs here used to make their requests in the constructor and in
    the Save slot, so a slow endpoint froze the whole window for up to the
    timeout — with the dialog not even painted yet on the way in.

    Mix in BEFORE QDialog (it carries DialogDismissMixin, which needs that).
    """

    _thread = None
    _worker = None

    def _worker_model(self):
        # A clone, so the request does not race the window's own model on
        # its client and region state. Test doubles without one are used
        # as they are.
        try:
            return self._model.clone_for_worker()
        except Exception:
            return self._model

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

    def _stop_thread(self):
        thread, self._thread, self._worker = self._thread, None, None
        join_qthread(thread)

    def stop_threads(self):
        # Parented to the dialog: one still running when the dialog is
        # destroyed aborts the process.
        self._stop_thread()

    def busy(self) -> bool:
        return self._thread is not None


class TagsDialog(_BackgroundCallMixin, QDialog):
    def __init__(self, parent, model, key: str):
        super().__init__(parent)
        short_name = key.split("/")[-1] or key
        self.setWindowTitle(f"Tags — {short_name}")
        self.setMinimumSize(500, 320)
        self.setWindowModality(Qt.WindowModality.ApplicationModal)
        self._model = model
        self._key = key
        # False until the object's tags are in the table: saving before then
        # would replace them with whatever the table happens to hold.
        self._loaded = False

        key_lbl = QLabel(f"Object:  {key}")
        key_lbl.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)

        self._status = QLabel("")

        self._table = QTableWidget(0, 2)
        self._table.setHorizontalHeaderLabels(["Tag key", "Tag value"])
        hdr = self._table.horizontalHeader()
        hdr.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        hdr.setSectionResizeMode(1, QHeaderView.ResizeMode.Stretch)
        self._table.verticalHeader().hide()
        self._table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self._table.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection)

        add_btn = QPushButton("Add tag")
        add_btn.clicked.connect(self._add_row)
        rem_btn = QPushButton("Remove selected")
        rem_btn.clicked.connect(self._remove_row)
        self._edit_widgets = (self._table, add_btn, rem_btn)

        btn_row = QHBoxLayout()
        btn_row.addWidget(add_btn)
        btn_row.addWidget(rem_btn)
        btn_row.addStretch()

        btns = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Save | QDialogButtonBox.StandardButton.Cancel
        )
        btns.accepted.connect(self._save)
        btns.rejected.connect(self.reject)
        self._btns = btns

        lay = QVBoxLayout()
        lay.addWidget(key_lbl)
        lay.addWidget(self._status)
        lay.addWidget(self._table)
        lay.addLayout(btn_row)
        lay.addWidget(btns)
        self.setLayout(lay)

        self._load_tags()

    def _set_editable(self, on, status=""):
        """Enable the form and Save together; *status* says why not."""
        for widget in self._edit_widgets:
            widget.setEnabled(bool(on))
        save_btn = self._btns.button(QDialogButtonBox.StandardButton.Save)
        if save_btn is not None:
            save_btn.setEnabled(bool(on) and self._loaded)
        self._status.setText(status)
        self._status.setVisible(bool(status))

    def _load_tags(self):
        self._set_editable(False, "Loading tags…")
        model, key = self._worker_model(), self._key
        self._run(lambda _w: model.get_object_tags(key), self._on_loaded)

    def _on_loaded(self, tags, exc):
        self._stop_thread()
        if exc is not None:
            # Saving now would replace the object's real tags with the empty
            # table, so Save stays blocked.
            self._set_editable(False, "Could not load tags.")
            QMessageBox.warning(self, "Tags", f"Could not load tags:\n{exc}")
            return
        for tag in tags or []:
            self._insert_row(tag.get("Key", ""), tag.get("Value", ""))
        self._loaded = True
        self._set_editable(True)

    def _insert_row(self, k: str = "", v: str = ""):
        r = self._table.rowCount()
        self._table.insertRow(r)
        self._table.setItem(r, 0, QTableWidgetItem(k))
        self._table.setItem(r, 1, QTableWidgetItem(v))

    def _add_row(self):
        self._insert_row()
        r = self._table.rowCount() - 1
        self._table.scrollToItem(self._table.item(r, 0))
        self._table.editItem(self._table.item(r, 0))

    def _remove_row(self):
        rows = sorted({idx.row() for idx in self._table.selectedIndexes()}, reverse=True)
        for r in rows:
            self._table.removeRow(r)

    def _save(self):
        if not self._loaded or self.busy():
            return
        tags = []
        for r in range(self._table.rowCount()):
            k_item = self._table.item(r, 0)
            v_item = self._table.item(r, 1)
            k = (k_item.text() if k_item else "").strip()
            v = (v_item.text() if v_item else "").strip()
            if k:
                tags.append({"Key": k, "Value": v})
        self._set_editable(False, "Saving tags…")
        model, key = self._worker_model(), self._key
        self._run(lambda _w: model.put_object_tags(key, tags), self._on_saved)

    def _on_saved(self, _result, exc):
        self._stop_thread()
        if exc is not None:
            self._set_editable(True)
            QMessageBox.critical(self, "Tags", f"Could not save tags:\n{exc}")
            return
        self.accept()


class MetadataDialog(_BackgroundCallMixin, QDialog):
    """Edit an object's system headers (Content-Type, Cache-Control, …) and
    custom x-amz-meta-* user metadata."""

    def __init__(self, parent, model, key):
        super().__init__(parent)
        self._model = model
        self._key = key
        self._storage_class = "STANDARD"
        # The encryption arguments the load read, handed back on save so the
        # rewrite does not HEAD the object a second time for them. None until
        # loaded, which set_object_metadata reads as "look it up".
        self._sse = None
        self._hidden_headers = {}
        # False until the form holds the object's metadata: saving before
        # then would wipe it with the empty form.
        self._loaded = False

        base = key.rstrip("/").split("/")[-1] or key
        self.setWindowTitle(f"Metadata — {base}")
        self.resize(560, 480)

        self._status = QLabel("")

        self._content_type = QLineEdit()
        self._cache_control = QLineEdit()
        self._content_disposition = QLineEdit()
        self._content_encoding = QLineEdit()

        form = QFormLayout()
        form.addRow(QLabel("Content-Type"), self._content_type)
        form.addRow(QLabel("Cache-Control"), self._cache_control)
        form.addRow(QLabel("Content-Disposition"), self._content_disposition)
        form.addRow(QLabel("Content-Encoding"), self._content_encoding)

        self._table = QTableWidget(0, 2)
        self._table.setHorizontalHeaderLabels(["Metadata key", "Value"])
        self._table.horizontalHeader().setStretchLastSection(True)

        add_btn = QPushButton("Add")
        del_btn = QPushButton("Remove")
        add_btn.clicked.connect(lambda: self._insert_row("", ""))
        del_btn.clicked.connect(self._remove_row)
        row_btns = QHBoxLayout()
        row_btns.addWidget(add_btn)
        row_btns.addWidget(del_btn)
        row_btns.addStretch(1)
        self._edit_widgets = (
            self._content_type, self._cache_control,
            self._content_disposition, self._content_encoding,
            self._table, add_btn, del_btn,
        )

        self.buttonBox = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Save
            | QDialogButtonBox.StandardButton.Cancel
        )
        self.buttonBox.accepted.connect(self._save)
        self.buttonBox.rejected.connect(self.reject)

        lay = QVBoxLayout(self)
        lay.addWidget(self._status)
        lay.addLayout(form)
        lay.addWidget(QLabel("Custom metadata (x-amz-meta-*):"))
        lay.addWidget(self._table, 1)
        lay.addLayout(row_btns)
        lay.addWidget(self.buttonBox)

        self._load()

    def _set_editable(self, on, status=""):
        """Enable the form and Save together; *status* says why not."""
        for widget in self._edit_widgets:
            widget.setEnabled(bool(on))
        save_btn = self.buttonBox.button(QDialogButtonBox.StandardButton.Save)
        if save_btn is not None:
            save_btn.setEnabled(bool(on) and self._loaded)
        self._status.setText(status)
        self._status.setVisible(bool(status))

    def _insert_row(self, k="", v=""):
        r = self._table.rowCount()
        self._table.insertRow(r)
        self._table.setItem(r, 0, QTableWidgetItem(k))
        self._table.setItem(r, 1, QTableWidgetItem(v))

    def _remove_row(self):
        r = self._table.currentRow()
        if r >= 0:
            self._table.removeRow(r)

    def _load(self):
        self._set_editable(False, "Loading metadata…")
        model, key = self._worker_model(), self._key
        self._run(lambda _w: model.get_object_metadata(key), self._on_loaded)

    def _on_loaded(self, meta, exc):
        self._stop_thread()
        if exc is not None:
            # Saving now would wipe the object's real metadata with the empty
            # form, so Save stays blocked.
            self._set_editable(False, "Could not load metadata.")
            QMessageBox.warning(self, "Metadata", f"Could not load metadata:\n{exc}")
            return
        meta = meta or {}
        self._storage_class = meta.get("storage_class") or "STANDARD"
        self._sse = meta.get("sse")
        # Headers the dialog does not show, carried through the REPLACE copy.
        self._hidden_headers = {
            "content_language": meta.get("content_language") or None,
            "expires": meta.get("expires") or None,
            "website_redirect": meta.get("website_redirect") or None,
        }
        self._content_type.setText(meta.get("content_type", ""))
        self._cache_control.setText(meta.get("cache_control", ""))
        self._content_disposition.setText(meta.get("content_disposition", ""))
        self._content_encoding.setText(meta.get("content_encoding", ""))
        for k, v in (meta.get("metadata") or {}).items():
            self._insert_row(str(k), str(v))
        self._loaded = True
        self._set_editable(True)

    def _save(self):
        if not self._loaded or self.busy():
            return
        metadata = {}
        for r in range(self._table.rowCount()):
            k_item = self._table.item(r, 0)
            v_item = self._table.item(r, 1)
            k = (k_item.text() if k_item else "").strip()
            v = (v_item.text() if v_item else "").strip()
            if k:
                metadata[k] = v
        params = dict(
            content_type=self._content_type.text().strip(),
            cache_control=self._cache_control.text().strip(),
            content_disposition=self._content_disposition.text().strip(),
            content_encoding=self._content_encoding.text().strip(),
            metadata=metadata,
            storage_class=self._storage_class,
            **self._hidden_headers,
        )
        if self._sse is not None:
            # Only when the load supplied it: a model whose load carries no
            # "sse" still gets the lookup set_object_metadata does itself.
            params["sse"] = self._sse
        self._set_editable(False, "Saving metadata…")
        model, key = self._worker_model(), self._key
        self._run(lambda _w: model.set_object_metadata(key, **params),
                  self._on_saved)

    def _on_saved(self, _result, exc):
        self._stop_thread()
        if exc is not None:
            self._set_editable(True)
            QMessageBox.critical(self, "Metadata", f"Could not save metadata:\n{exc}")
            return
        self.accept()
