"""Download links for several objects at once.
"""

from PyQt6 import QtWidgets
from PyQt6.QtWidgets import (
    QComboBox, QDialog, QFileDialog, QFormLayout, QHBoxLayout, QLabel,
    QMessageBox, QPlainTextEdit, QPushButton, QSpinBox, QVBoxLayout, QWidget,
)
from core.share_links import links_csv, links_text
from ui.dialogs.presigned import PresignedLinkDialog


class ShareLinksDialog(QDialog):
    """
    A presigned download link for every selected file, copied to the
    clipboard or saved as CSV.

    The single-object dialog was the only way to mint a link, so sharing
    twenty files meant opening it twenty times. The expiry is chosen exactly
    as it is there; signing happens on this machine and costs no requests,
    which is why nothing here runs on a worker.
    """

    # How many links the preview shows. All of them are minted for Copy and
    # Save; a ten-thousand-line preview re-signed on every tick of the
    # expiry box would only make the dialog slow.
    PREVIEW_ROWS = 100

    def __init__(self, parent, model, keys):
        super().__init__(parent)
        self._model = model
        self._keys = [k for k in keys or [] if k and not k.endswith("/")]
        self.setWindowTitle(f"Share links — {len(self._keys)} file(s)")
        self.resize(680, 360)

        self._amount = QSpinBox()
        self._amount.setRange(1, 100000)
        self._amount.setValue(1)
        self._unit = QComboBox()
        self._unit.addItems([u for u, _ in PresignedLinkDialog.UNITS])
        self._unit.setCurrentIndex(1)  # Hours, as for a single link

        exp_row = QHBoxLayout()
        exp_row.addWidget(self._amount)
        exp_row.addWidget(self._unit)
        exp_row.addStretch(1)
        exp_w = QWidget()
        exp_w.setLayout(exp_row)
        form = QFormLayout()
        form.addRow(QLabel("Expires in"), exp_w)

        self._links = QPlainTextEdit()
        self._links.setReadOnly(True)
        self._links.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        self._note = QLabel("")
        self._note.setWordWrap(True)

        self._copy_btn = QPushButton("Copy links")
        self._save_btn = QPushButton("Save as CSV…")
        close_btn = QPushButton("Close")
        self._copy_btn.clicked.connect(self.copy_links)
        self._save_btn.clicked.connect(self._save)
        close_btn.clicked.connect(self.reject)
        btns = QHBoxLayout()
        btns.addWidget(self._copy_btn)
        btns.addWidget(self._save_btn)
        btns.addStretch(1)
        btns.addWidget(close_btn)

        lay = QVBoxLayout(self)
        lay.addLayout(form)
        lay.addWidget(self._links)
        lay.addWidget(self._note)
        lay.addLayout(btns)

        self._amount.valueChanged.connect(self._refresh)
        self._unit.currentIndexChanged.connect(self._refresh)
        self._refresh()

    def expires_sec(self) -> int:
        """The chosen lifetime, held to the SigV4 maximum of seven days."""
        secs = (self._amount.value()
                * PresignedLinkDialog.UNITS[self._unit.currentIndex()][1])
        return min(secs, PresignedLinkDialog.MAX_EXPIRES)

    def _clamp_note(self) -> str:
        asked = (self._amount.value()
                 * PresignedLinkDialog.UNITS[self._unit.currentIndex()][1])
        if asked > PresignedLinkDialog.MAX_EXPIRES:
            return "Clamped to the S3 maximum of 7 days. "
        return ""

    def links(self, limit=None) -> list:
        """``[(key, url)]`` for the selection, minted now. Raises on refusal."""
        secs = self.expires_sec()
        keys = self._keys if limit is None else self._keys[:limit]
        return [(key, self._model.presigned_get_url(key, secs))
                for key in keys]

    def _refresh(self):
        try:
            rows = self.links(self.PREVIEW_ROWS)
        except Exception as exc:
            # A session with an SSE-C key cannot mint links at all, say.
            self._links.setPlainText("")
            self._note.setText(f"Could not generate links: {exc}")
            self._copy_btn.setEnabled(False)
            self._save_btn.setEnabled(False)
            return
        self._copy_btn.setEnabled(bool(rows))
        self._save_btn.setEnabled(bool(rows))
        self._links.setPlainText(links_text(rows))
        more = len(self._keys) - len(rows)
        note = self._clamp_note()
        if more > 0:
            note += (f"Showing the first {len(rows)}; Copy and Save include "
                     f"all {len(self._keys)}. ")
        self._note.setText(
            note + "Anyone with a link can download that file until it "
            "expires.")

    def copy_links(self) -> int:
        """Every link to the clipboard, one per line. Returns how many."""
        try:
            rows = self.links()
        except Exception as exc:
            self._note.setText(f"Could not generate links: {exc}")
            return 0
        QtWidgets.QApplication.clipboard().setText(links_text(rows))
        self._note.setText(f"{len(rows)} link(s) copied to clipboard.")
        return len(rows)

    def save_csv(self, path) -> int:
        """Write ``key,url,expires_utc`` to *path*. Returns how many rows."""
        rows = self.links()
        # newline="": the csv text already carries its own line endings.
        with open(path, "w", encoding="utf-8", newline="") as handle:
            handle.write(links_csv(rows, self.expires_sec()))
        return len(rows)

    def _save(self):
        path, _ = QFileDialog.getSaveFileName(
            self, "Save share links", "share-links.csv",
            "CSV files (*.csv);;All files (*)")
        if not path:
            return
        try:
            count = self.save_csv(path)
        except Exception as exc:
            QMessageBox.warning(self, "Share links",
                                f"Could not save the links:\n{exc}")
            return
        self._note.setText(f"{count} link(s) saved to {path}.")
