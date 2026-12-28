"""What a lifecycle rule would hit, counted before it is saved.
"""

import html
import threading

from PyQt6.QtCore import QThread, Qt, pyqtSignal
from PyQt6.QtWidgets import (
    QDialog, QHBoxLayout, QLabel, QPushButton, QScrollArea, QVBoxLayout,
    QWidget,
)

from core.lifecycle import summarize_lifecycle_rule
from core.naming import _human_bytes
from model import TransferCancelled
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
)


def preview_html(preview) -> str:
    """The figures of a LifecyclePreview, finished or not."""
    lines = []
    for label, action in preview.actions.items():
        sized = label not in ("Abort incomplete uploads",
                              "Remove expired delete markers")

        def _amount(count, size, with_size=sized):
            return f"{count:,}" + (
                f" ({_human_bytes(size)})" if with_size else "")

        text = (f"<b>{html.escape(label)}</b>: "
                f"{_amount(action['now'], action['now_bytes'])} at the next "
                "run")
        if action["later"]:
            text += (f"; {_amount(action['later'], action['later_bytes'])} "
                     f"more later, from {action['next']:%Y-%m-%d}")
        lines.append(text)
    out = "<br>".join(lines) or "The rule has no action to count."
    if preview.seen:
        out += (f"<br><br>Current objects covered: {preview.matched:,} "
                f"({_human_bytes(preview.matched_bytes)})")
    top = preview.top_prefixes()
    if top:
        out += "<br><br><b>Where the next run acts</b><br>" + "<br>".join(
            f"{html.escape(preview.scope + name)}: {count:,} "
            f"({_human_bytes(size)})" for name, count, size in top)
    return out


def caveats_html(preview) -> str:
    return "<b>What this cannot tell</b><ul>" + "".join(
        f"<li>{html.escape(text)}</li>" for text in preview.caveats()) + "</ul>"


class LifecyclePreviewDialog(DialogDismissMixin, QDialog):
    """Counts as the listing arrives, and can be stopped at any point."""

    # Rendered on the worker's thread: the totals are changing under it, so
    # only finished text crosses over.
    updated = pyqtSignal(str)

    def __init__(self, parent, model, rule):
        super().__init__(parent)
        self.setWindowTitle(f"Lifecycle rule preview — {model.bucket}")
        self.resize(560, 420)
        self.preview = None
        self._thread = None
        self._worker = None
        self._cancel = threading.Event()

        title = QLabel(f"{rule.get('ID') or 'rule'}: "
                       f"{summarize_lifecycle_rule(rule)}")
        title.setTextFormat(Qt.TextFormat.PlainText)
        title.setWordWrap(True)
        self.status = QLabel("Listing the bucket…")
        self.status.setWordWrap(True)
        self.figures = QLabel("")
        self.caveats = QLabel("")
        body = QVBoxLayout()
        for label in (self.figures, self.caveats):
            label.setWordWrap(True)
            label.setTextFormat(Qt.TextFormat.RichText)
            label.setAlignment(Qt.AlignmentFlag.AlignTop)
            label.setTextInteractionFlags(
                Qt.TextInteractionFlag.TextSelectableByMouse)
            body.addWidget(label)
        body.addStretch(1)
        page = QWidget()
        page.setLayout(body)
        area = QScrollArea()
        area.setWidgetResizable(True)
        area.setWidget(page)

        self.stop_btn = QPushButton("Stop")
        self.stop_btn.clicked.connect(lambda: self.stop())
        close = QPushButton("Close")
        close.clicked.connect(self.reject)
        row = QHBoxLayout()
        row.addWidget(self.stop_btn)
        row.addStretch(1)
        row.addWidget(close)
        layout = QVBoxLayout(self)
        layout.addWidget(title)
        layout.addWidget(self.status)
        layout.addWidget(area, 1)
        layout.addLayout(row)

        self.updated.connect(self.figures.setText)
        clone = model.clone_for_worker()
        self._thread = QThread(self)
        self._worker = FuncWorker(lambda _w: clone.preview_lifecycle_rule(
            rule, cancel_event=self._cancel,
            progress_cb=lambda p: self.updated.emit(preview_html(p))))
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(self._on_done)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()

    def stop(self):
        self._cancel.set()
        self.stop_btn.setEnabled(False)
        self.status.setText("Stopping…")

    def stop_threads(self):
        self._cancel.set()
        thread, self._thread, self._worker = self._thread, None, None
        join_qthread(thread)

    def _on_done(self, preview, exc):
        thread, self._thread, self._worker = self._thread, None, None
        join_qthread(thread)
        self.stop_btn.setEnabled(False)
        if exc is not None:
            partial = (" The figures below cover only the part that was "
                       "listed." if self.figures.text() else "")
            self.status.setText(
                ("Stopped." if isinstance(exc, TransferCancelled)
                 else f"Could not count: {exc}.") + partial)
            return
        self.preview = preview
        self.status.setText(
            f"Counted {preview.now:%Y-%m-%d %H:%M} UTC. The service runs "
            "rules about once a day.")
        self.figures.setText(preview_html(preview))
        self.caveats.setText(caveats_html(preview))
