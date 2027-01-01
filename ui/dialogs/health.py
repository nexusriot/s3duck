"""One report on what is worth a look in a bucket's settings."""

import threading

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QApplication, QDialog, QFrame, QGridLayout, QHBoxLayout, QLabel,
    QProgressBar, QPushButton, QScrollArea, QVBoxLayout, QWidget,
)

from core.bucket_health import (
    FINE, LEVEL_NAMES, PROBLEM, UNKNOWN, WARNING, findings_text,
    summarize_findings,
)
from core.errors import TransferCancelled
from ui.dialogs.tags import _BackgroundCallMixin

# A mark and a word as well as a colour: readable without telling colours
# apart, on light and dark alike.
MARKS = {PROBLEM: ("✖", "#d03b3b"), WARNING: ("▲", "#c98500"),
         UNKNOWN: ("?", "#808080"), FINE: ("✔", "#2e9e4f")}
FIX_LABELS = {"settings": "Bucket settings…", "versioning": "Versioning…",
              "uploads": "Incomplete uploads…"}


def _plain(text, bold=False) -> QLabel:
    label = QLabel(text)
    label.setTextFormat(Qt.TextFormat.PlainText)
    label.setWordWrap(True)
    label.setTextInteractionFlags(
        Qt.TextInteractionFlag.TextSelectableByMouse)
    if bold:
        font = label.font()
        font.setBold(True)
        label.setFont(font)
    return label


class BucketHealthDialog(_BackgroundCallMixin, QDialog):
    """
    Runs the check, shows its findings, and opens what settles each.

    *fix(kind, tab)* opens one of the window's own dialogs. None when the
    bucket is not the open one: those dialogs work on the open bucket.
    """

    def __init__(self, parent, model, bucket, fix=None):
        super().__init__(parent)
        self._model = model
        self._bucket = bucket
        self._fix = fix
        self._cancel = threading.Event()
        self.findings = []
        self.setWindowTitle(f"Bucket health — {bucket}")
        self.resize(720, 560)

        self.headline = _plain("", bold=True)
        self.bar = QProgressBar()
        self.bar.setRange(0, 0)
        self.rows = QWidget()
        self.grid = QGridLayout()
        self.grid.setColumnStretch(1, 1)
        packed = QVBoxLayout(self.rows)
        packed.addLayout(self.grid)
        packed.addStretch(1)
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setFrameShape(QFrame.Shape.NoFrame)
        scroll.setHorizontalScrollBarPolicy(
            Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        scroll.setWidget(self.rows)
        self.hint = _plain(
            "Open this bucket to change its settings from here."
            if fix is None else "")
        self.hint.setVisible(fix is None)

        self.again = QPushButton("Check again")
        self.again.clicked.connect(lambda: self.check())
        self.copy = QPushButton("Copy as text")
        self.copy.clicked.connect(lambda: QApplication.clipboard().setText(
            findings_text(self._bucket, self.findings)))
        close = QPushButton("Close")
        close.clicked.connect(self.reject)
        close.setDefault(True)
        bottom = QHBoxLayout()
        bottom.addWidget(self.again)
        bottom.addWidget(self.copy)
        bottom.addStretch(1)
        bottom.addWidget(close)

        lay = QVBoxLayout(self)
        lay.addWidget(self.headline)
        lay.addWidget(self.bar)
        lay.addWidget(scroll, 1)
        lay.addWidget(self.hint)
        lay.addLayout(bottom)
        self.check()

    def check(self):
        if self.busy():
            return
        self._cancel = cancel = threading.Event()
        self.headline.setText("Reading the bucket's settings…")
        self._show([])
        self.bar.show()
        self.again.setEnabled(False)
        self.copy.setEnabled(False)
        self._run(
            lambda _worker: self._model.bound_to_bucket(
                self._bucket).check_bucket_health(cancel), self._on_checked)

    def stop_threads(self):
        self._cancel.set()
        super().stop_threads()

    def _on_checked(self, findings, exc):
        self._stop_thread()
        self.bar.hide()
        self.again.setEnabled(True)
        if exc is not None:
            if not isinstance(exc, TransferCancelled):
                self.headline.setText(f"The check could not be made: {exc}")
            return
        self.headline.setText(summarize_findings(findings))
        self.copy.setEnabled(True)
        self._show(findings)

    def _show(self, findings):
        self.findings = list(findings)
        while self.grid.count():
            widget = self.grid.takeAt(0).widget()
            if widget is not None:
                widget.hide()
                widget.deleteLater()
        for row, finding in enumerate(self.findings):
            mark, colour = MARKS[finding.level]
            level = QLabel(f"{mark} {LEVEL_NAMES[finding.level]}")
            level.setStyleSheet(f"color: {colour}; font-weight: bold;")
            top = Qt.AlignmentFlag.AlignTop
            self.grid.addWidget(level, 2 * row, 0, top)
            self.grid.addWidget(_plain(finding.title, bold=True), 2 * row, 1)
            self.grid.addWidget(_plain(finding.detail), 2 * row + 1, 1)
            if finding.fix and self._fix is not None:
                button = QPushButton(FIX_LABELS[finding.fix[0]])
                button.setAutoDefault(False)
                button.clicked.connect(
                    lambda _checked=False, fix=finding.fix: self._settle(fix))
                self.grid.addWidget(button, 2 * row, 2, 2, 1, top)

    def _settle(self, fix):
        self._fix(*fix)
        # Whatever was done there, this report is from before it.
        self.check()
