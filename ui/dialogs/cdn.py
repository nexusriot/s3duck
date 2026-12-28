"""Confirming a CloudFront invalidation asked for by hand."""

from PyQt6.QtWidgets import (
    QDialog, QDialogButtonBox, QLabel, QPlainTextEdit, QVBoxLayout,
)

from core.cdn import parse_paths


class CdnInvalidateDialog(QDialog):
    """The paths about to be cleared, editable, and how many they are."""

    def __init__(self, parent, distribution, paths):
        super().__init__(parent)
        self.setWindowTitle("Invalidate CDN cache")
        self.resize(560, 320)
        label = QLabel(
            f"CloudFront distribution {distribution} will fetch these paths "
            "from the bucket again. One path per line; a * at the end clears "
            "everything that starts with it and counts as one path. AWS "
            "charges for more than 1000 paths a month.")
        label.setWordWrap(True)
        self.pathsEdit = QPlainTextEdit("\n".join(paths))
        self.pathsEdit.textChanged.connect(self._sync)
        self.problemLabel = QLabel("")
        self.problemLabel.setStyleSheet("color: #c62828;")
        self.buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel)
        self.buttons.accepted.connect(self.accept)
        self.buttons.rejected.connect(self.reject)
        layout = QVBoxLayout(self)
        layout.addWidget(label)
        layout.addWidget(self.pathsEdit)
        layout.addWidget(self.problemLabel)
        layout.addWidget(self.buttons)
        self._sync()

    def _sync(self):
        problem, count = "", 0
        try:
            count = len(self.paths())
        except ValueError as exc:
            problem = str(exc)
        self.problemLabel.setText(problem)
        button = self.buttons.button(QDialogButtonBox.StandardButton.Ok)
        button.setText(f"Invalidate {count} path{'' if count == 1 else 's'}")
        button.setEnabled(bool(count) and not problem)

    def paths(self) -> list:
        return parse_paths(self.pathsEdit.toPlainText())
