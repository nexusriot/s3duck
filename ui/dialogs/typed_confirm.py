"""A confirmation that has to be typed, for what nothing can undo."""

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QDialog, QDialogButtonBox, QLabel, QLineEdit, QVBoxLayout,
)


class TypedConfirmDialog(QDialog):
    """
    States what will happen and stays shut until *word* is typed.

    A Yes button is pressed out of habit. This is for the few actions where
    habit costs data or locks it for years.
    """

    def __init__(self, parent, title, text, word, action):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.setMinimumWidth(480)
        self._word = word
        body = QLabel(text)
        body.setWordWrap(True)
        # Object names are in here: shown as text, never as markup.
        body.setTextFormat(Qt.TextFormat.PlainText)
        self.text = body
        self.entry = QLineEdit()
        self.entry.setPlaceholderText(word)
        self.buttons = QDialogButtonBox()
        self.ok = self.buttons.addButton(
            action, QDialogButtonBox.ButtonRole.AcceptRole)
        cancel = self.buttons.addButton(
            QDialogButtonBox.StandardButton.Cancel)
        cancel.setDefault(True)
        self.ok.setEnabled(False)
        self.ok.setAutoDefault(False)
        self.buttons.accepted.connect(self.accept)
        self.buttons.rejected.connect(self.reject)
        self.entry.textChanged.connect(
            lambda text: self.ok.setEnabled(text.strip() == self._word))
        lay = QVBoxLayout(self)
        lay.addWidget(body)
        lay.addWidget(QLabel(f"Type {word} to go on:"))
        lay.addWidget(self.entry)
        lay.addWidget(self.buttons)

    def accept(self):
        if self.entry.text().strip() == self._word:
            super().accept()
