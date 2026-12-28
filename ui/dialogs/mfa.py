"""Asking for the one-time code that starts an MFA session."""

from PyQt6.QtWidgets import (
    QDialog, QDialogButtonBox, QLabel, QLineEdit, QVBoxLayout,
)

from core.credentials import code_problem
from utils import run_with_progress


class MfaCodeDialog(QDialog):
    """One field for the code; what is typed is used once and not kept."""

    def __init__(self, parent, role, problem=""):
        super().__init__(parent)
        self.setWindowTitle("One-time code")
        what = (f"to assume {role.role_arn}" if role.role_arn
                else "to start a session")
        label = QLabel(f"Enter the current code of the MFA device\n"
                       f"{role.mfa_serial}\n{what}.")
        label.setWordWrap(True)
        self.codeEdit = QLineEdit()
        self.codeEdit.setMaxLength(6)
        self.codeEdit.setPlaceholderText("123456")
        self.codeEdit.textChanged.connect(self._sync)
        self.problemLabel = QLabel(str(problem or ""))
        self.problemLabel.setWordWrap(True)
        self.problemLabel.setStyleSheet("color: #c62828;")
        self.problemLabel.setVisible(bool(problem))
        self.buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel)
        self.buttons.accepted.connect(self.accept)
        self.buttons.rejected.connect(self.reject)
        layout = QVBoxLayout(self)
        layout.addWidget(label)
        layout.addWidget(self.codeEdit)
        layout.addWidget(self.problemLabel)
        layout.addWidget(self.buttons)
        self._sync()

    def _sync(self):
        self.buttons.button(QDialogButtonBox.StandardButton.Ok).setEnabled(
            not code_problem(self.codeEdit.text()))

    def code(self) -> str:
        return self.codeEdit.text().strip()


def unlock_session(parent, model, *, force=False) -> bool:
    """
    Start the MFA session *model* needs, asking on the GUI thread.

    True when the model can be used, which for a profile without MFA is at
    once. *force* asks even though the current session has not ended. The
    request to STS runs off the GUI thread; a refused code is asked for again
    with the reason, because a mistyped digit is the usual one.
    """
    source = getattr(model, "credential_source", None)
    return source is None or unlock_source(parent, source, force=force)


def unlock_source(parent, source, *, force=False) -> bool:
    """unlock_session for a credential source on its own."""
    if source.needs_code is not True or (
            source.has_keys and not source.ended and not force):
        return True
    problem = ""
    while True:
        dialog = MfaCodeDialog(parent, source.role, problem)
        if dialog.exec() != QDialog.DialogCode.Accepted:
            return False
        code = dialog.code()
        seen = source.generation
        result, exc = run_with_progress(
            parent, "Starting the session…",
            lambda _worker: source.renew(code, seen=seen))
        if exc is None:
            return result is not None
        problem = str(exc)
