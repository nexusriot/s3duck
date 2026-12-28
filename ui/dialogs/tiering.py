"""Intelligent-Tiering archive configurations: the tab and its editor.
"""

from PyQt6.QtWidgets import (
    QCheckBox, QDialog, QDialogButtonBox, QFormLayout, QHBoxLayout, QLabel,
    QLineEdit, QListWidget, QMessageBox, QPushButton, QSpinBox, QVBoxLayout,
    QWidget,
)

from core.tiering import (
    ARCHIVE, DEEP_ARCHIVE, MAX_DAYS, MIN_DAYS, build_tiering,
    summarize_tiering, tiering_prefix, tiering_problem,
)
from utils import run_with_progress


class TieringDialog(QDialog):
    """One archive configuration."""

    def __init__(self, parent, config=None, taken=()):
        super().__init__(parent)
        self.setWindowTitle("Archive configuration")
        self.setMinimumWidth(460)
        self._base = dict(config) if config else None
        self._taken = set(taken)
        self._config = None
        config = dict(config or {})
        days = {t.get("AccessTier"): t.get("Days")
                for t in config.get("Tierings") or []}

        self.name = QLineEdit(str(config.get("Id") or ""))
        self.name.setPlaceholderText("archive-old-data")
        # The name is the document's address: changing it would make a second
        # configuration beside this one.
        self.name.setReadOnly(self._base is not None)
        self.prefix = QLineEdit(tiering_prefix(config))
        self.prefix.setPlaceholderText("logs/  (blank = the whole bucket)")
        self.enabled = QCheckBox("Enabled")
        self.enabled.setChecked(config.get("Status", "Enabled") == "Enabled")
        self.archive, self.archive_days = self._tier(
            "Archive Access after", ARCHIVE, days)
        self.deep, self.deep_days = self._tier(
            "Deep Archive Access after", DEEP_ARCHIVE, days)

        form = QFormLayout()
        form.addRow("Name", self.name)
        form.addRow("Applies to prefix", self.prefix)
        form.addRow(self.enabled)
        for check, spin in ((self.archive, self.archive_days),
                            (self.deep, self.deep_days)):
            row = QHBoxLayout()
            row.addWidget(check)
            row.addWidget(spin)
            row.addStretch(1)
            form.addRow(row)
        note = QLabel(
            "Only objects stored as INTELLIGENT_TIERING are affected, "
            "counting days without access. An object in an archive tier "
            "cannot be read until it is restored, which takes minutes to "
            "hours (up to 12 for Deep Archive Access).")
        note.setWordWrap(True)
        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self._accept)
        buttons.rejected.connect(self.reject)
        layout = QVBoxLayout(self)
        layout.addLayout(form)
        layout.addWidget(note)
        layout.addWidget(buttons)

    @staticmethod
    def _tier(text, tier, days):
        check = QCheckBox(text)
        spin = QSpinBox()
        spin.setRange(MIN_DAYS[tier], MAX_DAYS)
        spin.setSuffix(" days")
        spin.setValue(int(days.get(tier) or MIN_DAYS[tier]))
        check.setChecked(days.get(tier) is not None)
        spin.setEnabled(check.isChecked())
        check.toggled.connect(spin.setEnabled)
        return check, spin

    def config(self) -> dict:
        name = self.name.text().strip()
        if self._base is None and name in self._taken:
            raise ValueError(
                f"There is already a configuration named {name}; saving "
                "would replace it. Edit that one instead.")
        return build_tiering(
            name, prefix=self.prefix.text().strip(),
            enabled=self.enabled.isChecked(),
            archive_days=(self.archive_days.value()
                          if self.archive.isChecked() else None),
            deep_days=(self.deep_days.value()
                       if self.deep.isChecked() else None),
            base=self._base)

    def _accept(self):
        try:
            self._config = self.config()
        except ValueError as exc:
            QMessageBox.warning(self, "Archive configuration", str(exc))
            return
        self.accept()

    def result_config(self):
        return self._config


class TieringTab(QWidget):
    """
    The bucket's archive configurations. Each is a document of its own, so a
    change is written at once and leaves the others alone.
    """

    def __init__(self, main_window, model, writable, reload):
        super().__init__()
        self._mw = main_window
        self._model = model
        self._writable = bool(writable)
        self._reload = reload
        self._readable = False
        self.configs = []

        self.list = QListWidget()
        self.list.itemDoubleClicked.connect(lambda _i: self.edit())
        self.status = QLabel("")
        self.status.setWordWrap(True)
        self.add_btn = QPushButton("Add…")
        self.edit_btn = QPushButton("Edit…")
        self.remove_btn = QPushButton("Remove…")
        self.add_btn.clicked.connect(lambda: self.add())
        self.edit_btn.clicked.connect(lambda: self.edit())
        self.remove_btn.clicked.connect(lambda: self.remove())
        row = QHBoxLayout()
        for button in (self.add_btn, self.edit_btn, self.remove_btn):
            row.addWidget(button)
        row.addStretch(1)
        intro = QLabel(
            "Archive tiers for objects stored as INTELLIGENT_TIERING. The "
            "instant tiers need no setting; these optional ones cost less, "
            "but their objects must be restored before they can be read.")
        intro.setWordWrap(True)
        layout = QVBoxLayout(self)
        layout.addWidget(intro)
        layout.addWidget(self.list, 1)
        layout.addWidget(self.status)
        layout.addLayout(row)
        self.apply(None, "not read yet")

    def apply(self, configs, error=""):
        """Show what was read; an unread list is not an empty one."""
        self._readable = not error
        self.configs = list(configs or [])
        self.list.clear()
        for config in self.configs:
            state = "" if config.get("Status") == "Enabled" else "  [disabled]"
            self.list.addItem(f"{config.get('Id')}{state}\n    "
                              f"{summarize_tiering(config)}")
        if error:
            self.status.setText(f"Could not read them: {error}")
        else:
            self.status.setText(
                "" if self.configs else
                "No archive configuration: objects stay in the instant tiers.")
        for button in (self.add_btn, self.edit_btn, self.remove_btn):
            button.setEnabled(self.editable())

    def editable(self) -> bool:
        return self._writable and self._readable

    def _selected(self):
        index = self.list.currentRow()
        return (self.configs[index]
                if self.editable() and 0 <= index < len(self.configs) else None)

    def _write(self, title, call) -> bool:
        clone = self._model.clone_for_worker()
        _result, exc = run_with_progress(
            self, title, lambda _w: call(clone))
        if exc is not None:
            QMessageBox.critical(self, "Archive configuration", str(exc))
            return False
        # Read back after a cancel too: the request may well have landed.
        self._reload()
        return True

    def _save(self, config) -> bool:
        if QMessageBox.question(
                self, "Archive configuration",
                f"Write this to {self._model.bucket}?\n\n{config['Id']}: "
                f"{summarize_tiering(config)}\n\nObjects that reach these "
                "tiers cannot be opened or downloaded until they are "
                "restored.") != QMessageBox.StandardButton.Yes:
            return False
        return self._write("Saving the configuration…", lambda model:
                           model.put_tiering_configuration(
                               config, log_fn=self._mw.log))

    def add(self):
        if not self.editable():
            return False
        dlg = TieringDialog(self, taken=[c.get("Id") for c in self.configs])
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return False
        return self._save(dlg.result_config())

    def edit(self):
        config = self._selected()
        if config is None:
            return False
        problem = tiering_problem(config)
        if problem:
            QMessageBox.information(
                self, "Archive configuration",
                f"{problem} Editing it here would change what it covers. It "
                "can be removed here; change it in the AWS console instead.")
            return False
        dlg = TieringDialog(self, config)
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return False
        return self._save(dlg.result_config())

    def remove(self):
        config = self._selected()
        if config is None:
            return False
        name = config.get("Id")
        if QMessageBox.question(
                self, "Archive configuration",
                f"Remove 1 configuration, {name}, from {self._model.bucket}?"
                f"\n\n{summarize_tiering(config)}\n\nNo more objects will be "
                "archived by it; the ones already archived stay archived "
                "until they are restored.") != QMessageBox.StandardButton.Yes:
            return False
        return self._write("Removing the configuration…", lambda model:
                           model.delete_tiering_configuration(
                               name, log_fn=self._mw.log))
