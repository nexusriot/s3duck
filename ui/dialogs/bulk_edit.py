"""Edits of every object in a selection: metadata, ACL, legal hold and
retention.
"""

from datetime import datetime, timedelta, timezone

from PyQt6.QtCore import QDateTime, Qt
from PyQt6.QtWidgets import (
    QButtonGroup, QCheckBox, QComboBox, QDateTimeEdit, QDialog,
    QDialogButtonBox, QFormLayout, QHBoxLayout, QHeaderView, QLabel,
    QLineEdit, QPushButton, QRadioButton, QTableWidget, QTableWidgetItem,
    QVBoxLayout,
)

from core.bulk_edit import (
    CANNED_ACLS, HEADERS, PUBLIC_ACLS, is_noop, metadata_edit,
)
from core.retention import COMPLIANCE, MODES, assess_retention_change

_KEEP, _SET, _REMOVE = "keep", "set", "remove"


class _BulkDialog(QDialog):
    """The frame they share: what it applies to, a problem line, buttons."""

    def __init__(self, parent, title, scope_text):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.setMinimumWidth(540)
        self._lay = QVBoxLayout(self)
        head = self._note(f"Applies to {scope_text}.")
        self._lay.addWidget(head)
        self.problem = self._note("")
        self.problem.setStyleSheet("color: #b00020;")
        self.buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel)
        self.ok = self.buttons.button(QDialogButtonBox.StandardButton.Ok)
        self.ok.setText("Apply")
        self.buttons.accepted.connect(self.accept)
        self.buttons.rejected.connect(self.reject)

    @staticmethod
    def _note(text):
        label = QLabel(text)
        label.setWordWrap(True)
        label.setTextFormat(Qt.TextFormat.PlainText)
        return label

    def _finish(self):
        self._lay.addWidget(self.problem)
        self._lay.addWidget(self.buttons)


class BulkMetadataDialog(_BulkDialog):
    """Set or remove headers and user metadata; the rest stays as it is."""

    def __init__(self, parent, scope_text, archived=0):
        super().__init__(parent, "Edit metadata on selection", scope_text)
        self.resize(600, 560)
        self._edit = None
        self.actions, self.values = {}, {}
        form = QFormLayout()
        hints = {
            "content_type": "text/html; charset=utf-8",
            "cache_control": "public, max-age=86400",
            "content_disposition": "attachment",
            "content_encoding": "gzip",
            "content_language": "en",
            "expires": "2027-01-31 18:00 (UTC)",
        }
        for name, label in HEADERS.items():
            action = QComboBox()
            action.addItem("Leave as is", _KEEP)
            action.addItem("Set to", _SET)
            action.addItem("Reset to binary/octet-stream"
                           if name == "content_type" else "Remove", _REMOVE)
            value = QLineEdit()
            value.setPlaceholderText(hints[name])
            # Typing a value is choosing to set it.
            value.textEdited.connect(
                lambda _t, a=action: a.setCurrentIndex(a.findData(_SET)))
            row = QHBoxLayout()
            row.addWidget(action)
            row.addWidget(value, 1)
            form.addRow(label, row)
            self.actions[name], self.values[name] = action, value
        self._lay.addLayout(form)

        self.table = QTableWidget(0, 2)
        self.table.setHorizontalHeaderLabels(["x-amz-meta- key", "Value"])
        self.table.horizontalHeader().setSectionResizeMode(
            QHeaderView.ResizeMode.Stretch)
        self.table.verticalHeader().hide()
        add = QPushButton("Add row")
        add.clicked.connect(lambda: self.add_row())
        drop = QPushButton("Remove row")
        drop.clicked.connect(
            lambda: self.table.removeRow(self.table.currentRow()))
        tools = QHBoxLayout()
        tools.addWidget(add)
        tools.addWidget(drop)
        tools.addStretch(1)
        self.remove_keys = QLineEdit()
        self.remove_keys.setPlaceholderText(
            "User metadata keys to delete, comma separated")
        self.clear = QCheckBox("Remove all existing user metadata first")
        self._lay.addWidget(QLabel("User metadata to set:"))
        self._lay.addWidget(self.table, 1)
        self._lay.addLayout(tools)
        self._lay.addWidget(self.remove_keys)
        self._lay.addWidget(self.clear)

        note = ("Each object is copied onto itself inside S3, keeping its "
                "tags, storage class, encryption and every header not named "
                "here. As with any S3 copy, its date changes and its object "
                "ACL and Object Lock settings fall back to the bucket's "
                "defaults; with versioning on, a new version is stored.")
        if archived:
            note += (f"\n\n{archived:,} archived object(s) will be skipped: "
                     "they cannot be read without a restore.")
        self._lay.addWidget(self._note(note))
        self.add_row()
        self._finish()

    def add_row(self, key="", value=""):
        row = self.table.rowCount()
        self.table.insertRow(row)
        self.table.setItem(row, 0, QTableWidgetItem(key))
        self.table.setItem(row, 1, QTableWidgetItem(value))

    def _cell(self, row, column) -> str:
        item = self.table.item(row, column)
        return item.text().strip() if item else ""

    def build(self) -> dict:
        """The edit the form describes; ValueError when it is not valid."""
        headers = {}
        for name, action in self.actions.items():
            if action.currentData() == _SET:
                headers[name] = self.values[name].text()
            elif action.currentData() == _REMOVE:
                headers[name] = None
        added = {}
        for row in range(self.table.rowCount()):
            key, value = self._cell(row, 0), self._cell(row, 1)
            if not key:
                if value:
                    raise ValueError(f"The value '{value}' has no key.")
                continue
            if key in added:
                raise ValueError(f"The metadata key '{key}' is given twice.")
            added[key] = value
        return metadata_edit(
            headers, added, self.remove_keys.text().split(","),
            self.clear.isChecked())

    def edit(self):
        """The accepted edit."""
        return self._edit

    def accept(self):
        # Finish the cell being typed in: OK by Enter would lose it.
        self.table.setCurrentItem(None)
        try:
            edit = self.build()
        except ValueError as exc:
            self.problem.setText(str(exc))
            return
        if is_noop(edit):
            self.problem.setText("Nothing to change yet.")
            return
        self._edit = edit
        super().accept()


class BulkAclDialog(_BulkDialog):
    """Replace every object's ACL with a canned one."""

    def __init__(self, parent, scope_text):
        super().__init__(parent, "Set ACL on selection", scope_text)
        self.choice = QComboBox()
        for acl, label in CANNED_ACLS.items():
            self.choice.addItem(label, acl)
        self.understood = QCheckBox("I want people outside this account to "
                                    "be able to read these objects")
        self._lay.addWidget(self.choice)
        self._lay.addWidget(self._note(
            "Replaces every grant the objects have now. Buckets with Object "
            "Ownership set to BucketOwnerEnforced (the AWS default) do not "
            "accept ACLs, and Block Public Access can refuse public ones."))
        self._lay.addWidget(self.understood)
        self.choice.currentIndexChanged.connect(lambda _i: self._sync())
        self.understood.toggled.connect(lambda _on: self._sync())
        self._finish()
        self._sync()

    def acl(self) -> str:
        return self.choice.currentData()

    def _sync(self):
        public = self.acl() in PUBLIC_ACLS
        self.understood.setVisible(public)
        self.ok.setEnabled(not public or self.understood.isChecked())


class BulkLegalHoldDialog(_BulkDialog):
    """Place or release a legal hold on every object."""

    def __init__(self, parent, scope_text):
        super().__init__(parent, "Legal hold on selection", scope_text)
        self.place = QRadioButton(
            "Place a legal hold: this version of each object cannot be "
            "deleted until the hold is released")
        self.release = QRadioButton("Release the legal hold")
        self._group = QButtonGroup(self)
        for button in (self.place, self.release):
            self._group.addButton(button)
            self._lay.addWidget(button)
            button.toggled.connect(lambda _on: self._sync())
        self._finish()
        self._sync()

    def on(self) -> bool:
        return self.place.isChecked()

    def _sync(self):
        # Neither is chosen for the user: the two are opposites.
        self.ok.setEnabled(self.place.isChecked() or self.release.isChecked())


class BulkRetentionDialog(_BulkDialog):
    """Lock every object until a date."""

    def __init__(self, parent, scope_text, now=None):
        super().__init__(parent, "Retention on selection", scope_text)
        self._now = now
        self.mode = QComboBox()
        self.mode.addItems(MODES)
        self.until = QDateTimeEdit()
        self.until.setCalendarPopup(True)
        self.until.setDisplayFormat("yyyy-MM-dd HH:mm")
        start = (now or datetime.now(timezone.utc)) + timedelta(days=30)
        self.until.setDateTime(
            QDateTime.fromSecsSinceEpoch(int(start.timestamp())))
        self.bypass = QCheckBox(
            "Also shorten longer GOVERNANCE locks (needs "
            "s3:BypassGovernanceRetention)")
        form = QFormLayout()
        form.addRow("Mode", self.mode)
        form.addRow("Retain until (local time)", self.until)
        self._lay.addLayout(form)
        self._lay.addWidget(self.bypass)
        self.explain = self._note("")
        self._lay.addWidget(self.explain)
        self.mode.currentIndexChanged.connect(lambda _i: self._sync())
        self.until.dateTimeChanged.connect(lambda _d: self._sync())
        self._finish()
        self._sync()

    def chosen(self) -> tuple:
        """``(mode, aware datetime, bypass)``."""
        stamp = self.until.dateTime().toSecsSinceEpoch()
        return (self.mode.currentText(),
                datetime.fromtimestamp(stamp, tz=timezone.utc),
                self.bypass.isChecked())

    def _sync(self):
        mode, until, _bypass = self.chosen()
        problem, _needs, irreversible = assess_retention_change(
            "", None, mode, until, now=self._now)
        self.explain.setText(
            "COMPLIANCE cannot be shortened or removed by anyone, the "
            "account root included, until the date passes. The objects keep "
            "being billed until then."
            if irreversible or mode == COMPLIANCE else
            "GOVERNANCE can be lifted later by someone with "
            "s3:BypassGovernanceRetention. Objects already locked for longer "
            "are left as they are and listed as failed, unless the box above "
            "is ticked.")
        self.problem.setText(problem)
        self.ok.setEnabled(not problem)
