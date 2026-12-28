"""Which files of a folder to transfer."""

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QDialog, QDialogButtonBox, QFormLayout, QLabel, QLineEdit,
    QPlainTextEdit, QVBoxLayout,
)

from core.transfer_filter import (
    TransferFilter, parse_age, parse_rule_lines, parse_size,
)


class TransferFilterDialog(QDialog):
    """Ordered include/exclude rules, a size range and an age range."""

    def __init__(self, parent, title):
        super().__init__(parent)
        self.setWindowTitle(title)
        self.setMinimumWidth(500)
        self._filter = TransferFilter()
        intro = QLabel(
            "One rule per line: “- pattern” leaves matching files out, "
            "“+ pattern” keeps them. Everything starts out kept and the last "
            "rule that matches a file decides. Patterns are matched against "
            "the path below the folder, or just the file name.\n"
            "Only photos:  - *  then  + *.jpg")
        intro.setWordWrap(True)
        intro.setTextFormat(Qt.TextFormat.PlainText)
        self.rules = QPlainTextEdit()
        self.rules.setPlaceholderText("- *.tmp\n- node_modules/\n+ keep.tmp")
        self.min_size, self.max_size = QLineEdit(), QLineEdit()
        self.newer, self.older = QLineEdit(), QLineEdit()
        for edit, hint in ((self.min_size, "e.g. 10 KB"),
                           (self.max_size, "e.g. 1.5 GB"),
                           (self.newer, "e.g. 7d — changed within that time"),
                           (self.older, "e.g. 12h — not changed since")):
            edit.setPlaceholderText(hint)
        form = QFormLayout()
        form.addRow("At least", self.min_size)
        form.addRow("At most", self.max_size)
        form.addRow("Newer than", self.newer)
        form.addRow("Older than", self.older)
        units = QLabel("Ages: 30m, 12h, 7d, 2w, 1y. Blank means no limit. "
                       "Empty folders are not created.")
        units.setWordWrap(True)
        self.problem = QLabel("")
        self.problem.setWordWrap(True)
        self.problem.setTextFormat(Qt.TextFormat.PlainText)
        self.problem.setStyleSheet("color: #b00020;")
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok
                                   | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        lay = QVBoxLayout(self)
        lay.addWidget(intro)
        lay.addWidget(self.rules, 1)
        lay.addLayout(form)
        lay.addWidget(units)
        lay.addWidget(self.problem)
        lay.addWidget(buttons)

    def build(self) -> TransferFilter:
        """The filter the form describes; ValueError when it is not valid."""
        return TransferFilter(
            rules=tuple(parse_rule_lines(self.rules.toPlainText())),
            min_size=parse_size(self.min_size.text()),
            max_size=parse_size(self.max_size.text()),
            newer_than=parse_age(self.newer.text()),
            older_than=parse_age(self.older.text()))

    def filter(self) -> TransferFilter:
        """The accepted filter."""
        return self._filter

    def accept(self):
        try:
            built = self.build()
            problem = built.problem()
        except ValueError as exc:
            problem = str(exc)
        else:
            if not problem and built.empty:
                problem = "Give at least one rule, size or age."
        if problem:
            self.problem.setText(problem)
            return
        self._filter = built
        super().accept()
