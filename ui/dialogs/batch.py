"""S3 Batch Operations: describe a job, see the role it needs, steer it.
"""

from PyQt6.QtCore import Qt
from PyQt6.QtGui import QGuiApplication
from PyQt6.QtWidgets import (
    QAbstractItemView, QButtonGroup, QCheckBox, QComboBox, QDialog,
    QDialogButtonBox, QFormLayout, QGroupBox, QHBoxLayout, QInputDialog,
    QLabel, QLineEdit, QMessageBox, QPlainTextEdit, QPushButton, QRadioButton,
    QSpinBox, QStackedWidget, QTableWidget, QTableWidgetItem, QVBoxLayout,
    QWidget,
)
from core.batch_ops import (
    ARCHIVED_CLASSES, COPY_STORAGE_CLASSES, DEFAULT_PRIORITY,
    DEFAULT_REPORT_PREFIX, OPERATION_LABELS, OPERATIONS, RESTORE_TIERS,
    JobSpec, describe, describe_job_details, job_policies, parse_tags,
    validate,
)
from utils import run_with_progress

# The storage-class filter's choices when S3 builds the object list.
_ANY_CLASS = ""
_ARCHIVED = "archived"


def _plain_box(parent, icon, title, text):
    """A message box that shows service text as text, never as markup."""
    box = QMessageBox(icon, title, text, QMessageBox.StandardButton.Ok, parent)
    box.setTextFormat(Qt.TextFormat.PlainText)
    return box


class PolicyDialog(QDialog):
    """The trust and permissions policies a job's role needs, to copy."""

    def __init__(self, parent, trust, permissions):
        super().__init__(parent)
        self.setWindowTitle("IAM policy for this job")
        self.resize(620, 560)
        intro = QLabel(
            "Create an IAM role with this trust policy, attach the permissions "
            "policy, and paste the role's ARN into the job. Both are scoped to "
            "the buckets this job touches.")
        intro.setWordWrap(True)
        self.trust = QPlainTextEdit(trust)
        self.permissions = QPlainTextEdit(permissions)
        lay = QVBoxLayout(self)
        lay.addWidget(intro)
        for title, edit in (("Trust policy", self.trust),
                            ("Permissions policy", self.permissions)):
            edit.setReadOnly(True)
            head = QHBoxLayout()
            head.addWidget(QLabel(f"<b>{title}</b>"))
            head.addStretch(1)
            copy = QPushButton("Copy")
            copy.clicked.connect(
                lambda _=False, e=edit: QGuiApplication.clipboard().setText(
                    e.toPlainText()))
            head.addWidget(copy)
            lay.addLayout(head)
            lay.addWidget(edit, 1)
        close = QDialogButtonBox(QDialogButtonBox.StandardButton.Close)
        close.rejected.connect(self.reject)
        lay.addWidget(close)


class BatchJobDialog(QDialog):
    """
    Describe one Batch Operations job and create it.

    The job is created waiting for confirmation by default: S3 first works
    out how many objects it covers, and nothing changes until that number has
    been seen and the job confirmed from the Batch jobs window.
    """

    def __init__(self, parent, model, *, inventory_configs=(), role_arn="",
                 prefix=""):
        super().__init__(parent)
        self._model = model
        self._configs = list(inventory_configs or [])
        self._generator = model.batch_generator_supported()
        self.job_id = ""
        self.setWindowTitle(f"New batch job — {model.bucket}")
        self.resize(640, 640)

        # What to do.
        self.operation = QComboBox()
        for op in OPERATIONS:
            self.operation.addItem(OPERATION_LABELS[op], op)
        self.params = QStackedWidget()

        self.tags = QLineEdit()
        self.tags.setPlaceholderText("team=infra, project=duck")
        self.params.addWidget(self._page(
            ("Tags", self.tags),
            note="Replaces each object's whole tag set with these tags."))
        self.params.addWidget(self._page(
            note="Removes every tag from each object."))

        self.restore_days = QSpinBox()
        self.restore_days.setRange(1, 36500)
        self.restore_days.setValue(7)
        self.restore_days.setSuffix(" day(s)")
        self.restore_tier = QComboBox()
        for tier in RESTORE_TIERS:
            self.restore_tier.addItem(tier.capitalize(), tier)
        self.params.addWidget(self._page(
            ("Keep restored copy", self.restore_days),
            ("Retrieval tier", self.restore_tier),
            note="Batch restores use Bulk (cheapest, hours) or Standard. "
                 "Objects that are not archived fail as tasks and appear in "
                 "the report."))

        self.class_change = QComboBox()
        for cls in COPY_STORAGE_CLASSES:
            self.class_change.addItem(cls, cls)
        self.params.addWidget(self._page(
            ("New storage class", self.class_change),
            note="Each object is copied onto itself in the new class, keeping "
                 "its metadata. Objects over 5 GiB fail as tasks; change those "
                 "from the object's context menu."))

        self.dest_bucket = QLineEdit()
        self.dest_bucket.setPlaceholderText("destination bucket (same region)")
        self.dest_prefix = QLineEdit()
        self.dest_prefix.setPlaceholderText("optional key prefix, e.g. copies/")
        self.copy_class = QComboBox()
        self.copy_class.addItem("(keep each object's class)", "")
        for cls in COPY_STORAGE_CLASSES:
            self.copy_class.addItem(cls, cls)
        self.params.addWidget(self._page(
            ("Destination bucket", self.dest_bucket),
            ("Key prefix", self.dest_prefix),
            ("Storage class", self.copy_class),
            note="Copies keep their key under the prefix and their metadata. "
                 "Objects over 5 GiB fail as tasks."))
        self.operation.currentIndexChanged.connect(self._operation_changed)

        # Which objects.
        self.source_generate = QRadioButton("Every object under a prefix "
                                            "(S3 builds the list)")
        self.source_inventory = QRadioButton("The latest inventory report")
        self.source_csv = QRadioButton("A CSV manifest already in S3 "
                                       "(bucket,key per line)")
        self.sources = QButtonGroup(self)
        for i, button in enumerate((self.source_generate,
                                    self.source_inventory, self.source_csv)):
            self.sources.addButton(button, i)
        self.prefix = QLineEdit(prefix or "")
        self.prefix.setPlaceholderText("blank = the whole bucket")
        self.class_filter = QComboBox()
        self.class_filter.addItem("any storage class", _ANY_CLASS)
        self.class_filter.addItem("Glacier or Deep Archive", _ARCHIVED)
        for cls in COPY_STORAGE_CLASSES:
            self.class_filter.addItem(f"only {cls}", cls)
        self.inventory = QComboBox()
        for config in self._configs:
            self.inventory.addItem(
                f"{config['id']} → {config['destination_bucket']}", config["id"])
        self.manifest_bucket = QLineEdit()
        self.manifest_bucket.setPlaceholderText("bucket")
        self.manifest_key = QLineEdit()
        self.manifest_key.setPlaceholderText("path/to/manifest.csv")
        if not self._generator:
            self.source_generate.setEnabled(False)
            self.source_generate.setToolTip(
                "The installed boto3 is too old to ask S3 to build the list.")
        if not self._configs:
            self.source_inventory.setEnabled(False)
            self.source_inventory.setToolTip(
                "This bucket has no inventory configuration.")
        (self.source_generate if self._generator else self.source_csv
         ).setChecked(True)
        self.sources.idToggled.connect(lambda *_: self._sync_sources())

        objects = QGroupBox("Objects")
        ol = QFormLayout(objects)
        ol.addRow(self.source_generate)
        ol.addRow("    Prefix", self.prefix)
        ol.addRow("    Only", self.class_filter)
        ol.addRow(self.source_inventory)
        ol.addRow("    Report", self.inventory)
        ol.addRow(self.source_csv)
        manual = QHBoxLayout()
        manual.addWidget(self.manifest_bucket, 1)
        manual.addWidget(self.manifest_key, 2)
        ol.addRow("    Manifest", manual)

        # Who does it, and where the report goes.
        self.role = QLineEdit(role_arn or "")
        self.role.setPlaceholderText(
            "arn:aws:iam::123456789012:role/s3-batch-operations")
        policy = QPushButton("IAM policy for this job…")
        policy.clicked.connect(lambda: self.show_policy())
        self.report_bucket = QLineEdit(model.bucket or "")
        self.report_prefix = QLineEdit(DEFAULT_REPORT_PREFIX)
        self.failed_only = QCheckBox("Report failed tasks only")
        self.failed_only.setChecked(True)
        self.priority = QSpinBox()
        self.priority.setRange(0, 1_000_000)
        self.priority.setValue(DEFAULT_PRIORITY)
        self.description = QLineEdit()
        self.confirm = QCheckBox(
            "Wait for my confirmation before running (S3 counts the objects "
            "first)")
        self.confirm.setChecked(True)

        run = QGroupBox("Run")
        rl = QFormLayout(run)
        role_row = QHBoxLayout()
        role_row.addWidget(self.role, 1)
        role_row.addWidget(policy)
        rl.addRow("IAM role", role_row)
        report_row = QHBoxLayout()
        report_row.addWidget(self.report_bucket, 1)
        report_row.addWidget(self.report_prefix, 1)
        rl.addRow("Report to", report_row)
        rl.addRow("", self.failed_only)
        rl.addRow("Priority", self.priority)
        rl.addRow("Description", self.description)
        rl.addRow("", self.confirm)

        what = QGroupBox("Operation")
        wl = QVBoxLayout(what)
        wl.addWidget(self.operation)
        wl.addWidget(self.params)

        self.problems = QLabel("")
        self.problems.setWordWrap(True)
        self.problems.setTextFormat(Qt.TextFormat.PlainText)
        self.problems.setStyleSheet("color: #b00020;")

        buttons = QDialogButtonBox()
        self.create_button = buttons.addButton(
            "Create job", QDialogButtonBox.ButtonRole.AcceptRole)
        buttons.addButton(QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self.create)
        buttons.rejected.connect(self.reject)

        lay = QVBoxLayout(self)
        lay.addWidget(what)
        lay.addWidget(objects)
        lay.addWidget(run)
        lay.addWidget(self.problems)
        lay.addWidget(buttons)
        self._operation_changed()
        self._sync_sources()

    @staticmethod
    def _page(*rows, note=""):
        page = QWidget()
        form = QFormLayout(page)
        form.setContentsMargins(0, 0, 0, 0)
        for label, widget in rows:
            form.addRow(label, widget)
        if note:
            text = QLabel(note)
            text.setWordWrap(True)
            form.addRow(text)
        return page


    def prefill(self, preset):
        """
        Fill the form from a bulk edit: "operation" and, as they apply,
        "prefix", "tags" (as typed text), "days", "tier", "storage_class".
        """
        index = self.operation.findData(preset.get("operation"))
        if index >= 0:
            self.operation.setCurrentIndex(index)
        if "prefix" in preset:
            self.prefix.setText(preset["prefix"])
        if preset.get("tags"):
            self.tags.setText(preset["tags"])
        if preset.get("days"):
            self.restore_days.setValue(int(preset["days"]))
        for name, combo in (("tier", self.restore_tier),
                            ("storage_class", self.class_change)):
            at = combo.findData(preset.get(name)) if preset.get(name) else -1
            if at >= 0:
                combo.setCurrentIndex(at)

    def _operation_changed(self):
        self.params.setCurrentIndex(self.operation.currentIndex())
        # A restore only makes sense for archived objects; saying so in the
        # filter turns thousands of failed tasks into a smaller list.
        if self.operation_key() == "restore" and \
                self.class_filter.currentData() == _ANY_CLASS:
            self.class_filter.setCurrentIndex(
                self.class_filter.findData(_ARCHIVED))

    def _sync_sources(self):
        kind = self.manifest_kind()
        self.prefix.setEnabled(kind == "generate")
        self.class_filter.setEnabled(kind == "generate")
        self.inventory.setEnabled(kind == "inventory")
        self.manifest_bucket.setEnabled(kind == "csv")
        self.manifest_key.setEnabled(kind == "csv")

    def operation_key(self) -> str:
        return self.operation.currentData()

    def manifest_kind(self) -> str:
        return ("generate", "inventory", "csv")[max(0, self.sources.checkedId())]

    def _inventory_config(self):
        index = self.inventory.currentIndex()
        return self._configs[index] if 0 <= index < len(self._configs) else None

    def spec(self) -> JobSpec:
        """The job as the form describes it (manifest ETag not looked up)."""
        op = self.operation_key()
        try:
            tags = parse_tags(self.tags.text()) if op == "tag" else ()
        except ValueError:
            tags = ()
        filt = self.class_filter.currentData()
        kind = self.manifest_kind()
        manifest_bucket = manifest_key = ""
        if kind == "csv":
            manifest_bucket = self.manifest_bucket.text().strip()
            manifest_key = self.manifest_key.text().strip()
        elif kind == "inventory" and self._inventory_config():
            manifest_bucket = self._inventory_config()["destination_bucket"]
        return JobSpec(
            operation=op,
            source_bucket=self._model.bucket or "",
            region=self._model.batch_region(),
            role_arn=self.role.text().strip(),
            manifest_kind=kind,
            prefix=self.prefix.text().strip(),
            storage_class_filter=(ARCHIVED_CLASSES if filt == _ARCHIVED
                                  else (filt,) if filt else ()),
            manifest_bucket=manifest_bucket,
            manifest_key=manifest_key,
            tags=tags,
            restore_days=self.restore_days.value(),
            restore_tier=self.restore_tier.currentData(),
            target_storage_class=(self.class_change.currentData()
                                  if op == "storage_class"
                                  else self.copy_class.currentData()
                                  if op == "copy" else ""),
            dest_bucket=self.dest_bucket.text().strip(),
            dest_prefix=self.dest_prefix.text().strip(),
            report_bucket=self.report_bucket.text().strip(),
            report_prefix=self.report_prefix.text().strip(),
            failed_only=self.failed_only.isChecked(),
            priority=self.priority.value(),
            description=self.description.text().strip(),
            confirm=self.confirm.isChecked(),
        )

    def form_problems(self) -> list:
        """What is wrong before anything is looked up on the server."""
        problems = []
        if self.operation_key() == "tag":
            try:
                parse_tags(self.tags.text())
            except ValueError as exc:
                problems.append(str(exc))
        spec = self.spec()
        # The ETag is looked up at creation time; do not complain about it yet.
        spec.manifest_etag = spec.manifest_etag or "pending"
        if spec.manifest_kind == "inventory" and not spec.manifest_key:
            spec.manifest_key = "pending"
        problems.extend(validate(spec, generator_supported=self._generator))
        return problems


    def show_policy(self):
        spec = self.spec()
        if spec.manifest_kind == "inventory" and not spec.manifest_bucket:
            spec.manifest_bucket = spec.source_bucket
        if spec.manifest_kind == "csv" and not spec.manifest_key:
            spec.manifest_key = "manifest.csv"
        trust, permissions = job_policies(spec)
        dlg = PolicyDialog(self, trust, permissions)
        dlg.exec()
        return dlg

    def _resolve_manifest(self, spec, clone) -> JobSpec:
        """Find the inventory manifest and read the manifest's ETag."""
        if spec.manifest_kind == "inventory":
            spec.manifest_key = clone.find_latest_inventory(
                self._inventory_config())
            if not spec.manifest_key:
                raise ValueError(
                    "No report has been delivered for this inventory "
                    "configuration yet.")
        if spec.manifest_kind in ("inventory", "csv"):
            spec.manifest_etag = clone.object_etag(
                spec.manifest_bucket, spec.manifest_key)
        return spec

    def create(self):
        problems = self.form_problems()
        if problems:
            self.problems.setText("\n".join(problems))
            return False
        self.problems.setText("")
        spec = self.spec()
        clone = self._model.clone_for_worker()

        def work(_w):
            return clone.create_batch_job(self._resolve_manifest(spec, clone))

        job_id, exc = run_with_progress(self, "Creating the batch job…", work)
        if exc is not None:
            self.problems.setText(str(exc))
            return False
        if not job_id:
            return False          # cancelled while waiting
        self.job_id = job_id
        self.accept()
        return True

    def summary(self) -> str:
        return describe(self.spec())


class BatchJobsDialog(QDialog):
    """The account's recent jobs in this region, and what can be done next."""

    COLUMNS = ("Created", "Operation", "Description", "Status", "Tasks",
               "Priority")

    def __init__(self, parent, model, *, read_only=False, highlight=""):
        super().__init__(parent)
        self._model = model
        self._read_only = bool(read_only)
        self._highlight = highlight
        self.jobs = []
        self.setWindowTitle(f"Batch jobs — {model.batch_region()}")
        self.resize(900, 420)

        self.table = QTableWidget(0, len(self.COLUMNS))
        self.table.setHorizontalHeaderLabels(self.COLUMNS)
        self.table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(
            QAbstractItemView.SelectionMode.SingleSelection)
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.verticalHeader().setVisible(False)
        self.table.horizontalHeader().setStretchLastSection(True)
        self.table.itemSelectionChanged.connect(self._sync_buttons)
        self.table.cellDoubleClicked.connect(lambda *_: self.show_details())

        self.status = QLabel("")
        self.status.setWordWrap(True)
        self.status.setTextFormat(Qt.TextFormat.PlainText)

        refresh = QPushButton("Refresh")
        refresh.clicked.connect(lambda: self.refresh())
        self.details_button = QPushButton("Details…")
        self.details_button.clicked.connect(lambda: self.show_details())
        self.run_button = QPushButton("Run")
        self.run_button.setToolTip("Confirm a job that is waiting for you")
        self.run_button.clicked.connect(lambda: self.confirm_selected())
        self.cancel_button = QPushButton("Cancel job")
        self.cancel_button.clicked.connect(lambda: self.cancel_selected())
        self.priority_button = QPushButton("Priority…")
        self.priority_button.clicked.connect(lambda: self.change_priority())
        close = QPushButton("Close")
        close.clicked.connect(self.reject)

        row = QHBoxLayout()
        for button in (refresh, self.details_button, self.run_button,
                       self.cancel_button, self.priority_button):
            row.addWidget(button)
        row.addStretch(1)
        row.addWidget(close)
        lay = QVBoxLayout(self)
        lay.addWidget(self.table, 1)
        lay.addWidget(self.status)
        lay.addLayout(row)
        if self._read_only:
            self.status.setText("Read-only profile: jobs can be watched, not "
                                "confirmed, cancelled or re-prioritised.")
        self._sync_buttons()

    def selected(self):
        rows = self.table.selectionModel().selectedRows()
        if not rows:
            return None
        index = rows[0].row()
        return self.jobs[index] if 0 <= index < len(self.jobs) else None

    def _sync_buttons(self):
        job = self.selected()
        writable = not self._read_only
        self.details_button.setEnabled(job is not None)
        self.run_button.setEnabled(bool(job and writable and job["can_confirm"]))
        self.cancel_button.setEnabled(bool(job and writable and job["can_cancel"]))
        self.priority_button.setEnabled(
            bool(job and writable and not job["finished"]))

    def _call(self, title, fn):
        clone = self._model.clone_for_worker()
        result, exc = run_with_progress(self, title, lambda _w: fn(clone))
        if exc is not None:
            _plain_box(self, QMessageBox.Icon.Warning, "Batch jobs",
                       str(exc)).exec()
            return None
        return result

    def refresh(self):
        jobs = self._call("Reading batch jobs…", lambda c: c.list_batch_jobs())
        if jobs is None:
            return False
        self.set_jobs(jobs)
        return True

    def set_jobs(self, jobs):
        keep = self.selected()
        keep_id = (keep or {}).get("id") or self._highlight
        self.jobs = list(jobs)
        self.table.setRowCount(0)
        for job in self.jobs:
            row = self.table.rowCount()
            self.table.insertRow(row)
            for col, text in enumerate((job["created"], job["operation"],
                                        job["description"], job["status_text"],
                                        job["progress_text"],
                                        str(job["priority"]))):
                item = QTableWidgetItem(text)
                item.setToolTip(job["id"])
                self.table.setItem(row, col, item)
            if job["id"] == keep_id:
                self.table.selectRow(row)
        waiting = sum(1 for j in self.jobs if j["awaiting_confirmation"])
        if not self._read_only:
            self.status.setText(
                f"{len(self.jobs)} job(s)"
                + (f"; {waiting} waiting for confirmation — select one and "
                   "press Run once its task count looks right." if waiting
                   else "."))
        self.table.resizeColumnsToContents()
        self._sync_buttons()

    def show_details(self):
        job = self.selected()
        if job is None:
            return None
        found = self._call("Reading the job…",
                           lambda c: c.describe_batch_job(job["id"]))
        if found is None:
            return None
        box = _plain_box(self, QMessageBox.Icon.Information, "Batch job",
                         describe_job_details(found))
        box.exec()
        return box

    def confirm_selected(self):
        job = self.selected()
        if job is None or not job["can_confirm"] or self._read_only:
            return False
        answer = QMessageBox.question(
            self, "Run batch job",
            f"Run \"{job['description']}\" on {job['total']:,} object(s)?\n\n"
            "It cannot be undone once tasks have run.")
        if answer != QMessageBox.StandardButton.Yes:
            return False
        if self._call("Confirming…",
                      lambda c: c.confirm_batch_job(job["id"])) is None:
            return False
        return self.refresh()

    def cancel_selected(self):
        job = self.selected()
        if job is None or not job["can_cancel"] or self._read_only:
            return False
        answer = QMessageBox.question(
            self, "Cancel batch job",
            f"Cancel \"{job['description']}\"? Tasks that already ran stay "
            "done.")
        if answer != QMessageBox.StandardButton.Yes:
            return False
        if self._call("Cancelling…",
                      lambda c: c.cancel_batch_job(job["id"])) is None:
            return False
        return self.refresh()

    def change_priority(self):
        job = self.selected()
        if job is None or job["finished"] or self._read_only:
            return False
        value, ok = QInputDialog.getInt(
            self, "Job priority", "Higher runs first:", job["priority"],
            0, 2147483647)
        if not ok:
            return False
        if self._call("Changing priority…",
                      lambda c: c.set_batch_job_priority(job["id"], value)) is None:
            return False
        return self.refresh()
