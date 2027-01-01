"""Lifecycle, CORS, policy, encryption, access, logging, replication and
Object Lock for one bucket.
"""

import json
import threading
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QCheckBox, QComboBox, QDialog, QDialogButtonBox, QFormLayout,
    QHBoxLayout, QLabel, QLineEdit, QListWidget, QListWidgetItem,
    QMessageBox, QPlainTextEdit, QPushButton, QSpinBox, QTabWidget,
    QVBoxLayout, QWidget,
)
from core.lifecycle import (
    LIFECYCLE_MAX_ABORT_DAYS, LIFECYCLE_MAX_DAYS, LIFECYCLE_TRANSITION_CLASSES,
    lifecycle_form_problem,
)
from core.upload_rules import format_tag_lines, parse_tag_lines
from core.policy_templates import grants_public_access, merge_statements
from core.replication import describe_replication_rule
from core.tiering import (
    OWNERSHIP_EFFECTS, OWNERSHIP_LABELS, OWNERSHIP_MODES,
    ownership_consequence,
)
from model import Model as DataModel, run_parallel
from s3.access import PUBLIC_ACCESS_FLAGS
from ui.dialogs.access import PolicyTemplateDialog
from ui.dialogs.lifecycle_preview import LifecyclePreviewDialog
from ui.dialogs.tiering import TieringTab
from utils import run_with_progress


class LifecycleRuleDialog(QDialog):
    """One lifecycle rule: what it covers and what it does."""

    def __init__(self, parent, rule=None, model=None):
        super().__init__(parent)
        self.setWindowTitle("Lifecycle rule")
        self.setMinimumWidth(460)
        self._model = model
        # The rule as it was, so OK can rewrite only what the form controls.
        self._base = dict(rule) if rule else None
        rule = dict(rule or {})

        self._id = QLineEdit(str(rule.get("ID") or ""))
        self._id.setPlaceholderText("expire-logs")
        self._prefix = QLineEdit(DataModel.lifecycle_rule_scope(rule))
        self._prefix.setPlaceholderText("logs/  (blank = the whole bucket)")
        self._enabled = QCheckBox("Enabled")
        self._enabled.setChecked(rule.get("Status", "Enabled") == "Enabled")

        transitions = (rule.get("Transitions") or [{}])[0]
        self._transition = QCheckBox("Move to another storage class after")
        self._transition_days = QSpinBox()
        self._transition_days.setRange(1, LIFECYCLE_MAX_DAYS)
        self._transition_days.setSuffix(" days")
        self._transition_days.setValue(int(transitions.get("Days") or 30))
        self._transition_class = QComboBox()
        for name in LIFECYCLE_TRANSITION_CLASSES:
            self._transition_class.addItem(name, name)
        index = self._transition_class.findData(
            transitions.get("StorageClass") or "STANDARD_IA")
        self._transition_class.setCurrentIndex(max(index, 0))
        self._transition.setChecked(transitions.get("Days") is not None)

        expiration = rule.get("Expiration") or {}
        self._expire = QCheckBox("Delete objects after")
        self._expire_days = QSpinBox()
        self._expire_days.setRange(1, LIFECYCLE_MAX_DAYS)
        self._expire_days.setSuffix(" days")
        self._expire_days.setValue(int(expiration.get("Days") or 365))
        self._expire.setChecked(expiration.get("Days") is not None)

        noncurrent = rule.get("NoncurrentVersionExpiration") or {}
        self._noncurrent = QCheckBox("Delete noncurrent versions after")
        self._noncurrent_days = QSpinBox()
        self._noncurrent_days.setRange(1, LIFECYCLE_MAX_DAYS)
        self._noncurrent_days.setSuffix(" days")
        self._noncurrent_days.setValue(
            int(noncurrent.get("NoncurrentDays") or 30))
        self._noncurrent.setChecked(
            noncurrent.get("NoncurrentDays") is not None)

        abort = rule.get("AbortIncompleteMultipartUpload") or {}
        self._abort = QCheckBox("Abort incomplete multipart uploads after")
        self._abort_days = QSpinBox()
        self._abort_days.setRange(1, LIFECYCLE_MAX_ABORT_DAYS)
        self._abort_days.setSuffix(" days")
        self._abort_days.setValue(
            int(abort.get("DaysAfterInitiation") or 7))
        self._abort.setChecked(abort.get("DaysAfterInitiation") is not None)

        self._markers = QCheckBox("Clean up expired delete markers")
        self._markers.setChecked(
            bool(expiration.get("ExpiredObjectDeleteMarker")))

        form = QFormLayout()
        form.addRow(QLabel("Rule name"), self._id)
        form.addRow(QLabel("Applies to prefix"), self._prefix)
        form.addRow(self._enabled)
        for check, spin in ((self._transition, self._transition_days),
                            (self._expire, self._expire_days),
                            (self._noncurrent, self._noncurrent_days),
                            (self._abort, self._abort_days)):
            row = QHBoxLayout()
            row.addWidget(check)
            row.addWidget(spin)
            row.addStretch(1)
            check.toggled.connect(spin.setEnabled)
            spin.setEnabled(check.isChecked())
            form.addRow(row)
        transition_row = QHBoxLayout()
        transition_row.addWidget(QLabel("Storage class"))
        transition_row.addWidget(self._transition_class)
        transition_row.addStretch(1)
        form.addRow(transition_row)
        form.addRow(self._markers)

        note = QLabel(
            "Lifecycle actions are executed by the storage service, not by "
            "this app, and deletions they make are permanent.")
        note.setWordWrap(True)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel)
        self._btn_preview = buttons.addButton(
            "Preview…", QDialogButtonBox.ButtonRole.ActionRole)
        self._btn_preview.setToolTip(
            "Count what this rule would act on, without saving it")
        self._btn_preview.setVisible(model is not None)
        self._btn_preview.clicked.connect(lambda: self.preview())
        buttons.accepted.connect(self._accept)
        buttons.rejected.connect(self.reject)

        layout = QVBoxLayout(self)
        layout.addLayout(form)
        layout.addWidget(note)
        layout.addWidget(buttons)
        self._rule = None

    def _accept(self):
        try:
            self._rule = self.rule()
        except ValueError as exc:
            QMessageBox.warning(self, "Lifecycle rule", str(exc))
            return
        self.accept()

    def preview(self):
        """Count what the rule as it stands in the form would hit."""
        try:
            rule = self.rule()
        except ValueError as exc:
            QMessageBox.warning(self, "Lifecycle rule", str(exc))
            return False
        LifecyclePreviewDialog(self, self._model, rule).exec()
        return True

    def rule(self) -> dict:
        return DataModel.build_lifecycle_rule(
            self._id.text(),
            prefix=self._prefix.text().strip(),
            enabled=self._enabled.isChecked(),
            transition_days=(self._transition_days.value()
                             if self._transition.isChecked() else None),
            transition_class=(self._transition_class.currentData()
                              if self._transition.isChecked() else ""),
            expire_days=(self._expire_days.value()
                         if self._expire.isChecked() else None),
            noncurrent_days=(self._noncurrent_days.value()
                             if self._noncurrent.isChecked() else None),
            abort_days=(self._abort_days.value()
                        if self._abort.isChecked() else None),
            expire_delete_markers=self._markers.isChecked(),
            base=self._base,
        )

    def result_rule(self):
        return self._rule


# Documents an endpoint answered NotImplemented for, with what the read came
# to: ``{endpoint: {document: ("value" | "error", payload)}}``. An
# S3-compatible server does not grow an API while the app is open, so each
# is asked once per session rather than every time the dialog opens.
_UNSUPPORTED = {}
_UNSUPPORTED_LOCK = threading.Lock()
# How many documents are read at once.
READ_WORKERS = 6


def _endpoint_key(model) -> str:
    """The endpoint a model's profile points at ("" is AWS's own)."""
    for attr in ("profile_endpoint_url", "endpoint_url"):
        value = getattr(model, attr, "")
        if isinstance(value, str) and value:
            return value
    return ""


def _watch_not_implemented(model):
    """
    Note which document reads the server refuses as NotImplemented.

    Most getters fold that answer into "nothing configured", so the result
    alone cannot tell it from an empty document; the client's own after-call
    event can. The handler runs on whichever thread made the call, and only
    counts calls made while that thread has named the document it is
    reading — the client may be shared with other work.

    Returns ``(seen, reading, close)``: the set of refused documents,
    ``reading(name)`` to say what this thread is about to read (None when
    done), and ``close()`` to stop listening.
    """
    seen = set()
    current = threading.local()
    token = object()

    def _after_call(parsed=None, **_kwargs):
        name = getattr(current, "name", None)
        code = ((parsed or {}).get("Error") or {}).get("Code", "")
        if name and code == "NotImplemented":
            seen.add(name)

    def reading(name):
        current.name = name

    try:
        events = model.client.meta.events
        events.register("after-call.s3", _after_call, unique_id=token)
    except Exception:
        # A stand-in model, or a client that could not be built: the reads
        # report that themselves.
        events = None

    def close():
        if events is not None:
            try:
                events.unregister(
                    "after-call.s3", _after_call, unique_id=token)
            except Exception:
                pass

    return seen, reading, close


class BucketSettingsDialog(QDialog):
    """
    Lifecycle, CORS, policy and Object Lock for one bucket.

    Four documents that all live on the bucket rather than on an object, kept
    in one place so the toolbar does not grow four more entries.
    """

    def __init__(self, parent, main_window, model):
        super().__init__(parent)
        self._mw = main_window
        self._model = model
        self.setWindowTitle(f"Bucket settings — {model.bucket}")
        self.resize(720, 520)
        self._writable = not main_window.is_read_only()
        self._acceleration_was = False
        # Which documents were actually read. A tab whose document could not
        # be read (or whose read was cancelled) shows an empty editor, and an
        # empty editor saved is "remove the configuration" — so its mutating
        # controls stay off until a read succeeds.
        self._readable = {name: False for name in self.DOCUMENTS}
        # What the "Encryption && tags" tab showed when it was loaded, so a
        # save writes only the document that was changed. None = unknown,
        # never written.
        self._loaded_encryption = None
        self._loaded_tags_text = None
        # The last payload rendered, so a save re-reads its own document and
        # the rest is drawn again from here.
        self._payload = {}

        self.tabs = QTabWidget()
        self.tabs.addTab(self._build_lifecycle(), "Lifecycle")
        self.tabs.addTab(self._build_cors(), "CORS")
        self.tabs.addTab(self._build_policy(), "Policy")
        self.tabs.addTab(self._build_bucket(), "Encryption && tags")
        self.tabs.addTab(self._build_website(), "Website")
        self.tabs.addTab(self._build_events(), "Events")
        self.tabs.addTab(self._build_access(), "Access")
        self.tabs.addTab(self._build_logging(), "Logging")
        self.tabs.addTab(self._build_replication(), "Replication")
        self.tabs.addTab(self._build_lock(), "Object Lock")
        self._tiering = TieringTab(
            main_window, model, self._writable,
            lambda: self.reload(["tiering"]))
        self.tabs.addTab(self._tiering, "Archive tiers")

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(close_btn)

        layout = QVBoxLayout(self)
        layout.addWidget(self.tabs, 1)
        layout.addLayout(row)
        self.reload()

    def show_tab(self, label):
        for index in range(self.tabs.count()):
            if self.tabs.tabText(index) == label:
                self.tabs.setCurrentIndex(index)

    def _build_lifecycle(self):
        page = QWidget()
        self._rules = []
        self._rules_list = QListWidget()
        self._rules_list.itemDoubleClicked.connect(
            lambda _i: self._edit_rule())
        self._lifecycle_status = QLabel("")
        self._lifecycle_status.setWordWrap(True)

        self._btn_add = QPushButton("Add…")
        self._btn_edit = QPushButton("Edit…")
        self._btn_remove = QPushButton("Remove")
        self._btn_save = QPushButton("Save to bucket")
        # Reading is all it does, so a read-only profile has it too.
        self._btn_preview_rule = QPushButton("Preview…")
        self._btn_preview_rule.setToolTip(
            "Count what the selected rule would act on now")
        self._btn_preview_rule.clicked.connect(lambda: self.preview_rule())
        self._btn_add.clicked.connect(self._add_rule)
        self._btn_edit.clicked.connect(self._edit_rule)
        self._btn_remove.clicked.connect(self._remove_rule)
        self._btn_save.clicked.connect(self._save_lifecycle)
        for button in (self._btn_add, self._btn_edit, self._btn_remove,
                       self._btn_save):
            button.setEnabled(self._writable)

        buttons = QHBoxLayout()
        for button in (self._btn_add, self._btn_edit, self._btn_remove):
            buttons.addWidget(button)
        buttons.addWidget(self._btn_preview_rule)
        buttons.addStretch(1)
        buttons.addWidget(self._btn_save)

        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "Rules the storage service applies on its own schedule. "
            "Transitions and expirations happen without this app running."))
        layout.addWidget(self._rules_list, 1)
        layout.addWidget(self._lifecycle_status)
        layout.addLayout(buttons)
        return page

    def _build_cors(self):
        page = QWidget()
        self._cors_text = QPlainTextEdit()
        self._cors_text.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        self._cors_text.setReadOnly(not self._writable)
        self._cors_status = QLabel("")
        self._cors_status.setWordWrap(True)
        save = QPushButton("Save to bucket")
        save.clicked.connect(self._save_cors)
        save.setEnabled(self._writable)
        self._btn_cors_save = save
        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(save)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "The CORS rules as JSON — a list of rule objects. An empty "
            "document removes the configuration."))
        layout.addWidget(self._cors_text, 1)
        layout.addWidget(self._cors_status)
        layout.addLayout(row)
        return page

    def _build_policy(self):
        page = QWidget()
        self._policy_text = QPlainTextEdit()
        self._policy_text.setLineWrapMode(QPlainTextEdit.LineWrapMode.NoWrap)
        self._policy_text.setReadOnly(True)
        self._policy_status = QLabel("")
        self._policy_status.setWordWrap(True)
        self._policy_edit = QCheckBox("Allow editing")
        self._policy_edit.setEnabled(self._writable)
        self._policy_edit.toggled.connect(self._toggle_policy_edit)
        self._btn_policy_save = QPushButton("Save to bucket")
        self._btn_policy_save.clicked.connect(self._save_policy)
        self._btn_policy_save.setEnabled(False)
        self._btn_policy_template = QPushButton("Insert template…")
        self._btn_policy_template.clicked.connect(lambda: self.insert_policy_template())
        self._btn_policy_template.setEnabled(False)
        row = QHBoxLayout()
        row.addWidget(self._policy_edit)
        row.addWidget(self._btn_policy_template)
        row.addStretch(1)
        row.addWidget(self._btn_policy_save)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "The bucket policy decides who can reach this bucket. It opens "
            "read-only on purpose: a wrong policy can expose every object in "
            "it, or lock you out of your own bucket."))
        layout.addWidget(self._policy_text, 1)
        layout.addWidget(self._policy_status)
        layout.addLayout(row)
        return page

    def _build_bucket(self):
        """Default encryption, the bucket's own tags, and acceleration."""
        page = QWidget()
        self._sse = QComboBox()
        self._sse.addItem("(none)", "")
        for mode in DataModel.SSE_MODES:
            if mode:
                self._sse.addItem(mode, mode)
        self._sse_key = QLineEdit()
        self._sse_key.setPlaceholderText("KMS key id or ARN (aws:kms only)")
        self._bucket_key = QCheckBox(
            "Use an S3 Bucket Key (fewer KMS requests)")
        self._sse.currentIndexChanged.connect(self._sync_sse_fields)

        self._bucket_tags = QPlainTextEdit()
        self._bucket_tags.setPlaceholderText("one per line:  key = value")
        self._bucket_tags.setMaximumHeight(90)

        self._acceleration = QCheckBox("Transfer acceleration")
        self._bucket_status = QLabel("")
        self._bucket_status.setWordWrap(True)

        save = QPushButton("Save to bucket")
        save.clicked.connect(self._save_bucket)
        save.setEnabled(self._writable)
        self._btn_bucket_save = save
        for widget in (self._sse, self._sse_key, self._bucket_key,
                       self._bucket_tags, self._acceleration):
            widget.setEnabled(self._writable)

        form = QFormLayout()
        form.addRow(QLabel("Default encryption"), self._sse)
        form.addRow(QLabel("KMS key"), self._sse_key)
        form.addRow(self._bucket_key)
        form.addRow(QLabel("Bucket tags"), self._bucket_tags)
        form.addRow(self._acceleration)

        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(save)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "Default encryption applies to objects uploaded from anywhere, "
            "not just this app. Bucket tags are the bucket's own, separate "
            "from the tags on its objects."))
        layout.addLayout(form)
        layout.addWidget(self._bucket_status)
        layout.addStretch(1)
        layout.addLayout(row)
        return page

    def _build_website(self):
        page = QWidget()
        self._site_index = QLineEdit()
        self._site_index.setPlaceholderText("index.html")
        self._site_error = QLineEdit()
        self._site_error.setPlaceholderText("error.html (optional)")
        self._site_redirect = QLineEdit()
        self._site_redirect.setPlaceholderText(
            "example.com — redirects every request, instead of serving")
        self._site_status = QLabel("")
        self._site_status.setWordWrap(True)
        save = QPushButton("Save to bucket")
        save.clicked.connect(self._save_website)
        save.setEnabled(self._writable)
        self._btn_site_save = save
        for widget in (self._site_index, self._site_error,
                       self._site_redirect):
            widget.setReadOnly(not self._writable)

        form = QFormLayout()
        form.addRow(QLabel("Index document"), self._site_index)
        form.addRow(QLabel("Error document"), self._site_error)
        form.addRow(QLabel("Redirect all requests to"), self._site_redirect)
        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(save)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "Static-website hosting serves this bucket over its website "
            "endpoint. It does not make the objects public on its own — the "
            "policy does that. Leaving everything blank removes the "
            "configuration."))
        layout.addLayout(form)
        layout.addWidget(self._site_status)
        layout.addStretch(1)
        layout.addLayout(row)
        return page

    def _build_events(self):
        page = QWidget()
        self._events = QLabel("")
        self._events.setWordWrap(True)
        self._events.setTextInteractionFlags(
            Qt.TextInteractionFlag.TextSelectableByMouse)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "Event notifications, read-only: a destination ARN cannot be "
            "validated from here, and a wrong one silently stops every "
            "event."))
        layout.addWidget(self._events)
        layout.addStretch(1)
        return page

    def _sync_sse_fields(self):
        mode = self._sse.currentData() or ""
        editable = self._writable and self._loaded_encryption is not None
        self._sse.setEnabled(editable)
        self._sse_key.setEnabled(editable and mode == "aws:kms")
        self._bucket_key.setEnabled(editable and mode == "aws:kms")

    @staticmethod
    def _encryption_state(sse, kms_key, bucket_key) -> tuple:
        """What put_bucket_encryption would actually write, for comparing."""
        sse = str(sse or "")
        if sse != "aws:kms":
            return sse, "", False
        return sse, str(kms_key or "").strip(), bool(bucket_key)

    def _shown_encryption(self) -> tuple:
        return self._encryption_state(
            self._sse.currentData(), self._sse_key.text(),
            self._bucket_key.isChecked())

    def _save_bucket(self):
        """
        Write whichever of encryption, tags and acceleration was changed.

        It used to write all three every time. The tag box went through a
        file-extension parser (keys lowercased, empty values dropped), and an
        encryption mode the combo has no entry for — DSSE-KMS, or one whose
        read failed — showed as "(none)" and was saved as "remove it". So
        ticking "Transfer acceleration" renamed the bucket's tags and could
        strip its default encryption.
        """
        encryption_changed = (
            self._loaded_encryption is not None
            and self._shown_encryption() != self._loaded_encryption)
        tags_changed = (
            self._loaded_tags_text is not None
            and parse_tag_lines(self._bucket_tags.toPlainText())
            != parse_tag_lines(self._loaded_tags_text))
        acceleration_changed = (
            self._readable.get("acceleration")
            and self._acceleration.isChecked() != self._acceleration_was)
        if not (encryption_changed or tags_changed or acceleration_changed):
            self._bucket_status.setText("Nothing changed.")
            return
        try:
            if encryption_changed:
                sse, kms_key, bucket_key = self._shown_encryption()
                self._model.put_bucket_encryption(
                    sse=sse, kms_key=kms_key, bucket_key=bucket_key,
                    log_fn=self._mw.log)
            if tags_changed:
                self._model.put_bucket_tags(
                    parse_tag_lines(self._bucket_tags.toPlainText()),
                    log_fn=self._mw.log)
            if acceleration_changed:
                self._model.set_bucket_acceleration(
                    self._acceleration.isChecked(), log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "Bucket settings", str(exc))
            return
        self.reload([name for name, changed in (
            ("encryption", encryption_changed), ("tags", tags_changed),
            ("acceleration", acceleration_changed)) if changed])

    def _save_website(self):
        if not self._readable.get("website"):
            return
        try:
            self._model.put_bucket_website(
                index=self._site_index.text(),
                error=self._site_error.text(),
                redirect=self._site_redirect.text(),
                log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "Website hosting", str(exc))
            return
        self.reload(["website"])

    def _build_access(self):
        page = QWidget()
        labels = {
            "BlockPublicAcls": "Block new public ACLs",
            "IgnorePublicAcls": "Ignore existing public ACLs",
            "BlockPublicPolicy": "Block new public bucket policies",
            "RestrictPublicBuckets": "Restrict access to buckets with a public policy",
        }
        self._pab = {}
        form = QVBoxLayout()
        for flag in PUBLIC_ACCESS_FLAGS:
            box = QCheckBox(f"{labels[flag]}  ({flag})")
            box.setEnabled(self._writable)
            self._pab[flag] = box
            form.addWidget(box)
        self._pab_status = QLabel("")
        self._pab_status.setWordWrap(True)
        save = QPushButton("Save Block Public Access")
        save.clicked.connect(lambda: self.save_public_access_block())
        save.setEnabled(self._writable)
        remove = QPushButton("Remove (use the account setting)")
        remove.clicked.connect(lambda: self.remove_public_access_block())
        remove.setEnabled(self._writable)
        self._btn_pab_save, self._btn_pab_remove = save, remove
        acl = QPushButton("Bucket ACL…")
        acl.clicked.connect(lambda: self._mw.edit_bucket_acl(self))
        row = QHBoxLayout()
        row.addWidget(acl)
        row.addStretch(1)
        row.addWidget(remove)
        row.addWidget(save)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "Block Public Access overrides ACLs and policies that would make "
            "this bucket public. Turning a flag off is what lets a public "
            "grant take effect, so the save asks first."))
        layout.addLayout(form)
        layout.addWidget(self._pab_status)
        layout.addLayout(row)
        layout.addSpacing(12)
        layout.addWidget(QLabel("<b>Object Ownership</b>"))
        self._ownership_was = None
        self._ownership = QComboBox()
        for mode in OWNERSHIP_MODES:
            self._ownership.addItem(OWNERSHIP_LABELS[mode], mode)
        self._ownership.currentIndexChanged.connect(
            lambda: self._describe_ownership())
        self._ownership_effect = QLabel("")
        self._ownership_effect.setWordWrap(True)
        self._ownership_status = QLabel("")
        self._ownership_status.setWordWrap(True)
        self._btn_ownership_save = QPushButton("Save Object Ownership")
        self._btn_ownership_save.clicked.connect(
            lambda: self.save_object_ownership())
        ownership_row = QHBoxLayout()
        ownership_row.addWidget(self._ownership, 1)
        ownership_row.addWidget(self._btn_ownership_save)
        layout.addLayout(ownership_row)
        layout.addWidget(self._ownership_effect)
        layout.addWidget(self._ownership_status)
        layout.addStretch(1)
        return page

    def _describe_ownership(self):
        self._ownership_effect.setText(
            OWNERSHIP_EFFECTS.get(self._ownership.currentData(), ""))

    def _apply_ownership(self, payload):
        """Render Object Ownership; unread or unknown is not editable."""
        error = payload.get("ownership_error")
        mode = str(payload.get("ownership") or "")
        index = self._ownership.findData(mode)
        known = not error and (not mode or index >= 0)
        self._ownership_was = mode if known else None
        self._ownership.setCurrentIndex(index)
        self._describe_ownership()
        for widget in (self._ownership, self._btn_ownership_save):
            widget.setEnabled(bool(self._writable and known))
        if error:
            text = f"Could not read it, so it cannot be saved from here: {error}"
        elif not known:
            text = f"It is {mode}, which this dialog cannot edit."
        elif not mode:
            text = "Not set: the bucket behaves as Object writer."
        else:
            text = ""
        self._ownership_status.setText(text)

    def save_object_ownership(self):
        if not self._btn_ownership_save.isEnabled() or \
                self._ownership_was is None:
            return False
        mode = self._ownership.currentData()
        if not mode or mode == self._ownership_was:
            self._ownership_status.setText("Nothing changed.")
            return False
        if QMessageBox.question(
                self, "Object Ownership",
                f"Set {self._model.bucket} to {OWNERSHIP_LABELS[mode]}?\n\n"
                f"{ownership_consequence(self._ownership_was, mode)}") \
                != QMessageBox.StandardButton.Yes:
            return False
        clone = self._model.clone_for_worker()
        _result, exc = run_with_progress(
            self, "Saving Object Ownership…",
            lambda _w: clone.put_object_ownership(mode, log_fn=self._mw.log))
        if exc is not None:
            QMessageBox.critical(self, "Object Ownership", str(exc))
            return False
        # Read back after a cancel too: the request may well have landed.
        self.reload(["ownership"])
        return True

    def _build_logging(self):
        page = QWidget()
        self._log_bucket = QLineEdit()
        self._log_bucket.setPlaceholderText("target bucket (blank = logging off)")
        self._log_prefix = QLineEdit()
        self._log_prefix.setPlaceholderText(f"logs/{self._model.bucket}/")
        for widget in (self._log_bucket, self._log_prefix):
            widget.setReadOnly(not self._writable)
        self._log_status = QLabel("")
        self._log_status.setWordWrap(True)
        save = QPushButton("Save to bucket")
        save.clicked.connect(lambda: self.save_logging())
        save.setEnabled(self._writable)
        self._btn_log_save = save
        self._logging_was = {}
        form = QFormLayout()
        form.addRow(QLabel("Deliver logs to"), self._log_bucket)
        form.addRow(QLabel("Key prefix"), self._log_prefix)
        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(save)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "Server access logging writes one record per request into another "
            "bucket. Never point it at this bucket itself: every log write is "
            "a request that gets logged too."))
        layout.addLayout(form)
        layout.addWidget(self._log_status)
        layout.addStretch(1)
        layout.addLayout(row)
        return page

    def _build_replication(self):
        page = QWidget()
        self._replication = QLabel("")
        self._replication.setWordWrap(True)
        self._replication.setTextInteractionFlags(
            Qt.TextInteractionFlag.TextSelectableByMouse)
        layout = QVBoxLayout(page)
        layout.addWidget(QLabel(
            "Replication rules, read-only: each one names an IAM role and a "
            "destination this app cannot validate, and a wrong one quietly "
            "stops replicating. Each object's replication status is shown "
            "in its Properties."))
        layout.addWidget(self._replication)
        layout.addStretch(1)
        return page

    def _build_lock(self):
        page = QWidget()
        self._lock_status = QLabel("")
        self._lock_status.setWordWrap(True)
        self._lock_status.setTextInteractionFlags(
            Qt.TextInteractionFlag.TextSelectableByMouse)
        layout = QVBoxLayout(page)
        layout.addWidget(self._lock_status)
        layout.addStretch(1)
        return page

    # Every document read_documents fetches, in the order it fetches them.
    DOCUMENTS = ("lifecycle", "cors", "policy", "lock", "encryption", "tags",
                 "website", "events", "acceleration", "public_access",
                 "logging", "replication", "ownership", "tiering")

    # The getter behind each document. "policy_status" is not a tab of its
    # own: it is read with the policy it describes, and a failure is blank.
    GETTERS = {
        "lifecycle": "get_bucket_lifecycle",
        "cors": "get_bucket_cors",
        "policy": "get_bucket_policy",
        "lock": "get_object_lock_configuration",
        "encryption": "get_bucket_encryption",
        "tags": "get_bucket_tags",
        "website": "get_bucket_website",
        "events": "get_bucket_notifications",
        "acceleration": "get_bucket_acceleration",
        "public_access": "get_public_access_block",
        "logging": "get_bucket_logging",
        "replication": "get_bucket_replication",
        "ownership": "get_object_ownership",
        "tiering": "list_tiering_configurations",
        "policy_status": "get_bucket_policy_status",
    }

    @classmethod
    def read_documents(cls, model, names=None) -> dict:
        """
        Fetch the bucket documents, each failure kept beside its own key.

        One dict rather than a call per tab from the UI thread, and read
        READ_WORKERS at a time: fifteen round trips in a row is what made
        the dialog slow to open. *names* limits the read to those documents
        (a save re-reads only what it wrote). A document this endpoint has
        already answered NotImplemented for is not asked again.
        """
        wanted = list(cls.GETTERS) if names is None else [
            name for name in cls.GETTERS if name in set(names)]
        if "policy" in wanted and "policy_status" not in wanted:
            wanted.append("policy_status")
        endpoint = _endpoint_key(model)
        with _UNSUPPORTED_LOCK:
            known = dict(_UNSUPPORTED.get(endpoint) or {})
        out = {}
        lock = threading.Lock()
        refused, reading, stop_watching = _watch_not_implemented(model)

        def _read(name):
            if name in known:
                kind, value = known[name]
            else:
                reading(name)
                try:
                    kind, value = "value", getattr(model, cls.GETTERS[name])()
                except Exception as exc:
                    kind, value = "error", str(exc)
                finally:
                    reading(None)
            with lock:
                if name == "policy_status":
                    out[name] = value if kind == "value" else ""
                elif kind == "value":
                    out[name] = value
                else:
                    out[name] = None
                    out[name + "_error"] = value
                if name in refused:
                    with _UNSUPPORTED_LOCK:
                        _UNSUPPORTED.setdefault(endpoint, {})[name] = (
                            kind, value)

        try:
            # Every failure is caught per document above, so nothing here
            # stops the pool early.
            run_parallel(wanted, _read, READ_WORKERS)
        finally:
            stop_watching()
        return out

    def reload(self, names=None):
        """
        Read the documents off the UI thread and render them.

        With *names*, only those are read again and only their tabs are
        drawn: the others may hold edits that are not saved yet.
        """
        wanted = None if names is None else [
            name for name in names if name in self.GETTERS]
        if wanted is not None and not wanted:
            return
        clone = self._model.clone_for_worker()

        def _read(_worker):
            return self.read_documents(clone, wanted)

        fresh, exc = run_with_progress(
            self, f"Reading settings for {self._model.bucket}…", _read)
        if fresh is None and exc is None:
            # Cancelled. Returning here left every tab as it was — on first
            # open, empty and writable, so Save on the Lifecycle tab removed
            # rules the dialog had never read. Nothing read is nothing known.
            fresh = self.unread_payload("the read was cancelled", wanted)
        elif exc is not None:
            fresh = self.unread_payload(str(exc), wanted)
        if wanted is None:
            payload = dict(fresh)
        else:
            # Only the documents asked for are replaced, error and all: one
            # that could not be re-read is unread again, whatever it held.
            payload = dict(self._payload)
            for name in list(wanted) + (
                    ["policy_status"] if "policy" in wanted else []):
                payload.pop(name, None)
                payload.pop(f"{name}_error", None)
            payload.update(fresh)
        self.apply_documents(payload, wanted)

    @classmethod
    def unread_payload(cls, reason, names=None) -> dict:
        """A read_documents result in which every document (or every one
        of *names*) failed."""
        return {f"{name}_error": str(reason) for name in cls.DOCUMENTS
                if names is None or name in names}

    def apply_documents(self, payload, names=None):
        """Render what read_documents returned, or only *names* of it."""
        payload = dict(payload or {})
        self._payload = dict(payload)
        self._readable = {name: not payload.get(f"{name}_error")
                          for name in self.DOCUMENTS}
        for documents, render in (
                (("lifecycle",), self._apply_lifecycle),
                (("cors",), self._apply_cors),
                (("policy", "policy_status"), self._apply_policy),
                # One tab, saved by one button.
                (("encryption", "tags", "acceleration"),
                 self._apply_bucket_documents),
                (("website",), self._apply_website),
                (("events",), self._apply_events),
                (("public_access",), self._apply_public_access),
                (("logging",), self._apply_logging),
                (("replication",), self._apply_replication),
                (("ownership",), self._apply_ownership),
                (("tiering",), self._apply_tiering),
                (("lock",), self._apply_lock)):
            if names is None or set(documents) & set(names):
                render(payload)

    def _apply_lifecycle(self, payload):
        if payload.get("lifecycle_error"):
            self._rules = []
            self._lifecycle_status.setText(
                f"Could not read the rules: {payload['lifecycle_error']}")
        else:
            self._rules = list(payload.get("lifecycle") or [])
            self._lifecycle_status.setText(
                "" if self._rules else "No lifecycle rules on this bucket.")
        self._refresh_rules()
        self._btn_preview_rule.setEnabled(self._readable["lifecycle"])
        # An unread rule list is empty, not absent: adding one rule and
        # saving would replace every real rule with it.
        for button in (self._btn_add, self._btn_edit, self._btn_remove,
                       self._btn_save):
            button.setEnabled(self._writable and self._readable["lifecycle"])

    def _apply_cors(self, payload):
        if payload.get("cors_error"):
            self._cors_text.setPlainText("")
            self._cors_status.setText(
                f"Could not read CORS: {payload['cors_error']}")
        else:
            rules = list(payload.get("cors") or [])
            self._cors_text.setPlainText(
                json.dumps(rules, indent=2) if rules else "")
            self._cors_status.setText(
                "" if rules else "No CORS configuration on this bucket.")
        cors_editable = self._writable and self._readable["cors"]
        self._cors_text.setReadOnly(not cors_editable)
        self._btn_cors_save.setEnabled(cors_editable)

    def _apply_policy(self, payload):
        if not self._readable["policy"]:
            self._policy_edit.setChecked(False)
        self._policy_edit.setEnabled(
            self._writable and self._readable["policy"])
        if payload.get("policy_error"):
            self._policy_text.setPlainText("")
            self._policy_status.setText(
                f"Could not read the policy: {payload['policy_error']}")
        else:
            policy = str(payload.get("policy") or "")
            if policy:
                try:
                    policy = json.dumps(json.loads(policy), indent=2)
                except ValueError:
                    pass
            self._policy_text.setPlainText(policy)
            status = payload.get("policy_status") or ""
            self._policy_status.setText(
                (f"This bucket is {status}." if status else "")
                + ("" if policy else " No bucket policy is set."))

    def _apply_tiering(self, payload):
        self._tiering.apply(payload.get("tiering"),
                            payload.get("tiering_error") or "")

    def _apply_lock(self, payload):
        if payload.get("lock_error"):
            self._lock_status.setText(
                f"Could not read Object Lock: {payload['lock_error']}")
            return
        config = dict(payload.get("lock") or {})
        if not config.get("enabled"):
            self._lock_status.setText(
                "Object Lock is not enabled on this bucket.\n\n"
                "It can only be turned on when a bucket is created, and it "
                "makes objects undeletable for the retention period — "
                "including by you.")
            return
        retention = config.get("mode") or "none"
        window = ""
        if config.get("days"):
            window = f"{config['days']} day(s)"
        elif config.get("years"):
            window = f"{config['years']} year(s)"
        self._lock_status.setText(
            "Object Lock is <b>enabled</b> on this bucket.<br><br>"
            f"Default retention mode: {retention}<br>"
            f"Default retention period: {window or 'not set'}<br><br>"
            "Per-object retention and legal holds are shown in Properties, "
            "and a legal hold can be placed from the object's context menu.")

    def _apply_bucket_documents(self, payload):
        """Render the encryption / tags / acceleration tab."""
        problems = [payload[name] for name in
                    ("encryption_error", "tags_error", "acceleration_error")
                    if payload.get(name)]

        encryption = dict(payload.get("encryption") or {})
        sse = str(encryption.get("sse", "") or "")
        index = self._sse.findData(sse)
        # Known only when it was read AND the combo can show it. DSSE-KMS has
        # no entry, and showing it as "(none)" invited a save that removed it.
        if self._readable.get("encryption") and index >= 0:
            self._loaded_encryption = self._encryption_state(
                sse, encryption.get("kms_key", ""),
                encryption.get("bucket_key"))
        else:
            self._loaded_encryption = None
            if self._readable.get("encryption"):
                problems.append(
                    f"Default encryption is {sse}, which this dialog cannot "
                    "edit; it is left as it is.")
        self._sse.setCurrentIndex(max(index, 0))
        self._sse_key.setText(encryption.get("kms_key", ""))
        self._bucket_key.setChecked(bool(encryption.get("bucket_key")))
        self._sync_sse_fields()

        tags = dict(payload.get("tags") or {})
        text = format_tag_lines(tags)
        self._bucket_tags.setPlainText(text)
        tags_editable = self._writable and self._readable.get("tags")
        self._loaded_tags_text = text if self._readable.get("tags") else None
        self._bucket_tags.setReadOnly(not tags_editable)
        self._bucket_tags.setEnabled(bool(tags_editable))

        status = str(payload.get("acceleration") or "")
        self._acceleration_was = status == "Enabled"
        self._acceleration.setChecked(self._acceleration_was)
        self._acceleration.setEnabled(
            bool(self._writable and self._readable.get("acceleration")))

        self._btn_bucket_save.setEnabled(bool(self._writable and (
            self._loaded_encryption is not None
            or self._loaded_tags_text is not None
            or self._readable.get("acceleration"))))
        self._bucket_status.setText(
            "  ".join(problems) if problems else "")

    def _apply_website(self, payload):
        website = dict(payload.get("website") or {})
        self._site_index.setText(website.get("index", ""))
        self._site_error.setText(website.get("error", ""))
        self._site_redirect.setText(website.get("redirect", ""))
        site_editable = bool(self._writable and self._readable.get("website"))
        for widget in (self._site_index, self._site_error,
                       self._site_redirect):
            widget.setReadOnly(not site_editable)
        self._btn_site_save.setEnabled(site_editable)
        if payload.get("website_error"):
            self._site_status.setText(
                f"Could not read it: {payload['website_error']}")
        else:
            self._site_status.setText(
                "" if website else "Website hosting is not configured.")

    def _apply_events(self, payload):
        if payload.get("events_error"):
            self._events.setText(
                f"Could not read them: {payload['events_error']}")
            return
        events = list(payload.get("events") or [])
        if not events:
            self._events.setText("No event notifications are configured.")
            return
        lines = []
        for kind, target, names in events:
            lines.append(
                f"<b>{kind}</b> → {target}"
                + (f"<br>&nbsp;&nbsp;{', '.join(names)}" if names else ""))
        self._events.setText("<br>".join(lines))

    def _apply_public_access(self, payload):
        # A tab whose read failed shows empty controls, and saving those
        # would write "everything off" over a setting nobody has seen.
        pab_read = not payload.get("public_access_error")
        for button in (self._btn_pab_save, self._btn_pab_remove):
            button.setEnabled(self._writable and pab_read)
        for box in self._pab.values():
            box.setEnabled(self._writable and pab_read)
        if not pab_read:
            self._pab_status.setText(
                f"Could not read it, so it cannot be saved from here: "
                f"{payload['public_access_error']}")
        else:
            flags = payload.get("public_access")
            for flag, box in self._pab.items():
                box.setChecked(bool((flags or {}).get(flag)))
            self._pab_status.setText(
                "No bucket-level setting: the account-level Block Public "
                "Access applies, which this app cannot see."
                if flags is None else "")

    def _apply_logging(self, payload):
        self._btn_log_save.setEnabled(
            self._writable and not payload.get("logging_error"))
        logging = dict(payload.get("logging") or {})
        self._logging_was = logging
        self._log_bucket.setText(logging.get("target_bucket", ""))
        self._log_prefix.setText(logging.get("target_prefix", ""))
        if payload.get("logging_error"):
            self._log_status.setText(
                f"Could not read it, so it cannot be saved from here: "
                f"{payload['logging_error']}")
        else:
            self._log_status.setText(
                "" if logging else "Access logging is off.")

    def _apply_replication(self, payload):
        if payload.get("replication_error"):
            self._replication.setText(
                f"Could not read them: {payload['replication_error']}")
            return
        replication = dict(payload.get("replication") or {})
        rules = list(replication.get("rules") or [])
        if not rules:
            self._replication.setText("No replication rules are configured.")
            return
        lines = [f"Role: {replication.get('role') or '?'}"]
        lines += [describe_replication_rule(rule) for rule in rules]
        self._replication.setText("\n".join(lines))

    def public_access_flags(self) -> dict:
        return {flag: box.isChecked() for flag, box in self._pab.items()}

    def save_public_access_block(self):
        if not self._btn_pab_save.isEnabled():
            return False
        flags = self.public_access_flags()
        if not all(flags.values()) and QMessageBox.question(
                self, "Block Public Access",
                "Save with some protections off?\n\nA public ACL or policy "
                f"on {self._model.bucket} would then take effect.") \
                != QMessageBox.StandardButton.Yes:
            return False
        try:
            self._model.put_public_access_block(flags, log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "Block Public Access", str(exc))
            return False
        # Nothing is re-read after this save; keep the copy the other tabs'
        # reloads draw from in step with what was written.
        self._payload["public_access"] = dict(flags)
        self._pab_status.setText("Saved.")
        return True

    def remove_public_access_block(self):
        if not self._btn_pab_remove.isEnabled():
            return False
        if QMessageBox.question(
                self, "Block Public Access",
                f"Remove the bucket-level setting from {self._model.bucket}?"
                "\n\nOnly the account-level setting will protect it.") \
                != QMessageBox.StandardButton.Yes:
            return False
        try:
            self._model.delete_public_access_block(log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "Block Public Access", str(exc))
            return False
        for box in self._pab.values():
            box.setChecked(False)
        self._payload["public_access"] = None
        self._pab_status.setText("Removed.")
        return True

    def save_logging(self):
        if not self._btn_log_save.isEnabled():
            return False
        target = self._log_bucket.text().strip()
        if not target and self._logging_was.get("target_bucket") and \
                QMessageBox.question(
                    self, "Access logging",
                    f"Turn off access logging for {self._model.bucket}? It "
                    f"currently goes to {self._logging_was['target_bucket']}.") \
                != QMessageBox.StandardButton.Yes:
            return False
        if target and target == self._model.bucket:
            QMessageBox.warning(
                self, "Access logging",
                "Logging a bucket into itself logs every log write, forever. "
                "Choose another bucket.")
            return False
        try:
            self._model.put_bucket_logging(
                target, self._log_prefix.text().strip(), log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "Access logging", str(exc))
            return False
        self._logging_was = {
            "target_bucket": target,
            "target_prefix": self._log_prefix.text().strip()} if target else {}
        self._payload["logging"] = dict(self._logging_was)
        self._log_status.setText("Saved." if target else "Access logging is off.")
        return True

    def insert_policy_template(self, statements=None):
        """Merge a reviewed statement into the policy being edited."""
        if statements is None:
            dlg = PolicyTemplateDialog(self, self._model.bucket,
                                       self._model.current_folder or "")
            if dlg.exec() != QDialog.DialogCode.Accepted:
                return False
            statements = dlg.statements()
        try:
            text = merge_statements(self._policy_text.toPlainText(), statements)
        except ValueError as exc:
            QMessageBox.warning(self, "Bucket policy", str(exc))
            return False
        self._policy_text.setPlainText(text)
        self._policy_status.setText(
            "Template inserted — review it, then Save to bucket."
            + (" It grants public access." if grants_public_access(statements)
               else ""))
        return True

    def _refresh_rules(self):
        self._rules_list.clear()
        for rule in self._rules:
            name = str(rule.get("ID") or "(unnamed)")
            state = "" if rule.get("Status") == "Enabled" else "  [disabled]"
            item = QListWidgetItem(
                f"{name}{state}\n    "
                f"{DataModel.summarize_lifecycle_rule(rule)}")
            self._rules_list.addItem(item)

    def _selected_rule_index(self) -> int:
        return self._rules_list.currentRow()

    def _lifecycle_editable(self) -> bool:
        return bool(self._writable and self._readable.get("lifecycle"))

    def preview_rule(self):
        """Count what the selected rule would act on; writes nothing."""
        index = self._selected_rule_index()
        if not (0 <= index < len(self._rules)):
            self._lifecycle_status.setText("Select a rule to preview.")
            return False
        LifecyclePreviewDialog(self, self._model, self._rules[index]).exec()
        return True

    def _add_rule(self):
        if not self._lifecycle_editable():
            return
        dlg = LifecycleRuleDialog(self, model=self._model)
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return
        self._rules.append(dlg.result_rule())
        self._refresh_rules()
        self._lifecycle_status.setText("Not saved yet.")

    def _edit_rule(self):
        index = self._selected_rule_index()
        if not self._lifecycle_editable() or not (0 <= index < len(self._rules)):
            return
        if not DataModel.lifecycle_filter_is_simple(self._rules[index]):
            # Rebuilding it from the prefix form would drop the tag or size
            # filter, quietly widening the rule to every object under the
            # prefix — for an expiration rule, that deletes more than before.
            QMessageBox.information(
                self, "Lifecycle rule",
                "This rule is filtered by tag or object size, which this "
                "editor cannot represent. It can be removed here, but editing "
                "it would silently widen it to the whole prefix — change it "
                "in the provider's own console instead.")
            return
        problem = lifecycle_form_problem(self._rules[index])
        if problem:
            # Shown in the form, the parts it has no box for would come back
            # as the form's defaults — a second transition unticked, a day-0
            # transition turned into 30 — and OK would write that back.
            QMessageBox.information(
                self, "Lifecycle rule",
                f"{problem} This editor cannot show that faithfully, so "
                "editing it here would change what it does. It can be "
                "removed here; change it in the provider's own console "
                "instead.")
            return
        dlg = LifecycleRuleDialog(self, self._rules[index],
                                  model=self._model)
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return
        self._rules[index] = dlg.result_rule()
        self._refresh_rules()
        self._lifecycle_status.setText("Not saved yet.")

    def _remove_rule(self):
        index = self._selected_rule_index()
        if not self._lifecycle_editable() or not (0 <= index < len(self._rules)):
            return
        del self._rules[index]
        self._refresh_rules()
        self._lifecycle_status.setText("Not saved yet.")

    def _save_lifecycle(self):
        if not self._lifecycle_editable():
            return
        summary = "\n".join(
            f"• {rule.get('ID')}: {DataModel.summarize_lifecycle_rule(rule)}"
            for rule in self._rules
        ) or "(no rules — the configuration will be removed)"
        answer = QMessageBox.question(
            self, "Lifecycle rules",
            "Write these rules to "
            f"{self._model.bucket}?\n\n{summary}\n\n"
            "The service will apply them on its own schedule, and "
            "expirations delete objects permanently. Preview… counts what "
            "a rule would hit.",
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No)
        if answer != QMessageBox.StandardButton.Yes:
            return
        try:
            self._model.put_bucket_lifecycle(
                self._rules, log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "Lifecycle rules", str(exc))
            return
        self.reload(["lifecycle"])

    def _save_cors(self):
        if not (self._writable and self._readable.get("cors")):
            return
        text = self._cors_text.toPlainText().strip()
        rules = []
        if text:
            try:
                rules = json.loads(text)
            except ValueError as exc:
                QMessageBox.warning(self, "CORS", f"Not valid JSON: {exc}")
                return
            if not isinstance(rules, list):
                QMessageBox.warning(
                    self, "CORS", "The document must be a list of rules.")
                return
        try:
            self._model.put_bucket_cors(rules, log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "CORS", str(exc))
            return
        self.reload(["cors"])

    def _toggle_policy_edit(self, enabled):
        self._policy_text.setReadOnly(not enabled)
        self._btn_policy_save.setEnabled(bool(enabled))
        self._btn_policy_template.setEnabled(bool(enabled))

    def _save_policy(self):
        if not (self._writable and self._readable.get("policy")):
            return
        text = self._policy_text.toPlainText().strip()
        answer = QMessageBox.question(
            self, "Bucket policy",
            ("Remove the bucket policy?" if not text else
             "Replace the policy on "
             f"{self._model.bucket}?\n\nA policy decides who can reach "
             "every object in this bucket."),
            QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No)
        if answer != QMessageBox.StandardButton.Yes:
            return
        try:
            self._model.put_bucket_policy(text, log_fn=self._mw.log)
        except Exception as exc:
            QMessageBox.critical(self, "Bucket policy", str(exc))
            return
        self.reload(["policy"])
