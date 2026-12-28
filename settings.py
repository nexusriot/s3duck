from types import SimpleNamespace

from PyQt6 import QtCore
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QCheckBox, QComboBox, QDialog, QDialogButtonBox, QFileDialog,
    QFormLayout, QFrame, QGroupBox, QHBoxLayout, QInputDialog, QLabel, QLineEdit,
    QMessageBox, QPushButton, QScrollArea, QVBoxLayout,
)

from core.bucket_names import bucket_name, location_problem
from core.cdn import cdn_settings_problem
from core.credentials import RoleSettings
from core.profile import EXTRA_FIELDS, profile_name_problem
from utils import (
    str_to_bool, center_on_screen, load_aws_profiles, PROFILE_ACCENTS,
    normalize_accent, expiry_state,
)

EMPTY_SETTINGS = ("", "", "", "", "", "", "false", "true", "", "false", "",
                  "", "", "", "", "false", "", "") + ("",) * len(EXTRA_FIELDS)


class SettingsWindow(QDialog):
    def __init__(self, *args, **kwargs):
        settings = kwargs.pop("settings", EMPTY_SETTINGS)
        # Names other profiles already use. Two rows with one name made the
        # last-used, probe and per-profile settings keys collide.
        self._taken_names = {str(n).strip() for n in kwargs.pop("taken_names", ())}
        super().__init__(*args, **kwargs)
        # Profiles saved before session-token support carry 8 fields.
        settings = tuple(settings) + EMPTY_SETTINGS[len(settings):]
        (
            name,
            url,
            region,
            bucket,
            access_key,
            secret_key,
            no_ssl_check,
            use_path,
            session_token,
            read_only,
            color,
            session_expires,
            aws_profile,
            credential_process,
            public_base_url,
            requester_pays,
            proxy_url,
            ca_bundle,
            *extra,
        ) = settings
        self.setWindowTitle("Profile settings")
        self.resize(640, 320)
        self.setWindowModality(Qt.WindowModality.ApplicationModal)

        self.formGroupBox = QGroupBox("Connection settings")
        self.nameLineEdit = QLineEdit()
        self.urlLineEdit = QLineEdit()
        self.regionEdit = QLineEdit()
        self.bucketName = QLineEdit()
        self.bucketName.setToolTip(
            "Optional. A bucket, an access point (its ARN or alias) or a "
            "directory bucket (name--azid--x-s3)")
        self.accessKeyEdit = QLineEdit()
        self.secretKeyEdit = QLineEdit()
        self.sessionTokenEdit = QLineEdit()
        self.sessionExpiresEdit = QLineEdit()
        self.credentialProcessEdit = QLineEdit()
        self.publicBaseUrlEdit = QLineEdit()
        self.proxyEdit = QLineEdit()
        self.caBundleEdit = QLineEdit()
        self.caBundleButton = QPushButton("Browse…")
        self.roleArnEdit = QLineEdit()
        self.roleExternalIdEdit = QLineEdit()
        self.roleSessionNameEdit = QLineEdit()
        self.roleDurationEdit = QLineEdit()
        self.mfaSerialEdit = QLineEdit()
        self.cdnDistributionEdit = QLineEdit()
        self.cdnPathMapEdit = QLineEdit()
        # In the order of EXTRA_FIELDS, which is the order they travel in.
        self.extraEdits = (
            self.roleArnEdit, self.roleExternalIdEdit,
            self.roleSessionNameEdit, self.roleDurationEdit,
            self.mfaSerialEdit, self.cdnDistributionEdit,
            self.cdnPathMapEdit)
        self.problemLabel = QLabel()
        self.problemLabel.setWordWrap(True)
        self.problemLabel.setStyleSheet("color: #c62828;")
        self.expiryLabel = QLabel()
        self.noSslCheck = QCheckBox()
        self.usePath = QCheckBox()
        self.readOnly = QCheckBox()
        self.requesterPays = QCheckBox()
        # Which ~/.aws profile this was imported from. Carried rather than
        # shown: it is only ever set by the import button, and it is what
        # "Refresh credentials" re-reads.
        self.aws_profile = str(aws_profile or "")
        self.accent = QComboBox()
        for label, value in PROFILE_ACCENTS:
            self.accent.addItem(label, value)
        index = self.accent.findData(normalize_accent(color))
        self.accent.setCurrentIndex(max(index, 0))

        self.createForm()
        self.importButton = QPushButton("Import from ~/.aws…")
        self.importButton.setToolTip(
            "Fill these fields from a profile in ~/.aws/credentials"
        )
        self.importButton.clicked.connect(self.import_from_aws)
        self.buttonBox = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel
        )
        self.buttonBox.accepted.connect(self.setRetVal)
        self.buttonBox.rejected.connect(self.reject)
        importRow = QHBoxLayout()
        importRow.addWidget(self.importButton)
        importRow.addStretch(1)
        mainLayout = QVBoxLayout()
        # The form has outgrown a small screen; the buttons must not leave it.
        self.formScroll = QScrollArea()
        self.formScroll.setWidgetResizable(True)
        self.formScroll.setFrameShape(QFrame.Shape.NoFrame)
        self.formScroll.setHorizontalScrollBarPolicy(
            Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.formScroll.setWidget(self.formGroupBox)
        mainLayout.addWidget(self.formScroll, 1)
        mainLayout.addLayout(importRow)
        mainLayout.addWidget(self.problemLabel)
        mainLayout.addWidget(self.buttonBox)
        self.setLayout(mainLayout)
        # As tall as the whole form where the screen has the room.
        screen = self.screen()
        room = int(screen.availableGeometry().height() * 0.9) if screen else 800
        wanted = (self.formGroupBox.sizeHint().height()
                  + self.buttonBox.sizeHint().height()
                  + self.importButton.sizeHint().height() + 60)
        self.resize(max(640, self.formGroupBox.minimumSizeHint().width() + 40),
                    min(wanted, room))
        self.nameLineEdit.textChanged.connect(self.on_text_changed)
        self.urlLineEdit.textChanged.connect(self.on_text_changed)
        self.regionEdit.textChanged.connect(self.on_text_changed)
        self.bucketName.textChanged.connect(self.on_text_changed)
        self.accessKeyEdit.textChanged.connect(self.on_text_changed)
        self.secretKeyEdit.textChanged.connect(self.on_text_changed)
        btn_apply = self.buttonBox.button(QDialogButtonBox.StandardButton.Ok)
        btn_apply.setEnabled(False)
        self.retrunVal = None
        # A name saved before separators were refused stays editable as it
        # is; only a new or changed name has to pass.
        self._original_name = str(name or "")
        self.nameLineEdit.setText(name)
        self.urlLineEdit.setText(url)
        self.regionEdit.setText(region)
        self.bucketName.setText(bucket)
        self.accessKeyEdit.setText(access_key)
        self.secretKeyEdit.setText(secret_key)
        self.secretKeyEdit.setEchoMode(QLineEdit.EchoMode.Password)
        self.sessionTokenEdit.setText(session_token)
        self.sessionTokenEdit.setEchoMode(QLineEdit.EchoMode.Password)
        self.sessionExpiresEdit.setText(str(session_expires or ""))
        self.sessionExpiresEdit.setPlaceholderText(
            "2026-09-02T18:30:00Z — blank for permanent keys")
        self.sessionExpiresEdit.textChanged.connect(self._sync_expiry_label)
        self.credentialProcessEdit.setText(str(credential_process or ""))
        self.credentialProcessEdit.setPlaceholderText(
            "aws configure export-credentials --profile prod --format process")
        self.credentialProcessEdit.textChanged.connect(self.on_text_changed)
        self.publicBaseUrlEdit.setText(str(public_base_url or ""))
        self.publicBaseUrlEdit.setPlaceholderText(
            "https://cdn.example.com — blank uses the endpoint")
        self.proxyEdit.setText(str(proxy_url or ""))
        self.proxyEdit.setPlaceholderText(
            "http://proxy.corp:3128 — blank connects directly")
        self.caBundleEdit.setText(str(ca_bundle or ""))
        self.caBundleEdit.setPlaceholderText(
            "PEM file to trust — the right answer to a private CA")
        self.caBundleButton.clicked.connect(self.browse_ca_bundle)
        for edit, value in zip(self.extraEdits, extra):
            edit.setText(str(value or ""))
            edit.textChanged.connect(self.on_text_changed)
        self.roleArnEdit.setPlaceholderText(
            "arn:aws:iam::123456789012:role/name — blank uses the keys as "
            "they are")
        self.roleExternalIdEdit.setPlaceholderText(
            "Only if the role's trust policy asks for one")
        self.roleSessionNameEdit.setPlaceholderText(
            "s3duck — what CloudTrail records")
        self.roleDurationEdit.setPlaceholderText(
            "Seconds, 900 to 43200 — blank for the service's default")
        self.mfaSerialEdit.setPlaceholderText(
            "arn:aws:iam::123456789012:mfa/name — asks for a code when "
            "connecting")
        self.cdnDistributionEdit.setPlaceholderText(
            "E1ABCDEF2GHIJK — blank leaves the CDN alone")
        self.cdnPathMapEdit.setPlaceholderText(
            "site/ = /, media/ = /assets/ — blank if paths are the keys")
        self.noSslCheck.toggled.connect(self._sync_tls_fields)
        self._sync_tls_fields()
        self.noSslCheck.setChecked(str_to_bool(no_ssl_check))
        self.usePath.setChecked(str_to_bool(use_path))
        self.readOnly.setChecked(str_to_bool(read_only))
        self.requesterPays.setChecked(str_to_bool(requester_pays))
        self._sync_expiry_label()
        # Validate once with every field filled in: the credential-process
        # field is set before its signal is connected, so a profile with only
        # a command would otherwise open with OK greyed out.
        self.on_text_changed()

    def import_from_aws(self):
        profiles = load_aws_profiles()
        if not profiles:
            QMessageBox.information(
                self, "Import from ~/.aws",
                "No usable profiles found in ~/.aws/credentials.",
            )
            return
        names = sorted(profiles)
        default = names.index("default") if "default" in names else 0
        chosen, ok = QInputDialog.getItem(
            self, "Import from ~/.aws", "AWS profile:", names, default, False
        )
        if not ok or not chosen:
            return
        entry = profiles[chosen]
        self.accessKeyEdit.setText(entry.get("access_key", ""))
        self.secretKeyEdit.setText(entry.get("secret_key", ""))
        self.sessionTokenEdit.setText(entry.get("session_token", ""))
        self.sessionExpiresEdit.setText(entry.get("expires", ""))
        # Always overwritten: a command left over from the profile this one
        # used to point at would mint the old account's keys on next refresh.
        self.credentialProcessEdit.setText(entry.get("credential_process", ""))
        # Remembered so "Refresh credentials" knows which profile to re-read
        # when this one's temporary keys lapse.
        self.aws_profile = chosen
        if entry.get("region"):
            self.regionEdit.setText(entry["region"])
        if entry.get("endpoint_url"):
            self.urlLineEdit.setText(entry["endpoint_url"])
        elif not self.urlLineEdit.text():
            region = entry.get("region") or "us-east-1"
            self.urlLineEdit.setText(f"https://s3.{region}.amazonaws.com")
        if not self.nameLineEdit.text():
            self.nameLineEdit.setText(chosen)
        self.on_text_changed()

    def showEvent(self, event):
        super().showEvent(event)
        center_on_screen(self)

    def browse_ca_bundle(self):
        path, _filter = QFileDialog.getOpenFileName(
            self, "CA bundle", self.caBundleEdit.text().strip() or "",
            "Certificates (*.pem *.crt *.cer);;All files (*)")
        if path:
            self.caBundleEdit.setText(path)

    def _sync_tls_fields(self):
        """A CA bundle is meaningless while verification is switched off."""
        enabled = not self.noSslCheck.isChecked()
        self.caBundleEdit.setEnabled(enabled)
        self.caBundleButton.setEnabled(enabled)

    def _sync_expiry_label(self):
        state, label = expiry_state(self.sessionExpiresEdit.text())
        if state == "none":
            self.expiryLabel.setText("")
            return
        colour = {"expired": "#c62828", "soon": "#b26a00"}.get(state, "")
        text = "expired" if state == "expired" else label
        self.expiryLabel.setText(
            f"<span style='color:{colour}'>{text}</span>" if colour else text)

    @QtCore.pyqtSlot()
    def on_text_changed(self):
        btn_apply = self.buttonBox.button(QDialogButtonBox.StandardButton.Ok)
        # A credential_process profile has no keys of its own: the command is
        # what produces them, so requiring both would make it unsaveable.
        has_keys = bool(self.accessKeyEdit.text()) and bool(
            self.secretKeyEdit.text())
        typed = self.nameLineEdit.text()
        taken = typed.strip() in self._taken_names
        problem = ""
        if typed and typed != getattr(self, "_original_name", ""):
            problem = profile_name_problem(typed)
        if taken:
            problem = "Another profile already has this name"
        taken = bool(problem)
        extra_problem = self._extra_problem()
        self.problemLabel.setText(extra_problem)
        self.problemLabel.setVisible(bool(extra_problem))
        btn_apply.setEnabled(
            bool(self.nameLineEdit.text())
            and not taken
            and not extra_problem
            and bool(self.urlLineEdit.text())
            and (has_keys or bool(self.credentialProcessEdit.text().strip()))
        )
        self.nameLineEdit.setToolTip(problem)
        self.nameLineEdit.setStyleSheet(
            "border: 1px solid #c62828;" if taken else "")

    def _extra_problem(self) -> str:
        """What is wrong with the role or CDN fields, or ""."""
        duration = self.roleDurationEdit.text().strip()
        if duration and not duration.isdigit():
            return "The session duration is a number of seconds"
        values = {name: edit.text() for name, edit
                  in zip(EXTRA_FIELDS, self.extraEdits)}
        return (location_problem(bucket_name(self.bucketName.text()),
                                 self.urlLineEdit.text().strip())
                or RoleSettings.of(SimpleNamespace(**values)).problem()
                or cdn_settings_problem(values["cdn_distribution"],
                                        values["cdn_path_map"]))

    def setRetVal(self):
        self.retrunVal = (
            self.nameLineEdit.text(),
            self.urlLineEdit.text(),
            self.regionEdit.text(),
            bucket_name(self.bucketName.text()),
            self.accessKeyEdit.text(),
            self.secretKeyEdit.text(),
            self.noSslCheck.isChecked(),
            self.usePath.isChecked(),
            self.sessionTokenEdit.text(),
            self.readOnly.isChecked(),
            self.accent.currentData() or "",
            self.sessionExpiresEdit.text().strip(),
            self.aws_profile,
            self.credentialProcessEdit.text().strip(),
            self.publicBaseUrlEdit.text().strip(),
            self.requesterPays.isChecked(),
            self.proxyEdit.text().strip(),
            self.caBundleEdit.text().strip(),
            *(edit.text().strip() for edit in self.extraEdits),
        )
        self.close()

    def exec(self):
        super().exec()
        return self.retrunVal

    def createForm(self):
        layout = QFormLayout()
        layout.addRow(QLabel("Name"), self.nameLineEdit)
        layout.addRow(QLabel("Url"), self.urlLineEdit)
        layout.addRow(QLabel("Region"), self.regionEdit)
        layout.addRow(QLabel("Bucket name"), self.bucketName)
        layout.addRow(QLabel("Access key"), self.accessKeyEdit)
        layout.addRow(QLabel("Secret key"), self.secretKeyEdit)
        layout.addRow(
            QLabel("Session token (temporary credentials)"), self.sessionTokenEdit
        )
        layout.addRow(QLabel("Session expires"), self.sessionExpiresEdit)
        layout.addRow(QLabel(""), self.expiryLabel)
        layout.addRow(
            QLabel("Credential process (refreshes SSO / assumed-role keys)"),
            self.credentialProcessEdit,
        )
        layout.addRow(QLabel("Assume role (ARN)"), self.roleArnEdit)
        layout.addRow(QLabel("Role external ID"), self.roleExternalIdEdit)
        layout.addRow(QLabel("Role session name"), self.roleSessionNameEdit)
        layout.addRow(QLabel("Session duration"), self.roleDurationEdit)
        layout.addRow(QLabel("MFA device (serial or ARN)"), self.mfaSerialEdit)
        layout.addRow(
            QLabel("Public base URL (CDN or custom domain for links)"),
            self.publicBaseUrlEdit,
        )
        layout.addRow(
            QLabel("CloudFront distribution ID (invalidate changed files)"),
            self.cdnDistributionEdit)
        layout.addRow(
            QLabel("CloudFront path map (key prefix = path)"),
            self.cdnPathMapEdit)
        layout.addRow(QLabel("HTTP proxy"), self.proxyEdit)
        caRow = QHBoxLayout()
        caRow.addWidget(self.caBundleEdit, 1)
        caRow.addWidget(self.caBundleButton)
        layout.addRow(QLabel("CA bundle (trust a private certificate)"), caRow)
        layout.addRow(
            QLabel("Requester pays (bill reads to this account)"),
            self.requesterPays,
        )
        layout.addRow(
            QLabel("No SSL check (self-signed certificate support)"), self.noSslCheck
        )
        layout.addRow(QLabel("Use path in config (minio support)"), self.usePath)
        layout.addRow(
            QLabel("Read-only (block all writes and deletes)"), self.readOnly
        )
        layout.addRow(
            QLabel("Accent colour (marks this profile's window)"), self.accent
        )
        self.formGroupBox.setLayout(layout)
