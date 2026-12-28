"""Concurrency, part sizes, bandwidth, checksums and upload rules.
"""

from PyQt6.QtWidgets import (
    QCheckBox, QComboBox, QDialog, QDialogButtonBox, QFormLayout, QLabel,
    QLineEdit, QMessageBox, QPlainTextEdit, QSpinBox, QVBoxLayout,
)
from core.bandwidth_schedule import format_schedule, parse_schedule_lines
from core.transfer_jobs import FOLDER_MARKERS_ALL, FOLDER_MARKERS_EMPTY
from core.transfer_settings import (
    FOLDER_MARKERS_KEY, PRESERVE_COPY_ENCRYPTION,
)
from model import CHECKSUM_ALGORITHMS, Model as DataModel
from ui.constants import (
    DEFAULT_LISTING_LIMIT, DEFAULT_PARALLEL_JOBS, MAX_PARALLEL_JOBS,
)


class TransferSettingsDialog(QDialog):
    """Parallelism plus the storage class / encryption applied to uploads."""

    def __init__(self, parent, *, concurrency, max_concurrency, storage_classes,
                 sse_modes, storage_class="", sse="", kms_key_id="",
                 notify=True, parallel_files=4, max_parallel_files=32,
                 verify_downloads=False, rate_limit_kbps=0,
                 checksum_algorithm="", multipart_threshold_mb=16,
                 multipart_chunksize_mb=8, resumable_uploads=True,
                 detect_content_type=True, content_type_overrides=None,
                 listing_limit=DEFAULT_LISTING_LIMIT, auto_retry=True,
                 upload_rules=None, log_to_file=True,
                 parallel_jobs=DEFAULT_PARALLEL_JOBS,
                 max_parallel_jobs=MAX_PARALLEL_JOBS,
                 rate_schedule=None, switches=None):
        super().__init__(parent)
        self.setWindowTitle("Transfer settings")
        self.setMinimumWidth(460)

        self._concurrency = QSpinBox()
        self._concurrency.setRange(1, max_concurrency)
        self._concurrency.setValue(int(concurrency))

        self._parallel_jobs = QSpinBox()
        self._parallel_jobs.setRange(1, max_parallel_jobs)
        self._parallel_jobs.setValue(int(parallel_jobs))
        self._parallel_jobs.setToolTip(
            "Queued jobs that touch different keys and folders run side by "
            "side; jobs that touch the same ones still wait their turn.")

        self._parallel_files = QSpinBox()
        self._parallel_files.setRange(1, max_parallel_files)
        self._parallel_files.setValue(int(parallel_files))

        self._storage = QComboBox()
        for name in storage_classes:
            self._storage.addItem(name or "(bucket default)", name)
        self._select_data(self._storage, storage_class)

        self._sse = QComboBox()
        for mode in sse_modes:
            self._sse.addItem(mode or "(none)", mode)
        self._select_data(self._sse, sse)

        self._kms = QLineEdit(kms_key_id)
        self._kms.setPlaceholderText("KMS key id or ARN (aws:kms only)")
        self._sse.currentIndexChanged.connect(self._sync_kms)

        self._notify = QCheckBox(
            "Notify when transfers finish while the window is in the background")
        self._notify.setChecked(bool(notify))

        self._rate_limit = QSpinBox()
        self._rate_limit.setRange(0, 10 * 1024 * 1024)
        self._rate_limit.setSuffix(" KB/s")
        self._rate_limit.setSpecialValueText("unlimited")
        self._rate_limit.setValue(int(rate_limit_kbps or 0))

        # Windows of the day with their own limit; the one above applies
        # outside them. Text, like the other rule lists in this dialog.
        self._rate_schedule = QPlainTextEdit(format_schedule(rate_schedule))
        self._rate_schedule.setPlaceholderText(
            "one per line:  from-to = KB/s  (0 = unlimited)\n"
            "09:00-18:00 = 500\n"
            "22:00-06:00 = 0")
        self._rate_schedule.setMaximumHeight(72)
        self._rate_schedule.setToolTip(
            "Each line limits all transfers during that part of the day; "
            "the first line that covers the current time wins. Outside "
            "every line the bandwidth limit above applies.")

        self._verify = QCheckBox(
            "Verify downloads against the object's stored digest "
            "(re-reads each file)")
        self._verify.setChecked(bool(verify_downloads))

        self._resumable = QCheckBox(
            "Resume interrupted uploads (multipart, leaves parts on the "
            "server until the transfer finishes)")
        self._resumable.setChecked(bool(resumable_uploads))

        self._chunk = QSpinBox()
        self._chunk.setRange(DataModel.MIN_MULTIPART_CHUNKSIZE_MB,
                             DataModel.MAX_MULTIPART_CHUNKSIZE_MB)
        self._chunk.setSuffix(" MiB")
        self._chunk.setValue(int(multipart_chunksize_mb))

        self._threshold = QSpinBox()
        self._threshold.setRange(DataModel.MIN_MULTIPART_CHUNKSIZE_MB, 4096)
        self._threshold.setSuffix(" MiB")
        self._threshold.setValue(int(multipart_threshold_mb))

        self._checksum = QComboBox()
        self._checksum.addItem("None (ETag only)", "")
        for name in CHECKSUM_ALGORITHMS:
            self._checksum.addItem(name, name)
        index = self._checksum.findData(str(checksum_algorithm or "").upper())
        self._checksum.setCurrentIndex(max(index, 0))

        self._listing_limit = QSpinBox()
        self._listing_limit.setRange(0, 5_000_000)
        self._listing_limit.setSingleStep(1000)
        self._listing_limit.setSpecialValueText("no limit")
        self._listing_limit.setValue(int(listing_limit or 0))

        self._log_to_file = QCheckBox(
            "Write the session log to ~/.config/s3duck/s3duck.log")
        self._log_to_file.setChecked(bool(log_to_file))

        self._auto_retry = QCheckBox(
            "Retry a job once when the service asks for it "
            "(throttling, 5xx, dropped connection)")
        self._auto_retry.setChecked(bool(auto_retry))

        self._detect_type = QCheckBox(
            "Set Content-Type from the file extension when uploading")
        self._detect_type.setChecked(bool(detect_content_type))

        self._type_overrides = QPlainTextEdit(
            DataModel.format_content_type_overrides(content_type_overrides))
        self._type_overrides.setPlaceholderText(
            "one per line:  ext = type\nmd = text/markdown")
        self._type_overrides.setMaximumHeight(72)

        self._upload_rules = QPlainTextEdit(
            DataModel.format_upload_rules(upload_rules))
        self._upload_rules.setPlaceholderText(
            "archive/* -> class=GLACIER\n"
            "logs/ -> class=STANDARD_IA, tag:team=infra")
        self._upload_rules.setMaximumHeight(72)
        self._detect_type.toggled.connect(self._type_overrides.setEnabled)
        self._type_overrides.setEnabled(self._detect_type.isChecked())

        switches = dict(switches or {})
        self._store_mtime = QCheckBox(
            "Store each file's modification time in the object's metadata "
            "(as rclone does)")
        self._store_mtime.setChecked(
            bool(switches.get("store_mtime_metadata", False)))
        self._adaptive = QCheckBox(
            "Slow down when the service answers \"SlowDown\" (503)")
        self._adaptive.setToolTip(
            "Paces every request once the service starts throttling and "
            "speeds up again as it stops.")
        self._adaptive.setChecked(
            bool(switches.get("adaptive_throttle", False)))
        self._parallel_walk = QCheckBox(
            "Walk the subfolders of a large tree side by side "
            "(faster, a few more LIST requests)")
        self._parallel_walk.setChecked(
            bool(switches.get("parallel_walk", False)))
        self._markers = QCheckBox(
            "Folder upload: write a folder object only for empty folders")
        self._markers.setToolTip(
            "A folder that holds files shows up without one. Off, every "
            "folder gets a zero-byte object, which some tools rely on.")
        self._markers.setChecked(
            switches.get(FOLDER_MARKERS_KEY) == FOLDER_MARKERS_EMPTY)
        self._copy_encryption = QCheckBox(
            "Copy and move: keep each object's own encryption key "
            "(this profile only)")
        self._copy_encryption.setToolTip(
            "Costs one HEAD per object. Off, an object encrypted under its "
            "own KMS key is re-encrypted with the bucket's default when it "
            "is copied, moved or renamed.")
        self._copy_encryption.setChecked(
            bool(switches.get(PRESERVE_COPY_ENCRYPTION, True)))

        form = QFormLayout()
        form.addRow(QLabel("Jobs run at once"), self._parallel_jobs)
        form.addRow(QLabel("Files transferred at once"), self._parallel_files)
        form.addRow(QLabel("Connections per file (multipart)"), self._concurrency)
        form.addRow(QLabel("Bandwidth limit (all transfers)"), self._rate_limit)
        form.addRow(QLabel("Bandwidth limit by time of day"),
                    self._rate_schedule)
        form.addRow(QLabel("Multipart part size"), self._chunk)
        form.addRow(QLabel("Use multipart above"), self._threshold)
        form.addRow(QLabel("Upload storage class"), self._storage)
        form.addRow(QLabel("Upload encryption"), self._sse)
        form.addRow(QLabel("KMS key"), self._kms)
        form.addRow(QLabel("Upload checksum"), self._checksum)
        form.addRow(QLabel("Entries loaded per listing"), self._listing_limit)
        form.addRow(self._detect_type)
        form.addRow(QLabel("Content-Type overrides"), self._type_overrides)
        form.addRow(QLabel("Upload rules by destination"), self._upload_rules)
        form.addRow(self._resumable)
        form.addRow(self._auto_retry)
        form.addRow(self._log_to_file)
        form.addRow(self._verify)
        form.addRow(self._store_mtime)
        form.addRow(self._markers)
        form.addRow(self._copy_encryption)
        form.addRow(self._parallel_walk)
        form.addRow(self._adaptive)
        form.addRow(self._notify)

        note = QLabel(
            "Total connections is roughly jobs × files × connections-per-file. "
            "Storage class and encryption apply to new uploads; existing "
            "objects are unaffected, use \"Change storage class…\" for those. "
            "Without a detected Content-Type an object is stored as "
            "binary/octet-stream, which a browser downloads instead of showing."
        )
        note.setWordWrap(True)

        btns = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel
        )
        btns.accepted.connect(self.accept)
        btns.rejected.connect(self.reject)

        lay = QVBoxLayout(self)
        lay.addLayout(form)
        lay.addWidget(note)
        lay.addWidget(btns)
        self._sync_kms()

    @staticmethod
    def _select_data(combo, value):
        idx = combo.findData(value or "")
        combo.setCurrentIndex(idx if idx >= 0 else 0)

    def _sync_kms(self):
        self._kms.setEnabled(self.sse() == "aws:kms")

    def accept(self):
        # A line that does not parse is not dropped quietly: the user would
        # go on believing that window of the day is throttled.
        _rules, rejected = parse_schedule_lines(
            self._rate_schedule.toPlainText())
        if rejected:
            QMessageBox.warning(
                self, "Transfer settings",
                "These bandwidth schedule lines are not understood:\n\n"
                + "\n".join(rejected[:10])
                + "\n\nWrite each as  HH:MM-HH:MM = KB/s , "
                "for example  09:00-18:00 = 500 .")
            self._rate_schedule.setFocus()
            return
        super().accept()

    def switches(self) -> dict:
        """The values core.transfer_settings.apply_switches takes."""
        return {
            "store_mtime_metadata": self._store_mtime.isChecked(),
            "adaptive_throttle": self._adaptive.isChecked(),
            "parallel_walk": self._parallel_walk.isChecked(),
            FOLDER_MARKERS_KEY: (
                FOLDER_MARKERS_EMPTY if self._markers.isChecked()
                else FOLDER_MARKERS_ALL),
            PRESERVE_COPY_ENCRYPTION: self._copy_encryption.isChecked(),
        }

    def concurrency(self) -> int:
        return self._concurrency.value()

    def parallel_jobs(self) -> int:
        return self._parallel_jobs.value()

    def parallel_files(self) -> int:
        return self._parallel_files.value()

    def storage_class(self) -> str:
        return self._storage.currentData() or ""

    def sse(self) -> str:
        return self._sse.currentData() or ""

    def kms_key_id(self) -> str:
        return self._kms.text().strip() if self.sse() == "aws:kms" else ""

    def notify(self) -> bool:
        return self._notify.isChecked()

    def verify_downloads(self) -> bool:
        return self._verify.isChecked()

    def checksum_algorithm(self) -> str:
        return self._checksum.currentData() or ""

    def resumable_uploads(self) -> bool:
        return self._resumable.isChecked()

    def multipart_chunksize_mb(self) -> int:
        return self._chunk.value()

    def multipart_threshold_mb(self) -> int:
        return self._threshold.value()

    def rate_limit_kbps(self) -> int:
        return self._rate_limit.value()

    def rate_schedule(self) -> list:
        """``(start_minute, end_minute, kbps)`` rules; see core.bandwidth_schedule."""
        return parse_schedule_lines(self._rate_schedule.toPlainText())[0]

    def listing_limit(self) -> int:
        return self._listing_limit.value()

    def auto_retry(self) -> bool:
        return self._auto_retry.isChecked()

    def upload_rules(self) -> list:
        return DataModel.parse_upload_rules(self._upload_rules.toPlainText())

    def log_to_file(self) -> bool:
        return self._log_to_file.isChecked()

    def detect_content_type(self) -> bool:
        return self._detect_type.isChecked()

    def content_type_overrides(self) -> dict:
        return DataModel.parse_content_type_overrides(
            self._type_overrides.toPlainText())
