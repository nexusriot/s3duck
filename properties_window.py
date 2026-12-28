from PyQt6.QtCore import QObject, QThread, Qt, pyqtSignal, pyqtSlot
from PyQt6.QtWidgets import (
    QDialog, QDialogButtonBox, QFormLayout, QGroupBox, QLabel, QLineEdit,
    QVBoxLayout,
)

from core.tiering import describe_archive_status
from utils import (
    center_on_screen, DialogDismissMixin, FuncWorker, join_qthread,
    release_worker_on_finish,
)


# What a row reads while its request is still out.
LOADING_TEXT = "…"


class _SizeWorker(QObject):
    """Sums a prefix's size off the main thread (a recursive listing)."""

    done = pyqtSignal(object, object)  # (size_or_None, exception_or_None)

    def __init__(self, model, key):
        super().__init__()
        self._model = model
        self._key = key

    @pyqtSlot()
    def run(self):
        try:
            self.done.emit(self._model.get_size(self._key), None)
        except Exception as exc:
            self.done.emit(None, exc)


class _LockWorker(QObject):
    """Reads Object Lock state off the main thread (two more round trips)."""

    done = pyqtSignal(object, object)  # (state_or_None, exception_or_None)

    def __init__(self, model, key):
        super().__init__()
        self._model = model
        self._key = key

    @pyqtSlot()
    def run(self):
        try:
            self.done.emit(self._model.get_object_lock_state(self._key), None)
        except Exception as exc:
            self.done.emit(None, exc)


class PropertiesWindow(DialogDismissMixin, QDialog):
    def __init__(self, *args, **kwargs):
        settings = kwargs.pop("settings")
        super().__init__(*args, **kwargs)
        model, key = settings
        self.setWindowTitle("Object properties")
        self.resize(600, 200)
        self.setWindowModality(Qt.WindowModality.ApplicationModal)
        self.key = key
        self.model = model
        self._size_thread = None
        self._size_worker = None
        self._lock_thread = None
        self._lock_worker = None
        self._head_thread = None
        self._head_worker = None

        self.formGroupBox = QGroupBox("Properties")
        self.keyName = QLabel()
        self.size = QLabel()
        self.eTag = QLabel()
        self.storageClass = QLabel()
        self.archiveTier = QLabel()
        self.restoreStatus = QLabel()
        self.objectLock = QLabel()
        self.encryption = QLabel()
        self.replication = QLabel()
        self.publicUrl = QLineEdit()
        self.publicUrl.setReadOnly(True)

        self.createForm()
        self.buttonBox = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok)
        mainLayout = QVBoxLayout()
        mainLayout.addWidget(self.formGroupBox)
        mainLayout.addWidget(self.buttonBox)
        self.setLayout(mainLayout)
        btn_apply = self.buttonBox.button(QDialogButtonBox.StandardButton.Ok)
        btn_apply.clicked.connect(self.exit)

        display_key = key if key else "<bucket root>"
        display_public_url = ""
        is_folder = bool(key) and key.endswith("/")

        try:
            if not key:
                # bucket root URL — respect virtual-host endpoints
                ep = self.model.endpoint_url.rstrip("/")
                b = (self.model.bucket or "").strip("/")
                own = self.model.location_base_url()
                if own:
                    display_public_url = f"{own}/"
                elif b and self.model._endpoint_has_bucket(ep, b):
                    display_public_url = f"{ep}/"
                else:
                    display_public_url = f"{ep}/{b}/" if b else ep
            else:
                display_public_url = self.model.direct_object_url(key)
        except Exception:
            pass

        self.keyName.setText(display_key)
        self.publicUrl.setText(display_public_url)

        # ETag/StorageClass/Restore come from head_object, which only exists
        # for real objects. Folders (prefixes) and implicit folders have no
        # object to HEAD, so they go straight to the listing.
        if is_folder:
            self._show_head(None)
            self.objectLock.setText("—")
            self._start_size_calc()
        else:
            # The HEAD is a request like any other: on a slow endpoint it
            # used to hold the whole window until the timeout.
            for label in (self.size, self.eTag, self.storageClass,
                          self.archiveTier, self.restoreStatus, self.objectLock,
                          self.encryption, self.replication):
                label.setText(LOADING_TEXT)
            self._start_head(key)

    def _start_head(self, key):
        try:
            worker_model = self.model.clone_for_worker()
        except Exception:
            worker_model = self.model
        self._head_thread = QThread(self)
        self._head_worker = FuncWorker(
            lambda _w: worker_model.object_properties(key))
        self._head_worker.moveToThread(self._head_thread)
        self._head_thread.started.connect(self._head_worker.run)
        self._head_worker.done.connect(self._on_head)
        self._head_worker.done.connect(self._head_thread.quit)
        release_worker_on_finish(self._head_thread, self._head_worker)
        self._head_thread.finished.connect(self._head_thread.deleteLater)
        self._head_thread.start()

    def _on_head(self, resp, exc):
        self._stop_head_thread()
        if self._dismissing:
            # Delivered after the dialog was closed mid-load: starting the
            # follow-up probes now would leave threads nobody joins.
            return
        # A 404 here is an implicit folder, not an error to report: the rows
        # stay empty and the size falls back to a listing, as before.
        head = resp if exc is None and isinstance(resp, dict) else None
        has_size = self._show_head(head)
        state = self.lock_state_from_head(head)
        if state is not None:
            self.objectLock.setText(self.lock_summary(state) or "—")
        else:
            # Not every backend echoes the lock headers on a HEAD, so their
            # absence is not proof there is no lock: ask the long way.
            self._start_lock_probe(self.key)
        # A prefix has no single size to HEAD, so it needs a recursive listing.
        # That can span many pages, so never run it on the main thread.
        if not has_size:
            self._start_size_calc()

    def _show_head(self, resp) -> bool:
        """Fill the rows a HEAD answers; True when it carried the size."""
        display_size = "N/A"
        display_etag = ""
        display_storage_class = ""
        display_archive = ""
        display_restore = ""
        display_encryption = ""
        display_replication = ""
        if resp is not None:
            try:
                display_etag = (resp.get("ETag") or "").replace('"', "")
                # StorageClass is omitted by S3 for the default STANDARD tier.
                display_storage_class = resp.get("StorageClass") or "STANDARD"
                display_archive = describe_archive_status(resp)
                display_restore = self.model.parse_restore_status(
                    resp.get("Restore"))
                display_encryption = describe_encryption(resp)
                # PENDING / COMPLETED / FAILED on a source, REPLICA on the
                # copy; absent when no rule applies to this object.
                display_replication = str(resp.get("ReplicationStatus") or "")
                # head_object already carries the exact byte count, so a single
                # object needs no extra listing call at all.
                content_length = resp.get("ContentLength")
                if content_length is not None:
                    display_size = f"{int(content_length)} Bytes"
            except Exception:
                pass
        self.size.setText(display_size)
        self.eTag.setText(display_etag)
        self.storageClass.setText(display_storage_class)
        self.archiveTier.setText(display_archive or "—")
        self.restoreStatus.setText(display_restore or "—")
        self.encryption.setText(display_encryption or "—")
        self.replication.setText(display_replication or "—")
        return display_size != "N/A"

    @staticmethod
    def lock_state_from_head(head):
        """
        The Object Lock state a HEAD already carries, or None when it says
        nothing about one.

        AWS returns the three headers on HEAD for a locked object, which
        saves GetObjectRetention and GetObjectLegalHold. None means "ask":
        an unlocked object and a backend that leaves the headers out look
        the same from here.
        """
        head = head or {}
        mode = head.get("ObjectLockMode")
        retain = head.get("ObjectLockRetainUntilDate")
        hold = head.get("ObjectLockLegalHoldStatus")
        if not (mode or retain or hold):
            return None
        return {
            "supported": True,
            "mode": str(mode or ""),
            "retain_until": "" if retain is None else str(retain),
            "legal_hold": str(hold or ""),
        }

    @staticmethod
    def lock_summary(state) -> str:
        """
        Retention and legal-hold state as one line, or "" when there is none.

        Most buckets have no Object Lock at all, so "not supported" reads the
        same as "nothing to say" rather than as an error.
        """
        state = dict(state or {})
        if not state.get("supported"):
            return ""
        parts = []
        if state.get("mode"):
            parts.append(f"{state['mode']} until {state.get('retain_until')}")
        if str(state.get("legal_hold") or "").upper() == "ON":
            parts.append("legal hold ON")
        return " · ".join(parts)

    def _start_lock_probe(self, key):
        """Ask for the lock state in the background; it is two more calls."""
        self.objectLock.setText(LOADING_TEXT)
        try:
            worker_model = self.model.clone_for_worker()
        except Exception:
            worker_model = self.model
        self._lock_thread = QThread(self)
        self._lock_worker = _LockWorker(worker_model, key)
        self._lock_worker.moveToThread(self._lock_thread)
        self._lock_thread.started.connect(self._lock_worker.run)
        self._lock_worker.done.connect(self._on_lock_probed)
        self._lock_worker.done.connect(self._lock_thread.quit)
        release_worker_on_finish(self._lock_thread, self._lock_worker)
        self._lock_thread.finished.connect(self._lock_thread.deleteLater)
        self._lock_thread.start()

    def _on_lock_probed(self, state, exc):
        # Join here, not just drop the reference: the QThread is parented to
        # this dialog, and one still running when the dialog is destroyed
        # aborts the process.
        self._stop_lock_thread()
        self.objectLock.setText(
            "—" if exc is not None else (self.lock_summary(state) or "—"))

    def _start_size_calc(self):
        self.size.setText("Calculating…")
        try:
            worker_model = self.model.clone_for_worker()
        except Exception:
            worker_model = self.model
        self._size_thread = QThread(self)
        self._size_worker = _SizeWorker(worker_model, self.key)
        self._size_worker.moveToThread(self._size_thread)
        self._size_thread.started.connect(self._size_worker.run)
        self._size_worker.done.connect(self._on_size)
        release_worker_on_finish(self._size_thread, self._size_worker)
        self._size_thread.finished.connect(self._size_thread.deleteLater)
        self._size_thread.start()

    def _on_size(self, size, exc):
        self._stop_size_thread()
        if exc is not None or size is None:
            self.size.setText("N/A")
            return
        self.size.setText(f"{int(size)} Bytes")

    def _stop_head_thread(self):
        thread, self._head_thread = self._head_thread, None
        self._head_worker = None
        join_qthread(thread)

    def _stop_lock_thread(self):
        thread, self._lock_thread = self._lock_thread, None
        self._lock_worker = None
        join_qthread(thread)

    def _stop_size_thread(self):
        th, self._size_thread, self._size_worker = self._size_thread, None, None
        join_qthread(th)

    def stop_threads(self):
        # All three are parented to this dialog, so one still running when
        # the dialog is destroyed aborts the process. The mixin calls this
        # from every way out — Escape included, which used to skip it. A probe
        # still stuck in its request when the join gives up is detached there
        # rather than left attached to a dialog on its way out.
        self._stop_head_thread()
        self._stop_size_thread()
        self._stop_lock_thread()

    def showEvent(self, event):
        super().showEvent(event)
        center_on_screen(self)

    def exit(self):
        self.close()

    def exec(self):
        super().exec()

    def createForm(self):
        layout = QFormLayout()
        layout.addRow(QLabel("Key / Bucket"), self.keyName)
        layout.addRow(QLabel("Size"), self.size)
        layout.addRow(QLabel("ETag"), self.eTag)
        layout.addRow(QLabel("Storage class"), self.storageClass)
        layout.addRow(QLabel("Archive tier"), self.archiveTier)
        layout.addRow(QLabel("Restore"), self.restoreStatus)
        layout.addRow(QLabel("Object Lock"), self.objectLock)
        layout.addRow(QLabel("Encryption"), self.encryption)
        layout.addRow(QLabel("Replication"), self.replication)
        layout.addRow(QLabel("Public URL"), self.publicUrl)
        self.formGroupBox.setLayout(layout)


def describe_encryption(head) -> str:
    """How an object is encrypted at rest, from its HEAD."""
    head = head or {}
    if head.get("SSECustomerAlgorithm"):
        return (f"SSE-C ({head['SSECustomerAlgorithm']}, key MD5 "
                f"{head.get('SSECustomerKeyMD5') or '?'})")
    sse = head.get("ServerSideEncryption") or ""
    if sse == "aws:kms" or sse == "aws:kms:dsse":
        key = head.get("SSEKMSKeyId") or "the AWS managed key"
        return f"SSE-KMS ({key})"
    if sse:
        return f"SSE-S3 ({sse})"
    return ""
