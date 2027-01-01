"""An encrypted vault: unlocking a prefix, and working with what is in it.
"""

import os
import threading
import time
from typing import NamedTuple

from PyQt6.QtCore import QThread, Qt, pyqtSignal
from PyQt6.QtWidgets import (
    QAbstractItemView, QCheckBox, QComboBox, QDialog, QFileDialog,
    QFormLayout, QGroupBox, QHBoxLayout, QHeaderView, QInputDialog, QLabel,
    QLineEdit, QMessageBox, QProgressBar, QPushButton, QStackedWidget,
    QTreeWidget, QTreeWidgetItem, QVBoxLayout, QWidget,
)
from core.errors import TransferCancelled
from core.naming import _human_bytes
from core.vault import (
    NAMES_OFF, NAMES_STANDARD, VaultCipher, VaultError, VaultOptions,
    normalize_password,
)
from core.vault_check import DAMAGED, EMPTY, UNVERIFIED, VaultVerdict
from s3.common import (
    plan_prefix_download, prefix_of, require_safe_local_destination,
    run_parallel,
)
from ui.dialogs.history import OverwriteDialog
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
    scan_local_tree,
)

PROGRESS_STEPS = 1000
# Progress arrives per network read; the bar needs a few updates a second.
PROGRESS_INTERVAL_S = 0.1
# Failures spelled out before the rest are only counted.
FAILURES_SHOWN = 10


class VaultSession(NamedTuple):
    """An unlocked vault. Lives in memory only."""

    prefix: str
    cipher: VaultCipher
    verdict: VaultVerdict


class _VaultWorker(FuncWorker):
    moved = pyqtSignal(object)     # (bytes done, bytes in all, files done)

    def __init__(self, fn):
        super().__init__(fn)
        self._last = 0.0

    def report(self, done, total, files):
        now = time.monotonic()
        if now - self._last >= PROGRESS_INTERVAL_S:
            self._last = now
            self.moved.emit((done, total, files))


# What each job does, away from the widgets: these run on the worker thread.

def unlock_vault(model, prefix, password, password2, options,
                 cancel_event=None) -> VaultSession:
    """Derive the keys and find out whether they fit the prefix."""
    sample = model.vault_sample(prefix)
    # `rclone config` normalises a typed password and `rclone obscure` does
    # not, so an accented one may be stored either way. The first is what a
    # new vault gets.
    typed = [(normalize_password(password), normalize_password(password2)),
             (password, password2)]
    session = None
    for index, pair in enumerate(typed):
        if index and pair == typed[0]:
            break
        cipher = VaultCipher(*pair, options)
        verdict = model.vault_probe(cipher, prefix, sample=sample,
                                    cancel_event=cancel_event)
        candidate = VaultSession(prefix, cipher, verdict)
        if session is None or verdict.browsable:
            session = candidate
        if verdict.browsable:
            break
    return session


class _UploadPlan(NamedTuple):
    items: list          # (local path, key, name, size)
    folders: list        # names of folders with nothing in them
    existing: set        # keys already taken
    failed: list         # (name, exception)


def _hollow_folders(root, files) -> list:
    """The innermost folders of *root* that no path in *files* implies."""
    implied, found = set(), []
    for rel in files:
        parent = os.path.dirname(rel)
        while parent not in implied:
            implied.add(parent)
            parent = os.path.dirname(parent)
    # Children first, so that a folder is named by its deepest one.
    for dirpath, _dirs, _names in sorted(os.walk(root), reverse=True):
        rel = os.path.relpath(dirpath, root).replace(os.sep, "/")
        rel = "" if rel == "." else rel
        if rel not in implied:
            found.append(rel)
            while rel not in implied:
                implied.add(rel)
                rel = os.path.dirname(rel)
    return sorted(found)


def plan_upload(model, cipher, folder_key, paths,
                cancel_event=None) -> _UploadPlan:
    items, folders, failed = [], [], []

    def _add(local, rel, size):
        try:
            items.append((local, model.vault_key(cipher, folder_key, rel),
                          rel, size))
        except VaultError as exc:
            failed.append((rel, exc))

    def _check_cancel():
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")

    for path in paths:
        _check_cancel()
        path = os.path.abspath(path)
        name = os.path.basename(path)
        try:
            if not os.path.isdir(path):
                _add(path, name, os.path.getsize(path))
                continue
            tree = scan_local_tree(path, strict=True)
        except OSError as exc:
            failed.append((name, exc))
            continue
        folders.extend(
            f"{name}/{rel}" if rel else name
            for rel in _hollow_folders(path, tree))
        for rel, (size, _mtime) in sorted(tree.items()):
            _add(os.path.join(path, *rel.split("/")), f"{name}/{rel}", size)
    _check_cancel()
    existing = model.existing_keys([item[1] for item in items])
    _check_cancel()
    return _UploadPlan(items, folders, existing, failed)


class _DownloadPlan(NamedTuple):
    items: list          # (key, local path, name, size)
    dirs: list
    failed: list         # (name, reason)
    present: list        # local paths that would be replaced


def plan_download(model, cipher, entries, folder,
                  cancel_event=None) -> _DownloadPlan:
    """Local destinations for a selection, folders walked.

    The names were decrypted, not checked: with name encryption off anyone
    who can write to the bucket chooses them. plan_prefix_download is what
    keeps "../../.bashrc" inside *folder*, as for any other download.
    """
    wanted, failed = {}, []
    dirs = []
    for entry in entries:
        if not entry.is_dir:
            rows = [(entry.name, entry.key, entry.size)]
        else:
            tree = model.vault_walk(cipher, entry.key,
                                    cancel_event=cancel_event)
            rows = [(f"{entry.name}/{rel}", key, size)
                    for rel, key, size in tree.files]
            dirs.extend(f"{entry.name}/{rel}" for rel in tree.folders)
            dirs.append(f"{entry.name}/")
            failed.extend((key, why) for key, why in tree.unreadable)
        for name, key, size in rows:
            if name in wanted:
                failed.append((name, "another object has the same name"))
            else:
                wanted[name] = (key, size)
    plan = plan_prefix_download(
        "", folder,
        [(name, 0) for name in dirs]
        + [(name, size) for name, (_key, size) in wanted.items()])
    failed.extend((name, plan.reasons.get(name, "unsafe name"))
                  for name in plan.unsafe)
    items = [(wanted[name][0], path, name, size)
             for name, path, size in plan.files]
    # The planner passes over a name that is no name at all (".").
    planned = {item[2] for item in items} | set(plan.unsafe)
    failed.extend((name, "it has no usable name")
                  for name in wanted if name not in planned)
    return _DownloadPlan(items, plan.dirs, failed,
                         [item[1] for item in items
                          if os.path.lexists(item[1])])


def failure_text(failed) -> str:
    lines = [f"{name}: {why}" for name, why in failed[:FAILURES_SHOWN]]
    if len(failed) > FAILURES_SHOWN:
        lines.append(f"… and {len(failed) - FAILURES_SHOWN} more")
    return "\n".join(lines)


class VaultDialog(DialogDismissMixin, QDialog):
    """Unlock an rclone-compatible vault and move files in and out of it.

    ``session`` is the unlocked vault on the way out, or None once locked;
    ``touched`` holds the prefixes anything was written under. *log_fn* is told
    counts only: the log is a plain file, and names in it would undo half of
    what the vault is for.
    """

    NAME_COL, SIZE_COL, MODIFIED_COL = 0, 1, 2

    def __init__(self, parent, model, prefix="", options=VaultOptions(),
                 session=None, read_only=False, log_fn=None):
        super().__init__(parent)
        self._model = model
        self._read_only = bool(read_only)
        self._log = log_fn or (lambda _text: None)
        self.session = None
        # (prefix, options) of the last vault opened; outlives a lock, which
        # is only about the keys.
        self.place = None
        self.touched = set()      # prefixes of the vaults written to
        self._confirming = False
        self._writes = False
        self._trail = []          # [(name, stored prefix)], the root first
        self._entries = []
        self._thread = None
        self._worker = None
        self._cancel = None
        self._after = None

        self.setWindowTitle(f"Encrypted vault — {model.bucket}")
        self.resize(760, 560)

        self._pages = QStackedWidget()
        self._pages.addWidget(self._build_unlock_page(prefix, options))
        self._pages.addWidget(self._build_browse_page())

        self._status = QLabel("")
        self._status.setWordWrap(True)
        self._status.setTextFormat(Qt.TextFormat.PlainText)
        self._bar = QProgressBar()
        self._bar.setRange(0, PROGRESS_STEPS)
        self._bar.hide()
        self._btn_cancel = QPushButton("Cancel")
        self._btn_cancel.clicked.connect(self._cancel_job)
        self._btn_cancel.hide()
        self._btn_close = QPushButton("Close")
        self._btn_close.setAutoDefault(False)
        self._btn_close.clicked.connect(self.reject)

        row = QHBoxLayout()
        row.addWidget(self._bar, 1)
        row.addWidget(self._btn_cancel)
        row.addStretch(0)
        row.addWidget(self._btn_close)
        layout = QVBoxLayout(self)
        layout.addWidget(self._pages, 1)
        layout.addWidget(self._status)
        layout.addLayout(row)

        self._sync_options()
        if session is not None:
            self._open_session(session)
        else:
            self._update_buttons()

    def _build_unlock_page(self, prefix, options):
        page = QWidget()
        intro = QLabel(
            "A vault is a folder whose file names and contents are encrypted "
            "on this computer before they are sent. The format is rclone's "
            "\"crypt\", so an rclone remote with the same password and "
            "options reads it too. The password is kept in memory only, "
            "until the vault is locked or the application closes.")
        intro.setWordWrap(True)
        self._prefix = QLineEdit(prefix)
        self._prefix.setPlaceholderText("folder/ (empty: the whole bucket)")
        self._password = self._secret_field()
        self._password2 = self._secret_field()
        self._password2.setPlaceholderText("optional")
        self._names = QComboBox()
        self._names.addItem("Encrypted", NAMES_STANDARD)
        self._names.addItem("Not encrypted (adds .bin)", NAMES_OFF)
        self._names.setCurrentIndex(max(0, self._names.findData(options.names)))
        self._dirs = QCheckBox("Encrypt folder names too")
        self._dirs.setChecked(options.encrypt_dirs)
        self._encoding = QComboBox()
        self._encoding.addItem("base32 (rclone's default)", "base32")
        self._encoding.addItem("base64 (shorter, case-sensitive)", "base64")
        self._encoding.setCurrentIndex(
            max(0, self._encoding.findData(options.encoding)))

        form = QFormLayout()
        form.addRow("Folder", self._prefix)
        form.addRow("Password", self._password)
        form.addRow("Second password (salt)", self._password2)
        form.addRow("File names", self._names)
        form.addRow("", self._dirs)
        form.addRow("Name encoding", self._encoding)

        self._new_box = QGroupBox("Confirm the password")
        warning = QLabel(
            "<b>If this password is lost, so is everything in the vault.</b> "
            "It is not stored anywhere, and neither this application nor the "
            "storage provider can recover it.")
        warning.setWordWrap(True)
        self._repeat = self._secret_field()
        self._repeat2 = self._secret_field()
        self._understood = QCheckBox(
            "I have the password and these options written down safely")
        confirm = QFormLayout(self._new_box)
        confirm.addRow(warning)
        confirm.addRow("Password again", self._repeat)
        confirm.addRow("Second password again", self._repeat2)
        confirm.addRow(self._understood)
        self._new_box.hide()

        self._btn_unlock = QPushButton("Unlock")
        self._btn_unlock.setDefault(True)
        self._btn_unlock.clicked.connect(self.unlock)
        row = QHBoxLayout()
        row.addStretch(1)
        row.addWidget(self._btn_unlock)

        for field in (self._prefix, self._password, self._password2):
            field.textEdited.connect(self._leave_confirming)
        for combo in (self._names, self._encoding):
            combo.currentIndexChanged.connect(self._sync_options)
        self._dirs.toggled.connect(self._leave_confirming)

        layout = QVBoxLayout(page)
        layout.addWidget(intro)
        layout.addLayout(form)
        layout.addWidget(self._new_box)
        layout.addLayout(row)
        layout.addStretch(1)
        return page

    @staticmethod
    def _secret_field():
        field = QLineEdit()
        field.setEchoMode(QLineEdit.EchoMode.Password)
        return field

    def _build_browse_page(self):
        page = QWidget()
        self._where = QLabel("")
        self._where.setTextFormat(Qt.TextFormat.PlainText)
        self._tree = QTreeWidget()
        self._tree.setHeaderLabels(["Name", "Size", "Modified"])
        self._tree.setRootIsDecorated(False)
        self._tree.setUniformRowHeights(True)
        self._tree.setSelectionMode(
            QAbstractItemView.SelectionMode.ExtendedSelection)
        self._tree.header().setSectionResizeMode(
            self.NAME_COL, QHeaderView.ResizeMode.Stretch)
        self._tree.header().setStretchLastSection(False)
        self._tree.setColumnWidth(self.MODIFIED_COL, 140)
        self._tree.itemActivated.connect(self._activated)
        self._tree.itemSelectionChanged.connect(self._update_buttons)

        def _button(text, slot):
            button = QPushButton(text)
            button.setAutoDefault(False)
            button.clicked.connect(slot)
            return button

        self._btn_up = _button("Up", self._go_up)
        self._btn_refresh = _button("Refresh", self._refresh_clicked)
        self._btn_lock = _button("Lock", self._lock_clicked)
        self._btn_files = _button("Upload files…", self._pick_files)
        self._btn_folder = _button("Upload folder…", self._pick_folder)
        self._btn_new = _button("New folder…", self._new_folder)
        self._btn_download = _button("Download…", self._pick_destination)
        self._btn_delete = _button("Delete…", self._delete_clicked)

        top = QHBoxLayout()
        top.addWidget(self._btn_up)
        top.addWidget(self._where, 1)
        top.addWidget(self._btn_refresh)
        top.addWidget(self._btn_lock)
        bottom = QHBoxLayout()
        for button in (self._btn_files, self._btn_folder, self._btn_new,
                       self._btn_download, self._btn_delete):
            bottom.addWidget(button)
        bottom.addStretch(1)
        layout = QVBoxLayout(page)
        layout.addLayout(top)
        layout.addWidget(self._tree, 1)
        layout.addLayout(bottom)
        return page

    def options(self) -> VaultOptions:
        return VaultOptions(self._names.currentData(), self._dirs.isChecked(),
                            self._encoding.currentData())

    def prefix(self) -> str:
        text = self._prefix.text().strip().lstrip("/")
        return prefix_of(text)

    def busy(self) -> bool:
        return self._thread is not None

    def writable(self) -> bool:
        return (self.session is not None and not self._read_only
                and self.session.verdict.writable)

    def _sync_options(self, _index=0):
        standard = self._names.currentData() == NAMES_STANDARD
        self._dirs.setEnabled(standard)
        self._encoding.setEnabled(standard)
        self._leave_confirming()

    def _leave_confirming(self, _value=None):
        """What is being confirmed changed, so the question starts over."""
        if self._confirming:
            self._confirming = False
            self._status.setText("")
        self._new_box.hide()
        self._repeat.clear()
        self._repeat2.clear()
        self._understood.setChecked(False)
        self._btn_unlock.setText("Unlock")

    def _selected(self) -> list:
        """The selected entries this password can read."""
        rows = [item.data(self.NAME_COL, Qt.ItemDataRole.UserRole)
                for item in self._tree.selectedItems()]
        return [self._entries[row] for row in sorted(rows)
                if not self._entries[row].problem]

    def _update_buttons(self):
        idle = not self.busy()
        self._pages.widget(0).setEnabled(idle)
        self._tree.setEnabled(idle)
        picked = bool(self._selected()) if self.session else False
        write = idle and self.writable()
        for button in (self._btn_files, self._btn_folder, self._btn_new):
            button.setEnabled(write)
        self._btn_delete.setEnabled(write and picked)
        self._btn_download.setEnabled(idle and picked)
        self._btn_up.setEnabled(idle and len(self._trail) > 1)
        self._btn_refresh.setEnabled(idle)
        self._btn_lock.setEnabled(idle)

    def _start(self, title, work, after, writes=False):
        """Run ``work(model clone, worker, cancel)`` on a thread.

        *after* gets its result on the GUI thread, unless it failed. One that
        *writes* may have done part of its work by then: the folder is read
        again.
        """
        if self.busy():
            return
        self._writes = writes
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel
        self._after = after
        self._status.setText(title)
        self._bar.setRange(0, 0)
        self._bar.show()
        self._btn_cancel.setEnabled(True)
        self._btn_cancel.show()
        self._thread = QThread(self)
        self._worker = _VaultWorker(lambda worker: work(clone, worker, cancel))
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        # Bound methods, so both arrive on the GUI thread.
        self._worker.moved.connect(self._on_moved)
        self._worker.done.connect(self._on_done)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()
        self._update_buttons()

    def _on_moved(self, amounts):
        if not self.busy():
            return
        done, total, files = amounts
        self._bar.setRange(0, PROGRESS_STEPS)
        self._bar.setValue(int(done * PROGRESS_STEPS / total) if total else 0)
        self._bar.setFormat(
            f"{_human_bytes(done)} of {_human_bytes(total)}, "
            f"{files} file(s) done")

    def _on_done(self, result, exc):
        if self._thread is None:
            return     # dismissed while this was on its way
        thread, self._thread, self._worker = self._thread, None, None
        after, self._after, self._cancel = self._after, None, None
        join_qthread(thread)
        self._bar.hide()
        self._btn_cancel.hide()
        self._status.setText("")
        self._update_buttons()
        if exc is None:
            after(result)
        elif isinstance(exc, TransferCancelled):
            self._status.setText("Cancelled.")
            if self.session is not None and self.touched:
                self.refresh("Cancelled. ")
        else:
            self._status.setText(f"Failed: {exc}")
            if self._writes and self.session is not None:
                self.refresh(f"Failed: {exc} ")

    def _cancel_job(self):
        if self._cancel is not None:
            self._cancel.set()
            self._btn_cancel.setEnabled(False)
            self._status.setText("Cancelling…")

    def confirm_dismiss(self) -> bool:
        if not self.busy():
            return True
        return QMessageBox.question(
            self, "Encrypted vault",
            "Something is still running. Stop it and close?",
        ) == QMessageBox.StandardButton.Yes

    def stop_threads(self):
        if self._cancel is not None:
            self._cancel.set()
        thread, self._thread, self._worker = self._thread, None, None
        self._after = None
        join_qthread(thread)

    def unlock(self):
        password, password2 = self._password.text(), self._password2.text()
        if not password:
            self._status.setText("Type the vault's password.")
            return
        confirming = self._confirming
        if confirming:
            if (self._repeat.text(), self._repeat2.text()) != (
                    password, password2):
                self._status.setText("The passwords do not match.")
                return
            if not self._understood.isChecked():
                self._status.setText("Tick the box first: a lost password "
                                     "cannot be recovered.")
                return
        prefix, options = self.prefix(), self.options()

        def _work(model, _worker, cancel):
            return unlock_vault(model, prefix, password, password2, options,
                                cancel_event=cancel)

        self._start(
            "Checking the password…", _work,
            lambda session: self._on_unlocked(session, confirming))

    def _on_unlocked(self, session, confirmed):
        verdict = session.verdict
        if not verdict.browsable:
            self._leave_confirming()
            self._status.setText(verdict.message)
            return
        if verdict.state in (EMPTY, UNVERIFIED) and not confirmed:
            if verdict.state == EMPTY and self._read_only:
                self._status.setText("There is nothing here, and this profile "
                                     "is read-only, so no vault can be "
                                     "created.")
                return
            self._confirming = True
            self._new_box.show()
            self._btn_unlock.setText(
                "Create vault" if verdict.state == EMPTY else "Unlock")
            self._status.setText(
                "There is nothing here yet: this creates a new vault. Type "
                "the password again." if verdict.state == EMPTY else
                f"{verdict.message} Type it again to be sure it is the right "
                "one.")
            self._repeat.setFocus()
            return
        self._password.clear()
        self._password2.clear()
        self._leave_confirming()
        self._log("Encrypted vault unlocked")
        self._open_session(session)

    def _open_session(self, session):
        self.session = session
        self.place = (session.prefix, session.cipher.options)
        self._trail = [("Vault", prefix_of(session.prefix))]
        self._pages.setCurrentIndex(1)
        self.refresh()

    def lock(self):
        """Forget the keys and go back to asking for them."""
        self.session = None
        self._trail, self._entries = [], []
        self._tree.clear()
        self._pages.setCurrentIndex(0)
        self._status.setText("Locked.")
        self._update_buttons()

    def _lock_clicked(self):
        if not self.busy():
            self.lock()

    def folder_key(self) -> str:
        return self._trail[-1][1]

    def refresh(self, note=""):
        cipher, folder = self.session.cipher, self.folder_key()
        # Emptied first: should the listing fail, the old rows must not stand
        # under the new folder, which is where an upload would go.
        self._entries = []
        self._tree.clear()
        self._where.setText(" / ".join(name for name, _key in self._trail))
        self._start(
            "Reading…",
            lambda model, _worker, cancel: model.vault_list(
                cipher, folder, cancel_event=cancel),
            lambda entries: self._show(entries, note))

    def _refresh_clicked(self):
        self.refresh()

    def _show(self, entries, note=""):
        self._entries = entries
        self._tree.clear()
        rows = []
        for index, entry in enumerate(entries):
            name = entry.name + ("/" if entry.is_dir else "")
            if entry.problem:
                name += "   (cannot be decrypted)"
            modified = entry.modified
            item = QTreeWidgetItem([
                name, "" if entry.is_dir else _human_bytes(entry.size),
                modified.astimezone().strftime("%Y-%m-%d %H:%M")
                if hasattr(modified, "astimezone") else ""])
            item.setData(self.NAME_COL, Qt.ItemDataRole.UserRole, index)
            item.setTextAlignment(self.SIZE_COL, Qt.AlignmentFlag.AlignRight)
            if entry.problem:
                item.setToolTip(self.NAME_COL, entry.problem)
                item.setFlags(Qt.ItemFlag.ItemIsEnabled)
                for column in range(self._tree.columnCount()):
                    item.setForeground(
                        column, self.palette().placeholderText())
            rows.append(item)
        self._tree.addTopLevelItems(rows)
        self._status.setText(note + self._summary())
        self._update_buttons()

    def _summary(self) -> str:
        bad = sum(1 for entry in self._entries if entry.problem)
        parts = [f"{len(self._entries)} item(s)"]
        if bad:
            parts.append(f"{bad} of them cannot be decrypted with this "
                         "password and are not part of the vault")
        text = ", ".join(parts) + "."
        if self.session.verdict.state == DAMAGED:
            text += " " + self.session.verdict.message
        elif self._read_only:
            text += " This profile is read-only."
        return text

    def _activated(self, item, _column=0):
        entry = self._entries[item.data(self.NAME_COL,
                                        Qt.ItemDataRole.UserRole)]
        if entry.is_dir and not entry.problem and not self.busy():
            self._trail.append((entry.name, entry.key))
            self.refresh()

    def _go_up(self):
        if len(self._trail) > 1 and not self.busy():
            self._trail.pop()
            self.refresh()

    def _pick_files(self):
        paths, _filter = QFileDialog.getOpenFileNames(
            self, "Upload into the vault")
        if paths:
            self.upload(paths)

    def _pick_folder(self):
        path = QFileDialog.getExistingDirectory(self, "Upload into the vault")
        if path:
            self.upload([path])

    def upload(self, paths):
        if not self.writable():
            return
        cipher, folder = self.session.cipher, self.folder_key()
        self._start(
            "Looking at what is to be uploaded…",
            lambda model, _worker, cancel: plan_upload(
                model, cipher, folder, paths, cancel_event=cancel),
            self._upload_planned)

    def _upload_planned(self, plan):
        items = plan.items
        if plan.existing:
            dlg = OverwriteDialog(
                self, [item[2] for item in items if item[1] in plan.existing],
                total=len(items), what="file")
            dlg.exec()
            if dlg.choice() is None:
                self._status.setText("Nothing was uploaded.")
                return
            if dlg.choice() == OverwriteDialog.SKIP:
                items = [i for i in items if i[1] not in plan.existing]
        if not items and not plan.folders:
            self._finish_upload(0, plan.failed)
            return
        cipher, folder = self.session.cipher, self.folder_key()
        log = self._log

        def _work(model, worker, cancel):
            failed = list(plan.failed)

            def _make(name):
                try:
                    model.vault_make_folder(cipher, folder, name, log_fn=log)
                except Exception as exc:
                    failed.append((name, exc))

            run_parallel(plan.folders, _make, model.parallel_files,
                         cancel_event=cancel)
            outcome = model.vault_upload_many(
                cipher, items, progress_cb=worker.report, cancel_event=cancel,
                log_fn=log)
            return outcome.done, failed + outcome.failed

        self.touched.add(self.session.prefix)
        self._start(f"Encrypting and uploading {len(items)} file(s)…", _work,
                    lambda result: self._finish_upload(*result), writes=True)

    def _finish_upload(self, done, failed):
        self._log(f"Encrypted vault: {done} file(s) uploaded, "
                  f"{len(failed)} failed")
        self._report_failures("uploaded", failed)
        self.refresh(f"{done} file(s) uploaded, {len(failed)} failed. ")

    def _report_failures(self, verb, failed):
        if failed:
            QMessageBox.warning(
                self, "Encrypted vault",
                f"{len(failed)} item(s) could not be {verb}:\n\n"
                + failure_text(failed))

    def _new_folder(self):
        name, accepted = QInputDialog.getText(
            self, "New folder", "Name of the new folder:")
        if accepted:
            self.make_folder(name.strip())

    def make_folder(self, name):
        if not self.writable():
            return
        if not name or "/" in name or name in (".", ".."):
            self._status.setText("That is not a folder name.")
            return
        if any(entry.is_dir and not entry.problem and entry.name == name
               for entry in self._entries):
            self._status.setText("There is already a folder of that name.")
            return
        cipher, folder, log = self.session.cipher, self.folder_key(), self._log
        self.touched.add(self.session.prefix)
        self._start(
            "Creating the folder…",
            lambda model, _worker, _cancel: model.vault_make_folder(
                cipher, folder, name, log_fn=log),
            lambda _key: self.refresh("Folder created. "))

    def _delete_clicked(self):
        self.delete(self._selected())

    def delete(self, entries):
        if not self.writable() or not entries:
            return
        cipher = self.session.cipher

        def _count(model, _worker, cancel):
            keys, stored, unreadable = [], 0, 0
            for entry in entries:
                if not entry.is_dir:
                    keys.append(entry.key)
                    stored += entry.size
                    continue
                tree = model.vault_walk(cipher, entry.key,
                                        cancel_event=cancel)
                keys.extend(tree.keys)
                stored += tree.stored_bytes
                unreadable += len(tree.unreadable)
            return list(dict.fromkeys(keys)), stored, unreadable

        self._start("Counting what would be deleted…", _count,
                    lambda counted: self._confirm_delete(entries, *counted))

    def _confirm_delete(self, entries, keys, stored, unreadable):
        folders = sum(1 for entry in entries if entry.is_dir)
        text = (f"Delete {len(entries) - folders} file(s) and {folders} "
                f"folder(s) from the vault: {len(keys)} object(s), "
                f"{_human_bytes(stored)}?\n\nThey are deleted at once, not "
                "moved to .trash/, and this cannot be undone here.")
        if unreadable:
            text += (f"\n\n{unreadable} of these object(s) cannot be decrypted "
                     "with this password. They are deleted too.")
        if not keys or QMessageBox.question(
                self, "Delete from the vault", text,
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No,
                QMessageBox.StandardButton.No,
        ) != QMessageBox.StandardButton.Yes:
            self._status.setText("Nothing was deleted.")
            return
        log = self._log
        self.touched.add(self.session.prefix)

        def _deleted(_result):
            log(f"Encrypted vault: {len(keys)} object(s) deleted")
            self.refresh(f"{len(keys)} object(s) deleted. ")

        self._start(
            f"Deleting {len(keys)} object(s)…",
            lambda model, _worker, cancel: model.delete_exact(
                keys, cancel_event=cancel),
            _deleted, writes=True)

    def _pick_destination(self):
        entries = self._selected()
        if not entries:
            return
        folder = QFileDialog.getExistingDirectory(
            self, "Decrypt and download to")
        if folder:
            self.download(entries, folder)

    def download(self, entries, folder):
        cipher = self.session.cipher
        self._start(
            "Looking at what is to be downloaded…",
            lambda model, _worker, cancel: plan_download(
                model, cipher, entries, folder, cancel_event=cancel),
            lambda plan: self._download_planned(plan, folder))

    def _download_planned(self, plan, folder):
        items = plan.items
        if plan.present:
            dlg = OverwriteDialog(self, plan.present, total=len(items),
                                  what="file")
            dlg.exec()
            if dlg.choice() is None:
                self._status.setText("Nothing was downloaded.")
                return
            if dlg.choice() == OverwriteDialog.SKIP:
                present = set(plan.present)
                items = [i for i in items if i[1] not in present]
        cipher, log = self.session.cipher, self._log

        def _work(model, worker, cancel):
            failed = list(plan.failed)
            for path in plan.dirs:
                try:
                    require_safe_local_destination(folder, path)
                    os.makedirs(path, exist_ok=True)
                except (OSError, ValueError) as exc:
                    failed.append((os.path.basename(path), exc))
            outcome = model.vault_download_many(
                cipher, items, folder, progress_cb=worker.report,
                cancel_event=cancel, log_fn=log)
            return outcome.done, failed + outcome.failed

        self._start(f"Downloading and decrypting {len(items)} file(s)…", _work,
                    lambda result: self._finish_download(*result))

    def _finish_download(self, done, failed):
        self._log(f"Encrypted vault: {done} file(s) downloaded, "
                  f"{len(failed)} failed")
        self._status.setText(
            f"{done} file(s) downloaded, {len(failed)} failed.")
        self._report_failures("downloaded", failed)
