"""Comparing the two panes, and the sync and watch that follow from it.
"""

import os
import threading
from PyQt6.QtCore import QThread
from PyQt6.QtWidgets import (
    QAbstractItemView, QCheckBox, QComboBox, QDialog, QDialogButtonBox,
    QFileDialog, QFormLayout, QHBoxLayout, QHeaderView, QInputDialog, QLabel,
    QLineEdit,
    QMessageBox, QPushButton, QRadioButton, QTableWidget, QTableWidgetItem,
    QVBoxLayout,
)
from core.naming import _human_bytes
from core.request_meter import format_counts, predict_plan_requests
from core.sync_jobs import clean_job_name, find_job, make_job
from core.sync_plan import (
    LOCAL_DELETE_FLOOR, LOCAL_DELETE_RATIO, build_compare_plan,
    build_sync_plan, describe_links, links_to_report, make_content_check,
    make_sync_check, split_exclude_text,
    summarize_compare_plan, summarize_sync_plan,
)
from core.two_way import CONFLICT, resolve_conflict
from model import run_parallel, safe_local_path
from ui.window.two_way import plan_two_way_pass
from utils import (
    DialogDismissMixin, FuncWorker, join_qthread, release_worker_on_finish,
    scan_local_tree,
)


class PaneCompareDialog(DialogDismissMixin, QDialog):
    """
    What differs between the two panes, and a way to copy it either way.

    Both sides are walked recursively, so this also answers "are these two
    prefixes the same" for two locations in one account — which the sync
    dialog could only do by way of a local folder.
    """

    STATUS_LABELS = {
        "only_left": "only on the left",
        "only_right": "only on the right",
        "differs": "differs",
        "unverified": "same size, different time",
        "same": "same",
    }

    UNVERIFIED_TIP = (
        "Same size, but the modification times disagree and the contents "
        "could not be compared: the remote ETag is not a digest of the bytes "
        "(a multipart upload at an unknown part size, or SSE-KMS/SSE-C "
        "encryption), or the file is too large to hash here.")

    def __init__(self, parent, main_window, left, right):
        super().__init__(parent)
        self._mw = main_window
        # Each side is ("local", path) or ("remote", bucket, prefix).
        self._left = left
        self._right = right
        self._rows = []
        self._thread = None
        self._worker = None
        self._cancel = None

        self.setWindowTitle("Compare panes")
        self.resize(860, 560)

        self._info = QLabel(
            f"{self.describe(left)}   ⟷   {self.describe(right)}")
        self._info.setWordWrap(True)

        self._hide_same = QCheckBox("Hide identical files")
        self._hide_same.setChecked(True)
        self._hide_same.setToolTip(
            "Hides files whose contents were confirmed identical. Same-size "
            "files that could not be checked stay listed.")
        self._hide_same.toggled.connect(self._render)

        self._exclude = QLineEdit()
        self._exclude.setPlaceholderText(
            'Exclude, e.g.  *.tmp  .git/  "My Documents/"')

        self._btn_compare = QPushButton("Compare")
        self._btn_compare.clicked.connect(self._compare)

        top = QHBoxLayout()
        top.addWidget(self._hide_same)
        top.addWidget(QLabel("Exclude"))
        top.addWidget(self._exclude, 1)
        top.addWidget(self._btn_compare)

        self._table = QTableWidget(0, 4)
        self._table.setHorizontalHeaderLabels(
            ["Path", "Left", "Right", "Status"])
        self._table.setSelectionBehavior(
            QAbstractItemView.SelectionBehavior.SelectRows)
        self._table.setSelectionMode(
            QAbstractItemView.SelectionMode.ExtendedSelection)
        self._table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self._table.verticalHeader().setVisible(False)
        self._table.horizontalHeader().setStretchLastSection(True)

        self._summary = QLabel("Press Compare.")
        self._summary.setWordWrap(True)

        self._btn_to_right = QPushButton("Copy selected  →")
        self._btn_to_left = QPushButton("←  Copy selected")
        self._btn_to_right.clicked.connect(lambda: self._copy("right"))
        self._btn_to_left.clicked.connect(lambda: self._copy("left"))
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        self._table.itemSelectionChanged.connect(self._update_buttons)

        row = QHBoxLayout()
        row.addWidget(self._btn_to_left)
        row.addWidget(self._btn_to_right)
        row.addStretch(1)
        row.addWidget(close_btn)

        layout = QVBoxLayout(self)
        layout.addWidget(self._info)
        layout.addLayout(top)
        layout.addWidget(self._table, 1)
        layout.addWidget(self._summary)
        layout.addLayout(row)
        self._update_buttons()

    @staticmethod
    def describe(side) -> str:
        if side[0] == "local":
            return side[1]
        return f"s3://{side[1]}/{side[2]}"

    @staticmethod
    def side_model(side, model):
        """A worker-owned model bound to a remote side's bucket; None for a
        local side."""
        if side[0] != "remote":
            return None
        clone = model.clone_for_worker()
        clone.bucket = side[1]
        return clone

    @staticmethod
    def read_side(side, clone, cancel=None):
        """
        ``{rel: (size, mtime)}`` for a local side, ``{rel: (size, mtime,
        etag)}`` for a remote one -- the ETag is what lets build_compare_plan
        judge a pair on content instead of on timestamps.
        """
        if side[0] == "local":
            return scan_local_tree(side[1])
        return clone.list_tree(side[2], cancel_event=cancel, with_etag=True)

    @classmethod
    def read_sides(cls, sides, models, cancel=None) -> list:
        """
        read_side for both sides at once.

        Neither listing waits on the other -- each remote side has a model of
        its own -- so a compare of two large prefixes takes as long as the
        slower one, not the sum. When one side fails the other is told to
        stop through *cancel* rather than being left to finish a listing
        nobody will read; the failure itself is what is raised.
        """
        trees = [None, None]

        def _read(index):
            try:
                trees[index] = cls.read_side(
                    sides[index], models[index], cancel)
            except Exception:
                if cancel is not None:
                    cancel.set()
                raise

        run_parallel((0, 1), _read, 2)
        return trees

    # Content checks in flight while comparing. A check between two remote
    # sides is a HEAD or two; with a local side it is a file being hashed,
    # where a few at once is all a disk has to give.
    REMOTE_CHECK_WORKERS = 12
    LOCAL_CHECK_WORKERS = 4

    @staticmethod
    def upload_part_sizes(model) -> tuple:
        """
        The multipart chunk sizes a remote object may have been uploaded
        with: this app's configured one, and the 8 MiB default boto3 and the
        AWS CLI share. A multipart ETag can only be rebuilt at the right one,
        and these two cover a file just sent across with "Copy selected".
        """
        default = model.DEFAULT_MULTIPART_CHUNKSIZE_MB * 1024 * 1024
        return (model.multipart_chunksize_bytes, default)

    def _compare(self):
        if self._thread is not None:
            return
        left, right = self._left, self._right
        model = self._mw.data_model
        exclude = self._exclude.text()
        cancel = threading.Event()
        self._cancel = cancel
        self._summary.setText("Comparing…")
        self._btn_compare.setEnabled(False)

        def _run(_worker):
            models = (self.side_model(left, model),
                      self.side_model(right, model))
            here, there = self.read_sides((left, right), models, cancel)
            return build_compare_plan(
                here, there,
                exclude=exclude,
                content_check=make_content_check(
                    left, right, models,
                    part_sizes=self.upload_part_sizes(model), cancel=cancel),
                check_workers=(
                    self.LOCAL_CHECK_WORKERS
                    if "local" in (left[0], right[0])
                    else self.REMOTE_CHECK_WORKERS))

        self._thread = QThread(self)
        self._worker = FuncWorker(_run)
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(self._on_compared)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()

    def stop_threads(self):
        # Hashing local files can take a while; let a closing dialog stop it
        # between files instead of leaving it to run on, detached.
        if self._cancel is not None:
            self._cancel.set()
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)

    def _on_compared(self, result, exc):
        thread, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(thread)
        self._btn_compare.setEnabled(True)
        if exc is not None:
            self._summary.setText(f"Could not compare: {exc}")
            return
        self._rows = list(result or [])
        self._render()

    def visible_rows(self) -> list:
        if self._hide_same.isChecked():
            return [row for row in self._rows if row["status"] != "same"]
        return list(self._rows)

    def _render(self):
        rows = self.visible_rows()
        self._table.setRowCount(0)
        for row in rows:
            index = self._table.rowCount()
            self._table.insertRow(index)
            cells = (
                row["rel"],
                "—" if row["left_size"] is None else _human_bytes(row["left_size"]),
                "—" if row["right_size"] is None else _human_bytes(row["right_size"]),
                self.STATUS_LABELS.get(row["status"], row["status"]),
            )
            for column, text in enumerate(cells):
                self._table.setItem(index, column, QTableWidgetItem(text))
            if row["status"] == "unverified":
                self._table.item(index, 3).setToolTip(self.UNVERIFIED_TIP)
        counts = summarize_compare_plan(self._rows)
        unverified = (f"{counts['unverified']} same size but different time, "
                      if counts["unverified"] else "")
        self._summary.setText(
            f"{counts['only_left']} only on the left, "
            f"{counts['only_right']} only on the right, "
            f"{counts['differs']} differ, {unverified}"
            f"{counts['same']} identical")
        self._update_buttons()

    def selected_rows(self) -> list:
        rows = self.visible_rows()
        indexes = sorted({index.row()
                          for index in self._table.selectedIndexes()})
        return [rows[index] for index in indexes if 0 <= index < len(rows)]

    def _update_buttons(self):
        selected = self.selected_rows()
        writable = not self._mw.is_read_only()
        # A row that exists only on one side can only travel away from it.
        to_right = [r for r in selected if r["status"] != "only_right"]
        to_left = [r for r in selected if r["status"] != "only_left"]
        self._btn_to_right.setEnabled(
            bool(to_right) and (self._right[0] == "local" or writable))
        self._btn_to_left.setEnabled(
            bool(to_left) and (self._left[0] == "local" or writable))

    def _copy(self, towards):
        source = self._left if towards == "right" else self._right
        target = self._right if towards == "right" else self._left
        skip = "only_right" if towards == "right" else "only_left"
        rows = [row for row in self.selected_rows() if row["status"] != skip]
        if not rows:
            return
        job, method, kwargs = self.build_job(source, target,
                                             [row["rel"] for row in rows])
        if not job:
            self._summary.setText("Nothing that can be copied that way.")
            return
        # build_job drops a key whose local destination would escape the
        # pane's folder. Say so rather than quietly copying fewer items than
        # were selected.
        dropped = len(rows) - len(job)
        if dropped:
            QMessageBox.warning(
                self, "Copy",
                f"{dropped} object(s) were skipped because their key would "
                f"be written outside {target[1]}."
            )
        if method == "upload":
            job, if_none_match = self._mw._guard_upload(job, target[1])
            kwargs.update(source_bucket=target[1], if_none_match=if_none_match)
        elif method == "download":
            conflicts = {row[1] for row in job if os.path.exists(row[1])}
            job = self._mw._resolve_overwrites(
                job, conflicts, what="file", index_of=lambda row: row[1])
            kwargs["source_bucket"] = source[1]
        else:
            conflicts = self._mw._destination_conflicts(
                [row[1] for row in job], target[1])
            if conflicts is None:
                return
            job = self._mw._resolve_overwrites(
                job, conflicts, what="destination", index_of=lambda row: row[1])
            kwargs["source_bucket"] = source[1]
        if not job:
            return
        self.accept()
        self._mw.assign_thread_operation(method, job, **kwargs)
        self._mw.statusBar().showMessage(
            f"Copying {len(job)} item(s) {towards}…", 4000)

    @staticmethod
    def build_job(source, target, rels):
        """
        Turn a set of relative paths into a queue job for this pair of sides.

        Returns ``(job, method, kwargs)``. Which operation it is depends
        entirely on the pair, which is why the panes do not decide it.
        """
        rels = [rel for rel in rels if rel]
        if not rels:
            return [], "", {}
        if source[0] == "local" and target[0] == "remote":
            prefix = target[2] or ""
            return ([(prefix + rel,
                      os.path.join(source[1], rel.replace("/", os.sep)))
                     for rel in rels], "upload", {})
        if source[0] == "remote" and target[0] == "local":
            prefix = source[2] or ""
            job = []
            for rel in rels:
                # A key carrying ".." would otherwise be written outside the
                # pane's folder; the same rule a folder download applies.
                local = safe_local_path(target[1], rel)
                if not local:
                    continue
                job.append((prefix + rel, local, None, target[1]))
            return job, "download", {"need_refresh": False}
        if source[0] == "remote" and target[0] == "remote":
            src_prefix, dst_prefix = source[2] or "", target[2] or ""
            cross = source[1] != target[1]
            job = [(src_prefix + rel, dst_prefix + rel, False,
                    target[1] if cross else None) for rel in rels]
            return job, "copy", {
                "source_bucket": source[1] if cross else ""}
        # local -> local is not this app's job.
        return [], "", {}


class WatchFolderDialog(QDialog):
    """Configure the folder that is mirrored up on an interval."""

    INTERVALS = ((30, "30 seconds"), (60, "1 minute"), (300, "5 minutes"),
                 (900, "15 minutes"), (3600, "1 hour"))

    def __init__(self, parent, bucket, prefix, config=None,
                 reconcile_every=0):
        super().__init__(parent)
        config = dict(config or {})
        # How often an upload watch lists the bucket side even though the
        # folder has not changed (every Nth check); 0 or 1 is every check.
        self._reconcile_every = int(reconcile_every or 0)
        self.setWindowTitle("Watch a folder")
        self.setMinimumWidth(520)

        self._direction = QComboBox()
        self._direction.addItem("Mirror up: folder → bucket", "upload")
        self._direction.addItem("Mirror down: bucket → folder", "download")
        index = self._direction.findData(str(config.get("direction") or "upload"))
        self._direction.setCurrentIndex(max(index, 0))
        self._direction.currentIndexChanged.connect(lambda _i: self._sync_labels())

        self._local = QLineEdit(str(config.get("local") or ""))
        self._local.setPlaceholderText("local folder to mirror upwards…")
        browse = QPushButton("Browse…")
        browse.clicked.connect(self._browse)
        local_row = QHBoxLayout()
        local_row.addWidget(self._local, 1)
        local_row.addWidget(browse)

        self._interval = QComboBox()
        for seconds, label in self.INTERVALS:
            self._interval.addItem(label, seconds)
        index = self._interval.findData(int(config.get("interval") or 300))
        self._interval.setCurrentIndex(max(index, 0))

        self._exclude = QLineEdit(str(config.get("exclude") or ""))
        self._exclude.setPlaceholderText(
            '*.tmp  node_modules/  "name with spaces/"')

        self._delete_extra = QCheckBox("")
        self._delete_extra.setChecked(bool(config.get("delete_extra")))

        form = QFormLayout()
        form.addRow(QLabel("Direction"), self._direction)
        form.addRow(QLabel("Local folder"), local_row)
        form.addRow(QLabel("Bucket side"),
                    QLabel(f"s3://{bucket}/{prefix}"))
        form.addRow(QLabel("Check every"), self._interval)
        form.addRow(QLabel("Exclude"), self._exclude)
        form.addRow(self._delete_extra)

        note = QLabel(
            "Each check compares the folder with the prefix and queues only "
            "what differs. Watching stops when this window closes, and is "
            "never resumed on its own at startup.")
        note.setWordWrap(True)

        buttons = QDialogButtonBox(
            QDialogButtonBox.StandardButton.Ok
            | QDialogButtonBox.StandardButton.Cancel)
        buttons.accepted.connect(self._accept)
        buttons.rejected.connect(self.reject)

        self._guard_note = QLabel("")
        self._guard_note.setWordWrap(True)

        layout = QVBoxLayout(self)
        layout.addLayout(form)
        layout.addWidget(note)
        layout.addWidget(self._guard_note)
        layout.addWidget(buttons)
        self._sync_labels()

    def direction(self) -> str:
        return self._direction.currentData() or "upload"

    def _sync_labels(self):
        down = self.direction() == "download"
        self._delete_extra.setText(
            "Delete local files whose objects are gone" if down
            else "Delete objects that no longer exist locally")
        self._guard_note.setText(
            "A pass that would delete more than "
            f"{LOCAL_DELETE_FLOOR} files or {int(LOCAL_DELETE_RATIO * 100)}% "
            "of the folder is refused and the watch stops, so an emptied "
            "bucket or a wrong prefix cannot empty the folder unattended."
            if down else self._drift_note())

    def _drift_note(self) -> str:
        """What an upload watch does not notice straight away, and when."""
        if self._reconcile_every <= 1:
            return ""
        return (
            "A change in the folder is picked up within seconds where the "
            "system reports it, and at the next check otherwise. While the "
            "folder is unchanged the bucket side is not listed, to save "
            f"requests: it is compared in full every {self._reconcile_every} "
            "checks, so an object changed or deleted in the bucket by "
            "someone else is noticed, and put back, only then.")

    def _browse(self):
        path = QFileDialog.getExistingDirectory(self, "Folder to watch")
        if path:
            self._local.setText(path)

    def _accept(self):
        if not os.path.isdir(self._local.text().strip()):
            QMessageBox.warning(
                self, "Watch a folder", "Choose an existing local folder.")
            return
        if (self.direction() == "download" and self._delete_extra.isChecked()
                and QMessageBox.question(
                    self, "Watch a folder",
                    "This watch will delete files in "
                    f"{self._local.text().strip()} when their objects "
                    "disappear from the bucket, without asking each time.\n\n"
                    "Continue?") != QMessageBox.StandardButton.Yes):
            return
        self.accept()

    def config(self) -> dict:
        return {
            "local": self._local.text().strip(),
            "interval": int(self._interval.currentData() or 300),
            "exclude": self._exclude.text().strip(),
            "delete_extra": self._delete_extra.isChecked(),
            "direction": self.direction(),
        }


class SyncDialog(DialogDismissMixin, QDialog):
    """Compare a local folder with the current prefix, show a dry-run plan,
    then execute it through the transfer queue."""

    def __init__(self, parent, main_window, model, prefix, job=None):
        super().__init__(parent)
        self._mw = main_window
        self._model = model
        self._prefix = prefix or ""
        self._job_name = job["name"] if job else ""
        self._actions = []
        self._thread = None
        self._worker = None
        self._cancel = None

        self.setWindowTitle(f"Sync — {model.bucket}/{self._prefix}")
        self.resize(820, 560)

        self._local = QLineEdit()
        self._local.setPlaceholderText("local folder…")
        browse = QPushButton("Browse…")
        browse.clicked.connect(self._browse)
        local_row = QHBoxLayout()
        local_row.addWidget(self._local, 1)
        local_row.addWidget(browse)

        self._up = QRadioButton("Local → S3 (upload)")
        self._down = QRadioButton("S3 → local (download)")
        self._both = QRadioButton("Both ways")
        self._both.setToolTip(
            "Copy what changed on either side to the other, and propagate "
            "deletions since the last two-way run. A file changed on both "
            "sides is a conflict and is never overwritten silently.")
        self._up.setChecked(True)
        self._two_way_state = {}
        self._delete_extra = QCheckBox(
            "Delete files at the destination that are missing at the source")

        self._checksum = QCheckBox(
            "Compare contents (checksum) instead of modification times")
        self._checksum.setToolTip(
            "Reads every local file whose size matches its object and checks "
            "it against the object's ETag. A file that cannot be compared "
            "(SSE-KMS or SSE-C, or a multipart upload at an unknown part "
            "size) is transferred.")

        self._exclude = QLineEdit()
        self._exclude.setPlaceholderText(
            "Exclude, e.g.  *.tmp  node_modules/  .git/")
        self._exclude.setToolTip(
            "Space or comma separated globs. A trailing '/' excludes a whole "
            "directory."
        )
        exclude_row = QHBoxLayout()
        exclude_row.addWidget(QLabel("Exclude"))
        exclude_row.addWidget(self._exclude, 1)

        dir_row = QHBoxLayout()
        dir_row.addWidget(self._up)
        dir_row.addWidget(self._down)
        dir_row.addWidget(self._both)
        dir_row.addStretch(1)

        self._table = QTableWidget(0, 4)
        self._table.setHorizontalHeaderLabels(
            ["Action", "Path", "Size", "Why"])
        self._table.horizontalHeader().setSectionResizeMode(
            1, QHeaderView.ResizeMode.Stretch)
        self._table.verticalHeader().setVisible(False)
        self._table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)

        self._info = QLabel("Pick a local folder and preview the plan.")
        self._info.setWordWrap(True)

        self._btn_preview = QPushButton("Preview (dry run)")
        self._btn_run = QPushButton("Run sync")
        self._btn_run.setEnabled(False)
        close_btn = QPushButton("Close")
        self._btn_preview.clicked.connect(self._preview)
        self._btn_run.clicked.connect(self._run)
        close_btn.clicked.connect(self.reject)
        self._btn_keep_local = QPushButton("Keep local")
        self._btn_keep_remote = QPushButton("Keep bucket")
        self._btn_keep_local.clicked.connect(lambda: self.resolve_selected("local"))
        self._btn_keep_remote.clicked.connect(lambda: self.resolve_selected("remote"))
        for button in (self._btn_keep_local, self._btn_keep_remote):
            button.setToolTip("Resolve the selected conflicts this way")
            button.hide()

        row = QHBoxLayout()
        row.addWidget(self._btn_preview)
        row.addWidget(self._btn_run)
        row.addWidget(self._btn_keep_local)
        row.addWidget(self._btn_keep_remote)
        row.addStretch(1)
        self._btn_save_job = QPushButton("Save as job…")
        self._btn_save_job.setToolTip(
            "Keep this folder, prefix, direction and these options under a "
            "name, to run again from Tools → Saved sync jobs… or with "
            "s3duck-cli run")
        self._btn_save_job.clicked.connect(self._save_job)
        row.addWidget(self._btn_save_job)
        row.addWidget(close_btn)

        lay = QVBoxLayout(self)
        lay.addLayout(local_row)
        lay.addLayout(dir_row)
        lay.addLayout(exclude_row)
        lay.addWidget(self._delete_extra)
        lay.addWidget(self._checksum)
        lay.addWidget(self._info)
        lay.addWidget(self._table, 1)
        lay.addLayout(row)

        # A reviewed plan belongs to the inputs it was built from. Run used
        # to read the folder box and the direction afresh, so a plan previewed
        # against folder A — "delete_local old.html" — ran against whatever
        # folder had been typed since, deleting files nobody reviewed.
        self._plan_inputs = None
        self._scan_inputs = None
        self._local.textChanged.connect(self.invalidate_plan)
        self._up.toggled.connect(self.invalidate_plan)
        self._down.toggled.connect(self.invalidate_plan)
        self._both.toggled.connect(self.invalidate_plan)
        self._both.toggled.connect(self._sync_direction_widgets)
        self._delete_extra.toggled.connect(self.invalidate_plan)
        self._checksum.toggled.connect(self.invalidate_plan)
        self._exclude.textChanged.connect(self.invalidate_plan)
        if job:
            self._fill_from(job)

    def _fill_from(self, job):
        self._local.setText(job["local"])
        self._exclude.setText(job["exclude"])
        self._delete_extra.setChecked(job["delete"])
        self._checksum.setChecked(job["checksum"])
        {"upload": self._up, "download": self._down,
         "both": self._both}[job["direction"]].setChecked(True)

    def start_preview(self):
        self._preview()

    def _save_job(self):
        """Keep the form under a name. The plan is not part of it: a job
        compares both sides afresh each time it runs."""
        local = self._local.text().strip()
        if not local or not os.path.isdir(local):
            self._info.setText("Pick an existing local folder first.")
            return
        name, ok = QInputDialog.getText(
            self, "Save sync job", "Name:", text=self._job_name)
        name = clean_job_name(name)
        if not ok or not name:
            return
        if find_job(self._mw.load_sync_jobs(), name) and QMessageBox.question(
                self, "Save sync job",
                f"Replace the saved job “{name}”? A scheduled command that "
                "runs it will use the new settings.",
                ) != QMessageBox.StandardButton.Yes:
            return
        self._mw.save_sync_job(make_job(
            name, bucket=self._model.bucket, prefix=self._prefix, local=local,
            direction=self.direction(), exclude=self._exclude.text(),
            delete=self._delete_extra.isChecked(),
            checksum=self._checksum.isChecked()))
        self._job_name = name
        self._btn_save_job.setText("Saved ✓")

    def inputs(self) -> tuple:
        """Everything a plan depends on, as it stands in the form now.

        The bucket and prefix belong in here as much as the form fields do:
        the plan's keys mean something else entirely under another one.
        """
        return (self._local.text().strip(), self.direction(),
                self._exclude.text(), self._delete_extra.isChecked(),
                self._model.bucket, self._prefix,
                self._checksum.isChecked())

    def invalidate_plan(self, *_args):
        """Drop the reviewed plan once any input it was built from changes."""
        self._btn_save_job.setText("Save as job…")
        if self._plan_inputs is None and not self._actions:
            return
        self._actions = []
        self._plan_inputs = None
        self._table.setRowCount(0)
        self._btn_run.setEnabled(False)
        self._info.setText("Inputs changed — preview again.")

    def stop_threads(self):
        if self._cancel is not None:
            self._cancel.set()
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)

    def _browse(self):
        path = QFileDialog.getExistingDirectory(self, "Select local folder")
        if path:
            self._local.setText(path)

    def direction(self) -> str:
        if self._both.isChecked():
            return "both"
        return "upload" if self._up.isChecked() else "download"

    def _sync_direction_widgets(self, *_args):
        both = self._both.isChecked()
        # Two-way deletes come from the recorded state, never from a switch.
        self._delete_extra.setEnabled(not both)
        self._checksum.setEnabled(not both)
        for button in (self._btn_keep_local, self._btn_keep_remote):
            button.setVisible(both)

    def resolve_selected(self, keep):
        """Turn the selected conflicts into copies that keep one side."""
        rows = sorted({i.row() for i in self._table.selectedIndexes()})
        shown = self._shown_rows()
        changed = 0
        for row in rows:
            if not (0 <= row < len(shown)):
                continue
            index = shown[row]
            if self._actions[index].get("action") != CONFLICT:
                continue
            self._actions[index] = resolve_conflict(self._actions[index], keep)
            changed += 1
        if changed:
            self._render_plan()
        return changed

    def _shown_rows(self):
        return list(range(len(self._actions)))

    def exclude_patterns(self) -> list:
        return split_exclude_text(self._exclude.text())

    def _preview(self):
        if self._thread is not None:
            return
        local_dir = self._local.text().strip()
        if not local_dir or not os.path.isdir(local_dir):
            self._info.setText("Pick an existing local folder first.")
            return
        self._btn_preview.setEnabled(False)
        self._btn_run.setEnabled(False)
        self._info.setText("Scanning both sides…")
        self._table.setRowCount(0)
        self._actions = []
        self._plan_inputs = None

        prefix = self._prefix
        direction = self.direction()
        delete_extra = self._delete_extra.isChecked()
        checksum = self._checksum.isChecked()
        exclude = self.exclude_patterns()
        self._scan_inputs = self.inputs()
        clone = self._model.clone_for_worker()
        cancel = threading.Event()
        self._cancel = cancel

        state_file = (self._mw.two_way_state_file(
                          local_dir, prefix, self._model.bucket)
                      if direction == "both" else "")

        def _scan(_w):
            if direction == "both":
                return plan_two_way_pass(clone, local_dir, prefix, state_file,
                                         exclude=exclude, cancel_event=cancel)
            trees = {}

            def _read(side):
                try:
                    if side == "remote":
                        trees[side] = clone.list_tree(
                            prefix, cancel_event=cancel, with_etag=True)
                    else:
                        # Strict when the plan deletes on the remote side
                        # whatever the scan does not report: an unreadable
                        # subfolder must be an error, not a subtree that
                        # "no longer exists locally".
                        trees[side] = scan_local_tree(
                            local_dir,
                            strict=(direction == "upload" and delete_extra))
                except Exception:
                    # The other side's listing is no longer wanted.
                    cancel.set()
                    raise

            # The folder walk and the listing do not wait on each other.
            run_parallel(("remote", "local"), _read, 2)
            local, remote = trees["local"], trees["remote"]
            plan = build_sync_plan(local, remote, direction=direction,
                                   delete_extra=delete_extra, exclude=exclude,
                                   checksum=checksum,
                                   content_check=make_sync_check(
                                       local_dir, clone, prefix,
                                       cancel=cancel))
            return {"plan": plan,
                    "linked": links_to_report(local, exclude)
                    if direction == "upload" else []}

        self._thread = QThread(self)
        self._worker = FuncWorker(_scan)
        self._worker.moveToThread(self._thread)
        self._thread.started.connect(self._worker.run)
        self._worker.done.connect(self._on_plan)
        self._worker.done.connect(self._thread.quit)
        release_worker_on_finish(self._thread, self._worker)
        self._thread.finished.connect(self._thread.deleteLater)
        self._thread.start()

    def _on_plan(self, result, exc):
        th, self._thread, self._worker = self._thread, None, None
        self._cancel = None
        join_qthread(th)
        self._btn_preview.setEnabled(True)
        if self._scan_inputs != self.inputs():
            # Edited while the scan ran: this plan answers a question that is
            # no longer the one on the form.
            self.invalidate_plan()
            self._info.setText("Inputs changed while scanning — preview again.")
            return
        if exc is not None:
            self._info.setText(f"Could not build a plan: {exc}")
            return
        skipped, self._linked = [], []
        if isinstance(result, dict):
            self._linked = result.get("linked") or []
            self._two_way_state = result.get("state") or {}
            skipped = result.get("skipped") or []
            result = result.get("plan")
        self._actions = result or []
        self._plan_inputs = self._scan_inputs
        self._skipped_keys = skipped
        self._render_plan()

    def _render_plan(self):
        self._table.setRowCount(0)
        for entry in self._actions:
            r = self._table.rowCount()
            self._table.insertRow(r)
            self._table.setItem(r, 0, QTableWidgetItem(entry["action"]))
            self._table.setItem(r, 1, QTableWidgetItem(entry["rel"]))
            self._table.setItem(
                r, 2, QTableWidgetItem(_human_bytes(entry.get("size") or 0)))
            self._table.setItem(r, 3, QTableWidgetItem(entry.get("reason", "")))
        self._table.resizeColumnsToContents()
        self._table.horizontalHeader().setSectionResizeMode(
            1, QHeaderView.ResizeMode.Stretch)

        summary = summarize_sync_plan(self._actions)
        bits = [f"{k}: {v}" for k, v in sorted(summary.items())
                if k != "bytes" and v]
        text = "  ".join(bits) + \
            f"   ({_human_bytes(summary['bytes'])} to transfer)"
        requests = self._requests_text()
        if requests:
            text += f"\nAbout {requests}"
        if summary.get(CONFLICT):
            text += (f"\n{summary[CONFLICT]} conflict(s) will be left alone "
                     "unless you resolve them (select, then Keep local / "
                     "Keep bucket).")
        if getattr(self, "_skipped_keys", None):
            text += (f"\n{len(self._skipped_keys)} object(s) skipped: their "
                     "key has no single local name (e.g. a double slash).")
        if getattr(self, "_linked", None):
            text += f"\n{describe_links(self._linked)}"
        self._info.setText(text)
        self._btn_run.setEnabled(bool(self.actionable()))

    def _requests_text(self) -> str:
        """What running the plan would send, roughly."""
        threshold = getattr(self._model, "multipart_threshold_bytes", 0)
        part_size = getattr(self._model, "multipart_chunksize_bytes", 0)
        if not threshold or not part_size:
            return ""
        is_aws = getattr(self._model, "is_aws_endpoint", None)
        return format_counts(
            predict_plan_requests(self.actionable(), threshold, part_size),
            priced=bool(is_aws and is_aws()))

    def actionable(self):
        return [a for a in self._actions
                if a.get("action") not in ("skip", CONFLICT)]

    def _run(self):
        if self._plan_inputs != self.inputs():
            self.invalidate_plan()
            return
        todo = self.actionable()
        if not todo or self._plan_inputs is None:
            return
        summary = summarize_sync_plan(todo)
        deletes = summary.get("delete_remote", 0) + summary.get("delete_local", 0)
        message = (
            f"Apply {len(todo)} action(s), transferring "
            f"{_human_bytes(summary['bytes'])}?"
        )
        if deletes:
            message += f"\n\n{deletes} file(s) will be DELETED."
        if QMessageBox.question(
            self, "Run sync", message,
        ) != QMessageBox.StandardButton.Yes:
            return
        # Re-check after the confirmation dialog's nested event loop too.
        if self._plan_inputs != self.inputs():
            self.invalidate_plan()
            return
        (local_dir, direction, _exclude, _delete,
         bucket, prefix, _checksum) = self._plan_inputs
        self.accept()
        if direction == "both":
            self._mw.start_two_way_sync(
                self._actions, local_dir, prefix, self._two_way_state,
                bucket=bucket)
            return
        self._mw.start_sync(
            todo, local_dir, prefix, direction, bucket=bucket)
