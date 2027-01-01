"""Watching a local folder and mirroring what changes, either way."""

import json
import os
from PyQt6.QtCore import QFileSystemWatcher, QThread, QTimer
from PyQt6.QtWidgets import QDialog
from core.sync_plan import (
    build_exclude_matcher, build_sync_plan, describe_links,
    leave_linked_alone, links_to_report, local_delete_guard, make_sync_check,
)
from ui.dialogs.compare import WatchFolderDialog
from utils import (
    FuncWorker, join_qthread, release_worker_on_finish, scan_local_tree,
)


# An upload watch lists the remote prefix only when the local folder differs
# from the last pass that found the two sides equal -- and on every Nth pass
# regardless, because a change made in the bucket by someone else shows up
# nowhere in the local scan. A million-object prefix is 1,000 LISTs per pass;
# at the default interval this turns 288,000 a day into 24,000.
WATCH_FULL_RECONCILE_EVERY = 12
# How long the folder must stay quiet after a change before the pass it
# triggers. An editor saving, or a copy of many files, is a burst of events;
# one pass after the burst is enough, and it sees whole files.
WATCH_EVENT_DEBOUNCE_MS = 2000
# Past this many directories the folder is not watched for events at all and
# the interval alone drives the passes: each directory is an OS watch handle,
# and those are a per-user budget shared with every other program.
WATCH_EVENT_MAX_DIRS = 2000


class WatchSkipped(Exception):
    """A watch pass that would act on a local tree it could not trust."""


def plan_watch_pass(local, remote, config, direction, content_check=None):
    """
    One pass's plan, and how many destination files the mirror manages.

    ``local_count`` is that destination count (the local folder for a
    download watch, the prefix for an upload one). The guard's share is of
    the managed files only. Counting excluded ones
    (a 300-file cache/) raised the limit until a pass could delete every
    file the watch was actually mirroring.
    """
    exclude = config.get("exclude") or ""
    plan = build_sync_plan(
        local, remote, direction=direction,
        delete_extra=bool(config.get("delete_extra")), exclude=exclude,
        content_check=content_check)
    excluded = build_exclude_matcher(exclude)
    linked = []
    if direction != "download":
        linked = links_to_report(local, excluded)
        excluded = leave_linked_alone(excluded, local)
    destination = local if direction == "download" else remote
    managed = sum(1 for rel in destination if not excluded(rel))
    return {"plan": plan, "local_count": managed, "linked": linked}


def _recreatable_download_root(local_root, direction) -> bool:
    """
    True when a download watch's folder is simply gone, so the pass can
    recreate it: a mirror down deletes nothing locally from an empty tree.

    Only the folder itself. A missing parent (an unmounted drive's path, say)
    would have the pass rebuild the whole tree on whatever disk is there now,
    and an unreadable root or a dangling link in its place is not "gone".
    """
    root = os.path.abspath(local_root or "")
    return (direction == "download" and not os.path.lexists(root)
            and os.path.isdir(os.path.dirname(root)))


def scan_watch_local(local_root, direction="upload") -> dict:
    """
    The local side of one watch pass, or raise WatchSkipped.

    REGRESSION (critical, data loss): the local scan reported a missing or
    unreadable folder as an EMPTY one, and with "delete extras" on the plan
    then deleted every remote object under the prefix -- an unplugged drive
    or a renamed folder emptied the backup on the next tick, unasked.
    """
    try:
        return scan_local_tree(local_root, strict=True)
    except OSError as exc:
        if not _recreatable_download_root(local_root, direction):
            raise WatchSkipped(f"cannot read {local_root}: {exc}") from exc
        return {}


def scan_watch_pass(local_root, remote, config, direction="upload",
                    local=None, content_check=None):
    """
    Scan the local folder and plan one watch pass, or raise WatchSkipped.

    *local* is a scan the caller already made (scan_watch_local), so the
    folder is not walked twice.
    """
    if local is None:
        local = scan_watch_local(local_root, direction)
    if (direction != "download" and config.get("delete_extra")
            and not local and remote):
        # An empty folder that used to hold files looks exactly like a mount
        # point whose drive is gone. Mirroring that is never worth guessing.
        raise WatchSkipped(
            f"{local_root} is empty but the remote prefix holds "
            f"{len(remote)} object(s); not deleting them")
    return plan_watch_pass(local, remote, config, direction,
                           content_check=content_check)


def remote_listing_needed(local, clean_local, quiet_passes, direction,
                          every=None) -> bool:
    """
    Whether this pass has to list the remote prefix.

    False only for an upload watch whose folder is byte-for-byte (by name,
    size and mtime) what it was at the last pass that found nothing to do,
    and only until the *every*-th pass comes round. A download watch always
    lists: the bucket is the side it follows.
    """
    if direction == "download" or clean_local is None:
        return True
    if every is None:
        every = WATCH_FULL_RECONCILE_EVERY
    if quiet_passes >= max(1, int(every)) - 1:
        return True
    return local != clean_local


def watchable_dirs(local_root, limit=None):
    """
    Every directory under *local_root*, itself included, or None when there
    are more than *limit* (or the tree cannot be read): then it is not worth,
    or not possible, watching for events. Symlinked directories are skipped,
    as the scan skips them.
    """
    if limit is None:
        limit = WATCH_EVENT_MAX_DIRS
    root = os.path.abspath(local_root or "")
    if not os.path.isdir(root):
        return None
    out = []
    try:
        for dirpath, dirnames, _files in os.walk(root):
            dirnames[:] = [d for d in dirnames
                           if not os.path.islink(os.path.join(dirpath, d))]
            out.append(dirpath)
            if len(out) > limit:
                return None
    except OSError:
        return None
    return out


class WatchMixin:
    """Watching a local folder and mirroring what changes, either way."""

    def open_watch(self):
        """Start or stop mirroring a local folder up to this prefix."""
        if self.watch_active():
            self.stop_watch()
            return
        if self.in_bucket_list_mode() or not self.data_model.bucket:
            self.statusBar().showMessage("Open a bucket to watch a folder", 2000)
            return
        prefix = self.data_model.current_folder or ""
        dlg = WatchFolderDialog(
            self, self.data_model.bucket, prefix, self._watch_config,
            reconcile_every=WATCH_FULL_RECONCILE_EVERY)
        if dlg.exec() != QDialog.DialogCode.Accepted:
            return
        config = dlg.config()
        # Mirroring down only reads the bucket, so a read-only profile may.
        if config.get("direction") != "download" and self.is_read_only():
            self.statusBar().showMessage("Profile is read-only", 2000)
            return
        config["bucket"] = self.data_model.bucket
        config["prefix"] = prefix
        self._watch_config = config
        self._save_watch_config()
        self.start_watch(config)

    def watch_active(self) -> bool:
        return self._watch is not None

    def start_watch(self, config):
        """Begin the interval mirror described by *config*."""
        self._watch = dict(config)
        self._watch_linked = []
        if self._watch_thread is None:
            self._watch_scan_config = dict(config)
        self._watch_problem = ""
        self._watch_linked = []
        self._forget_clean_watch_pass()
        self._stop_watch_events()
        if self._watch_timer is None:
            self._watch_timer = QTimer(self)
            self._watch_timer.timeout.connect(self._watch_tick)
        self._watch_timer.setInterval(
            max(10, int(config.get("interval") or 300)) * 1000)
        self._watch_timer.start()
        self._update_watch_status()
        arrow = "<-" if config.get("direction") == "download" else "->"
        self.log(
            f"watching {config['local']} {arrow} s3://{config['bucket']}/"
            f"{config['prefix']} every {config['interval']}s")
        self._watch_tick()

    def stop_watch(self):
        if self._watch_timer is not None:
            self._watch_timer.stop()
        self._watch = None
        self._watch_content_memo = {}
        self._forget_clean_watch_pass()
        self._stop_watch_events()
        self._update_watch_status()
        self.log("stopped watching")

    def _forget_clean_watch_pass(self):
        """The next pass lists the remote side, whatever the folder says."""
        self._watch_clean_local = None
        self._watch_quiet_passes = 0

    def _stop_watch_events(self):
        debounce = getattr(self, "_watch_event_timer", None)
        if debounce is not None:
            debounce.stop()
        self._watch_event_pending = False
        self._drop_watch_fs()

    def _drop_watch_fs(self):
        """Stop watching for events; a pass already asked for still runs."""
        watcher = getattr(self, "_watch_fs", None)
        self._watch_fs = None
        if watcher is not None:
            try:
                watcher.directoryChanged.disconnect(self._on_watch_dir_changed)
            except (TypeError, RuntimeError):
                pass
            watcher.deleteLater()

    def watch_events_active(self) -> bool:
        return getattr(self, "_watch_fs", None) is not None

    def _sync_watch_events(self, dirs):
        """
        Watch *dirs* (the folder's directories, from the pass just made) so
        a local change starts a pass a moment later instead of waiting out
        the interval.

        Best effort, and silent when it cannot be done: too many
        directories, or the OS refusing a watch (its handle limit, a
        filesystem without change notification), just leaves the interval
        doing all the work, as it always did. A half-watched tree would look
        prompt and quietly not be, so any refusal drops the lot.
        """
        watch = self._watch or {}
        if (watch.get("direction") or "upload") == "download" or not dirs:
            # Mirroring down follows the bucket; its own downloads would be
            # the only local events.
            self._drop_watch_fs()
            return False
        watcher = getattr(self, "_watch_fs", None)
        if watcher is None:
            watcher = self._watch_fs = QFileSystemWatcher(self)
            watcher.directoryChanged.connect(self._on_watch_dir_changed)
        wanted = set(dirs)
        have = set(watcher.directories())
        gone = sorted(have - wanted)
        if gone:
            watcher.removePaths(gone)
        new = sorted(wanted - have)
        if new and watcher.addPaths(new):
            # addPaths returns what it could NOT watch.
            self._drop_watch_fs()
            return False
        return True

    def _on_watch_dir_changed(self, _path):
        if not self._watch:
            return
        debounce = getattr(self, "_watch_event_timer", None)
        if debounce is None:
            debounce = self._watch_event_timer = QTimer(self)
            debounce.setSingleShot(True)
            debounce.timeout.connect(self._on_watch_event_settled)
        # Restarted by every event, so a burst is followed by one pass.
        debounce.start(WATCH_EVENT_DEBOUNCE_MS)

    def _on_watch_event_settled(self):
        if not self._watch:
            return
        if self._watch_thread is not None:
            # A pass is in flight and may have scanned before this change:
            # run another when it lands.
            self._watch_event_pending = True
            return
        self._watch_tick()

    def _update_watch_status(self):
        if not self._watch:
            self.watch_status.hide()
        else:
            problem = getattr(self, "_watch_problem", "")
            name = os.path.basename(self._watch['local'].rstrip(os.sep))
            self.watch_status.setText(
                f"watching {name} — skipped" if problem
                else f"watching {name}")
            self.watch_status.setStyleSheet(
                "color: #c62828;" if problem else "")
            arrow = "<-" if self._watch.get("direction") == "download" else "->"
            self.watch_status.setToolTip(
                (f"Last pass skipped: {problem}\n" if problem else "")
                + f"{self._watch['local']} {arrow} s3://{self._watch['bucket']}/"
                f"{self._watch['prefix']}  (Tools -> Watch folder to stop)")
            self.watch_status.show()
        if getattr(self, "actWatchFolder", None) is not None:
            self.actWatchFolder.setText(
                "Stop watching folder" if self._watch else "Watch folder…")

    def _watch_tick(self):
        """
        One comparison pass. Skipped while the queue is busy, so a slow upload
        cannot pile a second copy of the same work behind itself.
        """
        if not self._watch or self._watch_thread is not None:
            return
        if self.transfers_active():
            return
        config = dict(self._watch)
        self._watch_scan_config = config
        clone = self.data_model.clone_for_worker()
        clone.bucket = config["bucket"]

        direction = config.get("direction") or "upload"
        clean_local = getattr(self, "_watch_clean_local", None)
        quiet_passes = getattr(self, "_watch_quiet_passes", 0)

        # What each file was found to hold, so a pass every few seconds does
        # not read the same unchanged files again.
        memo = self.__dict__.setdefault("_watch_content_memo", {})

        def _scan(_w):
            # Local first: it decides whether the remote side is read at all.
            local = scan_watch_local(config["local"], direction)
            dirs = (watchable_dirs(config["local"])
                    if direction != "download" else None)
            if not remote_listing_needed(local, clean_local, quiet_passes,
                                         direction):
                return {"plan": [], "local_count": 0, "remote_skipped": True,
                        "dirs": dirs}
            remote = clone.list_tree(config["prefix"], with_etag=True)
            result = scan_watch_pass(config["local"], remote, config,
                                     direction, local=local,
                                     content_check=make_sync_check(
                                         config["local"], clone,
                                         config["prefix"], memo=memo))
            result["local"] = local
            result["dirs"] = dirs
            return result

        self._watch_thread = QThread(self)
        self._watch_worker = FuncWorker(_scan)
        self._watch_worker.moveToThread(self._watch_thread)
        self._watch_thread.started.connect(self._watch_worker.run)
        self._watch_worker.done.connect(self._on_watch_planned)
        self._watch_worker.done.connect(self._watch_thread.quit)
        release_worker_on_finish(self._watch_thread, self._watch_worker)
        self._watch_thread.finished.connect(self._watch_thread.deleteLater)
        self._watch_thread.start()

    def _on_watch_planned(self, result, exc):
        thread, self._watch_thread = self._watch_thread, None
        self._watch_worker = None
        join_qthread(thread)
        if not self._watch:
            return
        if self._watch != self._watch_scan_config:
            return
        if getattr(self, "_watch_event_pending", False):
            # A change arrived while this pass was scanning. Asked for through
            # the debounce, so it runs after this handler, not inside it.
            self._watch_event_pending = False
            self._on_watch_dir_changed("")
        if exc is not None:
            # Whatever was known about the two sides agreeing is not trusted
            # across a pass that could not complete.
            self._forget_clean_watch_pass()
            # Visible, not just logged: a watch that has stopped doing its
            # job must not keep looking like it is doing it.
            self._watch_problem = str(exc)
            self._update_watch_status()
            self.log(f"watch: skipped this pass ({exc})")
            self.statusBar().showMessage(f"Watch skipped: {exc}", 8000)
            return
        if getattr(self, "_watch_problem", ""):
            self._watch_problem = ""
            self._update_watch_status()
        result = result or {}
        self._sync_watch_events(result.get("dirs"))
        if result.get("remote_skipped"):
            # The folder is as the last clean pass left it; the prefix was
            # not listed. Counted, so the full comparison still comes round.
            self._watch_quiet_passes = getattr(
                self, "_watch_quiet_passes", 0) + 1
            return
        linked = result.get("linked") or []
        if linked != getattr(self, "_watch_linked", []):
            # Once, not on every pass of a watch that runs for days.
            self._watch_linked = linked
            if linked:
                self.log(f"watch: {describe_links(linked)}")
        actions = [entry for entry in (result.get("plan") or [])
                   if entry.get("action") != "skip"]
        if not actions:
            # Both sides agree: this scan is what later passes compare the
            # folder with before deciding to list the prefix again.
            self._watch_clean_local = result.get("local")
            self._watch_quiet_passes = 0
            return
        # Work to do, so the sides differ until it is done -- and it may
        # fail. Only a later pass that finds nothing makes them "clean".
        self._forget_clean_watch_pass()
        direction = self._watch.get("direction") or "upload"
        # Both directions: an unmounted or emptied local folder makes every
        # object an "extra" for an upload watch, exactly as an emptied bucket
        # does every local file for a download one.
        down = direction == "download"
        allowed, deletes = local_delete_guard(
            actions, result.get("local_count", 0),
            action="delete_local" if down else "delete_remote")
        if not allowed:
            where = (self._watch["local"] if down else
                     f"s3://{self._watch['bucket']}/{self._watch['prefix']}")
            kind = "local file(s)" if down else "object(s)"
            self.stop_watch()
            self.log(
                f"watch stopped: one pass would delete {deletes} {kind} in "
                f"{where}; review it in Sync with local folder before "
                "mirroring again")
            self.statusBar().showMessage(
                f"Watch stopped: it would delete {deletes} {kind}", 10000)
            return
        self.log(f"watch: {len(actions)} change(s) to "
                 f"{'fetch' if direction == 'download' else 'send'}")
        # The plan was compared against the watched bucket, which is not
        # necessarily the one the window is showing by now.
        self.start_sync(actions, self._watch["local"], self._watch["prefix"],
                        direction, bucket=self._watch["bucket"])

    def _watch_settings_key(self) -> str:
        return self.store.profile_key("watch")

    def _save_watch_config(self):
        with self.store.group():
            self.settings.setValue(
                self._watch_settings_key(), json.dumps(self._watch_config or {}))

    def _load_watch_config(self):
        """
        Remember the last watch settings, but never start one on its own.

        A background uploader that resumes at launch without being asked is
        how a folder gets mirrored somewhere the user forgot about.
        """
        raw = self.store.get(self._watch_settings_key(), "")
        try:
            config = json.loads(raw or "{}")
        except (ValueError, TypeError):
            config = {}
        self._watch_config = config if isinstance(config, dict) else {}
