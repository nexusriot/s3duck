"""Delete-to-trash, and the download direction of the folder watch."""

import main_window
import os
import tempfile
import unittest
from PyQt6.QtCore import QSettings
from PyQt6.QtWidgets import QMessageBox
from core.sync_plan import local_delete_guard
from core.trash import TRASH_PREFIX, in_trash, restore_rows, split_for_trash
from tests.support import (
    PerKeyDeleteFake,
    _ensure_qapp,
    _StubModel,
    _StubWindowCase,
    make_main_window,
    PROJECT_ROOT,
)
from ui.dialogs.compare import WatchFolderDialog
from unittest.mock import Mock, patch
from ui.window.watch import plan_watch_pass


class TrashCoreTests(unittest.TestCase):

    def test_split(self):
        moves, deletes = split_for_trash(
            ["a.txt", "dir/", ".trash/old.txt", ""], {"a.txt": "STANDARD_IA"})
        self.assertEqual(moves, [
            ("a.txt", ".trash/a.txt", False, None, "STANDARD_IA"),
            ("dir/", ".trash/dir/", True, None, None)])
        self.assertEqual(deletes, [".trash/old.txt"])

    def test_restore(self):
        self.assertEqual(
            restore_rows([".trash/x/y.txt", ".trash/d/", "plain", TRASH_PREFIX]),
            [(".trash/x/y.txt", "x/y.txt", False, None, None),
             (".trash/d/", "d/", True, None, None)])
        self.assertTrue(in_trash(".trash/a"))
        self.assertFalse(in_trash("a/.trash/b"))


class LocalDeleteGuardTests(unittest.TestCase):

    def _actions(self, deletes, uploads=0):
        return ([{"action": "delete_local"}] * deletes
                + [{"action": "download"}] * uploads)

    def test_small_passes_are_allowed(self):
        self.assertEqual(local_delete_guard(self._actions(5), 10), (True, 5))
        self.assertEqual(local_delete_guard(self._actions(0, 99), 10), (True, 0))

    def test_a_large_share_is_refused(self):
        self.assertEqual(local_delete_guard(self._actions(6), 10), (False, 6))
        self.assertEqual(local_delete_guard(self._actions(100), 1000), (True, 100))
        self.assertEqual(local_delete_guard(self._actions(101), 1000), (False, 101))


class _Window(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _window(self):
        settings = QSettings("s3duck-tests-trash", "s3duck-tests-trash")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, settings, bucket="bkt")
        self.addCleanup(win.close)
        win.data_model.bucket = "bkt"
        win.assign_thread_operation = Mock()
        return win


class TrashWindowTests(_Window):

    def test_off_by_default_deletes_for_real(self):
        win = self._window()
        self.assertFalse(win.trash_enabled())
        self.assertEqual(win.delete_verb(["a"]), "Delete")
        self.assertEqual(win.queue_delete(["a"]), (0, 1))
        win.assign_thread_operation.assert_called_once_with("delete", ["a"])

    def test_on_moves_into_the_trash(self):
        win = self._window()
        win.set_trash_enabled(True)
        self.assertTrue(win.actUseTrash.isChecked())
        self.assertEqual(win.delete_verb(["a"]), f"Move to {TRASH_PREFIX}")
        self.assertEqual(win.delete_verb([".trash/a"]), "Delete")
        self.assertEqual(win.queue_delete(["a", ".trash/b"]), (1, 1))
        calls = [c.args for c in win.assign_thread_operation.call_args_list]
        # The delete is queued first; TrashNeverEatsWhatItJustTookTests below
        # says why the order matters.
        self.assertEqual(calls[0], ("delete", [".trash/b"]))
        self.assertEqual(calls[1][0], "move")
        self.assertEqual(calls[1][1][0][1], ".trash/a")

    def test_the_setting_is_per_profile(self):
        win = self._window()
        win.set_trash_enabled(True)
        win.profile_name = "other"
        self.assertFalse(win.trash_enabled())

    def test_restore_checks_the_destination(self):
        win = self._window()
        win._destination_conflicts = Mock(return_value=set())
        self.assertTrue(win.restore_from_trash([".trash/a.txt"]))
        win._destination_conflicts.assert_called_once_with(["a.txt"])
        args = win.assign_thread_operation.call_args.args
        self.assertEqual(args[0], "move")
        self.assertEqual(args[1][0][:2], (".trash/a.txt", "a.txt"))
        self.assertFalse(win.restore_from_trash(["not-trash.txt"]))

    def test_empty_trash_asks_with_the_size(self):
        win = self._window()
        win._run_with_progress = Mock(return_value=((3, 3000), None))
        with patch.object(main_window.QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.No) as ask:
            self.assertFalse(win.empty_trash())
        self.assertIn("3 object(s)", ask.call_args.args[2])
        win.assign_thread_operation.assert_not_called()
        with patch.object(main_window.QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.Yes):
            self.assertTrue(win.empty_trash())
        win.assign_thread_operation.assert_called_once_with("delete", [TRASH_PREFIX])

    def test_an_empty_trash_has_nothing_to_ask(self):
        win = self._window()
        win._run_with_progress = Mock(return_value=((0, 0), None))
        self.assertFalse(win.empty_trash())


class DownloadWatchTests(_Window):

    def _config(self, folder, **kw):
        config = {"local": folder, "interval": 60, "exclude": "",
                  "delete_extra": True, "direction": "download",
                  "bucket": "bkt", "prefix": "p/"}
        config.update(kw)
        return config

    def test_a_small_pass_is_fetched_down(self):
        win = self._window()
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(main_window.MainWindow, "_watch_tick", lambda _s: None):
                win.start_watch(self._config(folder))
            started = []
            with patch.object(main_window.MainWindow, "start_sync",
                              lambda _s, a, l, p, d, bucket="": started.append(d)):
                win._on_watch_planned({"plan": [
                    {"action": "download", "rel": "a", "size": 1},
                    {"action": "delete_local", "rel": "b", "size": 1}],
                    "local_count": 20}, None)
        self.assertEqual(started, ["download"])

    def test_a_pass_that_would_empty_the_folder_stops_the_watch(self):
        win = self._window()
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(main_window.MainWindow, "_watch_tick", lambda _s: None):
                win.start_watch(self._config(folder))
            with patch.object(main_window.MainWindow, "start_sync") as start:
                win._on_watch_planned({"plan": [
                    {"action": "delete_local", "rel": str(i), "size": 1}
                    for i in range(50)], "local_count": 50}, None)
        start.assert_not_called()
        self.assertFalse(win.watch_active())

    def test_a_read_only_profile_may_mirror_down(self):
        win = self._window()
        win.is_read_only = lambda: True
        with tempfile.TemporaryDirectory() as folder:
            dlg = Mock()
            dlg.exec.return_value = 1
            dlg.config.return_value = self._config(folder)
            with patch("ui.window.watch.WatchFolderDialog", return_value=dlg), \
                 patch.object(main_window.MainWindow, "start_watch") as start:
                win.open_watch()
            start.assert_called_once()
            dlg.config.return_value = self._config(folder, direction="upload")
            with patch("ui.window.watch.WatchFolderDialog", return_value=dlg), \
                 patch.object(main_window.MainWindow, "start_watch") as start:
                win.open_watch()
            start.assert_not_called()


class WatchDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_direction_and_confirmation(self):
        with tempfile.TemporaryDirectory() as folder:
            dlg = WatchFolderDialog(None, "bkt", "p/", {
                "local": folder, "direction": "download", "delete_extra": True})
            self.assertEqual(dlg.direction(), "download")
            self.assertIn("Delete local files", dlg._delete_extra.text())
            self.assertIn("refused", dlg._guard_note.text())
            with patch.object(QMessageBox, "question",
                              return_value=QMessageBox.StandardButton.No):
                dlg._accept()
            self.assertEqual(dlg.result(), 0, "accepted without the confirmation")
            with patch.object(QMessageBox, "question",
                              return_value=QMessageBox.StandardButton.Yes):
                dlg._accept()
            self.assertEqual(dlg.config()["direction"], "download")
            self.assertTrue(os.path.isdir(dlg.config()["local"]))
            dlg._direction.setCurrentIndex(0)
            self.assertEqual(dlg._guard_note.text(), "")


class _Store(PerKeyDeleteFake):
    """An in-memory bucket with the Model methods move and delete call."""

    bucket = "bkt"

    def __init__(self, keys):
        self.objs = dict.fromkeys(keys, b"x")

    def copy_object(self, src, dst, dst_bucket=None, **_kw):
        self.objs[dst] = self.objs[src]

    def copy_prefix(self, src, dst, dst_bucket=None, **_kw):
        keys = [k for k in self.objs if k.startswith(src)]
        for k in keys:
            self.objs[dst + k[len(src):]] = self.objs[k]
        return keys

    def delete(self, key, **_kw):
        if key.endswith("/"):
            for k in [k for k in self.objs if k.startswith(key)]:
                del self.objs[k]
        else:
            self.objs.pop(key, None)

    def delete_exact(self, keys, **_kw):
        for k in keys:
            self.objs.pop(k, None)


class TrashNeverEatsWhatItJustTookTests(_StubWindowCase):
    """REGRESSION (everything selected gone for good): with the trash on, a
    selection that included ".trash/" itself -- Ctrl+A at the bucket root --
    queued the move into the trash and THEN the delete of the trash, under
    a prompt promising the objects could be restored."""

    def test_a_selection_holding_the_trash_keeps_what_it_moved(self):
        win = self._window()
        win.set_trash_enabled(True)
        store = _Store(["report.txt", "photos/1.jpg", ".trash/old.txt"])
        win._destination_conflicts = Mock(return_value=set())
        win._selected_storage_classes = lambda: {}
        with patch.object(type(win.data_model), "clone_for_worker",
                          lambda _s: store):
            self.assertEqual(
                win.queue_delete(["report.txt", "photos/", ".trash/"]),
                (2, 1))
            self.assertTrue(self._pump(
                lambda: win._active_entry is None and not win._transfer_queue
                and all(e.status == "done"
                        for e in win._queue_entries.values())))
        self.assertEqual(sorted(store.objs),
                         [".trash/photos/1.jpg", ".trash/report.txt"])


class WatchGuardExcludeTests(unittest.TestCase):
    """REGRESSION (data loss): the guard's share counted excluded files, so
    a large excluded cache/ let one pass delete every mirrored file."""

    def test_excluded_files_do_not_raise_the_limit(self):
        local = {f"cache/{i}": (1, 0) for i in range(300)}
        local.update({f"doc{i}.txt": (1, 0) for i in range(25)})
        result = plan_watch_pass(local, {}, {"exclude": "cache/",
                                             "delete_extra": True}, "download")
        self.assertEqual(result["local_count"], 25)
        allowed, deletes = local_delete_guard(result["plan"], result["local_count"])
        self.assertEqual((allowed, deletes), (False, 25))


class TrashOverwriteTests(unittest.TestCase):
    """REGRESSION (data loss): deleting a key a second time replaced the
    copy the first delete had put in the trash, which the prompt had
    promised could be restored."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _window(self):
        settings = QSettings("s3duck-tests-review", "s3duck-tests-review")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, settings)
        self.addCleanup(win.close)
        win.data_model.bucket = "bkt"
        win.assign_thread_operation = Mock()
        win.set_trash_enabled(True)
        return win

    def test_an_earlier_trashed_copy_is_asked_about(self):
        win = self._window()
        win._destination_conflicts = Mock(return_value={".trash/a.txt"})
        win._resolve_overwrites = Mock(return_value=None)
        self.assertEqual(win.queue_delete(["a.txt"]), (0, 0))
        win._destination_conflicts.assert_called_once_with([".trash/a.txt"])
        win.assign_thread_operation.assert_not_called()

    def test_skipping_the_conflict_still_deletes_the_rest(self):
        win = self._window()
        win._destination_conflicts = Mock(return_value=set())
        self.assertEqual(win.queue_delete(["a.txt", ".trash/b.txt"]), (1, 1))
        win._destination_conflicts = Mock(return_value={".trash/a.txt"})
        win._resolve_overwrites = Mock(return_value=[])
        win.assign_thread_operation.reset_mock()
        self.assertEqual(win.queue_delete(["a.txt", ".trash/b.txt"]), (0, 1))
        win.assign_thread_operation.assert_called_once_with(
            "delete", [".trash/b.txt"])

    def test_a_failed_check_deletes_nothing(self):
        win = self._window()
        win._destination_conflicts = Mock(return_value=None)
        self.assertEqual(win.queue_delete(["a.txt", ".trash/b.txt"]), (0, 0))
        win.assign_thread_operation.assert_not_called()

    def test_a_mixed_selection_says_part_is_permanent(self):
        win = self._window()
        verb = win.delete_verb(["a.txt", TRASH_PREFIX + "b.txt"])
        self.assertIn("deleted for good", verb)
        self.assertEqual(win.delete_verb(["a.txt"]), f"Move to {TRASH_PREFIX}")


class UploadWatchGuardTests(unittest.TestCase):
    """An upload watch with delete extras now has the same mass-delete
    guard: an unmounted local folder would otherwise empty the prefix."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_the_count_is_of_the_remote_side(self):
        remote = {f"o{i}": (1, 0) for i in range(30)}
        result = plan_watch_pass({}, remote, {"delete_extra": True}, "upload")
        self.assertEqual(result["local_count"], 30)
        self.assertEqual(local_delete_guard(result["plan"], 30,
                                            action="delete_remote"),
                         (False, 30))

    def test_the_watch_stops_instead_of_deleting(self):
        settings = QSettings("s3duck-tests-review3", "s3duck-tests-review3")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, settings)
        self.addCleanup(win.close)
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(main_window.MainWindow, "_watch_tick", lambda _s: None):
                win.start_watch({"local": folder, "interval": 60, "exclude": "",
                                 "delete_extra": True, "direction": "upload",
                                 "bucket": "bkt", "prefix": "p/"})
            with patch.object(main_window.MainWindow, "start_sync") as start:
                win._on_watch_planned({"plan": [
                    {"action": "delete_remote", "rel": str(i), "size": 1}
                    for i in range(30)], "local_count": 30}, None)
        start.assert_not_called()
        self.assertFalse(win.watch_active())



if __name__ == "__main__":
    unittest.main()
