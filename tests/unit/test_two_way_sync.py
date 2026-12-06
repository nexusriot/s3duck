"""Two-way sync: the planner, its state file, the dialog and the window."""

import hashlib
import main_window
import os
import tempfile
import time
import types
import unittest
from PyQt6.QtCore import QSettings
from PyQt6.QtWidgets import QMessageBox
from core.two_way import (
    CONFLICT, DELETE_LOCAL, DELETE_REMOTE, DOWNLOAD, SKIP, UPLOAD,
    build_state, load_state, md5_matches, plan_two_way, resolve_conflict,
    save_state, state_path,
)
from tests.support import (
    _ensure_qapp,
    _StubModel,
    _StubWindowCase,
    make_main_window,
    patch_app_wide,
    PROJECT_ROOT,
)
from ui.dialogs.compare import SyncDialog
from ui.window.two_way import plan_two_way_pass, remote_digest_tree
from unittest.mock import Mock, patch
import json
import shutil
from core import two_way


def _state(*rels, size=1, mtime=100.0, etag="e"):
    return {rel: {"local": [size, mtime], "remote": [size, etag]} for rel in rels}


class PlannerTests(unittest.TestCase):

    def _plan(self, local, remote, state, **kw):
        return {a["rel"]: (a["action"], a["reason"])
                for a in plan_two_way(local, remote, state, **kw)}

    def test_changes_on_one_side_flow_to_the_other(self):
        state = _state("a", "b", "c")
        plan = self._plan({"a": (2, 200.0), "b": (1, 100.0), "c": (1, 100.0)},
                          {"a": (1, "e"), "b": (5, "new"), "c": (1, "e")}, state)
        self.assertEqual(plan["a"][0], UPLOAD)
        self.assertEqual(plan["b"][0], DOWNLOAD)
        self.assertEqual(plan["c"][0], SKIP)

    def test_deletions_need_history(self):
        state = _state("gone-here", "gone-there")
        plan = self._plan({"gone-there": (1, 100.0), "fresh": (1, 1.0)},
                          {"gone-here": (1, "e"), "new-there": (1, "x")}, state)
        self.assertEqual(plan["gone-here"][0], DELETE_REMOTE)
        self.assertEqual(plan["gone-there"][0], DELETE_LOCAL)
        self.assertEqual(plan["fresh"], (UPLOAD, "new locally"))
        self.assertEqual(plan["new-there"], (DOWNLOAD, "new in the bucket"))

    def test_the_first_run_never_deletes(self):
        plan = self._plan({"only-here": (1, 1.0)}, {"only-there": (1, "x")}, {})
        self.assertEqual({p[0] for p in plan.values()}, {UPLOAD, DOWNLOAD})

    def test_conflicts(self):
        state = _state("both", "edited-deleted", "deleted-edited")
        plan = self._plan(
            {"both": (9, 900.0), "edited-deleted": (9, 900.0)},
            {"both": (8, "x"), "deleted-edited": (8, "x")}, state)
        self.assertEqual(plan["both"], (CONFLICT, "changed on both sides"))
        self.assertEqual(plan["edited-deleted"][1],
                         "changed locally, deleted in the bucket")
        self.assertEqual(plan["deleted-edited"][1],
                         "changed in the bucket, deleted locally")

    def test_no_history_on_both_sides_asks_the_content(self):
        local, remote = {"x": (1, 1.0)}, {"x": (1, "e")}
        self.assertEqual(self._plan(local, remote, {})["x"][0], CONFLICT)
        self.assertEqual(self._plan(local, remote, {}, identical=lambda r: True)["x"][0], SKIP)
        self.assertEqual(self._plan(local, remote, {}, identical=lambda r: False)["x"],
                         (CONFLICT, "differs on both sides"))

    def test_mtime_tolerance_and_excludes(self):
        state = _state("a")
        self.assertEqual(self._plan({"a": (1, 101.0)}, {"a": (1, "e")}, state)["a"][0], SKIP)
        plan = self._plan({"a": (2, 1.0), "tmp/x": (1, 1.0)}, {"a": (1, "e")}, state,
                          exclude="tmp/")
        self.assertNotIn("tmp/x", plan)

    def test_resolving(self):
        both = {"action": CONFLICT, "rel": "x", "size": 1, "reason": "changed on both sides"}
        self.assertEqual(resolve_conflict(both, "local")["action"], UPLOAD)
        self.assertEqual(resolve_conflict(both, "remote")["action"], DOWNLOAD)
        here = dict(both, reason="changed locally, deleted in the bucket")
        self.assertEqual(resolve_conflict(here, "local")["action"], UPLOAD)
        self.assertEqual(resolve_conflict(here, "remote")["action"], DELETE_LOCAL)
        there = dict(both, reason="changed in the bucket, deleted locally")
        self.assertEqual(resolve_conflict(there, "local")["action"], DELETE_REMOTE)
        self.assertEqual(resolve_conflict(there, "remote")["action"], DOWNLOAD)
        self.assertEqual(resolve_conflict({"action": UPLOAD}, "remote"), {"action": UPLOAD})


class StateTests(unittest.TestCase):

    def test_build_records_only_agreement_and_keeps_open_conflicts(self):
        old = _state("conflict", etag="old")
        state = build_state({"a": (3, 1.0), "b": (3, 1.0), "conflict": (9, 9.0)},
                            {"a": (3, "ea"), "b": (4, "eb"), "conflict": (8, "z")},
                            keep_old={"conflict"}, old_state=old)
        self.assertEqual(state["a"], {"local": [3, 1.0], "remote": [3, "ea"]})
        self.assertNotIn("b", state)
        self.assertEqual(state["conflict"], old["conflict"])

    def test_file_round_trip_and_damage(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = state_path(tmp, "http://e/", "b", "p/", "/data")
            self.assertEqual(path, state_path(tmp, "http://e", "b", "p/", "/data/"))
            self.assertNotEqual(path, state_path(tmp, "http://e", "b", "q/", "/data"))
            self.assertEqual(load_state(path), {})
            entry = {"a": {"local": [1, 2.0], "remote": [1, "etag"]}}
            save_state(os.path.join(tmp, "deep", "s.json"), entry)
            self.assertEqual(load_state(os.path.join(tmp, "deep", "s.json")), entry)
            with open(path, "w") as handle:
                handle.write("{broken")
            self.assertEqual(load_state(path), {})

    def test_md5_matches(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "f")
            with open(path, "wb") as handle:
                handle.write(b"hello")
            digest = hashlib.md5(b"hello").hexdigest()
            self.assertIs(md5_matches(path, f'"{digest}"'), True)
            self.assertIs(md5_matches(path, "0" * 32), False)
            self.assertIsNone(md5_matches(path, "abc-2"))
            self.assertIsNone(md5_matches(path, digest, limit=1))
            self.assertIsNone(md5_matches(os.path.join(tmp, "missing"), digest))


class _DigestModel:
    def __init__(self, objects):
        self.objects = objects
        self.bucket = "bkt"

    def clone_for_worker(self):
        return self

    def list_object_digests(self, prefix, cancel_event=None):
        return [(k, len(v), hashlib.md5(v).hexdigest(), None)
                for k, v in self.objects.items() if k.startswith(prefix)]


class PassTests(unittest.TestCase):

    def test_remote_tree_skips_keys_without_a_local_name(self):
        model = _DigestModel({"p/a": b"x", "p//b": b"y", "p/c\\d": b"z"})
        tree, skipped = remote_digest_tree(model, "p/")
        self.assertEqual(list(tree), ["a"])
        self.assertEqual(sorted(skipped), ["/b", "c\\d"])

    def test_a_first_pass_settles_identical_files_by_md5(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name, body in (("same", b"one"), ("diff", b"two")):
                with open(os.path.join(tmp, name), "wb") as handle:
                    handle.write(body)
            model = _DigestModel({"p/same": b"one", "p/diff": b"TWO"})
            result = plan_two_way_pass(model, tmp, "p/", os.path.join(tmp, "nostate"))
            plan = {a["rel"]: a["action"] for a in result["plan"]}
            self.assertEqual(plan, {"same": SKIP, "diff": CONFLICT})


class _WindowCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        settings = QSettings("s3duck-tests-2way", "s3duck-tests-2way")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            self.win = make_main_window(PROJECT_ROOT, settings)
        self.addCleanup(self.win.close)
        self.win.TWO_WAY_STATE_DIR = os.path.join(self.tmp.name, "state")
        self.win.data_model.bucket = "bkt"
        self.local = os.path.join(self.tmp.name, "local")
        os.makedirs(self.local)

    def _wait(self):
        deadline = time.monotonic() + 5
        while self.win.__dict__.get("_two_way_threads") and time.monotonic() < deadline:
            self._app.processEvents()
            time.sleep(0.005)
        self._app.processEvents()


class WindowTwoWayTests(_WindowCase):

    def test_unsuccessful_run_cannot_acknowledge_different_same_size_files(self):
        path = os.path.join(self.local, "a")
        with open(path, "wb") as handle:
            handle.write(b"NEW")
        old = _state("a", size=3, etag=hashlib.md5(b"old").hexdigest())
        state_file = self.win.two_way_state_file(self.local, "p/")
        save_state(state_file, old)
        self.win.data_model.clone_for_worker = lambda: _DigestModel({"p/a": b"old"})
        action = {"action": UPLOAD, "rel": "a", "size": 3, "reason": "changed locally"}
        for status in ("error", "cancelled", "paused"):
            with self.subTest(status=status):
                entry = types.SimpleNamespace(status=status)
                with patch.object(self.win, "start_sync", return_value=entry):
                    self.win.start_two_way_sync([action], self.local, "p/", old)
                entry.on_finished(entry)
                self._wait()
                recorded = load_state(state_file)
                self.assertEqual(recorded, old)
                # A later remote deletion must preserve these unsent bytes.
                local = {"a": (3, os.stat(path).st_mtime)}
                self.assertEqual(plan_two_way(local, {}, recorded)[0]["action"], CONFLICT)

    def test_rejected_job_does_not_write_a_new_baseline(self):
        with open(os.path.join(self.local, "a"), "wb") as handle:
            handle.write(b"NEW")
        self.win.data_model.clone_for_worker = lambda: _DigestModel({"p/a": b"old"})
        with patch.object(self.win, "start_sync", return_value=None):
            self.win.start_two_way_sync(
                [{"action": UPLOAD, "rel": "a", "size": 3, "reason": ""}],
                self.local, "p/", {})
        self._wait()
        self.assertEqual(load_state(self.win.two_way_state_file(self.local, "p/")), {})

    def test_rescan_does_not_acknowledge_excluded_or_new_unplanned_files(self):
        for name, body in (("same", b"ok"), ("excluded", b"NEW"), ("late", b"NEW")):
            with open(os.path.join(self.local, name), "wb") as handle:
                handle.write(body)
        old = _state("excluded", "deleted-both", size=3, etag="old")
        self.win.data_model.clone_for_worker = lambda: _DigestModel(
            {"p/same": b"ok", "p/excluded": b"old", "p/late": b"old"})
        self.win.start_two_way_sync(
            [{"action": SKIP, "rel": "same", "size": 2, "reason": "same content"}],
            self.local, "p/", old)
        self._wait()
        recorded = load_state(self.win.two_way_state_file(self.local, "p/"))
        self.assertEqual(recorded["excluded"], old["excluded"])
        self.assertNotIn("late", recorded)
        self.assertNotIn("deleted-both", recorded)
        self.assertIn("same", recorded)

    def test_nothing_to_run_still_records_the_state(self):
        with open(os.path.join(self.local, "a"), "wb") as handle:
            handle.write(b"x")
        remote = _DigestModel({"p/a": b"x"})
        self.win.data_model.clone_for_worker = lambda: remote
        self.assertIsNone(self.win.start_two_way_sync(
            [{"action": SKIP, "rel": "a", "size": 1, "reason": ""}],
            self.local, "p/", {}))
        self._wait()
        state = load_state(self.win.two_way_state_file(self.local, "p/"))
        self.assertEqual(list(state), ["a"])

    def test_a_run_is_queued_and_records_when_it_ends(self):
        started = []
        with patch.object(main_window.MainWindow, "_start_transfer",
                          lambda _s, e: started.append(e)):
            entry = self.win.start_two_way_sync(
                [{"action": UPLOAD, "rel": "n", "size": 1, "reason": ""},
                 {"action": CONFLICT, "rel": "c", "size": 1, "reason": ""}],
                self.local, "p/", _state("c", etag="old"))
        self.assertIs(started[0], entry)
        self.assertEqual([row[1] for row in entry.job], ["n"],
                         "a conflict was queued")
        with open(os.path.join(self.local, "n"), "wb") as handle:
            handle.write(b"x")
        remote = _DigestModel({"p/n": b"x", "p/c": b"zz"})
        self.win.data_model.clone_for_worker = lambda: remote
        entry.status = "done"
        entry.on_finished(entry)
        self._wait()
        state = load_state(self.win.two_way_state_file(self.local, "p/"))
        self.assertEqual(state["c"]["remote"][1], "old", "the conflict lost its history")
        self.assertIn("n", state)

    def test_the_queue_calls_the_follow_up_once_the_job_ends(self):
        called = []

        class _Deletes:
            bucket = "bkt"

            def delete(self, key, **kw):
                pass

        with patch.object(type(self.win.data_model), "clone_for_worker",
                          lambda _s: _Deletes()):
            entry = self.win.assign_thread_operation("delete", ["x"], need_refresh=False)
            entry.on_finished = called.append
            deadline = time.monotonic() + 5
            while self.win._active_entry is not None and time.monotonic() < deadline:
                self._app.processEvents()
            self._app.processEvents()
        self.assertEqual(called, [entry])

    def test_a_failed_state_write_is_only_logged(self):
        self.win.data_model.clone_for_worker = lambda: _DigestModel({})
        logged = []
        self.win.log = logged.append
        self.win._record_two_way_state(os.path.join(self.tmp.name, "missing"),
                                       "p/", "bkt", "/x/y", set(), {})
        self._wait()
        self.assertTrue(any("could not record" in m for m in logged), logged)


class SyncDialogTwoWayTests(_WindowCase):

    def _dialog(self, model):
        dlg = SyncDialog(None, self.win, model, "p/")
        self.addCleanup(dlg.close)
        dlg._local.setText(self.local)
        dlg._both.setChecked(True)
        return dlg

    def _preview(self, dlg):
        dlg._preview()
        deadline = time.monotonic() + 5
        while dlg._thread is not None and time.monotonic() < deadline:
            self._app.processEvents()
            time.sleep(0.005)
        self._app.processEvents()

    def test_both_ways_plans_resolves_and_runs(self):
        with open(os.path.join(self.local, "mine"), "wb") as handle:
            handle.write(b"local")
        with open(os.path.join(self.local, "clash"), "wb") as handle:
            handle.write(b"aaa")
        model = _DigestModel({"p/theirs": b"remote", "p/clash": b"bbb"})
        dlg = self._dialog(model)
        self.assertFalse(dlg._delete_extra.isEnabled())
        self.assertFalse(dlg._btn_keep_local.isHidden())
        self._preview(dlg)
        actions = {a["rel"]: a["action"] for a in dlg._actions}
        self.assertEqual(actions, {"mine": UPLOAD, "theirs": DOWNLOAD, "clash": CONFLICT})
        self.assertIn("1 conflict(s)", dlg._info.text())
        self.assertEqual(len(dlg.actionable()), 2)
        row = [a["rel"] for a in dlg._actions].index("clash")
        dlg._table.selectRow(row)
        self.assertEqual(dlg.resolve_selected("local"), 1)
        self.assertEqual(len(dlg.actionable()), 3)
        self.win.start_two_way_sync = Mock()
        with patch.object(QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.Yes):
            dlg._run()
        args = self.win.start_two_way_sync.call_args.args
        self.assertEqual(args[1:3], (self.local, "p/"))
        self.assertEqual({a["action"] for a in args[0]}, {UPLOAD, DOWNLOAD})

    def test_switching_back_to_one_way_restores_the_controls(self):
        dlg = self._dialog(_DigestModel({}))
        dlg._up.setChecked(True)
        self.assertTrue(dlg._delete_extra.isEnabled())
        self.assertTrue(dlg._btn_keep_local.isHidden())
        self.assertEqual(dlg.direction(), "upload")


class TwoWayStateEntriesTests(unittest.TestCase):
    """REGRESSION (a pair that could never sync again): one malformed entry
    in the state file raised out of the planner on every run."""

    def _load(self, paths):
        folder = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, folder, ignore_errors=True)
        path = os.path.join(folder, "state.json")
        with open(path, "w") as handle:
            json.dump({"meta": {}, "paths": paths}, handle)
        return two_way.load_state(path)

    def test_unreadable_entries_are_dropped_and_good_ones_kept(self):
        good = {"local": [3, 10.5], "remote": [3, "etag"]}
        state = self._load({
            "ok": good, "text": "x", "short": {"local": [1]},
            "words": {"local": ["a", "b"], "remote": [1, "e"]},
            "flag": {"local": [True, 1.0]}, "list": [1, 2]})
        self.assertEqual(state, {"ok": good})

    def test_a_dropped_entry_can_never_become_a_delete(self):
        state = self._load({"gone-here": "garbage", "both": {"local": [1]}})
        plan = two_way.plan_two_way(
            {"both": (1, 5.0)}, {"gone-here": (1, "e"), "both": (1, "e")},
            state)
        self.assertFalse(
            [a for a in plan if "delete" in a["action"].lower()], plan)


class RetryKeepsTheFollowUpTests(_StubWindowCase):
    """REGRESSION (every file a conflict on the next run): a retried job
    did not inherit on_finished, so a two-way sync that succeeded on its
    second attempt never wrote its state."""

    def test_a_two_way_sync_records_its_state_after_a_retry(self):
        win = self._window()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        win.TWO_WAY_STATE_DIR = os.path.join(tmp.name, "state")
        local = os.path.join(tmp.name, "l")
        os.makedirs(local)
        with open(os.path.join(local, "a"), "wb") as handle:
            handle.write(b"NEW")
        calls = []

        class _Flaky:
            bucket = "bkt"
            parallel_files = 1

            def upload_file(self, *_a, **_kw):
                calls.append(1)
                if len(calls) == 1:
                    raise RuntimeError("boom")

        recorded = []
        win._record_two_way_state = lambda *a, **_kw: recorded.append(a)
        with patch.object(type(win.data_model), "clone_for_worker",
                          lambda _s: _Flaky()), \
                patch_app_wide("QMessageBox"):
            entry = win.start_two_way_sync(
                [{"action": "upload", "rel": "a", "size": 3}],
                local, "p/", {})
            self.assertTrue(self._pump(lambda: entry.status == "error"))
            win._on_queue_retry_requested(entry.entry_id)
            fresh = max(win._queue_entries.values(),
                        key=lambda e: e.entry_id)
            self.assertIsNot(fresh, entry)
            self.assertTrue(self._pump(lambda: fresh.status == "done"))
        self.assertIsNotNone(fresh.on_finished)
        self.assertTrue(recorded, "the successful retry recorded no state")


class SyncDialogEdgeTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, actions):
        mw = types.SimpleNamespace(two_way_state_file=lambda *a: "")
        dlg = SyncDialog(None, mw, types.SimpleNamespace(bucket="b"), "p/")
        self.addCleanup(dlg.close)
        dlg._actions = list(actions)
        dlg._render_plan()
        return dlg

    def test_resolving_leaves_non_conflicts_alone(self):
        dlg = self._dialog([
            {"action": UPLOAD, "rel": "a", "size": 1, "reason": "new locally"},
            {"action": CONFLICT, "rel": "b", "size": 1, "reason": "changed on both sides"}])
        dlg._table.selectAll()
        self.assertEqual(dlg.resolve_selected("remote"), 1)
        self.assertEqual([a["action"] for a in dlg._actions], [UPLOAD, "download"])
        dlg._table.clearSelection()
        self.assertEqual(dlg.resolve_selected("local"), 0)

    def test_skipped_keys_are_named_in_the_summary(self):
        dlg = self._dialog([])
        dlg._skipped_keys = ["/x", "a\\b"]
        dlg._render_plan()
        self.assertIn("2 object(s) skipped", dlg._info.text())



if __name__ == "__main__":
    unittest.main()
