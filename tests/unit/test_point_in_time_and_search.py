"""Point-in-time restore of a prefix, and search by tag and Content-Type."""

import main_window
import time
import types
import ui.context_menu as context_menu
import ui.window.point_in_time as window_pit
import unittest
from datetime import datetime, timedelta, timezone
from PyQt6.QtCore import QDateTime, QPoint, QSettings
from PyQt6.QtWidgets import QDialog, QMenu, QMessageBox
from core.point_in_time import (
    DELETE, RESTORE, SKIP, plan_point_in_time, restore_job,
    summarize_point_in_time,
)
from core.search import content_type_matches, parse_tag_filter, tags_match
from model import FSObjectType, TransferCancelled
from tests.support import (
    _ensure_qapp,
    _pump,
    _StubModel,
    make_main_window,
    make_model,
    PROJECT_ROOT,
)
from ui.dialogs.point_in_time import PointInTimeDialog
from ui.dialogs.search import SearchDialog
from unittest.mock import Mock, patch
from workers.transfer import Worker
import threading

T0 = datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc)


def _v(key, vid, minutes, latest=False, marker=False, size=1):
    return {"key": key, "version_id": vid, "last_modified": T0 + timedelta(minutes=minutes),
            "is_latest": latest, "is_delete_marker": marker, "size": size}


class PlanTests(unittest.TestCase):

    VERSIONS = [
        _v("changed.txt", "c1", 0, size=10), _v("changed.txt", "c2", 30, latest=True),
        _v("same.txt", "s1", 0, latest=True),
        _v("new.txt", "n1", 30, latest=True),
        _v("gone.txt", "g1", 0, size=7), _v("gone.txt", "gm", 30, latest=True, marker=True),
        _v("was-gone.txt", "w1", 0), _v("was-gone.txt", "wm", 5, marker=True),
        _v("was-gone.txt", "w2", 30, latest=True),
        _v("never.txt", "x1", 20), _v("never.txt", "xm", 25, latest=True, marker=True),
    ]

    def _by_key(self, moment):
        return {a["key"]: a for a in plan_point_in_time(self.VERSIONS, moment)}

    def test_every_case(self):
        plan = self._by_key(T0 + timedelta(minutes=10))
        self.assertEqual((plan["changed.txt"]["action"], plan["changed.txt"]["version_id"]),
                         (RESTORE, "c1"))
        self.assertEqual(plan["changed.txt"]["reason"], "changed since")
        self.assertEqual(plan["same.txt"]["action"], SKIP)
        self.assertEqual((plan["new.txt"]["action"], plan["new.txt"]["reason"]),
                         (DELETE, "did not exist yet"))
        self.assertEqual((plan["gone.txt"]["action"], plan["gone.txt"]["version_id"],
                          plan["gone.txt"]["reason"]), (RESTORE, "g1", "deleted since"))
        self.assertEqual((plan["was-gone.txt"]["action"], plan["was-gone.txt"]["reason"]),
                         (DELETE, "deleted at that time"))
        self.assertEqual(plan["never.txt"]["action"], SKIP)

    def test_the_present_moment_changes_nothing(self):
        plan = self._by_key(T0 + timedelta(days=1))
        self.assertEqual({a["action"] for a in plan.values()}, {SKIP})

    def test_summary_and_job(self):
        actions = plan_point_in_time(self.VERSIONS, T0 + timedelta(minutes=10))
        summary = summarize_point_in_time(actions)
        self.assertEqual((summary[RESTORE], summary[DELETE], summary["bytes"]), (2, 2, 17))
        self.assertEqual(sorted(restore_job(actions)), [
            ("changed.txt", RESTORE, "c1"), ("gone.txt", RESTORE, "g1"),
            ("new.txt", DELETE, ""), ("was-gone.txt", DELETE, "")])

    def test_a_null_version_is_restorable(self):
        versions = [_v("k", "null", 0), _v("k", "v2", 10, latest=True)]
        self.assertEqual(restore_job(plan_point_in_time(versions, T0 + timedelta(minutes=5))),
                         [("k", RESTORE, "null")])


class _Pages:
    def __init__(self, pages):
        self.pages = pages

    def paginate(self, **_kw):
        return self.pages


class _VersionClient:
    def __init__(self):
        self.calls = []

    def get_paginator(self, name):
        return _Pages([{"Versions": [
            {"Key": "a", "VersionId": "1", "IsLatest": True, "Size": 4,
             "LastModified": T0}],
            "DeleteMarkers": [{"Key": "b", "VersionId": "m", "IsLatest": True,
                               "LastModified": T0}]}])

    def delete_object(self, **kw):
        self.calls.append(("delete_object", kw))

    def copy_object(self, **kw):
        self.calls.append(("copy_object", kw))


class ModelAndWorkerTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_prefix_versions_are_flattened(self):
        model = make_model(bucket="b")
        model._client = _VersionClient()
        rows = model.list_prefix_versions("")
        self.assertEqual([(r["key"], r["is_delete_marker"], r["size"]) for r in rows],
                         [("a", False, 4), ("b", True, 0)])
        with self.assertRaises(ValueError):
            make_model(bucket="").list_prefix_versions("")

    def test_mark_deleted_never_walks_a_prefix(self):
        model = make_model(bucket="b")
        model._client = _VersionClient()
        model.mark_deleted("folder/")
        self.assertEqual(model._client.calls,
                         [("delete_object", {"Bucket": "b", "Key": "folder/"})])
        with self.assertRaises(Exception):
            make_model(bucket="b", read_only=True).mark_deleted("x")

    def test_the_worker_restores_and_marks(self):
        calls = []
        source = types.SimpleNamespace(
            parallel_files=1,
            make_version_current=lambda k, v, **kw: calls.append(("restore", k, v)),
            delete_exact=lambda keys, **kw: calls.append(("delete", list(keys))))
        worker = Worker(source, [("a", RESTORE, "v1"), ("dir/", DELETE, "")])
        done = []
        worker.item_done.connect(done.append)
        worker.restore_versions()
        self.assertEqual(calls, [("restore", "a", "v1"), ("delete", ["dir/"])])
        self.assertEqual(sorted(done), [0, 1])

    def test_marking_many_deleted_is_one_batch_not_a_request_each(self):
        """REGRESSION: rolling a folder back past 500 files added since was
        500 DeleteObject calls. The exact keys - a folder marker included,
        never walked as a prefix - go in one DeleteObjects."""
        client = _VersionClient()
        client.delete_objects = lambda **kw: (
            client.calls.append(("delete_objects", kw)) or {})
        model = make_model(bucket="b")
        model._client = client
        job = [(f"new/f{i}", DELETE, "") for i in range(500)]
        job.append(("new/", DELETE, ""))
        job.insert(0, ("old", RESTORE, "v1"))
        worker = Worker(model, job)
        done = []
        worker.item_done.connect(done.append)
        worker.restore_versions()
        ops = [name for name, _ in client.calls]
        self.assertEqual(ops.count("delete_objects"), 1, ops[:5])
        self.assertNotIn("delete_object", ops)
        sent = [o["Key"] for o in
                next(kw for n, kw in client.calls
                     if n == "delete_objects")["Delete"]["Objects"]]
        self.assertEqual(len(sent), 501)
        self.assertIn("new/", sent)
        self.assertEqual(sorted(done), list(range(len(job))))


class _PlanModel:
    bucket = "bkt"

    def __init__(self, versions=None, fail=None):
        self.versions = versions or []
        self.fail = fail

    def clone_for_worker(self):
        return self

    def list_prefix_versions(self, prefix, cancel_event=None):
        if self.fail:
            raise self.fail
        return self.versions


class DialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, model, versioning="Enabled", read_only=False):
        mw = types.SimpleNamespace(is_read_only=lambda: read_only,
                                   assign_thread_operation=Mock())
        dlg = PointInTimeDialog(None, mw, model, "p/", versioning=versioning)
        self.addCleanup(dlg.close)
        dlg.moment.setDateTime(QDateTime.fromSecsSinceEpoch(
            int((T0 + timedelta(minutes=10)).timestamp())))
        return dlg, mw

    def _wait(self, dlg):
        deadline = time.monotonic() + 5
        while dlg._thread is not None and time.monotonic() < deadline:
            self._app.processEvents()
            time.sleep(0.005)
        self._app.processEvents()

    def test_preview_then_restore(self):
        dlg, mw = self._dialog(_PlanModel(PlanTests.VERSIONS))
        self.assertEqual(dlg.versioning_note.text(), "")
        self.assertTrue(dlg.preview())
        self._wait(dlg)
        self.assertEqual(dlg.table.rowCount(), 4)
        self.assertIn("2 to restore", dlg.info.text())
        self.assertTrue(dlg.run_btn.isEnabled())
        with patch.object(QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.Yes):
            self.assertTrue(dlg.run())
        method, job = mw.assign_thread_operation.call_args.args
        self.assertEqual(method, "restore_versions")
        self.assertEqual(len(job), 4)
        self.assertEqual(mw.assign_thread_operation.call_args.kwargs["source_bucket"], "bkt")

    def test_a_changed_moment_needs_a_new_preview(self):
        dlg, mw = self._dialog(_PlanModel(PlanTests.VERSIONS))
        dlg.preview()
        self._wait(dlg)
        dlg.moment.setDateTime(dlg.moment.dateTime().addSecs(60))
        self.assertFalse(dlg.run_btn.isEnabled())
        self.assertFalse(dlg.run())
        mw.assign_thread_operation.assert_not_called()

    def test_declining_and_read_only_and_errors(self):
        dlg, mw = self._dialog(_PlanModel(PlanTests.VERSIONS))
        dlg.preview()
        self._wait(dlg)
        with patch.object(QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.No):
            self.assertFalse(dlg.run())
        mw.assign_thread_operation.assert_not_called()
        ro, _ = self._dialog(_PlanModel(PlanTests.VERSIONS), read_only=True)
        ro.preview()
        self._wait(ro)
        self.assertFalse(ro.run_btn.isEnabled())
        bad, _ = self._dialog(_PlanModel(fail=RuntimeError("AccessDenied")))
        bad.preview()
        self._wait(bad)
        self.assertIn("AccessDenied", bad.info.text())
        off, _ = self._dialog(_PlanModel(), versioning="off")
        self.assertIn("not enabled", off.versioning_note.text())


class WindowTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _window(self, read_only=False):
        settings = QSettings("s3duck-tests-pit", "s3duck-tests-pit")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, settings, read_only=read_only)
        self.addCleanup(win.close)
        win.data_model.bucket = "bkt"
        win.data_model.current_folder = "here/"
        win.data_model.clone_for_worker = lambda: win.data_model
        win.in_bucket_list_mode = lambda: False
        return win

    def test_the_opener_checks_versioning_and_targets_the_prefix(self):
        win = self._window()
        win.data_model.get_bucket_versioning_status = lambda: "Enabled"
        with patch.object(window_pit, "run_with_progress",
                          lambda _p, _t, fn: (fn(None), None)), \
                patch.object(window_pit, "PointInTimeDialog") as dialog:
            win.open_point_in_time()
            win.open_point_in_time("other/")
        self.assertEqual(dialog.call_args_list[0].args[3], "here/")
        self.assertEqual(dialog.call_args_list[1].args[3], "other/")
        self.assertEqual(dialog.call_args.kwargs["versioning"], "Enabled")

    def test_guards(self):
        win = self._window(read_only=True)
        with patch.object(window_pit, "PointInTimeDialog") as dialog:
            self.assertIsNone(win.open_point_in_time())
        dialog.assert_not_called()
        win = self._window()
        with patch.object(window_pit, "run_with_progress",
                          return_value=(None, RuntimeError("x"))), \
                patch.object(window_pit.QMessageBox, "warning"), \
                patch.object(window_pit, "PointInTimeDialog") as dialog:
            self.assertIsNone(win.open_point_in_time())
        dialog.assert_not_called()

    def test_menu_entries(self):
        win = self._window()
        menu = QMenu(win)
        builder = context_menu.MenuBuilder(win, menu)
        shown = []
        with patch.object(context_menu.MenuBuilder, "run",
                          lambda self_, pos: shown.append(
                              [a.text() for a in menu.actions()]) or True):
            context_menu._listing_menu(
                win, builder, [object()],
                types.SimpleNamespace(t=FSObjectType.FOLDER),
                "dir/", "here/dir/", "here/dir/", False, True, QPoint())
        self.assertIn("Restore folder to a point in time…", shown[0])
        self.assertTrue(win.actPointInTime.text().startswith("Restore to a point"))


class SearchHelperTests(unittest.TestCase):

    def test_tag_filter(self):
        self.assertEqual(parse_tag_filter("team=infra, archived; owner=Jane Doe"),
                         [("team", "infra"), ("archived", None), ("owner", "Jane Doe")])
        self.assertEqual(parse_tag_filter(""), [])
        with self.assertRaises(ValueError):
            parse_tag_filter("=x")
        tags = [{"Key": "team", "Value": "infra"}, {"Key": "archived", "Value": ""}]
        self.assertTrue(tags_match(tags, [("team", "infra"), ("archived", None)]))
        self.assertFalse(tags_match(tags, [("team", "web")]))
        self.assertFalse(tags_match(tags, [("missing", None)]))

    def test_content_type(self):
        self.assertTrue(content_type_matches("image/png", "image/"))
        self.assertTrue(content_type_matches("IMAGE/PNG", "image/*"))
        self.assertTrue(content_type_matches("text/csv; charset=utf-8", "text/csv"))
        self.assertFalse(content_type_matches("text/csvx", "text/csv"))
        self.assertFalse(content_type_matches("", "image/"))
        self.assertTrue(content_type_matches("anything", ""))


class _SearchClient:
    def __init__(self, objects):
        self.objects = objects
        self.heads = []
        self.taggings = []

    def get_paginator(self, _name):
        return _Pages([{"Contents": [{"Key": k, "Size": 1, "LastModified": T0}
                                     for k in self.objects]}])

    def head_object(self, Bucket, Key):
        self.heads.append(Key)
        return {"ContentType": self.objects[Key][0]}

    def get_object_tagging(self, Bucket, Key):
        self.taggings.append(Key)
        return {"TagSet": [{"Key": k, "Value": v} for k, v in self.objects[Key][1].items()]}


class MetadataSearchTests(unittest.TestCase):

    OBJECTS = {
        "a.png": ("image/png", {"team": "infra"}),
        "b.png": ("image/png", {"team": "web"}),
        "c.csv": ("text/csv", {"team": "infra"}),
    }

    def _model(self):
        model = make_model(bucket="b")
        model._client = _SearchClient(dict(self.OBJECTS))
        return model

    def test_tags_and_type_narrow_the_results(self):
        model = self._model()
        hits = [k for k, _s, _m in model.search_keys("", "", tags="team=infra")]
        self.assertEqual(hits, ["a.png", "c.csv"])
        self.assertEqual(model._client.heads, [], "a tag-only search sent HEADs")
        hits = [k for k, _s, _m in model.search_keys("", "", tags="team=infra",
                                                     content_type="image/")]
        self.assertEqual(hits, ["a.png"])

    def test_cheap_filters_run_first(self):
        model = self._model()
        model.search_keys("", ".csv", content_type="text/")
        self.assertEqual(model._client.heads, ["c.csv"])

    def test_the_probe_budget_stops_the_walk(self):
        model = self._model()
        model.MAX_SEARCH_PROBES = 2
        hits = model.search_keys("", "", tags="team", content_type="image/")
        self.assertTrue(model.last_search_probe_limited)
        self.assertEqual([k for k, _s, _m in hits], ["a.png"])

    def test_no_metadata_filter_costs_nothing(self):
        model = self._model()
        model.search_keys("", "png")
        self.assertEqual((model._client.heads, model._client.taggings), ([], []))
        self.assertFalse(model.last_search_probe_limited)


class SearchDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self):
        mw = types.SimpleNamespace(load_saved_searches=lambda: [],
                                   store_saved_searches=lambda e: None)
        model = types.SimpleNamespace(bucket="b", clone_for_worker=lambda: None)
        dlg = SearchDialog(None, mw, model, "")
        self.addCleanup(dlg.close)
        return dlg

    def test_the_fields_reach_the_search_and_the_saved_form(self):
        dlg = self._dialog()
        dlg._tags.setText("team=infra")
        dlg._ctype.setText("image/")
        kwargs = dlg.filter_kwargs()
        self.assertEqual((kwargs["tags"], kwargs["content_type"]), ("team=infra", "image/"))
        self.assertTrue(dlg._has_filters(), "a metadata-only search was refused")
        config = dlg.search_config()
        other = self._dialog()
        other.apply_search_config(config)
        self.assertEqual((other._tags.text(), other._ctype.text()), ("team=infra", "image/"))

    def test_a_bad_tag_term_is_reported_before_searching(self):
        dlg = self._dialog()
        dlg._tags.setText("=oops")
        dlg._run_search()
        self.assertIn("tag name", dlg._info.text())
        self.assertIsNone(dlg._thread)

    def test_results_say_when_the_probe_budget_ran_out(self):
        dlg = self._dialog()
        dlg._on_results(([("a.png", 1, None)], True), None)
        self.assertIn("tag/type lookups", dlg._info.text())
        dlg._on_results(([("a.png", 1, None)], False), None)
        self.assertNotIn("lookups", dlg._info.text())


class PointInTimeTieTests(unittest.TestCase):
    """REGRESSION (a deleted key brought back): LastModified has one-second
    resolution, and on a tie the stable sort kept listing order -- versions
    before delete markers -- so a key created and deleted within a second
    was "restored" to the moment it was already deleted at."""

    T0 = 1_700_000_000

    def _history(self):
        return [
            {"key": "k", "version_id": "v1", "is_latest": False,
             "is_delete_marker": False, "last_modified": self.T0, "size": 3},
            {"key": "k", "version_id": "m1", "is_latest": True,
             "is_delete_marker": True, "last_modified": self.T0, "size": 0},
        ]

    def test_the_plan_does_not_depend_on_the_order_of_the_listing(self):
        forward = plan_point_in_time(self._history(), self.T0)
        backward = plan_point_in_time(self._history()[::-1], self.T0)
        self.assertEqual(forward, backward)
        self.assertEqual([a["action"] for a in forward], ["skip"])


class SuspendedVersioningIsNotSafeTests(unittest.TestCase):
    """REGRESSION (a promise that did not hold): the restore dialog says
    "Nothing is destroyed", and warned only when versioning was off. On a
    SUSPENDED bucket a restore or delete replaces the "null" version."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _note(self, versioning):
        dialog = PointInTimeDialog(
            None, None, make_model(bucket="bkt"), "p/", versioning)
        self.addCleanup(dialog.close)
        return dialog.versioning_note.text()

    def test_a_suspended_bucket_is_warned_about(self):
        self.assertIn("SUSPENDED", self._note("Suspended"))

    def test_an_enabled_bucket_is_not(self):
        self.assertEqual(self._note("Enabled"), "")

    def test_an_unversioned_bucket_keeps_its_own_warning(self):
        self.assertIn("not enabled", self._note(""))


class _CancellableVersions(_PlanModel):
    """A history read that waits, so the dialog can move on meanwhile."""

    def __init__(self, versions):
        super().__init__(versions)
        self.release = threading.Event()
        self.cancelled = []

    def list_prefix_versions(self, prefix, cancel_event=None):
        self.release.wait(5)
        if cancel_event is not None and cancel_event.is_set():
            self.cancelled.append(True)
            raise TransferCancelled("cancelled")
        return self.versions


class PointInTimeEdgeTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, model):
        mw = types.SimpleNamespace(is_read_only=lambda: False,
                                   assign_thread_operation=Mock())
        dlg = PointInTimeDialog(None, mw, model, "p/", versioning="Enabled")
        self.addCleanup(dlg.close)
        dlg.moment.setDateTime(QDateTime.fromSecsSinceEpoch(
            int((T0 + timedelta(minutes=10)).timestamp())))
        return dlg, mw

    def test_a_plan_for_a_moment_since_changed_is_discarded(self):
        model = _CancellableVersions(PlanTests.VERSIONS)
        dlg, _ = self._dialog(model)
        self.assertTrue(dlg.preview())
        self.assertFalse(dlg.preview(), "a second scan started over the first")
        dlg.moment.setDateTime(dlg.moment.dateTime().addSecs(3600))
        model.release.set()
        _pump(self._app, lambda: dlg._thread is None)
        self.assertEqual(dlg.table.rowCount(), 0, "a stale plan was shown")
        self.assertFalse(dlg.run_btn.isEnabled())

    def test_closing_mid_scan_cancels_it(self):
        model = _CancellableVersions(PlanTests.VERSIONS)
        dlg, _ = self._dialog(model)
        dlg.preview()
        threading.Timer(0.05, model.release.set).start()
        dlg.stop_threads()
        self.assertEqual(model.cancelled, [True])
        self.assertIsNone(dlg._thread)

    def test_a_plan_with_nothing_to_do(self):
        dlg, mw = self._dialog(_PlanModel([
            {"key": "k", "version_id": "1", "last_modified": T0,
             "is_latest": True, "is_delete_marker": False, "size": 1}]))
        dlg.preview()
        _pump(self._app, lambda: dlg._thread is None)
        self.assertFalse(dlg.run_btn.isEnabled())
        self.assertIn("1 unchanged", dlg.info.text())
        self.assertFalse(dlg.run())
        mw.assign_thread_operation.assert_not_called()

    def test_a_prefix_walk_stops_on_cancel(self):
        class _Pages:
            def paginate(self, **_kw):
                return [{"Versions": []}, {"Versions": []}]

        model = make_model(bucket="b")
        model._client = types.SimpleNamespace(get_paginator=lambda n: _Pages())
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(TransferCancelled):
            model.list_prefix_versions("", cancel_event=cancel)



if __name__ == "__main__":
    unittest.main()
