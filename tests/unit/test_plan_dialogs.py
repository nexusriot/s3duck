"""The request-saving changes to the recursive tools and the settings
dialogs: what is read once, what is read in parallel, and what is no longer
read at all."""

import botocore.exceptions
import gzip
import json
import tempfile
import threading
import time
import types
import unittest
from datetime import datetime, timedelta, timezone
from PyQt6.QtCore import QDateTime
from PyQt6.QtWidgets import QMessageBox, QPushButton, QWidget
from unittest.mock import Mock, patch

from core.sync_plan import build_compare_plan
from model import TransferCancelled
from s3 import object_admin
from tests.support import (
    FakeS3Client, _FakeMainWindow, _dt, _ensure_qapp, _pump, make_model,
)
from ui.dialogs import bucket_settings, compare as compare_module
from ui.dialogs.bucket_settings import BucketSettingsDialog
from ui.dialogs.compare import PaneCompareDialog, SyncDialog
from ui.dialogs.duplicates import DuplicateFinderDialog
from ui.dialogs.incomplete_uploads import IncompleteUploadsDialog
from ui.dialogs.point_in_time import PointInTimeDialog
from ui.dialogs.usage import BucketUsageDialog, SizeExplorerDialog
from ui.window.usage import UsageMixin
from workers.usage import UsageWorker


class _InFlight:
    """Counts how many calls are inside a section at once."""

    def __init__(self, hold=0.02):
        self.hold = hold
        self.now = 0
        self.peak = 0
        self.total = 0
        self._lock = threading.Lock()

    def __enter__(self):
        with self._lock:
            self.now += 1
            self.total += 1
            self.peak = max(self.peak, self.now)
        time.sleep(self.hold)
        return self

    def __exit__(self, *_exc):
        with self._lock:
            self.now -= 1
        return False


def _client_error(code, operation="Op"):
    return botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": code}}, operation)


T0 = datetime(2026, 5, 1, 12, 0, 0, tzinfo=timezone.utc)


class _HistoryModel:
    bucket = "bkt"

    def __init__(self, versions=None):
        self.versions = list(versions or [])
        self.reads = 0
        self.fail = None

    def clone_for_worker(self):
        return self

    def list_prefix_versions(self, prefix, cancel_event=None):
        self.reads += 1
        if self.fail:
            raise self.fail
        return list(self.versions)


class PointInTimeHistoryTests(unittest.TestCase):
    """The history is listed once; another moment is planned from it."""

    VERSIONS = [
        {"key": "p/a", "version_id": "v1", "last_modified": T0,
         "size": 3, "is_latest": False, "is_delete_marker": False},
        {"key": "p/a", "version_id": "v2",
         "last_modified": T0 + timedelta(hours=2),
         "size": 5, "is_latest": True, "is_delete_marker": False},
    ]

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, model):
        mw = types.SimpleNamespace(is_read_only=lambda: False,
                                   assign_thread_operation=Mock())
        dlg = PointInTimeDialog(None, mw, model, "p/", versioning="Enabled")
        self.addCleanup(dlg.close)
        dlg.moment.setDateTime(QDateTime.fromSecsSinceEpoch(
            int((T0 + timedelta(hours=1)).timestamp())))
        return dlg

    def _settle(self, dlg):
        _pump(self._app, lambda: dlg._thread is None)

    def test_another_moment_is_planned_without_listing_again(self):
        model = _HistoryModel(self.VERSIONS)
        dlg = self._dialog(model)
        self.assertTrue(dlg.preview())
        self._settle(dlg)
        self.assertEqual(model.reads, 1)
        self.assertEqual(dlg.table.rowCount(), 1, "v1 should be restored")

        dlg.moment.setDateTime(QDateTime.fromSecsSinceEpoch(
            int((T0 + timedelta(hours=3)).timestamp())))
        self.assertFalse(dlg.run_btn.isEnabled(),
                         "a new moment still needs its own preview")
        self.assertTrue(dlg.preview())
        self.assertIsNone(dlg._thread, "the second preview went to the server")
        self.assertEqual(model.reads, 1)
        self.assertEqual(dlg.table.rowCount(), 0, "the latest is already v2")
        self.assertIn("1 unchanged", dlg.info.text())

    def test_refresh_reads_the_history_again(self):
        model = _HistoryModel(self.VERSIONS)
        dlg = self._dialog(model)
        dlg.preview()
        self._settle(dlg)
        model.versions = []
        self.assertTrue(dlg.refresh())
        self._settle(dlg)
        self.assertEqual(model.reads, 2)
        self.assertEqual(dlg.table.rowCount(), 0)
        self.assertTrue(dlg.refresh_btn.isEnabled())

    def test_a_failed_refresh_leaves_no_history_to_plan_from(self):
        model = _HistoryModel(self.VERSIONS)
        dlg = self._dialog(model)
        dlg.preview()
        self._settle(dlg)
        model.fail = RuntimeError("AccessDenied")
        dlg.refresh()
        self._settle(dlg)
        self.assertIn("AccessDenied", dlg.info.text())
        self.assertFalse(dlg.run_btn.isEnabled())
        self.assertEqual(dlg.table.rowCount(), 0)
        model.fail = None
        dlg.preview()
        self._settle(dlg)
        self.assertEqual(model.reads, 3, "the stale history was reused")

    def test_a_history_that_arrives_for_a_moved_moment_is_still_kept(self):
        model = _HistoryModel(self.VERSIONS)
        dlg = self._dialog(model)
        dlg.preview()
        dlg.moment.setDateTime(dlg.moment.dateTime().addSecs(7200))
        self._settle(dlg)
        self.assertEqual(dlg.table.rowCount(), 0, "a stale plan was shown")
        self.assertTrue(dlg.preview())
        self.assertEqual(model.reads, 1)


class _SettingsModel:
    """Every bucket document from memory, counting each read."""

    bucket = "bkt"
    current_folder = ""
    GETTERS = tuple(BucketSettingsDialog.GETTERS.values())

    def __init__(self, **answers):
        self.answers = {name: None for name in self.GETTERS}
        self.answers.update({
            "get_bucket_lifecycle": [{"ID": "keep", "Status": "Enabled"}],
            "get_bucket_cors": [{"AllowedMethods": ["GET"]}],
            "get_bucket_policy": "", "get_bucket_policy_status": "",
            "get_object_lock_configuration": {},
            "get_bucket_encryption": {}, "get_bucket_tags": {},
            "get_bucket_website": {}, "get_bucket_notifications": [],
            "get_bucket_acceleration": "",
            "get_public_access_block": None,
            "get_bucket_logging": {}, "get_bucket_replication": {"rules": []},
        })
        self.answers.update(answers)
        self.reads = []
        self.writes = []
        self.flight = _InFlight()
        self._lock = threading.Lock()

    def clone_for_worker(self):
        return self

    def __getattr__(self, name):
        if name in type(self).GETTERS:
            def _get():
                with self.flight:
                    with self._lock:
                        self.reads.append(name)
                    value = self.answers[name]
                    if isinstance(value, Exception):
                        raise value
                    return value
            return _get
        if name.startswith(("put_", "set_", "delete_")):
            return lambda *a, **kw: self.writes.append(name)
        raise AttributeError(name)


def _inline(_parent, _title, fn, *_a, **_kw):
    try:
        return fn(None), None
    except Exception as exc:
        return None, exc


class BucketSettingsLoadTests(unittest.TestCase):
    """Thirteen documents in a pool, and one re-read after a save."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def setUp(self):
        bucket_settings._UNSUPPORTED.clear()
        self.addCleanup(bucket_settings._UNSUPPORTED.clear)
        patcher = patch.object(bucket_settings, "run_with_progress", _inline)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _dialog(self, model):
        window = types.SimpleNamespace(is_read_only=lambda: False,
                                       log=lambda _text: None)
        dlg = BucketSettingsDialog(None, window, model)
        self.addCleanup(dlg.close)
        return dlg

    def test_the_documents_are_read_several_at_a_time(self):
        model = _SettingsModel()
        payload = BucketSettingsDialog.read_documents(model)
        self.assertEqual(sorted(model.reads), sorted(model.GETTERS))
        self.assertEqual(len(model.reads), 15)
        self.assertGreater(model.flight.peak, 1, "still one after another")
        self.assertLessEqual(model.flight.peak, bucket_settings.READ_WORKERS)
        self.assertEqual(payload["cors"], [{"AllowedMethods": ["GET"]}])
        self.assertNotIn("cors_error", payload)

    def test_a_save_reads_back_only_its_own_document(self):
        model = _SettingsModel()
        dlg = self._dialog(model)
        del model.reads[:]
        dlg._cors_text.setPlainText("[]")
        dlg._save_cors()
        self.assertEqual(model.writes, ["put_bucket_cors"])
        self.assertEqual(model.reads, ["get_bucket_cors"])
        self.assertEqual(len(dlg._rules), 1, "the lifecycle tab was emptied")

    def test_a_save_leaves_the_edits_of_other_tabs_alone(self):
        dlg = self._dialog(_SettingsModel())
        dlg._cors_text.setPlainText("[ half typed")
        dlg._rules.append({"ID": "not saved yet"})
        dlg._site_index.setText("draft.html")
        for name in ("tiering", "ownership", "logging", "policy"):
            dlg.reload([name])
        self.assertEqual(dlg._cors_text.toPlainText(), "[ half typed")
        self.assertEqual(dlg._rules[-1], {"ID": "not saved yet"})
        self.assertEqual(dlg._site_index.text(), "draft.html")

    def test_a_policy_save_also_asks_whether_it_is_public(self):
        model = _SettingsModel()
        dlg = self._dialog(model)
        del model.reads[:]
        dlg._policy_edit.setChecked(True)
        with patch.object(QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.Yes):
            dlg._save_policy()
        self.assertEqual(sorted(model.reads),
                         ["get_bucket_policy", "get_bucket_policy_status"])

    def test_a_bucket_tab_save_reads_back_what_it_wrote(self):
        model = _SettingsModel()
        dlg = self._dialog(model)
        del model.reads[:]
        dlg._acceleration.setChecked(True)
        dlg._save_bucket()
        self.assertEqual(model.writes, ["set_bucket_acceleration"])
        self.assertEqual(model.reads, ["get_bucket_acceleration"])

    def test_a_document_that_cannot_be_read_back_is_unwritable_again(self):
        model = _SettingsModel()
        dlg = self._dialog(model)
        self.assertTrue(dlg._btn_cors_save.isEnabled())
        model.answers["get_bucket_cors"] = RuntimeError("AccessDenied")
        dlg._cors_text.setPlainText("[]")
        dlg._save_cors()
        self.assertFalse(dlg._btn_cors_save.isEnabled())
        self.assertTrue(dlg._cors_text.isReadOnly())
        self.assertIn("AccessDenied", dlg._cors_status.text())
        # The tabs that were not re-read keep what they knew.
        self.assertTrue(dlg._btn_save.isEnabled())
        self.assertTrue(dlg._readable["lifecycle"])

    def test_a_cancelled_read_back_unreads_only_that_document(self):
        model = _SettingsModel()
        dlg = self._dialog(model)
        with patch.object(bucket_settings, "run_with_progress",
                          lambda *a, **kw: (None, None)):
            dlg.reload(["lifecycle"])
        self.assertFalse(dlg._btn_save.isEnabled())
        self.assertFalse(dlg._readable["lifecycle"])
        self.assertTrue(dlg._readable["cors"])
        self.assertTrue(dlg._btn_cors_save.isEnabled())

    def test_a_document_never_read_stays_unwritable_through_other_saves(self):
        model = _SettingsModel(get_bucket_lifecycle=RuntimeError("denied"))
        dlg = self._dialog(model)
        self.assertFalse(dlg._btn_save.isEnabled())
        dlg._cors_text.setPlainText("[]")
        dlg._save_cors()
        self.assertFalse(dlg._btn_save.isEnabled(),
                         "a CORS save made the unread lifecycle tab writable")
        dlg._save_lifecycle()
        self.assertEqual(model.writes, ["put_bucket_cors"])

    def test_a_saved_access_block_survives_another_tabs_reload(self):
        flags = {name: True for name in bucket_settings.PUBLIC_ACCESS_FLAGS}
        model = _SettingsModel(get_public_access_block=None)
        dlg = self._dialog(model)
        for box in dlg._pab.values():
            box.setChecked(True)
        self.assertTrue(dlg.save_public_access_block())
        dlg.reload(["cors"])
        self.assertEqual(dlg.public_access_flags(), flags)


class _Events:
    """The part of botocore's event system the dialog listens through."""

    def __init__(self):
        self.handlers = {}

    def register(self, name, handler, unique_id=None):
        self.handlers[unique_id] = (name, handler)

    def unregister(self, name, handler=None, unique_id=None):
        self.handlers.pop(unique_id, None)

    def emit(self, **kwargs):
        for _name, handler in list(self.handlers.values()):
            handler(**kwargs)


class _PartialServer:
    """A backend that implements CORS and nothing else."""

    def __init__(self):
        self.meta = types.SimpleNamespace(events=_Events())
        self.calls = []
        self._lock = threading.Lock()

    def __getattr__(self, name):
        if not name.startswith("get_"):
            raise AttributeError(name)

        def _call(**_kwargs):
            with self._lock:
                self.calls.append(name)
            if name == "get_bucket_cors":
                self.meta.events.emit(parsed={"CORSRules": []})
                return {"CORSRules": []}
            self.meta.events.emit(
                parsed={"Error": {"Code": "NotImplemented"}})
            raise _client_error("NotImplemented", name)
        return _call


class NotImplementedMemoryTests(unittest.TestCase):
    """An API a server does not have is asked about once a session."""

    def setUp(self):
        bucket_settings._UNSUPPORTED.clear()
        self.addCleanup(bucket_settings._UNSUPPORTED.clear)

    def _model(self, endpoint="https://minio.example"):
        model = make_model(bucket="bkt", endpoint_url=endpoint)
        model._client = _PartialServer()
        return model

    def test_the_second_open_skips_what_the_endpoint_refused(self):
        model = self._model()
        first = BucketSettingsDialog.read_documents(model)
        # Archive tiers are AWS-only and never asked of another server.
        self.assertEqual(len(model._client.calls), 14)
        again = self._model()
        second = BucketSettingsDialog.read_documents(again)
        self.assertEqual(again._client.calls, ["get_bucket_cors"])
        self.assertEqual(first, second)
        self.assertEqual(model._client.meta.events.handlers, {},
                         "the listener was left on the client")

    def test_a_refused_document_that_was_an_error_stays_unread(self):
        """Remembering must not turn "could not read" into "empty"."""
        model = self._model()
        first = BucketSettingsDialog.read_documents(model)
        failed = sorted(k for k in first if k.endswith("_error"))
        self.assertTrue(failed, "this server refuses lifecycle outright")
        second = BucketSettingsDialog.read_documents(self._model())
        self.assertEqual(sorted(k for k in second if k.endswith("_error")),
                         failed)

    def test_another_endpoint_is_asked_for_itself(self):
        BucketSettingsDialog.read_documents(self._model())
        other = self._model("https://other.example")
        BucketSettingsDialog.read_documents(other)
        self.assertEqual(len(other._client.calls), 14)

    def test_an_ordinary_failure_is_not_remembered(self):
        model = _SettingsModel(get_bucket_tags=RuntimeError("AccessDenied"))
        BucketSettingsDialog.read_documents(model)
        del model.reads[:]
        BucketSettingsDialog.read_documents(model)
        self.assertIn("get_bucket_tags", model.reads)
        self.assertEqual(bucket_settings._UNSUPPORTED, {})


class _PartsPaginator:
    def __init__(self, sizes, flight):
        self.sizes = sizes
        self.flight = flight

    def paginate(self, Bucket, Key, UploadId):
        with self.flight:
            size = self.sizes[UploadId]
            if isinstance(size, Exception):
                raise size
            return [{"Parts": [{"Size": size}]}]


class _UploadsClient:
    def __init__(self, uploads, sizes):
        self.uploads = uploads
        self.flight = _InFlight()
        self.sizes = sizes

    def get_paginator(self, name):
        if name == "list_parts":
            return _PartsPaginator(self.sizes, self.flight)
        uploads = self.uploads
        return types.SimpleNamespace(
            paginate=lambda **_kw: [{"Uploads": uploads}])


class UploadSizingTests(unittest.TestCase):
    """One ListParts per upload, eight at a time."""

    def _model(self, count, failing=()):
        uploads = [{"Key": f"k{i}", "UploadId": f"u{i}", "Initiated": _dt(1)}
                   for i in range(count)]
        sizes = {f"u{i}": (RuntimeError("gone") if i in failing else i + 1)
                 for i in range(count)}
        model = make_model(bucket="bkt")
        model._client = _UploadsClient(uploads, sizes)
        return model

    def test_uploads_are_sized_in_parallel(self):
        model = self._model(24)
        out = model.list_multipart_uploads(with_sizes=True)
        self.assertEqual({u["upload_id"]: u["size"] for u in out},
                         {f"u{i}": i + 1 for i in range(24)})
        self.assertGreater(model._client.flight.peak, 1)
        self.assertLessEqual(model._client.flight.peak,
                             model.UPLOAD_SIZING_WORKERS)
        self.assertEqual(model.UPLOAD_SIZING_WORKERS, 8)

    def test_one_unsizable_upload_does_not_stop_the_rest(self):
        model = self._model(10, failing={3})
        logged = []
        out = model.list_multipart_uploads(with_sizes=True,
                                           log_fn=logged.append)
        sizes = {u["upload_id"]: u["size"] for u in out}
        self.assertIsNone(sizes["u3"])
        self.assertEqual(sum(1 for v in sizes.values() if v is None), 1)
        self.assertEqual(len(logged), 1)
        self.assertIn("k3", logged[0])

    def test_a_cancelled_sizing_stops(self):
        model = self._model(40)
        cancel = threading.Event()
        threading.Timer(0.03, cancel.set).start()
        with self.assertRaises(TransferCancelled):
            model.list_multipart_uploads(with_sizes=True, cancel_event=cancel)
        self.assertLess(model._client.flight.total, 40)

    def test_without_sizes_no_parts_are_listed(self):
        model = self._model(5)
        model.list_multipart_uploads()
        self.assertEqual(model._client.flight.total, 0)


class _ScopedUploadsModel:
    bucket = "b"

    def __init__(self, uploads):
        self.uploads = list(uploads)
        self.scans = []
        self.aborted = []
        self.refuse = set()

    def clone_for_worker(self):
        return self

    def list_multipart_uploads(self, prefix="", with_sizes=False,
                               cancel_event=None, **_kw):
        self.scans.append(prefix)
        return [dict(u) for u in self.uploads
                if u["key"].startswith(prefix or "")]

    def abort_multipart_upload(self, key, upload_id, **_kw):
        if upload_id in self.refuse:
            raise RuntimeError("AccessDenied")
        self.aborted.append(upload_id)
        self.uploads = [u for u in self.uploads
                        if u["upload_id"] != upload_id]


class IncompleteUploadsLocalTests(unittest.TestCase):
    """The scope box and an abort work on what is already held."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _uploads(self):
        return [
            {"key": "a/one.bin", "upload_id": "u1", "initiated": _dt(1),
             "storage_class": "", "size": 10},
            {"key": "a/two.bin", "upload_id": "u2", "initiated": _dt(2),
             "storage_class": "", "size": 20},
            {"key": "b/three.bin", "upload_id": "u3", "initiated": _dt(3),
             "storage_class": "", "size": 40},
        ]

    def _dialog(self, prefix=""):
        model = _ScopedUploadsModel(self._uploads())
        dlg = IncompleteUploadsDialog(None, _FakeMainWindow(), model, prefix)
        self.addCleanup(dlg.close)
        self._settle(dlg)
        return dlg, model

    def _settle(self, dlg):
        _pump(self._app, lambda: dlg._thread is None)

    def _ids(self, dlg):
        return sorted(dlg._table.item(row, 4).text()
                      for row in range(dlg._table.rowCount()))

    def test_narrowing_the_scope_filters_what_was_scanned(self):
        dlg, model = self._dialog("a/")
        dlg._scope.setChecked(False)
        self._settle(dlg)
        self.assertEqual(model.scans, ["a/", ""])
        self.assertEqual(self._ids(dlg), ["u1", "u2", "u3"])
        dlg._scope.setChecked(True)
        self.assertIsNone(dlg._thread, "narrowing went back to the server")
        self.assertEqual(model.scans, ["a/", ""])
        self.assertEqual(self._ids(dlg), ["u1", "u2"])
        self.assertIn("2 incomplete upload(s)", dlg._info.text())
        self.assertIn("30.0 B of stored parts", dlg._info.text())
        dlg._scope.setChecked(False)
        self.assertEqual(model.scans, ["a/", ""])
        self.assertEqual(self._ids(dlg), ["u1", "u2", "u3"])

    def test_widening_past_the_scan_reads_the_rest(self):
        dlg, model = self._dialog("a/")
        self.assertEqual(self._ids(dlg), ["u1", "u2"])
        dlg._scope.setChecked(False)
        self._settle(dlg)
        self.assertEqual(model.scans[-1], "")
        self.assertEqual(self._ids(dlg), ["u1", "u2", "u3"])

    def test_aborted_rows_are_dropped_without_a_rescan(self):
        dlg, model = self._dialog()
        dlg._table.selectRow(0)
        chosen = dlg._selected_uploads()[0]["upload_id"]
        with patch("ui.dialogs.incomplete_uploads.QMessageBox.question",
                   return_value=QMessageBox.StandardButton.Yes):
            dlg._abort_selected()
        self._settle(dlg)
        self.assertEqual(model.aborted, [chosen])
        self.assertEqual(model.scans, [""], "the abort triggered a rescan")
        self.assertEqual(len(self._ids(dlg)), 2)
        self.assertNotIn(chosen, self._ids(dlg))
        self.assertIn("2 incomplete upload(s)", dlg._info.text())

    def test_an_upload_that_would_not_abort_stays_listed(self):
        dlg, model = self._dialog()
        model.refuse = {"u2"}
        dlg._table.selectAll()
        with patch("ui.dialogs.incomplete_uploads.QMessageBox.question",
                   return_value=QMessageBox.StandardButton.Yes), \
                patch("ui.dialogs.incomplete_uploads.QMessageBox.warning") \
                as warned:
            dlg._abort_selected()
            self._settle(dlg)
        self.assertEqual(self._ids(dlg), ["u2"])
        self.assertEqual(model.scans, [""])
        warned.assert_called_once()

    def test_refresh_still_scans(self):
        dlg, model = self._dialog()
        dlg._reload()
        self._settle(dlg)
        self.assertEqual(model.scans, ["", ""])


class _Body:
    def __init__(self, data):
        self._data = data

    def read(self):
        return self._data


class _InventoryClient:
    """Enough of S3 for an inventory destination: a delimited listing, HEAD
    and GET, each call recorded."""

    def __init__(self, objects):
        self.objects = dict(objects)
        self.listings = []
        self.heads = []
        self.flight = _InFlight()

    def get_paginator(self, _name):
        client = self

        class _Pages:
            def paginate(self, **kwargs):
                client.listings.append(kwargs)
                prefix = kwargs["Prefix"]
                delimiter = kwargs.get("Delimiter") or ""
                keys = [k for (_b, k) in client.objects if k.startswith(prefix)]
                if not delimiter:
                    return [{"Contents": [{"Key": k} for k in keys]}]
                folders = sorted({
                    prefix + k[len(prefix):].split(delimiter)[0] + delimiter
                    for k in keys if delimiter in k[len(prefix):]})
                return [{"CommonPrefixes": [{"Prefix": f} for f in folders]}]
        return _Pages()

    def head_object(self, Bucket, Key, **_kw):
        self.heads.append(Key)
        if (Bucket, Key) not in self.objects:
            raise _client_error("404", "HeadObject")
        return {}

    def get_object(self, Bucket, Key, **_kw):
        if Key.endswith("manifest.json"):
            return {"Body": _Body(self.objects[(Bucket, Key)])}
        with self.flight:
            return {"Body": _Body(self.objects[(Bucket, Key)])}


class InventoryLookupTests(unittest.TestCase):
    """The latest report is found by its folder, not by every key."""

    CONFIG = {"id": "daily", "destination_bucket": "reports",
              "destination_prefix": "inv"}
    BASE = "inv/src/daily/"

    def _model(self, objects):
        model = make_model(bucket="src")
        model._client = _InventoryClient(objects)
        return model

    def _delivered(self, *stamps, extra=()):
        objects = {("reports", f"{self.BASE}{stamp}/manifest.json"): b"{}"
                   for stamp in stamps}
        objects.update({("reports", key): b"" for key in extra})
        return objects

    def test_one_delimited_listing_and_the_greatest_date_folder(self):
        model = self._model(self._delivered(
            "2026-10-20T01-00Z", "2026-10-27T01-00Z", "2026-09-01T01-00Z",
            extra=[f"{self.BASE}hive/dt=2026-10-27-01-00/symlink.txt",
                   f"{self.BASE}data/part-0001.csv.gz",
                   f"{self.BASE}2026-10-27T01-00Z/manifest.checksum"]))
        key = model.find_latest_inventory(self.CONFIG)
        self.assertEqual(key, f"{self.BASE}2026-10-27T01-00Z/manifest.json")
        self.assertEqual(model._client.listings, [
            {"Bucket": "reports", "Prefix": self.BASE, "Delimiter": "/"}])
        self.assertEqual(model._client.heads, [key])

    def test_a_folder_without_its_manifest_yet_is_passed_over(self):
        objects = self._delivered("2026-10-20T01-00Z")
        objects[("reports", f"{self.BASE}2026-10-27T01-00Z/part.tmp")] = b""
        model = self._model(objects)
        self.assertEqual(model.find_latest_inventory(self.CONFIG),
                         f"{self.BASE}2026-10-20T01-00Z/manifest.json")

    def test_nothing_delivered_and_a_refused_head(self):
        self.assertEqual(
            self._model({}).find_latest_inventory(self.CONFIG), "")
        model = self._model(self._delivered("2026-10-20T01-00Z"))
        model._client.head_object = Mock(
            side_effect=_client_error("AccessDenied", "HeadObject"))
        with self.assertRaises(botocore.exceptions.ClientError):
            model.find_latest_inventory(self.CONFIG)

    def _report(self, files):
        manifest = json.dumps({
            "fileFormat": "CSV", "fileSchema": "Bucket, Key",
            "files": [{"key": f"d/{i}.csv.gz"} for i in range(files)]})
        objects = {("reports", "m/manifest.json"): manifest.encode()}
        for i in range(files):
            objects[("reports", f"d/{i}.csv.gz")] = gzip.compress(
                f'"src","key-{i:03d}"\n'.encode())
        return self._model(objects)

    def test_data_files_are_fetched_four_at_a_time_in_manifest_order(self):
        model = self._report(16)
        logged = []
        report = model.load_inventory("reports", "m/manifest.json",
                                      log_fn=logged.append)
        self.assertEqual([row["Key"] for row in report["rows"]],
                         [f"key-{i:03d}" for i in range(16)])
        self.assertGreater(model._client.flight.peak, 1)
        self.assertLessEqual(model._client.flight.peak, 4)
        self.assertEqual(model.INVENTORY_FETCH_WORKERS, 4)
        self.assertEqual(len(logged), 16)

    def test_a_cancelled_load_stops_and_a_failed_file_fails_it(self):
        model = self._report(40)
        cancel = threading.Event()
        threading.Timer(0.03, cancel.set).start()
        with self.assertRaises(TransferCancelled):
            model.load_inventory("reports", "m/manifest.json",
                                 cancel_event=cancel)
        self.assertLess(model._client.flight.total, 40)
        broken = self._report(6)
        del broken._client.objects[("reports", "d/3.csv.gz")]
        with self.assertRaises(KeyError):
            broken.load_inventory("reports", "m/manifest.json")


def _listing(count, prefix="p/"):
    return [{"Contents": [
        {"Key": f"{prefix}f{i:04d}.bin", "Size": 10 + i, "ETag": f'"e{i}"',
         "StorageClass": "GLACIER" if i % 2 else None,
         "LastModified": _dt(1)} for i in range(count)]}]


class _CountingClient(FakeS3Client):
    def listings(self):
        return sum(1 for name, kw in self.calls
                   if name == "get_paginator"
                   and kw["name"] == "list_objects_v2")


class SharedScanTests(unittest.TestCase):
    """One walk of a prefix feeds Usage, the size explorer and the
    duplicate finder."""

    def setUp(self):
        object_admin.ObjectAdminMixin.forget_shared_scans()
        self.addCleanup(object_admin.ObjectAdminMixin.forget_shared_scans)

    def _model(self, pages=None, bucket="bkt"):
        model = make_model(bucket=bucket)
        model._client = _CountingClient(
            list_pages=_listing(4) if pages is None else pages)
        return model

    def test_scan_yields_key_size_class_etag_and_time(self):
        model = self._model([{"Contents": [
            {"Key": "p/a", "Size": 5, "ETag": '"abc"', "LastModified": _dt(2)},
            {"Key": "p/dir/", "Size": 0, "ETag": '""', "LastModified": _dt(2),
             "StorageClass": "STANDARD_IA"}]}])
        self.assertEqual(list(model.scan_prefix("p/")), [
            ("p/a", 5, "STANDARD", "abc", _dt(2)),
            ("p/dir/", 0, "STANDARD_IA", "", _dt(2))])

    def test_a_bound_bucket_is_not_probed_again(self):
        model = self._model()
        with patch.object(type(model), "_try_bind_bucket",
                          side_effect=AssertionError("probed")) as bind:
            rows = list(model.scan_prefix("p/"))
            also = list(model.scan_prefix("p/", bucket_name="bkt"))
            shared = list(model.shared_prefix_scan("p/", consumer="usage"))
        self.assertEqual(len(rows), 4)
        self.assertEqual(rows, also)
        self.assertEqual(rows, shared)
        bind.assert_not_called()

    def test_a_bucket_named_from_outside_is_bound_first(self):
        model = self._model(bucket="")
        client = model._client
        model._client = None
        with patch.object(type(model), "_try_bind_bucket",
                          return_value=(client, "", "", False)) as bind:
            rows = list(model.scan_prefix("p/", bucket_name="other"))
        self.assertEqual(len(rows), 4)
        bind.assert_called_once_with("other")

    def test_a_region_error_is_retried_once_after_rebinding(self):
        model = self._model()
        good = model._client

        class _Wrong:
            def get_paginator(self, _name):
                raise _client_error("PermanentRedirect")

        model._client = _Wrong()

        def _rebind(log_fn=None):
            model._client = good

        with patch.object(type(model), "_is_region_error",
                          return_value=True), \
                patch.object(type(model), "rebind_bucket",
                             side_effect=_rebind) as rebind:
            rows = list(model.scan_prefix("p/"))
        self.assertEqual(len(rows), 4)
        rebind.assert_called_once()

    def test_scanning_needs_a_bucket(self):
        with self.assertRaises(ValueError):
            list(make_model(bucket="").scan_prefix("p/"))
        with self.assertRaises(ValueError):
            list(make_model(bucket="").shared_prefix_scan("", consumer="x"))

    def test_the_second_tool_is_answered_without_a_listing(self):
        model = self._model()
        usage = list(model.shared_prefix_scan("p/", consumer="usage"))
        clone = self._model()
        explorer = list(clone.shared_prefix_scan(
            "p/", consumer="size explorer"))
        digests = clone.list_object_digests("p/", shared_as="duplicates")
        self.assertEqual(model._client.listings(), 1)
        self.assertEqual(clone._client.listings(), 0)
        self.assertEqual(explorer, usage)
        self.assertEqual(digests, [(k, s, e, m) for k, s, _c, e, m in usage])

    def test_the_same_tool_asking_again_reads_the_bucket(self):
        model = self._model()
        list(model.shared_prefix_scan("p/", consumer="usage"))
        list(model.shared_prefix_scan("p/", consumer="usage"))
        self.assertEqual(model._client.listings(), 2)
        list(model.shared_prefix_scan("p/", consumer="size explorer"))
        list(model.shared_prefix_scan("p/", consumer="size explorer"))
        self.assertEqual(model._client.listings(), 3)

    def test_a_scan_answers_for_a_prefix_inside_it(self):
        model = self._model([{"Contents": [
            {"Key": "p/a/1", "Size": 1}, {"Key": "p/b/2", "Size": 2}]}])
        list(model.shared_prefix_scan("p/", consumer="usage"))
        inner = list(model.shared_prefix_scan("p/b/", consumer="duplicates"))
        self.assertEqual([row[0] for row in inner], ["p/b/2"])
        self.assertEqual(model._client.listings(), 1)
        outer = list(model.shared_prefix_scan("", consumer="size explorer"))
        self.assertEqual(len(outer), 2)
        self.assertEqual(model._client.listings(), 2,
                         "a narrower scan answered for a wider prefix")

    def test_a_changed_stamp_another_bucket_or_key_reads_again(self):
        model = self._model()
        list(model.shared_prefix_scan("p/", consumer="usage", stamp=1))
        list(model.shared_prefix_scan("p/", consumer="duplicates", stamp=2))
        self.assertEqual(model._client.listings(), 2)
        other = self._model(bucket="elsewhere")
        list(other.shared_prefix_scan("p/", consumer="size explorer", stamp=2))
        self.assertEqual(other._client.listings(), 1)
        stranger = make_model(bucket="bkt", access_key="OTHER")
        stranger._client = _CountingClient(list_pages=_listing(4))
        list(stranger.shared_prefix_scan("p/", consumer="x", stamp=2))
        self.assertEqual(stranger._client.listings(), 1)

    def test_a_kept_scan_expires(self):
        model = self._model()
        list(model.shared_prefix_scan("p/", consumer="usage"))
        later = time.monotonic() + model.SHARED_SCAN_TTL + 1
        with patch.object(object_admin.time, "monotonic",
                          return_value=later):
            list(model.shared_prefix_scan("p/", consumer="duplicates"))
        self.assertEqual(model._client.listings(), 2)

    def test_the_timer_drops_the_rows(self):
        model = self._model()
        with patch.object(type(model), "SHARED_SCAN_TTL", 0.05):
            list(model.shared_prefix_scan("p/", consumer="usage"))
            self.assertIn("entry", object_admin._SHARED_SCAN)
            deadline = time.monotonic() + 5
            while "entry" in object_admin._SHARED_SCAN \
                    and time.monotonic() < deadline:
                time.sleep(0.01)
        self.assertNotIn("entry", object_admin._SHARED_SCAN)

    def test_a_scan_too_large_or_unfinished_is_not_kept(self):
        model = self._model()
        with patch.object(type(model), "SHARED_SCAN_MAX_ROWS", 3):
            self.assertEqual(
                len(list(model.shared_prefix_scan("p/", consumer="usage"))), 4)
        self.assertNotIn("entry", object_admin._SHARED_SCAN)
        half = model.shared_prefix_scan("p/", consumer="usage")
        next(half)
        half.close()
        self.assertNotIn("entry", object_admin._SHARED_SCAN)
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(TransferCancelled):
            list(model.shared_prefix_scan("p/", consumer="usage",
                                          cancel_event=cancel))
        self.assertNotIn("entry", object_admin._SHARED_SCAN)

    def test_a_kept_scan_can_still_be_cancelled(self):
        model = self._model()
        list(model.shared_prefix_scan("p/", consumer="usage"))
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(TransferCancelled):
            list(model.shared_prefix_scan("p/", consumer="duplicates",
                                          cancel_event=cancel))

    def test_progress_counts_objects_and_bytes(self):
        model = self._model(_listing(5))
        seen = []
        with patch.object(type(model), "SCAN_PROGRESS_EVERY", 2):
            list(model.shared_prefix_scan(
                "p/", consumer="usage",
                progress_cb=lambda count, size: seen.append((count, size))))
        self.assertEqual(seen, [(2, 21), (4, 46), (5, 60)])

    def test_a_plain_digest_listing_never_takes_a_kept_scan(self):
        """Sync and compare plan from list_object_digests: always fresh."""
        model = self._model()
        list(model.shared_prefix_scan("p/", consumer="usage"))
        rows = model.list_object_digests("p/")
        self.assertEqual(len(rows), 4)
        self.assertEqual(model._client.listings(), 2)
        self.assertEqual(
            object_admin._SHARED_SCAN["entry"]["consumers"], {"usage"})


class _ScanModel:
    """A model that answers shared_prefix_scan from a list."""

    bucket = "bkt"
    profile_endpoint_url = "http://s3.test"

    def __init__(self, rows, gate=None):
        self.rows = list(rows)
        self.gate = gate
        self.requests = []

    def clone_for_worker(self):
        return self

    def is_aws_endpoint(self):
        return False

    def shared_prefix_scan(self, prefix="", *, consumer, bucket_name=None,
                           stamp=None, cancel_event=None, progress_cb=None,
                           log_fn=None):
        self.requests.append({"prefix": prefix, "consumer": consumer,
                              "bucket": bucket_name, "stamp": stamp})
        count = size = 0
        for row in self.rows:
            if self.gate is not None:
                self.gate.wait(5)
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            count += 1
            size += row[1]
            if progress_cb is not None:
                progress_cb(count, size)
            yield row


ROWS = [("p/a.txt", 100, "STANDARD", "e1", None),
        ("p/sub/b.mp4", 300, "GLACIER", "e2", None),
        ("p/sub/", 0, "STANDARD", "", None)]


class UsageWorkerScanTests(unittest.TestCase):
    """Usage reads through the shared scan, reports progress, stops."""

    def _run(self, worker):
        finished, progress = [], []
        worker.finished.connect(lambda *args: finished.append(args))
        worker.progress.connect(lambda *args: progress.append(args))
        worker.run()
        return finished, progress

    def test_it_totals_from_the_shared_scan_and_reports_progress(self):
        model = _ScanModel(ROWS)
        worker = UsageWorker(model, "bkt", "p/", stamp=7)
        finished, progress = self._run(worker)
        self.assertEqual(model.requests, [{
            "prefix": "p/", "consumer": "usage", "bucket": "bkt", "stamp": 7}])
        [(bucket, prefix, result)] = finished
        self.assertEqual((bucket, prefix), ("bkt", "p/"))
        self.assertEqual(result["total"], 400)
        self.assertEqual(result["count"], 2, "the placeholder was counted")
        self.assertEqual(result["by_class"],
                         {"STANDARD": 100, "GLACIER": 300})
        self.assertEqual(result["by_top"], {"sub": 300, "(files)": 100})
        self.assertEqual(progress[-1], (3, 400))

    def test_a_cancelled_scan_ends_as_cancelled(self):
        cancel = threading.Event()
        cancel.set()
        worker = UsageWorker(_ScanModel(ROWS), "bkt", "p/",
                             cancel_event=cancel)
        finished, _progress = self._run(worker)
        self.assertIsInstance(finished[0][2], TransferCancelled)


class UsageDialogCancelTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self):
        dlg = BucketUsageDialog("bkt", "p/")
        self.addCleanup(dlg.close)
        return dlg

    def test_cancel_is_offered_only_while_calculating(self):
        dlg = self._dialog()
        self.assertFalse(dlg.cancel_btn.isEnabled())
        dlg.set_calculating("bkt", "p/")
        self.assertTrue(dlg.cancel_btn.isEnabled())
        dlg.set_result("bkt", "p/", 10, {}, {})
        self.assertFalse(dlg.cancel_btn.isEnabled())
        dlg.set_calculating("bkt", "p/")
        dlg.set_error("bkt", "p/", RuntimeError("denied"))
        self.assertFalse(dlg.cancel_btn.isEnabled())

    def test_progress_is_shown_and_cancel_is_announced(self):
        dlg = self._dialog()
        dlg.set_calculating("bkt", "p/")
        dlg.set_progress(2000, 4096)
        self.assertIn("2000 object(s) so far", dlg.total_lbl.text())
        self.assertIn("4.0 KB", dlg.total_lbl.text())
        asked = []
        dlg.cancel_requested.connect(lambda: asked.append(True))
        dlg.cancel_btn.click()
        self.assertEqual(asked, [True])
        self.assertIn("Cancelling", dlg.total_lbl.text())
        dlg.set_progress(3000, 8192)
        self.assertIn("Cancelling", dlg.total_lbl.text(),
                      "a late progress report undid the cancel notice")
        dlg.set_cancelled("bkt", "p/")
        self.assertIn("cancelled", dlg.total_lbl.text())
        self.assertIn("cancelled", dlg.top_groups.text())

    def test_a_result_is_not_overwritten_by_late_progress(self):
        dlg = self._dialog()
        dlg.set_calculating("bkt", "p/")
        dlg.set_result("bkt", "p/", 10, {}, {}, count=1)
        dlg.set_progress(5, 50)
        self.assertIn("10.0 B", dlg.total_lbl.text())


class _UsageWindow(UsageMixin, QWidget):
    """The window as request_bucket_usage needs it."""

    def __init__(self, model):
        super().__init__()
        self.data_model = model
        self._closing = False
        self._bucket_usage_dialog = None
        self._bucket_usage_thread = None
        self._bucket_usage_worker = None
        self._listing_cache_generation = 41
        self.btnBucketUsage = QPushButton(self)
        self.messages = []

    def _transfer_origin(self):
        return {}

    def statusBar(self):
        return types.SimpleNamespace(
            showMessage=lambda text, *_a: self.messages.append(text))

    def _usage_target_from_selection(self):
        return "bkt", "p/"


class UsageWindowTests(unittest.TestCase):
    """The window's Usage can be watched and stopped."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _window(self, model):
        win = _UsageWindow(model)

        def _close():
            win.cancel_bucket_usage()
            if model.gate is not None:
                model.gate.set()
            _pump(self._app, lambda: win._bucket_usage_thread is None)
            if win._bucket_usage_dialog is not None:
                win._bucket_usage_dialog.close()
            win.close()
        self.addCleanup(_close)
        return win

    def test_a_run_reports_progress_and_its_result(self):
        model = _ScanModel(ROWS, gate=threading.Event())
        win = self._window(model)
        with patch.object(BucketUsageDialog, "set_progress") as progress:
            win.request_bucket_usage()
            self.assertTrue(win._bucket_usage_dialog.cancel_btn.isEnabled())
            model.gate.set()
            self.assertTrue(_pump(
                self._app, lambda: win._bucket_usage_thread is None))
        self.assertEqual(model.requests[0]["stamp"], 41)
        self.assertEqual(model.requests[0]["consumer"], "usage")
        self.assertEqual(progress.call_args.args, (3, 400))
        self.assertIn("400.0 B", win._bucket_usage_dialog.total_lbl.text())
        self.assertIn("Usage calculated", win.messages)
        self.assertIsNone(win._bucket_usage_cancel)

    def test_cancel_stops_the_scan(self):
        model = _ScanModel(ROWS, gate=threading.Event())
        win = self._window(model)
        win.request_bucket_usage()
        win._bucket_usage_dialog.cancel_btn.click()
        model.gate.set()
        self.assertTrue(_pump(
            self._app, lambda: win._bucket_usage_thread is None))
        self.assertIn("Usage cancelled", win.messages)
        self.assertIn("cancelled", win._bucket_usage_dialog.total_lbl.text())
        self.assertTrue(win.btnBucketUsage.isEnabled())

    def test_the_stamp_follows_the_listing_cache(self):
        win = self._window(_ScanModel([]))
        self.assertEqual(win.prefix_scan_stamp(), 41)
        win._listing_cache_generation += 1
        self.assertEqual(win.prefix_scan_stamp(), 42)


class SizeExplorerScanTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_it_scans_through_the_shared_scan(self):
        model = _ScanModel(ROWS)
        mw = types.SimpleNamespace(prefix_scan_stamp=lambda: 9)
        dlg = SizeExplorerDialog(None, mw, model, "p/")
        self.addCleanup(dlg.close)
        _pump(self._app, lambda: dlg._thread is None)
        self.assertEqual(model.requests, [{
            "prefix": "p/", "consumer": "size explorer", "bucket": "bkt",
            "stamp": 9}])
        self.assertEqual(dlg.current_node()["size"], 400)
        self.assertEqual(dlg.current_node()["count"], 2)
        dlg._scan()
        _pump(self._app, lambda: dlg._thread is None)
        self.assertEqual([r["consumer"] for r in model.requests],
                         ["size explorer", "size explorer"])


class _DigestScanModel:
    bucket = "bkt"

    def __init__(self):
        self.requests = []

    def clone_for_worker(self):
        return self

    def list_object_digests(self, prefix="", cancel_event=None, log_fn=None,
                            shared_as="", stamp=None):
        self.requests.append((prefix, shared_as, stamp))
        return [("p/a", 2 * 1024 * 1024, "e1", None),
                ("p/b", 2 * 1024 * 1024, "e1", None)]


class _Fingerprints:
    def __init__(self, answers):
        self.answers = answers
        self.flight = _InFlight()

    def object_fingerprint(self, key):
        with self.flight:
            answer = self.answers[key]
            if isinstance(answer, Exception):
                raise answer
            return answer


class DuplicateFinderScanTests(unittest.TestCase):
    """The finder shares the scan and confirms in parallel."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_a_scan_asks_for_the_shared_listing(self):
        model = _DigestScanModel()
        mw = types.SimpleNamespace(is_read_only=lambda: False,
                                   prefix_scan_stamp=lambda: 3)
        dlg = DuplicateFinderDialog(None, mw, model, "p/")
        self.addCleanup(dlg.close)
        dlg._scan()
        _pump(self._app, lambda: dlg._thread is None)
        self.assertEqual(model.requests, [("p/", "duplicates", 3)])
        self.assertEqual(len(dlg._groups), 1)

    def _groups(self, count, members=3):
        return [{"size": 5, "members": [(f"g{g}/m{m}", None)
                                        for m in range(members)]}
                for g in range(count)]

    def test_members_are_fingerprinted_in_parallel_in_order(self):
        groups = self._groups(12)
        answers = {}
        for g, group in enumerate(groups):
            for key, _m in group["members"]:
                # Even groups are true copies; odd ones differ throughout.
                answers[key] = ("full",
                                f"CRC32:{g}" if g % 2 == 0 else f"CRC32:{key}")
        model = _Fingerprints(answers)
        verdicts = DuplicateFinderDialog.confirm_groups(model, groups)
        self.assertEqual(
            verdicts, ["same" if g % 2 == 0 else "different"
                       for g in range(12)])
        self.assertEqual(model.flight.total, 36)
        self.assertGreater(model.flight.peak, 1)
        self.assertLessEqual(model.flight.peak,
                             DuplicateFinderDialog.CONFIRM_WORKERS)
        self.assertTrue(8 <= DuplicateFinderDialog.CONFIRM_WORKERS <= 16)

    def test_an_unreadable_member_is_unknown_not_a_failure(self):
        groups = self._groups(2, members=2)
        answers = {"g0/m0": ("full", "MD5:x"), "g0/m1": RuntimeError("gone"),
                   "g1/m0": ("full", "MD5:y"), "g1/m1": ("full", "MD5:y")}
        verdicts = DuplicateFinderDialog.confirm_groups(
            _Fingerprints(answers), groups)
        self.assertEqual(verdicts, ["unknown", "same"])

    def test_a_cancelled_confirmation_stops(self):
        groups = self._groups(30)
        model = _Fingerprints({key: ("full", "MD5:x")
                               for group in groups
                               for key, _m in group["members"]})
        cancel = threading.Event()
        threading.Timer(0.03, cancel.set).start()
        with self.assertRaises(TransferCancelled):
            DuplicateFinderDialog.confirm_groups(model, groups,
                                                 cancel_event=cancel)
        self.assertLess(model.flight.total, 90)
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(TransferCancelled):
            DuplicateFinderDialog.confirm_groups(model, groups,
                                                 cancel_event=cancel)


class CompareCheckPoolTests(unittest.TestCase):
    """The per-pair content checks run side by side."""

    def _trees(self, count):
        left = {f"f{i:03d}": (10, 0.0, "a" * 32) for i in range(count)}
        right = {f"f{i:03d}": (10, 999.0, "b" * 32) for i in range(count)}
        return left, right

    def test_checks_run_in_parallel_and_land_on_their_own_rows(self):
        left, right = self._trees(40)
        flight = _InFlight(hold=0.01)

        def check(rel, _here, _there):
            with flight:
                number = int(rel[1:])
                return (True, False, None)[number % 3]

        rows = build_compare_plan(left, right, content_check=check,
                                  check_workers=8)
        self.assertEqual([row["rel"] for row in rows], sorted(left))
        self.assertEqual(
            [row["status"] for row in rows],
            [("same", "differs", "unverified")[i % 3] for i in range(40)])
        self.assertGreater(flight.peak, 1)
        self.assertLessEqual(flight.peak, 8)

    def test_one_worker_is_the_old_order(self):
        left, right = self._trees(5)
        left["only"] = (1, 0.0)
        left["zero"], right["zero"] = (0, 0.0), (0, 500.0)
        called = []

        def check(rel, _here, _there):
            called.append((rel, threading.current_thread().name))
            return False

        rows = build_compare_plan(left, right, content_check=check)
        self.assertEqual([rel for rel, _t in called], sorted(self._trees(5)[0]))
        self.assertEqual({name for _rel, name in called},
                         {threading.current_thread().name})
        status = {row["rel"]: row["status"] for row in rows}
        self.assertEqual(status["only"], "only_left")
        self.assertEqual(status["zero"], "same")
        self.assertEqual(status["f000"], "differs")

    def test_a_cancel_inside_a_check_stops_the_rest(self):
        left, right = self._trees(200)
        started = []

        def check(rel, _here, _there):
            started.append(rel)
            time.sleep(0.005)
            raise TransferCancelled("cancelled")

        with self.assertRaises(TransferCancelled):
            build_compare_plan(left, right, content_check=check,
                               check_workers=4)
        self.assertLess(len(started), 200)

    def test_pairs_the_listing_settles_are_not_checked(self):
        calls = []
        rows = build_compare_plan(
            {"same": (5, 0.0, "a" * 32), "close": (5, 1.0)},
            {"same": (5, 900.0, "a" * 32), "close": (5, 1.5)},
            content_check=lambda *args: calls.append(args), check_workers=8)
        self.assertEqual(calls, [])
        self.assertEqual({row["status"] for row in rows}, {"same"})


class _SideModel:
    """One side of a compare; both must be listing before either answers."""

    def __init__(self, barrier, tree=None, fail=None):
        self.barrier = barrier
        self.tree = tree or {}
        self.fail = fail
        self.cancelled = None

    def list_tree(self, prefix, cancel_event=None, with_etag=False):
        self.barrier.wait(5)
        if self.fail:
            raise self.fail
        if cancel_event is not None:
            self.cancelled = cancel_event.wait(2)
        return dict(self.tree)


class CompareSidesTests(unittest.TestCase):
    """Neither side of a compare or a sync preview waits on the other."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_both_sides_of_a_compare_are_read_at_once(self):
        barrier = threading.Barrier(2)
        left = _SideModel(barrier, {"a": (1, 0.0, "x")})
        right = _SideModel(barrier, {"b": (2, 0.0, "y")})
        cancel = threading.Event()
        threading.Timer(0.05, cancel.set).start()
        trees = PaneCompareDialog.read_sides(
            (("remote", "l", ""), ("remote", "r", "")), (left, right), cancel)
        # A serial read would have broken the barrier instead.
        self.assertEqual(trees, [{"a": (1, 0.0, "x")}, {"b": (2, 0.0, "y")}])

    def test_a_failed_side_stops_the_other_and_is_what_is_raised(self):
        barrier = threading.Barrier(2)
        left = _SideModel(barrier, fail=RuntimeError("AccessDenied"))
        right = _SideModel(barrier)
        cancel = threading.Event()
        with self.assertRaises(RuntimeError) as caught:
            PaneCompareDialog.read_sides(
                (("remote", "l", ""), ("remote", "r", "")), (left, right),
                cancel)
        self.assertIn("AccessDenied", str(caught.exception))
        self.assertTrue(right.cancelled, "the other listing was left running")

    def test_a_local_side_is_read_beside_the_remote_one(self):
        barrier = threading.Barrier(2)
        remote = _SideModel(barrier, {"a": (1, 0.0, "x")})

        def _local(root, **_kw):
            barrier.wait(5)
            return {"a": (1, 0.0)}

        cancel = threading.Event()
        cancel.set()
        with patch.object(compare_module, "scan_local_tree", _local):
            trees = PaneCompareDialog.read_sides(
                (("local", "/x"), ("remote", "r", "")), (None, remote), cancel)
        self.assertEqual(trees[0], {"a": (1, 0.0)})

    def test_a_sync_preview_reads_both_sides_at_once(self):
        barrier = threading.Barrier(2)

        class _Remote:
            bucket = "b"

            def clone_for_worker(self):
                return self

            def list_tree(self, prefix="", cancel_event=None, log_fn=None,
                          with_etag=False):
                barrier.wait(5)
                return {"only-remote.txt": (3, 0.0)}

        def _local(root, **_kw):
            barrier.wait(5)
            return {"only-local.txt": (4, 0.0)}

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        mw = _FakeMainWindow()
        dlg = SyncDialog(None, mw, _Remote(), "pre/")
        self.addCleanup(dlg.close)
        dlg._local.setText(tmp.name)
        with patch.object(compare_module, "scan_local_tree", _local):
            dlg._preview()
            self.assertTrue(_pump(self._app, lambda: dlg._thread is None))
        self.assertNotIn("failed", dlg._info.text().lower())
        self.assertEqual(len(dlg._actions), 2)


if __name__ == "__main__":
    unittest.main()
