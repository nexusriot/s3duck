"""The plan's switches, meter and content checks where a user meets them."""

import hashlib
import os
import tempfile
import types
import unittest
from core.request_meter import (
    RequestMeter, merge_counts, predict_plan_requests,
)
from core.sync_plan import build_sync_plan, make_sync_check
from core.transfer_settings import (
    apply_transfer_settings, read_switches, read_transfer_settings,
)
from model import Model
from s3.common import _CopySourceReader
from tests.support import (
    _FakeMainWindow, _FakeSyncModel, _StubModel, _StubWindowCase,
    _ensure_qapp, _pump, make_model,
)
from ui.dialogs.compare import SyncDialog
from ui.dialogs.history import TransferHistoryDialog
from ui.dialogs.transfer_settings import TransferSettingsDialog
from ui.widgets.queue_panel import TransferQueuePanel, _QEntry
from unittest.mock import Mock, patch


def _md5(data):
    return hashlib.md5(data).hexdigest()


class CopySourceReaderTests(unittest.TestCase):

    def test_everything_is_never_asked_for_by_a_negative_size(self):
        body = Mock(read=Mock(return_value=b"x"))
        reader = _CopySourceReader(body)
        for size in ((), (-1,), (None,)):
            reader.read(*size)
            self.assertEqual(body.read.call_args.args, ())
        reader.read(5)
        self.assertEqual(body.read.call_args.args, (5,))


class SwitchTests(unittest.TestCase):
    """Reachable, stored and applied."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_defaults_change_nothing(self):
        model = make_model()
        before = (model.store_mtime_metadata, model.adaptive_throttle,
                  model.parallel_walk, model.preserve_copy_encryption,
                  model.folder_markers)
        apply_transfer_settings(
            model, read_transfer_settings(lambda key, default=None: default))
        self.assertEqual(before, (False, False, False, True, "all"))
        self.assertEqual(
            before, (model.store_mtime_metadata, model.adaptive_throttle,
                     model.parallel_walk, model.preserve_copy_encryption,
                     model.folder_markers))

    def test_copy_encryption_is_kept_per_profile(self):
        stored = {"preserve_copy_encryption/work": "false"}
        self.assertFalse(read_switches(
            stored.get, "work")["preserve_copy_encryption"])
        self.assertTrue(read_switches(
            stored.get, "home")["preserve_copy_encryption"])

    def test_the_dialog_round_trips_and_reaches_a_clone(self):
        values = {"store_mtime_metadata": True, "adaptive_throttle": True,
                  "parallel_walk": True, "folder_markers": "empty",
                  "preserve_copy_encryption": False}
        dlg = TransferSettingsDialog(
            None, concurrency=4, max_concurrency=16, storage_classes=("",),
            sse_modes=Model.SSE_MODES, switches=values)
        self.addCleanup(dlg.close)
        self.assertEqual(dlg.switches(), values)
        model = make_model()
        apply_transfer_settings(model, {"switches": dlg.switches()})
        clone = model.clone_for_worker()
        self.assertTrue(clone.store_mtime_metadata)
        self.assertTrue(clone.adaptive_throttle)
        self.assertTrue(clone.parallel_walk)
        self.assertFalse(clone.preserve_copy_encryption)
        self.assertEqual(clone.folder_markers, "empty")


class JobMeterTests(unittest.TestCase):
    """Two jobs on one shared client are counted apart."""

    def _model(self):
        model = Model("http://127.0.0.1:1", "us-east-1", "k", "s", "b",
                      False, True, retries=0, timeout=1)
        model.client.meta.events.register(
            "before-send.s3", lambda **_kw: types.SimpleNamespace(
                status_code=200, headers={}, content=b"", text="",
                raw=None))
        return model

    def test_each_job_counts_its_own(self):
        model = self._model()
        jobs = []
        for sent in (1, 3):
            clone = model.clone_for_worker()
            clone.job_meter = RequestMeter()
            jobs.append(clone)
            for _ in range(sent):
                clone.client.head_object(Bucket="b", Key="k")
        self.assertEqual([j.job_meter.snapshot() for j in jobs],
                         [{"HeadObject": 1}, {"HeadObject": 3}])
        self.assertEqual(model.request_meter.snapshot(), {"HeadObject": 4})

    def test_the_view_shares_the_connection_pool(self):
        model = self._model()
        clone = model.clone_for_worker()
        clone.job_meter = RequestMeter()
        self.assertIsNot(clone.client, model.client)
        self.assertIs(clone.client._endpoint.http_session,
                      model.client._endpoint.http_session)
        self.assertIs(clone.client, clone.client)

    def test_a_clone_of_the_job_model_still_counts(self):
        model = self._model()
        job = model.clone_for_worker()
        job.job_meter = RequestMeter()
        job.clone_for_worker().client.head_object(Bucket="b", Key="k")
        self.assertEqual(job.job_meter.snapshot(), {"HeadObject": 1})

    def test_a_plan_is_priced_by_part(self):
        mib = 1024 * 1024
        counts = predict_plan_requests(
            [{"action": "upload", "size": 10},
             {"action": "upload", "size": 20 * mib},
             {"action": "delete_remote", "size": 1},
             {"action": "skip", "size": 5}], 16 * mib, 8 * mib)
        self.assertEqual(counts, {
            "PutObject": 1, "CreateMultipartUpload": 1, "UploadPart": 3,
            "CompleteMultipartUpload": 1, "DeleteObjects": 1})
        self.assertEqual(merge_counts({"a": 1}, {"a": 2, "b": 1}),
                         {"a": 3, "b": 1})


class RequestsShownTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_the_queue_row_shows_what_the_job_sent(self):
        panel = TransferQueuePanel()
        self.addCleanup(panel.close)
        entry = _QEntry(1, "upload", [("k", "/f")], label="Upload 1 item(s)")
        panel.add_entry(entry)
        entry.status, entry.requests_text = "done", "1 PUT/COPY/POST"
        panel.update_status(entry)
        self.assertEqual(panel.wait_reason(1), "1 PUT/COPY/POST")

    def test_history_has_the_column_and_old_records_still_show(self):
        dlg = TransferHistoryDialog(None, _FakeMainWindow(), [
            {"when": "w", "label": "Upload", "requests": "2 LIST"},
            {"when": "w", "label": "Old"}])
        self.addCleanup(dlg.close)
        self.assertEqual(dlg._table.item(0, 5).text(), "2 LIST")
        self.assertEqual(dlg._table.item(1, 5).text(), "")


class ContentCheckTests(unittest.TestCase):
    """Sync decisions on a real file."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name
        self.path = os.path.join(self.root, "f.txt")
        with open(self.path, "wb") as handle:
            handle.write(b"hello")
        os.utime(self.path, (1000, 1000))

    def _plan(self, body, mtime, memo=None, **kw):
        remote = {"f.txt": (5, mtime, _md5(body))}
        model = types.SimpleNamespace(
            bucket="b", client=types.SimpleNamespace(
                head_object=lambda **_kw: {"ETag": _md5(body)}))
        return build_sync_plan(
            {"f.txt": (5, 1000.0)}, remote, direction="download",
            content_check=make_sync_check(self.root, model, "p/", memo=memo),
            **kw)[0]

    def test_a_download_after_an_upload_fetches_nothing(self):
        self.assertEqual(self._plan(b"hello", 9000.0)["action"], "skip")
        self.assertEqual(self._plan(b"world", 9000.0)["action"], "download")

    def test_the_memo_reads_a_file_once_until_it_changes(self):
        memo = {}
        with patch("core.sync_plan.file_matches_etag",
                   return_value=True) as read:
            self._plan(b"hello", 9000.0, memo)
            self._plan(b"hello", 9000.0, memo)
            self.assertEqual(read.call_count, 1)
            os.utime(self.path, (2000, 2000))
            self._plan(b"hello", 9000.0, memo)
            self.assertEqual(read.call_count, 2)

    def _preview(self, checksum):
        model = _FakeSyncModel({"f.txt": (5, 1000.0, _md5(b"world"))})
        model.client = types.SimpleNamespace(
            head_object=lambda **_kw: {"ETag": _md5(b"world")})
        dlg = SyncDialog(None, _FakeMainWindow(), model, "")
        self.addCleanup(dlg.close)
        dlg._local.setText(self.root)
        dlg._checksum.setChecked(checksum)
        dlg._preview()
        self.assertTrue(_pump(self._app, lambda: dlg._thread is None))
        return dlg

    def test_checksum_mode_sees_what_size_and_time_cannot(self):
        self.assertEqual(self._preview(False)._actions[0]["action"], "skip")
        dlg = self._preview(True)
        self.assertEqual(dlg._actions[0]["action"], "upload")
        self.assertEqual(dlg._actions[0]["reason"], "content differs")

    def test_switching_the_mode_drops_the_reviewed_plan(self):
        dlg = self._preview(True)
        dlg._checksum.setChecked(False)
        self.assertEqual(dlg._actions, [])


class OpenOnRememberedBindingTests(unittest.TestCase):
    """A bucket that opened before costs one LIST to open."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_adopting_sends_nothing_and_an_unknown_bucket_is_refused(self):
        model = make_model(bucket="")
        before = (model.bucket, model.endpoint_url)
        self.assertFalse(model.adopt_cached_binding("b2"))
        self.assertEqual((model.bucket, model.endpoint_url), before)
        model.binding_cache["b2"] = ("http://h:1", "eu-west-1", True)
        with patch.object(Model, "_list_one_page") as listed:
            self.assertTrue(model.adopt_cached_binding("b2"))
        listed.assert_not_called()
        self.assertEqual((model.bucket, model.endpoint_url, model.region_name,
                          model.use_path), ("b2", "http://h:1", "eu-west-1", True))

    def test_the_listing_corrects_a_wrong_remembered_region(self):
        model = make_model(bucket="")
        model.binding_cache["b2"] = (
            "https://s3.amazonaws.com", "us-east-1", True)
        model.adopt_cached_binding("b2")
        with patch.object(Model, "_can_list_bucket", return_value=True), \
             patch.object(Model, "_listing_headers", return_value={
                 "x-amz-bucket-region": "eu-west-1"}):
            model.confirm_binding({"x-amz-bucket-region": "eu-west-1"})
        self.assertEqual(model.region_name, "eu-west-1")
        self.assertEqual(model.binding_cache["b2"][1], "eu-west-1")


class OpenOnRememberedBindingWindowTests(_StubWindowCase):
    """The window's half: no probe when it can, one when it must."""

    def setUp(self):
        super().setUp()
        self.win = self._window()
        self._pump(lambda: not self.win._nav_in_flight)
        self.win.data_model.binding_cache["b2"] = ("http://h:1", "r", True)
        self.entered = []
        patcher = patch.object(
            _StubModel, "enter_bucket",
            lambda model, name: (self.entered.append(name),
                                 setattr(model, "bucket", name),
                                 setattr(model, "current_folder", "")))
        patcher.start()
        self.addCleanup(patcher.stop)

    def _settled(self):
        return (not self.win._nav_in_flight
                and not self.win.bucket_enter_active())

    def test_a_known_bucket_is_listed_without_a_probe(self):
        confirmed = []
        with patch.object(_StubModel, "confirm_binding",
                          lambda _m, headers: confirmed.append(headers)):
            self.win.enter_bucket_async("b2", target_prefix="p/")
            self.assertTrue(self._pump(self._settled))
        self.assertEqual(self.entered, [])
        self.assertEqual(len(confirmed), 1)
        self.assertEqual((self.win.data_model.bucket,
                          self.win.data_model.current_folder), ("b2", "p/"))
        self.assertEqual(self.win._unproven_bucket, "")

    def test_a_binding_that_stopped_working_is_probed_again(self):
        failures = [Exception("moved")]

        def _list(_model, _prefix, **_kw):
            if failures:
                raise failures.pop()
            return []

        with patch.object(_StubModel, "list", _list):
            self.win.enter_bucket_async("b2", target_prefix="p/")
            self.assertTrue(self._pump(
                lambda: self.entered and self._settled()))
        self.assertEqual(self.entered, ["b2"])
        self.assertEqual((self.win.data_model.bucket,
                          self.win.data_model.current_folder), ("b2", "p/"))

    def test_more_rows_do_not_make_stale_ones_fresh(self):
        self.win.enter_bucket_async("b2", target_prefix="p/")
        self.assertTrue(self._pump(self._settled))
        self.win._listing_stale_marks = {None}
        merged = dict(self.win._listing_payload, append=True, items=[])
        with patch.object(self.win.listing_cache(), "put") as put:
            self.win._on_navigation_finished(self.win._nav_seq, dict(merged, mode="bucket_items"), "")
        put.assert_not_called()
        self.assertEqual(self.win._listing_stale_marks, {None})


if __name__ == "__main__":
    unittest.main()
