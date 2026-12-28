"""The dialogs, thumbnails, the folder watch and start-up: Properties' lock state from the HEAD, requests moved off
the GUI thread, facts handed over instead of asked for again,
thumbnails for what is on screen with a disk cache, an upload watch
that lists the bucket only when it has to and reacts to local change
events, and the SDK imported after the launcher paints."""

import main_window
import os
import s3duck
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
import ui.window.watch as watch_module
from PyQt6.QtCore import (
    QBuffer, QByteArray, QIODevice, QSettings, QFileSystemWatcher,
)
from PyQt6.QtGui import QColor, QImage, QStandardItem, QStandardItemModel
from PyQt6.QtWidgets import QDialog, QDialogButtonBox, QMessageBox
from core.entries import Item
from model import FSObjectType
from properties_window import LOADING_TEXT, PropertiesWindow
from tests.support import (
    PROJECT_ROOT, _FakePropsModel, _StubModel, _ensure_qapp, _pump,
    make_main_window, make_model,
)
from ui.dialogs.compare import WatchFolderDialog
from ui.dialogs.tags import MetadataDialog, TagsDialog
from ui.widgets.thumbnails import (
    THUMB_WORKERS, ThumbnailDiskCache, ThumbnailGrid, ThumbnailLoader,
    default_thumbnail_cache_dir,
)
from ui.window.watch import (
    WATCH_FULL_RECONCILE_EVERY, remote_listing_needed, watchable_dirs,
)
from unittest.mock import patch
from utils import scan_local_tree


def _png(width=40, height=20, colour="red"):
    image = QImage(width, height, QImage.Format.Format_RGB32)
    image.fill(QColor(colour))
    data = QByteArray()
    buffer = QBuffer(data)
    buffer.open(QIODevice.OpenModeFlag.WriteOnly)
    image.save(buffer, "PNG")
    return bytes(data)


def _image(width=40, height=20, colour="red"):
    image = QImage(width, height, QImage.Format.Format_RGB32)
    image.fill(QColor(colour))
    return image


class _QtCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _pump(self, predicate, timeout=5):
        return _pump(self._app, predicate, timeout)


# Object Lock from the HEAD

class PropertiesLockFromHeadTests(_QtCase):

    def _settled(self, model, key="a/f.txt"):
        dlg = PropertiesWindow(None, settings=(model, key))
        self.addCleanup(dlg.close)
        self._pump(lambda: dlg._head_thread is None
                   and dlg._lock_thread is None
                   and dlg.objectLock.text() != LOADING_TEXT)
        return dlg

    def test_lock_headers_on_the_head_save_the_two_probes(self):
        model = _FakePropsModel(
            head={"ContentLength": 1, "ObjectLockMode": "COMPLIANCE",
                  "ObjectLockRetainUntilDate": "2030-01-01",
                  "ObjectLockLegalHoldStatus": "ON"},
            lock={"supported": True, "mode": "WRONG"})
        dlg = self._settled(model)
        self.assertEqual(model.lock_calls, [], "probed despite the headers")
        self.assertIn("COMPLIANCE until 2030-01-01", dlg.objectLock.text())
        self.assertIn("legal hold ON", dlg.objectLock.text())

    def test_one_header_alone_is_enough(self):
        model = _FakePropsModel(
            head={"ContentLength": 1, "ObjectLockLegalHoldStatus": "ON"})
        dlg = self._settled(model)
        self.assertEqual(model.lock_calls, [])
        self.assertEqual(dlg.objectLock.text(), "legal hold ON")

    def test_a_head_without_them_still_probes(self):
        """MinIO and Ceph are not known to send the headers: absence is not
        proof of no lock."""
        model = _FakePropsModel(
            head={"ContentLength": 1},
            lock={"supported": True, "mode": "GOVERNANCE",
                  "retain_until": "2027-01-01", "legal_hold": ""})
        dlg = self._settled(model)
        self.assertEqual(model.lock_calls, ["a/f.txt"])
        self.assertIn("GOVERNANCE", dlg.objectLock.text())

    def test_a_failed_head_still_probes(self):
        model = _FakePropsModel(head_error=True, size=5,
                                lock={"supported": False})
        dlg = self._settled(model)
        self.assertEqual(model.lock_calls, ["a/f.txt"])
        self.assertEqual(dlg.objectLock.text(), "—")

    def test_state_from_head(self):
        state = PropertiesWindow.lock_state_from_head
        self.assertIsNone(state({}))
        self.assertIsNone(state(None))
        self.assertIsNone(state({"ObjectLockMode": ""}))
        self.assertEqual(
            state({"ObjectLockMode": "GOVERNANCE",
                   "ObjectLockRetainUntilDate": "d"}),
            {"supported": True, "mode": "GOVERNANCE", "retain_until": "d",
             "legal_hold": ""})


# Requests off the GUI thread

class _GatedPropsModel(_FakePropsModel):
    """A HEAD that does not answer until the test lets it."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.gate = threading.Event()
        self.head_threads = []

    def object_properties(self, key):
        self.head_threads.append(threading.get_ident())
        self.gate.wait(5)
        return super().object_properties(key)


class PropertiesHeadOffThreadTests(_QtCase):

    def test_the_constructor_does_not_wait_for_the_head(self):
        model = _GatedPropsModel(
            head={"ContentLength": 7, "ETag": '"e"', "StorageClass": "GLACIER",
                  "ObjectLockMode": "GOVERNANCE"})
        self.addCleanup(model.gate.set)
        dlg = PropertiesWindow(None, settings=(model, "a/f.txt"))
        self.addCleanup(dlg.close)
        # Still out: every row the HEAD fills says so.
        for label in (dlg.size, dlg.eTag, dlg.storageClass, dlg.encryption,
                      dlg.replication, dlg.restoreStatus, dlg.objectLock):
            self.assertEqual(label.text(), LOADING_TEXT)
        # What needs no request is there at once.
        self.assertEqual(dlg.keyName.text(), "a/f.txt")
        self.assertTrue(dlg.publicUrl.text().endswith("/b/a/f.txt"))
        model.gate.set()
        self._pump(lambda: dlg._head_thread is None)
        self.assertEqual(dlg.size.text(), "7 Bytes")
        self.assertEqual(dlg.eTag.text(), "e")
        self.assertEqual(dlg.storageClass.text(), "GLACIER")
        self.assertEqual(model.size_calls, [])
        self.assertNotIn(threading.get_ident(), model.head_threads)

    def test_closing_mid_load_joins_and_starts_nothing_more(self):
        model = _GatedPropsModel(head={"ContentLength": 7})
        dlg = PropertiesWindow(None, settings=(model, "a/f.txt"))
        # Answer just as the dialog goes, so the result is delivered to a
        # dialog that has already been dismissed.
        model.gate.set()
        deadline = time.monotonic() + 5
        while not model.head_threads and time.monotonic() < deadline:
            time.sleep(0.005)       # no event loop: the result stays queued
        time.sleep(0.05)
        dlg.reject()
        self.assertIsNone(dlg._head_thread)
        self._app.processEvents()
        self.assertIsNone(dlg._lock_thread)
        self.assertIsNone(dlg._size_thread)
        self.assertEqual(model.lock_calls, [])


class _TagsModel:
    def __init__(self, tags=(), load_error=None, save_error=None):
        self.tags = list(tags)
        self.load_error = load_error
        self.save_error = save_error
        self.gate = threading.Event()
        self.gate.set()
        self.saved = []
        self.threads = []
        self.clones = 0

    def clone_for_worker(self):
        self.clones += 1
        return self

    def get_object_tags(self, key):
        self.threads.append(threading.get_ident())
        self.gate.wait(5)
        if self.load_error:
            raise self.load_error
        return list(self.tags)

    def put_object_tags(self, key, tags):
        self.threads.append(threading.get_ident())
        if self.save_error:
            raise self.save_error
        self.saved.append((key, tags))


class TagsDialogOffThreadTests(_QtCase):

    def _save_button(self, dlg):
        return dlg._btns.button(QDialogButtonBox.StandardButton.Save)

    def test_loading_state_then_rows(self):
        model = _TagsModel(tags=[{"Key": "k", "Value": "v"}])
        model.gate.clear()
        self.addCleanup(model.gate.set)
        dlg = TagsDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self.assertTrue(dlg.busy())
        self.assertEqual(dlg._status.text(), "Loading tags…")
        self.assertFalse(self._save_button(dlg).isEnabled())
        self.assertFalse(dlg._table.isEnabled())
        dlg._save()     # Enter pressed early: must not write an empty set
        model.gate.set()
        self._pump(lambda: not dlg.busy())
        self.assertEqual(model.saved, [])
        self.assertEqual(dlg._table.rowCount(), 1)
        self.assertTrue(self._save_button(dlg).isEnabled())
        self.assertTrue(dlg._table.isEnabled())
        self.assertEqual(dlg._status.text(), "")
        self.assertNotIn(threading.get_ident(), model.threads)
        self.assertEqual(model.clones, 1, "the window's own model was used")

    def test_save_runs_on_a_worker_and_accepts(self):
        model = _TagsModel(tags=[{"Key": "k", "Value": "v"}])
        dlg = TagsDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self._pump(lambda: not dlg.busy())
        dlg._insert_row("new", " x ")
        dlg._insert_row("", "ignored")
        dlg._save()
        self.assertFalse(self._save_button(dlg).isEnabled())
        self._pump(lambda: dlg.result() == QDialog.DialogCode.Accepted)
        self.assertEqual(model.saved, [("a/f.txt", [
            {"Key": "k", "Value": "v"}, {"Key": "new", "Value": "x"}])])
        self.assertNotIn(threading.get_ident(), model.threads)
        self.assertEqual(dlg.result(), QDialog.DialogCode.Accepted)

    def test_a_failed_save_is_reported_and_can_be_retried(self):
        model = _TagsModel(save_error=RuntimeError("denied"))
        dlg = TagsDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self._pump(lambda: not dlg.busy())
        with patch.object(QMessageBox, "critical") as critical:
            dlg._save()
            self._pump(lambda: critical.called)
        self.assertIn("Could not save tags:\ndenied", critical.call_args[0][2])
        self.assertNotEqual(dlg.result(), QDialog.DialogCode.Accepted)
        self.assertTrue(self._save_button(dlg).isEnabled())

    def test_a_failed_load_blocks_save_for_good(self):
        model = _TagsModel(load_error=RuntimeError("boom"))
        with patch.object(QMessageBox, "warning") as warning:
            dlg = TagsDialog(None, model, "a/f.txt")
            self.addCleanup(dlg.close)
            self._pump(lambda: warning.called)
        self.assertIn("Could not load tags:\nboom", warning.call_args[0][2])
        self.assertFalse(self._save_button(dlg).isEnabled())
        dlg._save()
        self._app.processEvents()
        self.assertEqual(model.saved, [])

    def test_escape_mid_load_joins_the_thread(self):
        model = _TagsModel()
        dlg = TagsDialog(None, model, "a/f.txt")
        dlg.reject()
        self.assertIsNone(dlg._thread)


class _MetaModel:
    def __init__(self, meta=None, load_error=None, save_error=None):
        self.meta = meta
        self.load_error = load_error
        self.save_error = save_error
        self.gate = threading.Event()
        self.gate.set()
        self.saved = []
        self.threads = []

    def clone_for_worker(self):
        return self

    def get_object_metadata(self, key):
        self.threads.append(threading.get_ident())
        self.gate.wait(5)
        if self.load_error:
            raise self.load_error
        return dict(self.meta)

    def set_object_metadata(self, key, **kw):
        self.threads.append(threading.get_ident())
        if self.save_error:
            raise self.save_error
        self.saved.append((key, kw))


_META = {
    "content_type": "text/plain", "cache_control": "no-cache",
    "content_disposition": "", "content_encoding": "gzip",
    "content_language": "en", "expires": None, "website_redirect": "",
    "storage_class": "STANDARD_IA", "metadata": {"owner": "me"},
    "sse": {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": "key-1"},
}


class MetadataDialogOffThreadTests(_QtCase):

    def _save_button(self, dlg):
        return dlg.buttonBox.button(QDialogButtonBox.StandardButton.Save)

    def test_loading_state_then_fields(self):
        model = _MetaModel(meta=_META)
        model.gate.clear()
        self.addCleanup(model.gate.set)
        dlg = MetadataDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self.assertEqual(dlg._status.text(), "Loading metadata…")
        self.assertFalse(self._save_button(dlg).isEnabled())
        self.assertFalse(dlg._content_type.isEnabled())
        dlg._save()
        model.gate.set()
        self._pump(lambda: not dlg.busy())
        self.assertEqual(model.saved, [])
        self.assertEqual(dlg._content_type.text(), "text/plain")
        self.assertEqual(dlg._table.rowCount(), 1)
        self.assertTrue(self._save_button(dlg).isEnabled())
        self.assertNotIn(threading.get_ident(), model.threads)

    def test_save_hands_back_the_encryption_the_load_read(self):
        """Without sse= the model HEADs the object again for it."""
        model = _MetaModel(meta=_META)
        dlg = MetadataDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self._pump(lambda: not dlg.busy())
        dlg._content_type.setText(" text/html ")
        dlg._save()
        self._pump(lambda: dlg.result() == QDialog.DialogCode.Accepted)
        self.assertEqual(len(model.saved), 1)
        key, kw = model.saved[0]
        self.assertEqual(key, "a/f.txt")
        self.assertEqual(kw["sse"], _META["sse"])
        self.assertEqual(kw["content_type"], "text/html")
        self.assertEqual(kw["storage_class"], "STANDARD_IA")
        self.assertEqual(kw["metadata"], {"owner": "me"})
        self.assertEqual(kw["content_language"], "en")
        self.assertNotIn(threading.get_ident(), model.threads)

    def test_an_unencrypted_object_is_not_headed_again_either(self):
        """An empty dict is an answer ("no encryption to restate"), not the
        absence of one."""
        model = _MetaModel(meta=dict(_META, sse={}))
        dlg = MetadataDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self._pump(lambda: not dlg.busy())
        dlg._save()
        self._pump(lambda: bool(model.saved))
        self.assertEqual(model.saved[0][1]["sse"], {})

    def test_a_load_without_sse_leaves_the_lookup_to_the_model(self):
        meta = {k: v for k, v in _META.items() if k != "sse"}
        model = _MetaModel(meta=meta)
        dlg = MetadataDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self._pump(lambda: not dlg.busy())
        dlg._save()
        self._pump(lambda: bool(model.saved))
        self.assertNotIn("sse", model.saved[0][1])

    def test_the_real_model_makes_no_second_head(self):
        model = make_model(bucket="b")
        calls = []

        class _Client:
            def head_object(self, **kw):
                calls.append("head")
                return {"ContentType": "text/plain", "Metadata": {},
                        "ServerSideEncryption": "aws:kms",
                        "SSEKMSKeyId": "key-1", "ContentLength": 3}

            def copy_object(self, **kw):
                calls.append("copy")
                self.copied = kw
                return {}

        client = _Client()
        model._client = client
        model.clone_for_worker = lambda: model
        with patch.object(type(model), "client", property(lambda _s: client)):
            dlg = MetadataDialog(None, model, "k.txt")
            self.addCleanup(dlg.close)
            self._pump(lambda: not dlg.busy())
            dlg._save()
            self._pump(lambda: dlg.result() == QDialog.DialogCode.Accepted)
        self.assertEqual(calls, ["head", "copy"])
        self.assertEqual(client.copied["SSEKMSKeyId"], "key-1")

    def test_a_failed_save_is_reported(self):
        model = _MetaModel(meta=_META, save_error=RuntimeError("denied"))
        dlg = MetadataDialog(None, model, "a/f.txt")
        self.addCleanup(dlg.close)
        self._pump(lambda: not dlg.busy())
        with patch.object(QMessageBox, "critical") as critical:
            dlg._save()
            self._pump(lambda: critical.called)
        self.assertIn("Could not save metadata:\ndenied",
                      critical.call_args[0][2])
        self.assertTrue(self._save_button(dlg).isEnabled())
        self.assertNotEqual(dlg.result(), QDialog.DialogCode.Accepted)

    def test_a_failed_load_blocks_save(self):
        model = _MetaModel(load_error=RuntimeError("boom"))
        with patch.object(QMessageBox, "warning") as warning:
            dlg = MetadataDialog(None, model, "a/f.txt")
            self.addCleanup(dlg.close)
            self._pump(lambda: warning.called)
        self.assertFalse(self._save_button(dlg).isEnabled())
        dlg._save()
        self._app.processEvents()
        self.assertEqual(model.saved, [])


# The batch monitor's account id and clients

class _Control:
    def __init__(self, log, service):
        self._log = log
        self._service = service

    def get_caller_identity(self):
        self._log.append("sts:GetCallerIdentity")
        return {"Account": "123456789012"}

    def list_jobs(self, **kw):
        self._log.append("s3control:ListJobs")
        return {"Jobs": []}

    def describe_job(self, **kw):
        self._log.append("s3control:DescribeJob")
        return {"Job": {"JobId": kw["JobId"], "AccountId": kw["AccountId"]}}


class BatchAccountCacheTests(unittest.TestCase):

    def _model(self, **kw):
        model = make_model(bucket="src-bucket", **kw)
        self.log, self.built = [], []

        def build(_self, service):
            self.built.append(service)
            return _Control(self.log, service)

        patcher = patch.object(type(model), "_build_control_client", build)
        patcher.start()
        self.addCleanup(patcher.stop)
        return model

    def test_each_button_press_is_one_request_after_the_first(self):
        model = self._model()
        # The dialog clones the model for every press.
        model.clone_for_worker().list_batch_jobs()
        self.assertEqual(sorted(self.built), ["s3control", "sts"])
        self.assertEqual(self.log.count("sts:GetCallerIdentity"), 1)
        del self.log[:]
        del self.built[:]
        model.clone_for_worker().list_batch_jobs()
        job = model.clone_for_worker().describe_batch_job("j1")
        self.assertEqual(self.built, [], "a client was built again")
        self.assertEqual(self.log, ["s3control:ListJobs",
                                    "s3control:DescribeJob"])
        self.assertEqual(job["AccountId"], "123456789012")
        # ... and the window's own model learnt it from the clone.
        self.assertEqual(model.batch_account_id(), "123456789012")
        self.assertEqual(self.log.count("sts:GetCallerIdentity"), 0)

    def test_other_keys_are_another_account(self):
        model = self._model()
        model.batch_account_id()
        clone = model.clone_for_worker()
        clone.access_key = "OTHER"
        del self.log[:]
        clone.batch_account_id()
        self.assertEqual(self.log, ["sts:GetCallerIdentity"])
        self.assertEqual(self.built.count("sts"), 2)

    def test_another_region_is_another_client(self):
        model = self._model()
        first = model._control_client("s3control")
        self.assertIs(model.clone_for_worker()._control_client("s3control"),
                      first)
        clone = model.clone_for_worker()
        clone.region_name = "eu-west-1"
        self.assertIsNot(clone._control_client("s3control"), first)

    def test_a_model_built_without_the_shared_dict_still_works(self):
        model = self._model()
        del model.account_cache
        self.assertEqual(model.batch_account_id(), "123456789012")
        self.assertEqual(model.batch_account_id(), "123456789012")
        self.assertEqual(self.log.count("sts:GetCallerIdentity"), 1)


# Thumbnails

class ThumbnailDiskCacheTests(_QtCase):

    IDENT = ("https://s3.example", "bkt", "pics/a.png", "etag-1")

    def _cache(self, **kw):
        root = tempfile.mkdtemp(prefix="s3duck-thumbs-")
        self.addCleanup(lambda: shutil.rmtree(root, True))
        return ThumbnailDiskCache(os.path.join(root, "cache"), **kw)

    def test_round_trip_and_what_the_key_covers(self):
        cache = self._cache()
        self.assertIsNone(cache.get(self.IDENT))
        self.assertTrue(cache.put(self.IDENT, _image(40, 20)))
        back = cache.get(self.IDENT)
        self.assertEqual((back.width(), back.height()), (40, 20))
        endpoint, bucket, key, etag = self.IDENT
        for other in (("https://other", bucket, key, etag),
                      (endpoint, "other", key, etag),
                      (endpoint, bucket, "pics/b.png", etag),
                      (endpoint, bucket, key, "etag-2")):
            self.assertIsNone(cache.get(other), other)
        # A second cache object on the same directory: the next session.
        again = ThumbnailDiskCache(cache.root)
        self.assertIsNotNone(again.get(self.IDENT))

    def test_no_etag_no_entry(self):
        cache = self._cache()
        ident = self.IDENT[:3] + ("",)
        self.assertFalse(cache.put(ident, _image()))
        self.assertIsNone(cache.get(ident))
        self.assertEqual(cache.size_bytes(), 0)

    def test_the_directory_can_be_overridden_or_switched_off(self):
        with patch.dict(os.environ, {"S3DUCK_THUMB_CACHE_DIR": "/x/y"}):
            self.assertEqual(default_thumbnail_cache_dir(), "/x/y")
            self.assertEqual(ThumbnailDiskCache().root, "/x/y")
        with patch.dict(os.environ, {"S3DUCK_THUMB_CACHE_DIR": ""}):
            off = ThumbnailDiskCache()
            self.assertFalse(off.enabled())
            self.assertFalse(off.put(self.IDENT, _image()))
            self.assertIsNone(off.get(self.IDENT))
        env = {k: v for k, v in os.environ.items()
               if k != "S3DUCK_THUMB_CACHE_DIR"}
        with patch.dict(os.environ, env, clear=True):
            self.assertTrue(default_thumbnail_cache_dir().endswith(
                os.path.join("s3duck", "thumbnails")))

    def test_least_recently_used_goes_first(self):
        one = self._cache()
        one.put(self.IDENT, _image())
        tile = one.size_bytes()
        cache = self._cache(limit_bytes=tile * 4)
        idents = [("e", "b", f"k{i}", "t") for i in range(4)]
        now = time.time()
        for age, ident in enumerate(idents):
            self.assertTrue(cache.put(ident, _image()))
            # Oldest first, spaced so the order does not hang on the clock.
            os.utime(cache.path_for(ident), (now - 1000 + age, now - 1000 + age))
        self.assertIsNotNone(cache.get(idents[0]))      # used: now the newest
        self.assertTrue(cache.put(("e", "b", "k-new", "t"), _image()))
        self.assertLessEqual(cache.size_bytes(), tile * 4)
        self.assertIsNone(cache.get(idents[1]), "the stalest tile survived")
        self.assertIsNotNone(cache.get(idents[0]), "a used tile was evicted")
        self.assertIsNotNone(cache.get(("e", "b", "k-new", "t")))

    def test_only_its_own_files_are_ever_removed(self):
        cache = self._cache(limit_bytes=1)
        os.makedirs(cache.root)
        foreign = os.path.join(cache.root, "keep.txt")
        with open(foreign, "w") as handle:
            handle.write("x" * 100)
        cache.limit_bytes = 10 ** 6
        cache.put(self.IDENT, _image())
        cache.limit_bytes = 1
        cache.put(("e", "b", "k", "t"), _image())   # refused: over the limit
        with cache._lock:
            cache._evict()
        self.assertTrue(os.path.exists(foreign))
        self.assertIsNone(cache.get(self.IDENT))

    def test_an_unwritable_directory_is_a_miss_not_an_error(self):
        root = tempfile.mkdtemp(prefix="s3duck-thumbs-")
        self.addCleanup(lambda: shutil.rmtree(root, True))
        blocker = os.path.join(root, "file")
        with open(blocker, "w") as handle:
            handle.write("x")
        cache = ThumbnailDiskCache(os.path.join(blocker, "sub"))
        self.assertFalse(cache.put(self.IDENT, _image()))
        self.assertIsNone(cache.get(self.IDENT))


class ThumbnailLoaderPoolTests(_QtCase):

    def _loader(self, **kw):
        loader = ThumbnailLoader(**kw)
        self.addCleanup(loader.shutdown)
        got = []
        loader.loaded.connect(lambda g, k, image: got.append((k, image)))
        return loader, got

    def test_several_fetches_run_at_once_but_no_more_than_the_limit(self):
        self.assertGreaterEqual(THUMB_WORKERS, 4)
        self.assertLessEqual(THUMB_WORKERS, 6)
        loader, got = self._loader(workers=4)
        lock = threading.Lock()
        state = {"now": 0, "peak": 0}
        release = threading.Event()
        self.addCleanup(release.set)

        def preview(key, cap):
            with lock:
                state["now"] += 1
                state["peak"] = max(state["peak"], state["now"])
            release.wait(5)
            with lock:
                state["now"] -= 1
            return {"data": _png(), "truncated": False}

        model = types.SimpleNamespace(get_object_preview=preview)
        for i in range(10):
            loader.request(model, f"k{i}.png")
        self._pump(lambda: state["now"] == 4, timeout=5)
        self.assertEqual(state["now"], 4)
        self.assertEqual(len(loader.pending_keys()), 6)
        release.set()
        self._pump(lambda: len(got) == 10)
        self.assertEqual(sorted(k for k, _ in got),
                         sorted(f"k{i}.png" for i in range(10)))
        self.assertEqual(state["peak"], 4)

    def test_tiles_that_scrolled_away_are_never_fetched(self):
        loader, got = self._loader(workers=1)
        release = threading.Event()
        self.addCleanup(release.set)
        fetched = []

        def preview(key, cap):
            fetched.append(key)
            release.wait(5)
            return {"data": _png(), "truncated": False}

        model = types.SimpleNamespace(get_object_preview=preview)
        for key in ("a.png", "b.png", "c.png", "d.png"):
            loader.request(model, key)
        self._pump(lambda: fetched == ["a.png"])
        dropped = loader.retain({"a.png", "d.png"})
        self.assertEqual(sorted(dropped), ["b.png", "c.png"])
        release.set()
        self._pump(lambda: len(got) == 2)
        self.assertEqual(fetched, ["a.png", "d.png"])

    def test_asking_twice_fetches_once(self):
        loader, got = self._loader(workers=1)
        release = threading.Event()
        self.addCleanup(release.set)
        fetched = []

        def preview(key, cap):
            fetched.append(key)
            release.wait(5)
            return {"data": _png(), "truncated": False}

        model = types.SimpleNamespace(get_object_preview=preview)
        loader.request(model, "first.png")
        self._pump(lambda: fetched == ["first.png"])
        loader.request(model, "x.png")
        loader.request(model, "x.png")
        release.set()
        self._pump(lambda: len(got) == 2)
        self.assertEqual(fetched, ["first.png", "x.png"])

    def test_the_disk_cache_answers_before_the_network(self):
        root = tempfile.mkdtemp(prefix="s3duck-thumbs-")
        self.addCleanup(lambda: shutil.rmtree(root, True))
        disk = ThumbnailDiskCache(root)
        fetched = []

        def preview(key, cap):
            fetched.append(key)
            return {"data": _png(400, 200), "truncated": False}

        model = types.SimpleNamespace(get_object_preview=preview)
        ident = ("https://e", "b", "a.png", "etag")
        loader, got = self._loader(disk_cache=disk)
        loader.request(model, "a.png", ident)
        self._pump(lambda: len(got) == 1)
        self.assertEqual(fetched, ["a.png"])
        # What is kept is the scaled tile, not the original.
        kept = disk.get(ident)
        self.assertEqual((kept.width(), kept.height()), (128, 64))

        # The next session: a new loader, the same directory.
        second, got2 = self._loader(disk_cache=ThumbnailDiskCache(root))
        second.request(model, "a.png", ident)
        self._pump(lambda: len(got2) == 1)
        self.assertEqual(fetched, ["a.png"], "fetched despite the disk cache")
        self.assertEqual(got2[0][1].width(), 128)

        # A new ETag is a different picture.
        second.request(model, "a.png", ("https://e", "b", "a.png", "etag-2"))
        self._pump(lambda: len(got2) == 2)
        self.assertEqual(fetched, ["a.png", "a.png"])

    def test_a_failed_fetch_caches_nothing(self):
        root = tempfile.mkdtemp(prefix="s3duck-thumbs-")
        self.addCleanup(lambda: shutil.rmtree(root, True))
        disk = ThumbnailDiskCache(root)
        model = types.SimpleNamespace(
            get_object_preview=lambda k, c: {"data": b"junk",
                                             "truncated": False})
        loader, got = self._loader(disk_cache=disk)
        loader.request(model, "a.png", ("e", "b", "a.png", "t"))
        self._pump(lambda: len(got) == 1)
        self.assertIsNone(got[0][1])
        self.assertEqual(disk.size_bytes(), 0)

    def test_it_works_again_after_a_shutdown(self):
        loader, got = self._loader(workers=2)
        model = types.SimpleNamespace(get_object_preview=lambda k, c: {
            "data": _png(), "truncated": False})
        loader.request(model, "a.png")
        self._pump(lambda: len(got) == 1)
        loader.shutdown()
        loader.request(model, "b.png")
        self._pump(lambda: len(got) == 2)
        self.assertEqual([k for k, _ in got], ["a.png", "b.png"])


class ThumbnailGridVisibleRowsTests(_QtCase):

    def test_only_the_rows_on_screen_and_their_neighbours(self):
        model = QStandardItemModel()
        for i in range(400):
            model.appendRow(QStandardItem(f"f{i:03}.png"))
        grid = ThumbnailGrid()
        self.addCleanup(grid.close)
        grid.setModel(model)
        grid.resize(600, 400)
        grid.show()
        self._app.processEvents()
        moved = []
        grid.view_moved.connect(lambda: moved.append(1))
        rows = grid.visible_rows()
        self.assertTrue(rows)
        self.assertEqual(rows[0], 0)
        self.assertEqual(rows, list(range(rows[0], rows[-1] + 1)))
        self.assertLess(len(rows), 60)
        # Everything the viewport shows is in the answer.
        view = grid.viewport().rect()
        on_screen = [r for r in range(400)
                     if grid.visualRect(model.index(r, 0)).intersects(view)]
        self.assertTrue(set(on_screen) <= set(rows))

        bar = grid.verticalScrollBar()
        bar.setValue(bar.maximum())
        self._app.processEvents()
        self.assertTrue(moved, "scrolling was not announced")
        bottom = grid.visible_rows()
        self.assertEqual(bottom[-1], 399)
        self.assertGreater(bottom[0], rows[-1])
        on_screen = [r for r in range(400)
                     if grid.visualRect(model.index(r, 0)).intersects(view)]
        self.assertTrue(set(on_screen) <= set(bottom))

    def test_an_empty_view_has_none(self):
        grid = ThumbnailGrid()
        self.addCleanup(grid.close)
        self.assertEqual(grid.visible_rows(), [])
        grid.setModel(QStandardItemModel())
        self.assertEqual(grid.visible_rows(), [])


class ThumbnailsOnScreenOnlyTests(_QtCase):

    COUNT = 400

    def _window(self):
        settings = QSettings("s3duck-tests-thumbs-visible",
                             "s3duck-tests-thumbs-visible")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, settings)
        self.addCleanup(win.close)
        self._pump(lambda: win.listview.isEnabled() and not (
            win._nav_thread and win._thread_is_running(win._nav_thread)))
        win.data_model.bucket = "bkt"
        win.data_model.current_folder = "pics/"
        win.in_bucket_list_mode = lambda: False
        self.fetched = []
        self.gate = threading.Event()
        self.addCleanup(self.gate.set)
        self.clones = []

        class _Clone:
            def get_object_preview(_s, key, cap):
                self.gate.wait(5)
                self.fetched.append(key)
                return {"data": _png(), "truncated": False}

        def clone():
            self.clones.append(1)
            return _Clone()

        win.data_model.clone_for_worker = clone
        win.resize(900, 600)
        win.show()
        win.modelToListView([
            Item(f"f{i:03}.png", FSObjectType.FILE, "", 100, etag=f"e{i}")
            for i in range(self.COUNT)])
        return win

    def test_only_what_is_on_screen_is_asked_for_and_scrolling_asks_more(self):
        win = self._window()
        win.set_thumbnail_view(True)
        self._app.processEvents()
        win.request_visible_thumbnails()
        first = set(win._thumb_targets)
        self.assertTrue(first)
        self.assertLess(len(first), self.COUNT // 4,
                        "off-screen tiles were queued")
        self.assertIn("pics/f000.png", first)
        self.assertNotIn("pics/f399.png", first)
        # Asking again for the same view queues nothing twice.
        self.assertEqual(win.request_visible_thumbnails(), 0)

        # Scroll to the end while the first screen is still waiting.
        bar = win.thumb_grid.verticalScrollBar()
        bar.setValue(bar.maximum())
        self._app.processEvents()
        self.assertTrue(win._thumb_scroll_timer.isActive(),
                        "scrolling did not schedule a request")
        win._thumb_scroll_timer.stop()
        self.assertGreater(win.request_visible_thumbnails(), 0)
        second = set(win._thumb_targets)
        self.assertIn("pics/f399.png", second)
        # What scrolled away without starting is dropped; at most the few
        # already being fetched remain from the first screen.
        pending = set(win._thumb_loader.pending_keys())
        self.assertFalse(pending & first, "tiles out of view still queued")
        self.assertLessEqual(len(second & first), THUMB_WORKERS)

        self.gate.set()
        self._pump(lambda: not win._thumb_targets)
        self.assertLessEqual(len(self.fetched), len(second) + THUMB_WORKERS)
        self.assertLess(len(self.fetched), self.COUNT // 2)
        self.assertEqual(len(self.clones), 1, "one clone serves the listing")
        # Scrolling back over painted tiles costs nothing.
        done = len(self.fetched)
        self.assertEqual(win.request_visible_thumbnails(), 0)
        self._app.processEvents()
        self.assertEqual(len(self.fetched), done)

    def test_the_disk_ident_names_endpoint_bucket_key_and_etag(self):
        win = self._window()
        asked = []
        with patch.object(win._thumb_loader, "request",
                          lambda model, key, ident=None: asked.append(ident)):
            win.set_thumbnail_view(True)
            self._app.processEvents()
            win.request_visible_thumbnails()
        self.assertIn(("https://s3.amazonaws.com", "bkt", "pics/f000.png",
                       "e0"), asked)

    def test_objects_under_the_users_own_key_stay_off_the_disk(self):
        win = self._window()
        win.data_model.sse_c_key = b"k" * 32
        asked = []
        with patch.object(win._thumb_loader, "request",
                          lambda model, key, ident=None: asked.append(ident)):
            win.set_thumbnail_view(True)
            self._app.processEvents()
            win.request_visible_thumbnails()
        self.assertTrue(asked)
        self.assertEqual(set(asked), {None})

    def test_a_tile_that_failed_is_not_asked_for_again(self):
        win = self._window()
        win.set_thumbnail_view(True)
        self._app.processEvents()
        win.request_visible_thumbnails()
        generation = win._thumb_loader.generation
        self.assertIn("pics/f000.png", win._thumb_targets)
        win._on_thumbnail_loaded(generation, "pics/f000.png", None)
        asked = []
        with patch.object(win._thumb_loader, "request",
                          lambda model, key, ident=None: asked.append(key)):
            win.request_visible_thumbnails()
        self.assertNotIn("pics/f000.png", asked)
        # ... until the folder is listed again.
        with patch.object(win._thumb_loader, "request",
                          lambda model, key, ident=None: asked.append(key)):
            win.request_thumbnails()
        self.assertIn("pics/f000.png", asked)


# The folder watch

class RemoteListingNeededTests(unittest.TestCase):

    LOCAL = {"a.txt": (1, 10.0)}

    def test_the_decision(self):
        need = remote_listing_needed
        self.assertTrue(need(self.LOCAL, None, 0, "upload"), "first pass")
        self.assertFalse(need(dict(self.LOCAL), self.LOCAL, 0, "upload"))
        self.assertTrue(need({"a.txt": (1, 11.0)}, self.LOCAL, 0, "upload"))
        self.assertTrue(need({"a.txt": (2, 10.0)}, self.LOCAL, 0, "upload"))
        self.assertTrue(need({}, self.LOCAL, 0, "upload"))
        self.assertTrue(need(dict(self.LOCAL), self.LOCAL, 0, "download"),
                        "a download watch follows the bucket")

    def test_every_nth_pass_lists_regardless(self):
        listed = [remote_listing_needed(self.LOCAL, self.LOCAL, quiet,
                                        "upload", every=4)
                  for quiet in range(5)]
        self.assertEqual(listed, [False, False, False, True, True])
        self.assertGreater(WATCH_FULL_RECONCILE_EVERY, 1)
        self.assertFalse(remote_listing_needed(
            self.LOCAL, self.LOCAL, WATCH_FULL_RECONCILE_EVERY - 2, "upload"))
        self.assertTrue(remote_listing_needed(
            self.LOCAL, self.LOCAL, WATCH_FULL_RECONCILE_EVERY - 1, "upload"))
        self.assertTrue(remote_listing_needed(self.LOCAL, self.LOCAL, 0,
                                              "upload", every=1))


class _WatchWindowCase(_QtCase):

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix="s3duck-watch-")
        self.addCleanup(lambda: shutil.rmtree(self.folder, True))
        self.remote = {}
        self.listings = []
        self.synced = []

    def _write(self, rel, text="x"):
        path = os.path.join(self.folder, *rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as handle:
            handle.write(text)
        return path

    def _window(self):
        settings = QSettings("s3duck-tests-watch-plan",
                             "s3duck-tests-watch-plan")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, settings, bucket="bkt")
        self.addCleanup(win.close)
        self.addCleanup(lambda: win.watch_active() and win.stop_watch())
        win.data_model.bucket = "bkt"

        def list_tree(_s, prefix="", **kw):
            self.listings.append(prefix)
            return dict(self.remote)

        for target, name, value in (
                (_StubModel, "list_tree", list_tree),
                (main_window.MainWindow, "start_sync",
                 lambda _s, actions, *a, **kw: self.synced.append(actions)),
                (main_window.MainWindow, "transfers_active",
                 lambda _s: False)):
            patcher = patch.object(target, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        return win

    def _config(self, **kw):
        config = {"local": self.folder, "interval": 3600, "exclude": "",
                  "delete_extra": False, "direction": "upload",
                  "bucket": "bkt", "prefix": "p/"}
        config.update(kw)
        return config

    def _pass(self, win):
        """Run one pass to completion."""
        win._watch_tick()
        self._pump(lambda: win._watch_thread is None)

    def _mirror(self):
        """Make the fake bucket hold exactly what the folder holds."""
        self.remote = dict(scan_local_tree(self.folder))


class UploadWatchSkipsTheListingTests(_WatchWindowCase):

    def test_an_unchanged_folder_is_not_listed_again_until_the_nth_pass(self):
        self._write("a.txt")
        self._mirror()
        win = self._window()
        with patch.object(watch_module, "WATCH_FULL_RECONCILE_EVERY", 4):
            win.start_watch(self._config())     # runs the first pass itself
            self._pump(lambda: win._watch_thread is None)
            self.assertEqual(len(self.listings), 1)
            for _ in range(3):
                self._pass(win)
            self.assertEqual(len(self.listings), 1,
                             "listed although nothing changed locally")
            self._pass(win)                     # the 4th since the clean one
            self.assertEqual(len(self.listings), 2, "no full reconcile")
            # ... and the count starts over.
            self._pass(win)
            self.assertEqual(len(self.listings), 2)
        self.assertEqual(self.synced, [])

    def test_a_local_change_lists_at_once(self):
        self._write("a.txt")
        self._mirror()
        win = self._window()
        win.start_watch(self._config())
        self._pump(lambda: win._watch_thread is None)
        self._pass(win)
        self.assertEqual(len(self.listings), 1)
        self._write("b.txt", "new")
        self._pass(win)
        self.assertEqual(len(self.listings), 2)
        self.assertEqual([a["rel"] for a in self.synced[-1]], ["b.txt"])
        # Work was queued, so the sides are not known to agree: the next
        # pass lists again, and only a pass that finds nothing is "clean".
        self._pass(win)
        self.assertEqual(len(self.listings), 3)
        self._mirror()
        self._pass(win)
        self.assertEqual(len(self.listings), 4)
        self._pass(win)
        self.assertEqual(len(self.listings), 4)

    def test_remote_drift_waits_for_the_full_reconcile(self):
        """The trade the dialog describes: an object removed from the bucket
        is noticed at the Nth pass, not the next one."""
        self._write("a.txt")
        self._mirror()
        win = self._window()
        with patch.object(watch_module, "WATCH_FULL_RECONCILE_EVERY", 3):
            win.start_watch(self._config())
            self._pump(lambda: win._watch_thread is None)
            self.remote = {}
            self._pass(win)
            self.assertEqual(self.synced, [])
            self._pass(win)
            self._pass(win)
        self.assertEqual([a["rel"] for a in self.synced[-1]], ["a.txt"])

    def test_a_download_watch_lists_every_pass(self):
        self._write("a.txt")
        self._mirror()
        win = self._window()
        win.start_watch(self._config(direction="download"))
        self._pump(lambda: win._watch_thread is None)
        self._pass(win)
        self._pass(win)
        self.assertEqual(len(self.listings), 3)
        self.assertFalse(win.watch_events_active())

    def test_a_failed_pass_or_a_restart_forgets_the_clean_state(self):
        self._write("a.txt")
        self._mirror()
        win = self._window()
        win.start_watch(self._config())
        self._pump(lambda: win._watch_thread is None)
        self.assertIsNotNone(win._watch_clean_local)
        win._watch_scan_config = dict(win._watch)
        win._on_watch_planned(None, RuntimeError("listing failed"))
        self.assertIsNone(win._watch_clean_local)
        self._pass(win)
        self.assertEqual(len(self.listings), 2)
        win.stop_watch()
        self.assertIsNone(win._watch_clean_local)
        win.start_watch(self._config())
        self._pump(lambda: win._watch_thread is None)
        self.assertEqual(len(self.listings), 3)

    def test_an_unreadable_folder_still_skips_the_pass(self):
        self._write("a.txt")
        self._mirror()
        win = self._window()
        win.start_watch(self._config(delete_extra=True))
        self._pump(lambda: win._watch_thread is None)
        shutil.rmtree(self.folder)
        self._pass(win)
        self.assertIn("skipped", win.watch_status.text())
        self.assertEqual(self.synced, [])


class WatchDialogDriftNoteTests(_QtCase):

    def test_the_upload_watch_says_when_the_bucket_is_compared(self):
        dlg = WatchFolderDialog(None, "bkt", "p/", {"direction": "upload"},
                                reconcile_every=12)
        self.addCleanup(dlg.close)
        note = dlg._guard_note.text()
        self.assertIn("every 12 checks", note)
        self.assertIn("in the bucket", note)
        dlg._direction.setCurrentIndex(1)
        self.assertNotIn("every 12 checks", dlg._guard_note.text())
        self.assertIn("refused", dlg._guard_note.text())

    def test_the_window_passes_its_own_number(self):
        seen = {}

        class _Dialog:
            def __init__(self, parent, bucket, prefix, config,
                         reconcile_every=0):
                seen["every"] = reconcile_every

            def exec(self):
                return QDialog.DialogCode.Rejected

        win = types.SimpleNamespace(
            watch_active=lambda: False, in_bucket_list_mode=lambda: False,
            data_model=types.SimpleNamespace(bucket="b", current_folder=""),
            _watch_config={})
        with patch.object(watch_module, "WatchFolderDialog", _Dialog):
            watch_module.WatchMixin.open_watch(win)
        self.assertEqual(seen["every"], WATCH_FULL_RECONCILE_EVERY)


class WatchableDirsTests(unittest.TestCase):

    def test_every_directory_or_none_past_the_limit(self):
        with tempfile.TemporaryDirectory() as root:
            os.makedirs(os.path.join(root, "a", "b"))
            os.makedirs(os.path.join(root, "c"))
            dirs = watchable_dirs(root)
            self.assertEqual(sorted(dirs), sorted([
                root, os.path.join(root, "a"), os.path.join(root, "a", "b"),
                os.path.join(root, "c")]))
            self.assertIsNone(watchable_dirs(root, limit=3))
            self.assertEqual(len(watchable_dirs(root, limit=4)), 4)
            self.assertIsNone(watchable_dirs(os.path.join(root, "missing")))

    @unittest.skipIf(sys.platform == "win32", "symlinks need privileges")
    def test_linked_directories_are_left_out_as_the_scan_leaves_them(self):
        with tempfile.TemporaryDirectory() as root, \
                tempfile.TemporaryDirectory() as elsewhere:
            os.symlink(elsewhere, os.path.join(root, "link"))
            self.assertEqual(watchable_dirs(root), [root])


class EventDrivenWatchTests(_WatchWindowCase):

    def _started(self, **config):
        self._write("sub/a.txt")
        self._mirror()
        win = self._window()
        win.start_watch(self._config(**config))
        self._pump(lambda: win._watch_thread is None)
        return win

    def test_the_folder_and_its_subfolders_are_watched_after_a_pass(self):
        win = self._started()
        if not win.watch_events_active():
            self.skipTest("this platform would not watch the folder")
        self.assertEqual(sorted(win._watch_fs.directories()),
                         sorted([self.folder,
                                 os.path.join(self.folder, "sub")]))
        # A directory made later is picked up by the pass that follows.
        os.makedirs(os.path.join(self.folder, "later"))
        self._pass(win)
        self.assertIn(os.path.join(self.folder, "later"),
                      win._watch_fs.directories())
        win.stop_watch()
        self.assertFalse(win.watch_events_active())

    def test_a_burst_of_events_is_one_pass_after_the_quiet(self):
        win = self._started()
        ticks = []
        with patch.object(watch_module, "WATCH_EVENT_DEBOUNCE_MS", 60), \
                patch.object(main_window.MainWindow, "_watch_tick",
                             lambda _s: ticks.append(1)):
            for _ in range(5):
                win._on_watch_dir_changed(self.folder)
            self.assertEqual(ticks, [], "the pass did not wait for quiet")
            self.assertTrue(win._watch_event_timer.isActive())
            self._pump(lambda: bool(ticks))
            time.sleep(0.1)
            self._app.processEvents()
        self.assertEqual(ticks, [1])

    def test_a_real_change_starts_a_pass_without_waiting_for_the_interval(self):
        win = self._started()
        if not win.watch_events_active():
            self.skipTest("this platform would not watch the folder")
        before = len(self.listings)
        with patch.object(watch_module, "WATCH_EVENT_DEBOUNCE_MS", 60):
            self._write("sub/new.txt", "fresh")
            self._pump(lambda: bool(self.synced), timeout=10)
        self.assertTrue(self.synced, "the change was not noticed")
        self.assertEqual([a["rel"] for a in self.synced[-1]], ["sub/new.txt"])
        self.assertEqual(len(self.listings), before + 1)

    def test_an_event_during_a_pass_runs_another_after_it(self):
        win = self._started()
        win._watch_thread = object()        # a pass is in flight
        win._on_watch_event_settled()
        self.assertTrue(win._watch_event_pending)
        win._watch_thread = None
        win._watch_scan_config = dict(win._watch)
        with patch.object(watch_module, "WATCH_EVENT_DEBOUNCE_MS", 60):
            win._on_watch_planned({"plan": [], "local_count": 0,
                                   "remote_skipped": True, "dirs": None}, None)
            self.assertFalse(win._watch_event_pending)
            self.assertTrue(win._watch_event_timer.isActive())
            win._watch_event_timer.stop()

    def test_a_refused_watch_falls_back_to_the_interval_silently(self):
        with patch.object(QFileSystemWatcher, "addPaths",
                          lambda _s, paths: list(paths)), \
                patch.object(QMessageBox, "warning") as warning:
            win = self._started()
            self.assertFalse(win.watch_events_active())
            self.assertTrue(win.watch_active())
            self.assertTrue(win._watch_timer.isActive())
            self.assertEqual(win._watch_problem, "")
            self._pass(win)     # and the next pass does not raise either
        warning.assert_not_called()
        self.assertNotIn("skipped", win.watch_status.text())

    def test_too_many_directories_are_not_watched(self):
        with patch.object(watch_module, "WATCH_EVENT_MAX_DIRS", 1):
            win = self._started()
            self.assertFalse(win.watch_events_active())
            self.assertTrue(win._watch_timer.isActive())

    def test_stopping_cancels_a_pending_event(self):
        win = self._started()
        win._on_watch_dir_changed(self.folder)
        self.assertTrue(win._watch_event_timer.isActive())
        win.stop_watch()
        self.assertFalse(win._watch_event_timer.isActive())
        win._on_watch_dir_changed(self.folder)      # a late event
        self.assertFalse(win._watch_event_timer.isActive())


# Start-up

class LauncherImportTests(unittest.TestCase):

    def _run(self, code):
        env = dict(os.environ, QT_QPA_PLATFORM="offscreen")
        proc = subprocess.run(
            [sys.executable, "-c", code], cwd=PROJECT_ROOT, env=env,
            capture_output=True, text=True, timeout=120)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return proc.stdout.strip().splitlines()

    def test_importing_the_launcher_does_not_import_the_sdk(self):
        out = self._run(
            "import sys, s3duck\n"
            "heavy = [m for m in ('boto3', 'botocore', 'urllib3', 'model',"
            " 'main_window') if m in sys.modules]\n"
            "print(heavy)\n")
        self.assertEqual(out[-1], "[]")

    def test_the_deferred_names_still_resolve(self):
        out = self._run(
            "import sys, s3duck\n"
            "import model\n"
            "print(s3duck.DataModel is model.Model)\n"
            "print(s3duck.MainWindow.__name__)\n"
            "print(s3duck._deferred('DataModel') is model.Model)\n"
            "print('main_window' in sys.modules)\n"
            "import warnings, urllib3\n"
            "print(any(f[0] == 'ignore' and"
            " f[2] is urllib3.exceptions.InsecureRequestWarning"
            " for f in warnings.filters))\n"
            "try:\n"
            "    s3duck.NoSuchName\n"
            "except AttributeError:\n"
            "    print('attribute-error')\n")
        self.assertEqual(out[-6:], ["True", "MainWindow", "True", "True",
                                    "True", "attribute-error"])

    def test_the_warm_up_imports_the_sdk_off_the_gui_thread(self):
        out = self._run(
            "import sys, threading, s3duck\n"
            "thread = s3duck.warm_up_imports()\n"
            "print(thread is not threading.main_thread())\n"
            "print(s3duck.warm_up_imports() is thread)\n"
            "thread.join(60)\n"
            "print('boto3' in sys.modules, 'model' in sys.modules,"
            " 'main_window' in sys.modules, 'PyQt6.QtWidgets' in sys.modules)\n")
        self.assertEqual(out[-3:], ["True", "True", "True True False True"])

    def test_a_patched_name_is_what_the_launcher_uses(self):
        """The suite replaces s3duck.DataModel / MainWindow; the accessor
        must hand back the replacement, not the real class."""
        sentinel = object()
        with patch.object(s3duck, "DataModel", sentinel):
            self.assertIs(s3duck._deferred("DataModel"), sentinel)
        self.assertIsNot(s3duck._deferred("DataModel"), sentinel)
        self.assertEqual(s3duck.DataModel.__name__, "Model")


if __name__ == "__main__":
    unittest.main()
