"""What the S3 layer and the transfer worker spend and keep.

Request counts are asserted where a change is about requests; the changes
about latency assert that the work really runs side by side.
"""

import datetime
import hashlib
import io
import os
import tempfile
import threading
import time
import unittest
from unittest import mock

import botocore.session
from botocore.response import StreamingBody
from botocore.stub import Stubber

from core.errors import TransferCancelled
from core.listing_patch import plan_listing_patch
from core.request_meter import (
    LIST, READ, WRITE, RequestMeter, by_class, classify,
    estimate_request_cost, format_counts, predict_transfer_requests,
)
from core.sync_plan import build_sync_plan
from core.transfer_jobs import (
    FOLDER_MARKERS_EMPTY, _build_upload_job_for_path,
)
from s3.binding import MAX_POOL_CONNECTIONS, POOL_HEADROOM
from s3.common import _FileWindow
from tests.support import FakeS3Client, _ensure_qapp, make_model
from workers.transfer import ProgressThrottle, Worker


def _real_client():
    session = botocore.session.get_session()
    client = session.create_client(
        "s3", region_name="us-east-1", aws_access_key_id="AK",
        aws_secret_access_key="SK")
    return client, Stubber(client)


def _bound(client, **overrides):
    model = make_model(bucket="bkt", **overrides)
    model._client = client
    return model


class ConnectionPoolTests(unittest.TestCase):
    """The pool follows files x connections instead of staying at 10."""

    def test_the_pool_covers_the_default_fan_out(self):
        m = make_model()
        self.assertEqual(
            m.pool_connections(),
            m.parallel_files * m.transfer_concurrency + POOL_HEADROOM)
        self.assertEqual(
            m._make_client().meta.config.max_pool_connections,
            m.pool_connections())

    def test_the_pool_is_capped(self):
        m = make_model()
        m.set_parallel_files(32)
        m.set_transfer_concurrency(16)
        self.assertEqual(m.pool_connections(), MAX_POOL_CONNECTIONS)

    def test_a_changed_setting_rebuilds_the_client(self):
        m = make_model()
        first = m.client
        m.set_parallel_files(m.parallel_files + 3)
        second = m.client
        self.assertIsNot(first, second)
        self.assertGreater(second.meta.config.max_pool_connections,
                           first.meta.config.max_pool_connections)

    def test_an_unchanged_setting_keeps_the_client(self):
        m = make_model()
        first = m.client
        m.set_parallel_files(m.parallel_files)
        m.set_transfer_concurrency(m.transfer_concurrency)
        self.assertIs(m.client, first)

    def test_a_client_placed_by_hand_survives_a_setting_change(self):
        m = make_model()
        stand_in = object()
        m._client = stand_in
        m.set_transfer_concurrency(m.transfer_concurrency + 1)
        self.assertIs(m._client, stand_in)

    def test_keepalive_is_on(self):
        self.assertTrue(make_model().client.meta.config.tcp_keepalive)


class SharedClientTests(unittest.TestCase):
    """A clone starts with its parent's client, not a new one."""

    def test_a_clone_shares_the_session_and_the_client(self):
        m = make_model()
        client = m.client
        clone = m.clone_for_worker()
        self.assertIs(clone.session, m.session)
        self.assertIs(clone.client, client)

    def test_the_same_settings_give_the_same_client(self):
        m = make_model()
        self.assertIs(m._make_client(), m._make_client())
        self.assertIs(m.clone_for_worker()._make_client(), m._make_client())

    def test_every_setting_in_the_key_gives_another_client(self):
        m = make_model()
        base = m._make_client()
        self.assertIsNot(m._make_client(region="eu-west-1"), base)
        self.assertIsNot(m._make_client(use_path=True), base)
        self.assertIsNot(
            m._make_client(endpoint_url="https://s3.eu-west-1.amazonaws.com"),
            base)
        for change in (lambda c: setattr(c, "requester_pays", True),
                       lambda c: setattr(c, "sse_c_key", b"k" * 32),
                       lambda c: setattr(c, "secret_key", "OTHER"),
                       lambda c: setattr(c, "session_token", "TOKEN"),
                       lambda c: setattr(c, "read_timeout", 5),
                       lambda c: setattr(c, "adaptive_throttle", True)):
            clone = m.clone_for_worker()
            change(clone)
            self.assertIsNot(clone._make_client(), base)

    def test_a_rebind_replaces_the_clones_reference_only(self):
        m = make_model()
        parent_client = m.client
        clone = m.clone_for_worker()
        clone.region_name = "eu-west-1"
        clone._client = clone._make_client()
        self.assertIsNot(clone.client, parent_client)
        self.assertIs(m.client, parent_client)
        self.assertEqual(parent_client.meta.region_name, "us-east-1")

    def test_two_models_do_not_share_clients(self):
        """What one model's client has registered on it -- a test's stub, a
        hook -- must not be seen through another model."""
        self.assertIsNot(make_model().client, make_model().client)

    def test_threads_asking_at_once_get_one_client(self):
        m = make_model()
        seen = []
        threads = [threading.Thread(
            target=lambda: seen.append(m.clone_for_worker()._make_client()))
            for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len({id(client) for client in seen}), 1)

    def test_adaptive_throttle_selects_the_retry_mode(self):
        m = make_model()
        self.assertEqual(m.client.meta.config.retries["mode"], "standard")
        m.set_adaptive_throttle(True)
        self.assertEqual(m.client.meta.config.retries["mode"], "adaptive")


class BindProbeTests(unittest.TestCase):
    """The probe asks the server for one key, not a thousand."""

    def test_the_probe_sets_max_keys(self):
        client, stub = _real_client()
        stub.add_response(
            "list_objects_v2", {"IsTruncated": False},
            {"Bucket": "bkt", "Prefix": "", "Delimiter": "/", "MaxKeys": 1})
        with stub:
            make_model()._list_one_page(client, "bkt")
        stub.assert_no_pending_responses()


class _RowModel:
    """Records what the worker asks of it, and how many at once."""

    parallel_files = 4

    def __init__(self, classes=None, delay=0.0):
        self.classes = classes or {}
        self.delay = delay
        self.lock = threading.Lock()
        self.calls = []
        self.active = 0
        self.peak = 0
        self.deleted = []

    def _enter(self, entry):
        with self.lock:
            self.calls.append(entry)
            self.active += 1
            self.peak = max(self.peak, self.active)
        if self.delay:
            time.sleep(self.delay)
        with self.lock:
            self.active -= 1

    def copy_object(self, src, dst, **kw):
        self._enter(("copy", src, dst))

    def copy_prefix(self, src, dst, **kw):
        self._enter(("copy_prefix", src, dst))
        return [src + "a"]

    def delete_keys(self, keys, **kw):
        self.deleted.extend(keys)

    def delete_exact(self, keys, **kw):
        self.deleted.extend(keys)

    def delete(self, key, **kw):
        self.deleted.append(key)

    def get_keys(self, prefix, log_fn=None):
        return [(key, 1) for key in sorted(self.classes)
                if key.startswith(prefix)]

    def get_keys_with_class(self, prefix, log_fn=None):
        return [(key, 1, cls) for key, cls in sorted(self.classes.items())
                if key.startswith(prefix)]

    def change_storage_class(self, key, storage_class, log_fn=None):
        self._enter(("class", key, storage_class))
        return True

    def restore_object(self, key, days=7, tier="Standard"):
        self._enter(("restore", key))
        return True, None

    def update_object_tags(self, key, **kw):
        self._enter(("tags", key))

    def retype_object(self, key, log_fn=None):
        self._enter(("retype", key))
        return True, "text/plain"


class ParallelRowsTests(unittest.TestCase):
    """Rows and per-object edits run side by side."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _run(self, model, method, job):
        worker = Worker(model, job)
        errors = []
        worker.error.connect(errors.append)
        getattr(worker, method)()
        return errors

    def test_copy_rows_overlap(self):
        model = _RowModel(delay=0.05)
        job = [(f"a{i}", f"b{i}", False, None, "STANDARD") for i in range(8)]
        self.assertEqual(self._run(model, "copy", job), [])
        self.assertEqual(len(model.calls), 8)
        self.assertGreater(model.peak, 1)
        self.assertLessEqual(model.peak, model.parallel_files)

    def test_one_file_at_a_time_stays_sequential(self):
        model = _RowModel(delay=0.01)
        model.parallel_files = 1
        job = [(f"a{i}", f"b{i}", False, None, "STANDARD") for i in range(4)]
        self._run(model, "copy", job)
        self.assertEqual(model.peak, 1)
        self.assertEqual([c[1] for c in model.calls],
                         ["a0", "a1", "a2", "a3"])

    def test_folder_rows_do_not_run_beside_each_other(self):
        model = _RowModel(delay=0.03)
        job = [("d1/", "e1/", True, None, None),
               ("d2/", "e2/", True, None, None)]
        self._run(model, "copy", job)
        self.assertEqual(model.peak, 1)

    def test_a_refused_object_does_not_end_the_edit_or_finish_its_row(self):
        for method, call, job in (
                ("set_tags", "update_object_tags",
                 [("bad", False, {"a": "b"}, [], False),
                  ("good", False, {"a": "b"}, [], False)]),
                ("set_content_type", "retype_object",
                 [("bad", False), ("good", False)])):
            model = _RowModel()
            seen = []

            def _edit(key, **_kw):
                seen.append(key)
                if key == "bad":
                    raise RuntimeError("refused")
                return True, "text/plain"

            setattr(model, call, _edit)
            worker = Worker(model, job)
            errors, done = [], []
            worker.error.connect(errors.append)
            worker.item_done.connect(done.append)
            getattr(worker, method)()
            self.assertEqual(seen, ["bad", "good"], method)
            self.assertEqual(done, [1], method)
            self.assertEqual(len(errors), 1, method)
            self.assertIn("bad: refused", errors[0])

    def test_bulk_edits_overlap(self):
        classes = {f"dir/o{i:02d}": "GLACIER" for i in range(16)}
        for method, job in (
                ("set_tags", [("dir/", True, {"a": "b"}, [], False)]),
                ("set_storage_class", [("dir/", True, "STANDARD")]),
                ("set_content_type", [("dir/", True)]),
                ("restore", [("dir/", True, 7, "Standard")])):
            model = _RowModel(classes=classes, delay=0.03)
            self.assertEqual(self._run(model, method, job), [], method)
            self.assertEqual(len(model.calls), 16, method)
            self.assertGreater(model.peak, 1, method)


class ListedClassTests(unittest.TestCase):
    """An edit does not ask about what the listing already said."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_objects_already_in_the_class_cost_nothing(self):
        model = _RowModel(classes={
            "d/a": "STANDARD", "d/b": "GLACIER", "d/c": "STANDARD"})
        worker = Worker(model, [("d/", True, "STANDARD")])
        log = []
        worker.progress.connect(log.append)
        worker.set_storage_class()
        self.assertEqual(model.calls, [("class", "d/b", "STANDARD")])
        self.assertIn("1 changed, 2 already there, 0 failed", log[-1])

    def test_a_single_file_row_is_still_asked(self):
        model = _RowModel()
        Worker(model, [("f", False, "STANDARD")]).set_storage_class()
        self.assertEqual(model.calls, [("class", "f", "STANDARD")])

    def test_a_folder_restore_skips_what_is_not_archived(self):
        model = _RowModel(classes={
            "d/a": "STANDARD", "d/b": "GLACIER", "d/c": "DEEP_ARCHIVE",
            "d/d": "INTELLIGENT_TIERING", "d/e": "STANDARD_IA",
            "d/f": "SOME_BACKEND_ARCHIVE"})
        worker = Worker(model, [("d/", True, 7, "Standard")])
        log = []
        worker.progress.connect(log.append)
        worker.restore()
        self.assertEqual(sorted(key for _op, key in model.calls),
                         ["d/b", "d/c", "d/d", "d/f"])
        self.assertIn("4 initiated, 2 skipped, 0 failed", log[-1])


class ProgressThrottleTests(unittest.TestCase):
    """The byte rule no longer defeats the time rule at speed."""

    def test_a_fast_transfer_is_paced_by_time(self):
        throttle = ProgressThrottle(total=10 ** 12)
        emitted = 0
        now = 100.0
        current = 0
        # 200 MiB/s reported every 5 ms for two seconds.
        for _ in range(400):
            now += 0.005
            current += 1024 * 1024
            emitted += throttle.due(current, now=now)
        self.assertLess(emitted, 12)

    def test_the_end_is_always_reported(self):
        throttle = ProgressThrottle(total=100)
        self.assertTrue(throttle.due(1, now=1.0))
        self.assertFalse(throttle.due(2, now=1.01))
        self.assertTrue(throttle.due(100, now=1.02))


class VersionsOfOneKeyTests(unittest.TestCase):
    """Siblings that merely share the name are not paged through."""

    def test_the_walk_stops_at_the_first_other_key(self):
        pages = [
            {"Versions": [{"Key": "logs/app", "VersionId": "2"},
                          {"Key": "logs/app", "VersionId": "1"}]},
            {"Versions": [{"Key": "logs/app", "VersionId": "0"},
                          {"Key": "logs/app.1", "VersionId": "x"}]},
            {"Versions": [{"Key": "logs/app.2", "VersionId": "y"}]},
        ]
        served = []

        class _Pager:
            def paginate(self, **kw):
                for page in pages:
                    served.append(page)
                    yield page

        client = FakeS3Client()
        client._paginators["list_object_versions"] = _Pager()
        versions = _bound(client).list_object_versions("logs/app")
        self.assertEqual(sorted(v["version_id"] for v in versions),
                         ["0", "1", "2"])
        self.assertEqual(len(served), 2)

    def test_the_size_of_one_file_is_a_one_key_listing(self):
        client, stub = _real_client()
        stub.add_response(
            "list_objects_v2",
            {"Contents": [{"Key": "a.txt", "Size": 7}], "IsTruncated": True},
            {"Bucket": "bkt", "Prefix": "a.txt", "MaxKeys": 1})
        with stub:
            self.assertEqual(_bound(client).get_size("a.txt"), 7)
        stub.assert_no_pending_responses()

    def test_a_sibling_alone_is_not_the_file(self):
        client, stub = _real_client()
        stub.add_response(
            "list_objects_v2",
            {"Contents": [{"Key": "a.txt.bak", "Size": 7}]},
            {"Bucket": "bkt", "Prefix": "a.txt", "MaxKeys": 1})
        with stub:
            self.assertEqual(_bound(client).get_size("a.txt"), 0)


class EmptyBucketOrderTests(unittest.TestCase):
    """A versioned bucket is not emptied twice."""

    class _Client(FakeS3Client):
        def __init__(self, status, **kw):
            super().__init__(**kw)
            self.status = status

        def get_bucket_versioning(self, **kw):
            self.calls.append(("get_bucket_versioning", kw))
            return {"Status": self.status} if self.status else {}

    def _empty(self, status):
        client = self._Client(
            status,
            list_pages=[{"Contents": [{"Key": "a"}]}],
            versions_pages=[{"Versions": [{"Key": "a", "VersionId": "v1"}]}],
            mpu_pages=[{}])
        m = make_model(bucket="")
        m._try_bind_bucket = lambda name: (client, "ep", "us-east-1", True)
        m.empty_bucket("bkt")
        return [call["Delete"]["Objects"]
                for call in client.calls_of("delete_objects")]

    def test_versions_go_first_where_versioning_is_on(self):
        for status in ("Enabled", "Suspended"):
            batches = self._empty(status)
            self.assertEqual(batches[0], [{"Key": "a", "VersionId": "v1"}])

    def test_an_unversioned_bucket_is_emptied_as_before(self):
        batches = self._empty("")
        self.assertEqual(batches[0], [{"Key": "a"}])


class MultiDeleteMemoryTests(unittest.TestCase):
    """A backend without DeleteObjects is asked once per session."""

    def test_the_second_batch_does_not_ask_again(self):
        class _NoBatch(FakeS3Client):
            def delete_objects(self, **kw):
                self.calls.append(("delete_objects", kw))
                raise botocore.exceptions.ClientError(
                    {"Error": {"Code": "NotImplemented", "Message": "no"}},
                    "DeleteObjects")

        client = _NoBatch()
        m = _bound(client)
        m._delete_batch(["a", "b"])
        clone = m.clone_for_worker()
        clone._client = client
        clone._delete_batch(["c"])
        self.assertEqual(len(client.calls_of("delete_objects")), 1)
        self.assertEqual(
            sorted(call["Key"] for call in client.calls_of("delete_object")),
            ["a", "b", "c"])


class DirectDownloadTests(unittest.TestCase):
    """One GET fetches, verifies and dates a small file."""

    BODY = b"hello, bucket"
    WHEN = datetime.datetime(2026, 3, 4, 5, 6, 7,
                             tzinfo=datetime.timezone.utc)

    def _reply(self, body=None, etag=None):
        body = self.BODY if body is None else body
        return {"Body": StreamingBody(io.BytesIO(body), len(body)),
                "ContentLength": len(body), "LastModified": self.WHEN,
                "ETag": '"%s"' % (etag or hashlib.md5(body).hexdigest())}

    def test_verification_needs_no_head_and_no_second_read(self):
        client, stub = _real_client()
        stub.add_response("get_object", self._reply(), {
            "Bucket": "bkt", "Key": "k", "ChecksumMode": "ENABLED"})
        m = _bound(client)
        m.verify_downloads = True
        reads = []
        m.file_md5 = lambda path: reads.append(path) or "never"
        log = []
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k")
            m.download_file("k", out, tmp, size=len(self.BODY),
                            log_fn=log.append)
            with open(out, "rb") as handle:
                self.assertEqual(handle.read(), self.BODY)
            self.assertEqual(os.listdir(tmp), ["k"])
        stub.assert_no_pending_responses()
        self.assertEqual(reads, [])
        self.assertTrue(any("checksum ok" in line for line in log), log)

    def test_a_mismatch_discards_the_file(self):
        client, stub = _real_client()
        stub.add_response("get_object", self._reply(etag="0" * 32))
        m = _bound(client)
        m.verify_downloads = True
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k")
            with self.assertRaises(Exception) as caught:
                m.download_file("k", out, tmp, size=len(self.BODY))
            self.assertIn("Checksum mismatch", str(caught.exception))
            self.assertEqual(os.listdir(tmp), [])

    def test_the_file_takes_the_objects_modification_time(self):
        client, stub = _real_client()
        stub.add_response("get_object", self._reply())
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k")
            _bound(client).download_file("k", out, tmp, size=len(self.BODY))
            self.assertEqual(os.path.getmtime(out), self.WHEN.timestamp())

    def test_the_time_is_left_alone_when_switched_off(self):
        client, stub = _real_client()
        stub.add_response("get_object", self._reply())
        m = _bound(client)
        m.preserve_mtime = False
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k")
            m.download_file("k", out, tmp, size=len(self.BODY))
            self.assertGreater(os.path.getmtime(out), time.time() - 60)

    def test_a_dropped_stream_is_fetched_again(self):
        class _Dropping(io.BytesIO):
            def read(self, *args):
                raise ConnectionResetError("peer went away")

        client, stub = _real_client()
        broken = self._reply()
        broken["Body"] = StreamingBody(_Dropping(self.BODY), len(self.BODY))
        stub.add_response("get_object", broken)
        stub.add_response("get_object", self._reply())
        m = _bound(client)
        cancel = threading.Event()
        cancel.wait = lambda _delay: False      # no real back-off in a test
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k")
            m.download_file("k", out, tmp, size=len(self.BODY),
                            cancel_event=cancel)
            with open(out, "rb") as handle:
                self.assertEqual(handle.read(), self.BODY)
        stub.assert_no_pending_responses()

    def test_a_missing_key_is_not_retried(self):
        client, stub = _real_client()
        stub.add_client_error("get_object", "NoSuchKey", http_status_code=404)
        with stub, tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(botocore.exceptions.ClientError):
                _bound(client).download_file(
                    "k", os.path.join(tmp, "k"), tmp, size=3)
            self.assertEqual(os.listdir(tmp), [])


class RangedDownloadTests(unittest.TestCase):
    """Ranges use connections-per-file, checkpoint in
    batches, and survive a dropped stream."""

    SIZE = 64

    class _Ranged:
        def __init__(self, data, fail_first=0):
            self.data = data
            self.fail_first = fail_first
            self.lock = threading.Lock()
            self.active = 0
            self.peak = 0
            self.gets = 0

        def get_object(self, **kw):
            with self.lock:
                self.gets += 1
                failing = self.gets <= self.fail_first
                self.active += 1
                self.peak = max(self.peak, self.active)
            time.sleep(0.02)
            with self.lock:
                self.active -= 1
            if failing:
                raise ConnectionResetError("dropped")
            first, last = kw["Range"].split("=")[1].split("-")
            chunk = self.data[int(first):int(last) + 1]
            return {"Body": io.BytesIO(chunk),
                    "ContentRange": f"bytes {first}-{last}/{len(self.data)}"}

    def _download(self, client, **settings):
        m = _bound(client)
        m.resume_chunk_size = 8
        for name, value in settings.items():
            setattr(m, name, value)
        data = client.data
        cancel = threading.Event()
        cancel.wait = lambda _delay: False
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "big")
            m._download_ranged("big", out, len(data), "e" * 32,
                               cancel_event=cancel, local_root=tmp)
            with open(out, "rb") as handle:
                self.assertEqual(handle.read(), data)
            self.assertEqual(os.listdir(tmp), ["big"])
        return m

    def test_one_file_at_a_time_still_downloads_in_parallel(self):
        client = self._Ranged(os.urandom(self.SIZE))
        self._download(client, parallel_files=1, transfer_concurrency=4)
        self.assertGreater(client.peak, 1)
        self.assertLessEqual(client.peak, 4)

    def test_one_connection_per_file_is_single_stream(self):
        client = self._Ranged(os.urandom(self.SIZE))
        self._download(client, parallel_files=8, transfer_concurrency=1)
        self.assertEqual(client.peak, 1)

    def test_a_dropped_range_is_retried(self):
        client = self._Ranged(os.urandom(self.SIZE), fail_first=2)
        self._download(client, transfer_concurrency=1)
        self.assertEqual(client.gets, self.SIZE // 8 + 2)

    def test_the_sidecar_is_not_rewritten_per_chunk(self):
        client = self._Ranged(os.urandom(self.SIZE))
        m = _bound(client)
        m.resume_chunk_size = 8
        m.transfer_concurrency = 1
        m.RESUME_CHECKPOINT_SECONDS = 3600
        m.RESUME_CHECKPOINT_CHUNKS = 4
        synced = []
        real = os.fsync
        os.fsync = lambda fd: synced.append(fd) or real(fd)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                m._download_ranged("big", os.path.join(tmp, "big"),
                                   self.SIZE, "e" * 32, local_root=tmp)
        finally:
            os.fsync = real
        self.assertEqual(len(synced), 2)       # 8 chunks, 4 per checkpoint

    def test_a_failed_final_flush_is_not_a_finished_download(self):
        client = self._Ranged(os.urandom(self.SIZE))
        m = _bound(client)
        m.resume_chunk_size = 8
        m.transfer_concurrency = 1
        m.RESUME_CHECKPOINT_SECONDS = 3600
        m.RESUME_CHECKPOINT_CHUNKS = 1000
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "big")
            with mock.patch("s3.download.os.fsync",
                            side_effect=OSError(5, "I/O error")):
                with self.assertRaises(OSError):
                    m._download_ranged("big", out, self.SIZE, "e" * 32,
                                       local_root=tmp)
            self.assertFalse(os.path.exists(out))

    def test_an_interruption_keeps_what_landed(self):
        client = self._Ranged(os.urandom(self.SIZE))
        m = _bound(client)
        m.resume_chunk_size = 8
        m.transfer_concurrency = 1
        m.RESUME_CHECKPOINT_SECONDS = 3600
        m.RANGE_READ_ATTEMPTS = 1
        real_get = client.get_object

        def _fail_late(**kw):
            if client.gets >= 3:
                raise ConnectionResetError("dropped")
            return real_get(**kw)

        client.get_object = _fail_late
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "big")
            with self.assertRaises(ConnectionResetError):
                m._download_ranged("big", out, self.SIZE, "e" * 32,
                                   local_root=tmp)
            client.get_object = real_get
            before = client.gets
            m._download_ranged("big", out, self.SIZE, "e" * 32,
                               local_root=tmp)
            with open(out, "rb") as handle:
                self.assertEqual(handle.read(), client.data)
        self.assertEqual(client.gets - before, self.SIZE // 8 - 3)


class FileWindowTests(unittest.TestCase):
    """A part is read from the file as it is sent."""

    def setUp(self):
        self.handle = io.BytesIO(bytes(range(100)))

    def test_it_reads_only_its_own_bytes(self):
        window = _FileWindow(self.handle, 10, 20)
        self.assertEqual(len(window), 20)
        self.assertEqual(window.read(), bytes(range(10, 30)))
        self.assertEqual(window.read(), b"")

    def test_it_rewinds_inside_its_bounds(self):
        window = _FileWindow(self.handle, 10, 20)
        window.read(5)
        self.assertEqual(window.seek(0, 2), 20)
        self.assertEqual(window.seek(0), 0)
        self.assertEqual(window.read(3), bytes(range(10, 13)))
        self.assertEqual(window.seek(-2, 1), 1)
        self.assertEqual(window.tell(), 1)

    def test_bytes_are_charged_once(self):
        charged = []
        limiter = type("L", (), {"consume": lambda _s, n: charged.append(n)})()
        window = _FileWindow(self.handle, 0, 10, limiter=limiter)
        window.read()
        window.seek(0)
        window.read()
        self.assertEqual(sum(charged), 10)
        self.assertEqual(window.delivered, 10)

    def test_a_cancel_stops_the_read(self):
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(TransferCancelled):
            _FileWindow(self.handle, 0, 10, cancel_event=cancel).read()

    def test_closing_it_leaves_the_file_open(self):
        _FileWindow(self.handle, 0, 10).close()
        self.assertFalse(self.handle.closed)


class CopySettingsTests(unittest.TestCase):
    """The HEAD per in-bucket copy is a choice."""

    def test_the_head_is_made_by_default(self):
        client = FakeS3Client(head_object_resp={"ContentLength": 1})
        _bound(client).copy_object("a", "b", size=1,
                                   storage_class="STANDARD")
        self.assertEqual(len(client.calls_of("head_object")), 1)

    def test_switched_off_the_copy_is_one_request(self):
        client = FakeS3Client(head_object_resp={"ContentLength": 1})
        m = _bound(client)
        m.preserve_copy_encryption = False
        m.copy_object("a", "b", size=1, storage_class="STANDARD")
        self.assertEqual(client.calls_of("head_object"), [])
        self.assertEqual(len(client.calls_of("copy_object")), 1)

    def test_the_setting_reaches_a_clone(self):
        m = make_model()
        m.preserve_copy_encryption = False
        self.assertFalse(m.clone_for_worker().preserve_copy_encryption)


class ParallelWalkTests(unittest.TestCase):
    """The opt-in walk returns what the single listing returns."""

    KEYS = ["a/1", "a/2", "b/x/1", "c/1", "top"]

    def _client(self):
        client, stub = _real_client()
        return client, stub

    def _contents(self, keys):
        return [{"Key": key, "Size": 1} for key in keys]

    def test_it_is_off_by_default(self):
        client, stub = self._client()
        stub.add_response(
            "list_objects_v2", {"Contents": self._contents(self.KEYS)},
            {"Bucket": "bkt", "Prefix": ""})
        with stub:
            keys = [k for k, _s in _bound(client).get_keys("")]
        self.assertEqual(keys, self.KEYS)

    def test_the_folders_are_walked_separately_and_merged_in_order(self):
        asked = []
        by_prefix = {
            ("", "/"): {"Contents": self._contents(["top"]),
                        "CommonPrefixes": [{"Prefix": "a/"}, {"Prefix": "b/"},
                                           {"Prefix": "c/"}]},
            ("a/", None): {"Contents": self._contents(["a/1", "a/2"])},
            ("b/", None): {"Contents": self._contents(["b/x/1"])},
            ("c/", None): {"Contents": self._contents(["c/1"])},
        }

        class _Pager:
            def paginate(self, **kw):
                slot = (kw["Prefix"], kw.get("Delimiter"))
                asked.append(slot)
                yield by_prefix[slot]

        client = FakeS3Client()
        client._paginators["list_objects_v2"] = _Pager()
        m = _bound(client)
        m.parallel_walk = True
        self.assertEqual([k for k, _s in m.get_keys("")], self.KEYS)
        self.assertEqual(len(asked), 4)


class SearchProbeTests(unittest.TestCase):
    """Metadata probes overlap, keep their order and their budget."""

    def _client(self, n, delay=0.0):
        client = FakeS3Client(list_pages=[{"Contents": [
            {"Key": f"k{i:03d}", "Size": 1} for i in range(n)]}])
        state = {"active": 0, "peak": 0, "heads": 0}
        lock = threading.Lock()

        def head_object(**kw):
            with lock:
                state["heads"] += 1
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            time.sleep(delay)
            with lock:
                state["active"] -= 1
            odd = int(kw["Key"][1:]) % 2
            return {"ContentType": "image/png" if odd else "text/plain"}

        client.head_object = head_object
        return client, state

    def test_probes_overlap_and_results_keep_listing_order(self):
        client, state = self._client(60, delay=0.01)
        hits = _bound(client).search_keys("", "", content_type="image/png")
        self.assertEqual([key for key, _s, _m in hits],
                         [f"k{i:03d}" for i in range(60) if i % 2])
        self.assertGreater(state["peak"], 1)

    def test_a_small_result_limit_does_not_probe_the_whole_page(self):
        client, state = self._client(500)
        hits = _bound(client).search_keys("", "", content_type="image/png",
                                          max_results=3)
        self.assertEqual(len(hits), 3)
        self.assertLess(state["heads"], 60)

    def test_the_probe_budget_still_holds(self):
        client, state = self._client(200)
        m = _bound(client)
        m.MAX_SEARCH_PROBES = 50
        m.search_keys("", "", content_type="image/png")
        self.assertTrue(m.last_search_probe_limited)
        self.assertEqual(state["heads"], 50)


class SyncDirectionSwitchTests(unittest.TestCase):
    """Content settles what the clocks cannot."""

    LOCAL = {"f": (5, 100.0)}
    REMOTE = {"f": (5, 900.0, "etag")}

    def test_without_a_check_the_newer_side_is_transferred(self):
        plan = build_sync_plan(self.LOCAL, self.REMOTE, direction="download")
        self.assertEqual(plan[0]["action"], "download")

    def test_the_same_bytes_are_not_fetched_again(self):
        asked = []

        def check(rel, local, remote):
            asked.append((rel, local, remote))
            return True

        plan = build_sync_plan(self.LOCAL, self.REMOTE, direction="download",
                               content_check=check)
        self.assertEqual(plan[0]["action"], "skip")
        self.assertEqual(plan[0]["reason"], "up to date (same content)")
        self.assertEqual(asked, [("f", self.LOCAL["f"], self.REMOTE["f"])])

    def test_the_check_gets_local_first_in_both_directions(self):
        seen = []
        local, remote = {"f": (5, 900.0)}, {"f": (5, 100.0, "e")}
        build_sync_plan(local, remote, direction="upload",
                        content_check=lambda *a: seen.append(a) or True)
        self.assertEqual(seen, [("f", local["f"], remote["f"])])

    def test_different_or_unknown_content_is_transferred(self):
        for verdict in (False, None):
            plan = build_sync_plan(
                self.LOCAL, self.REMOTE, direction="download",
                content_check=lambda *_a, v=verdict: v)
            self.assertEqual(plan[0]["action"], "download")
            self.assertEqual(plan[0]["reason"], "source is newer")

    def test_an_up_to_date_pair_is_not_hashed(self):
        asked = []
        build_sync_plan({"f": (5, 900.0)}, {"f": (5, 900.0)},
                        direction="upload",
                        content_check=lambda *a: asked.append(a))
        self.assertEqual(asked, [])

    def test_checksum_mode_ignores_the_clocks(self):
        same_time = ({"f": (5, 900.0)}, {"f": (5, 900.0, "e")})
        differs = build_sync_plan(*same_time, direction="upload",
                                  checksum=True,
                                  content_check=lambda *_a: False)
        self.assertEqual((differs[0]["action"], differs[0]["reason"]),
                         ("upload", "content differs"))
        unknown = build_sync_plan(*same_time, direction="upload",
                                  checksum=True,
                                  content_check=lambda *_a: None)
        self.assertEqual(unknown[0]["reason"], "content could not be compared")
        same = build_sync_plan(self.LOCAL, self.REMOTE, direction="download",
                               checksum=True, content_check=lambda *_a: True)
        self.assertEqual(same[0]["action"], "skip")


class MtimeMetadataTests(unittest.TestCase):
    """The source's own time travels with the upload, when asked."""

    def test_off_by_default(self):
        with tempfile.NamedTemporaryFile() as handle:
            args = make_model().upload_args_for(handle.name, "k")
        self.assertNotIn("Metadata", args)

    def test_on_it_is_stored_the_way_rclone_reads_it(self):
        m = make_model()
        m.store_mtime_metadata = True
        with tempfile.NamedTemporaryFile() as handle:
            os.utime(handle.name, (1700000000.5, 1700000000.5))
            args = m.upload_args_for(handle.name, "k")
        self.assertEqual(args["Metadata"], {"mtime": "1700000000.5"})


class MovedFolderPatchTests(unittest.TestCase):
    """A moved folder may hold what somebody wrote into it meanwhile."""

    def test_a_folder_moved_away_is_listed_again(self):
        job = [("a/", "z/a/", True, None, None)]
        self.assertIsNone(plan_listing_patch("move", job, "bkt", "bkt", ""))

    def test_a_folder_moved_in_only_adds_its_row(self):
        job = [("x/a/", "z/a/", True, None, None)]
        patch = plan_listing_patch("move", job, "bkt", "bkt", "z/")
        self.assertEqual((patch.remove, patch.add_folders), ((), ("a",)))


class FolderMarkerTests(unittest.TestCase):
    """Markers only where nothing else says the folder exists."""

    @unittest.skipIf(os.name == "nt", "symlinks need privileges on Windows")
    def test_a_folder_holding_only_a_directory_link_is_still_created(self):
        with tempfile.TemporaryDirectory() as tmp:
            only = os.path.join(tmp, "root", "only")
            os.makedirs(only)
            os.symlink(tmp, os.path.join(only, "link"))
            job = _build_upload_job_for_path(
                os.path.join(tmp, "root"), "", markers=FOLDER_MARKERS_EMPTY)
        self.assertEqual(job, [("root/only", None)])

    def _tree(self, tmp):
        root = os.path.join(tmp, "root")
        os.makedirs(os.path.join(root, "full", "deep"))
        os.makedirs(os.path.join(root, "empty"))
        for rel in ("full/a.txt", "full/deep/b.txt"):
            with open(os.path.join(root, rel), "w") as handle:
                handle.write("x")
        return root

    def test_every_directory_gets_one_by_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = _build_upload_job_for_path(self._tree(tmp), "")
        self.assertEqual(sorted(k for k, path in job if path is None),
                         ["root", "root/empty", "root/full", "root/full/deep"])

    def test_empty_only_keeps_the_empty_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            job = _build_upload_job_for_path(
                self._tree(tmp), "", markers=FOLDER_MARKERS_EMPTY)
        self.assertEqual([k for k, path in job if path is None],
                         ["root/empty"])
        self.assertEqual(sorted(k for k, path in job if path),
                         ["root/full/a.txt", "root/full/deep/b.txt"])


class RequestMeterTests(unittest.TestCase):
    """Requests are counted by what the bill calls them."""

    def test_operations_fall_into_billing_classes(self):
        self.assertEqual(classify("ListObjectsV2"), LIST)
        self.assertEqual(classify("PutObject"), WRITE)
        self.assertEqual(classify("CopyObject"), WRITE)
        self.assertEqual(classify("UploadPartCopy"), WRITE)
        self.assertEqual(classify("HeadObject"), READ)
        self.assertEqual(classify("GetObjectTagging"), READ)
        self.assertEqual(classify("DeleteObjects"), "DELETE")

    def test_a_models_requests_are_counted_through_its_clones(self):
        m = make_model(bucket="bkt")
        stub = Stubber(m.client)
        stub.add_response("list_objects_v2", {})
        stub.add_response("head_object", {})
        before = m.request_meter.snapshot()
        with stub:
            clone = m.clone_for_worker()
            clone.client.list_objects_v2(Bucket="bkt")
            clone.client.head_object(Bucket="bkt", Key="k")
        self.assertEqual(m.request_meter.since(before),
                         {"ListObjectsV2": 1, "HeadObject": 1})

    def test_signing_a_link_is_not_a_request(self):
        m = make_model(bucket="bkt")
        m.client.generate_presigned_url(
            "get_object", Params={"Bucket": "bkt", "Key": "k"})
        self.assertEqual(m.request_meter.snapshot(), {})

    def test_attaching_twice_counts_once(self):
        meter = RequestMeter()
        client, stub = _real_client()
        meter.attach(client)
        meter.attach(client)
        stub.add_response("head_object", {})
        with stub:
            client.head_object(Bucket="b", Key="k")
        self.assertEqual(meter.snapshot(), {"HeadObject": 1})

    def test_the_estimate_uses_both_tiers(self):
        counts = {"ListObjectsV2": 1000, "PutObject": 1000,
                  "GetObject": 10000, "DeleteObjects": 5}
        self.assertEqual(by_class(counts)[WRITE], 1000)
        self.assertAlmostEqual(estimate_request_cost(counts),
                               0.005 + 0.005 + 0.004)

    def test_the_line_is_priced_only_when_asked(self):
        counts = {"ListObjectsV2": 2, "GetObject": 3}
        self.assertEqual(format_counts(counts), "2 LIST, 3 GET/HEAD")
        self.assertIn("(~$", format_counts(counts, priced=True))
        self.assertEqual(format_counts({}), "")

    def test_a_plan_can_be_counted_before_it_runs(self):
        counts = predict_transfer_requests(
            100, multipart_files=2, parts=40, listings=1)
        self.assertEqual(counts["PutObject"], 98)
        self.assertEqual(counts["UploadPart"], 40)
        self.assertEqual(counts["CreateMultipartUpload"], 2)
        self.assertEqual(
            predict_transfer_requests(2500, direction="delete"),
            {"DeleteObjects": 3})


class ListBucketsRegionTests(unittest.TestCase):
    """The region that answered is tried first next time."""

    def test_the_second_call_starts_where_the_first_ended(self):
        m = make_model(region_name="eu-north-1")
        tried = []

        class _Client:
            def __init__(self, region):
                self.region = region

            def list_buckets(self):
                tried.append(self.region)
                if self.region != "eu-north-1":
                    raise botocore.exceptions.ClientError(
                        {"Error": {
                            "Code": "AuthorizationHeaderMalformed",
                            "Message": "the region 'us-east-1' is wrong; "
                                       "expecting 'eu-north-1'"}},
                        "ListBuckets")
                return {"Buckets": []}

        m._make_client = lambda region=None, endpoint_url=None: _Client(region)
        m.list_buckets()
        self.assertEqual(tried, ["us-east-1", "eu-north-1"])
        del tried[:]
        m.list_buckets()
        self.assertEqual(tried, ["eu-north-1"])


if __name__ == "__main__":
    unittest.main()
