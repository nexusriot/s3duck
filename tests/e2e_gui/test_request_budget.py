"""Request budgets for the transfer worker and the CLI, against a real server.

The model-layer half is tests/e2e/test_request_budget.py; this half needs
PyQt6 (the worker is a QObject, the CLI reads QSettings), which is why it
lives in this suite. No window is built: the worker is driven directly, the
way the queue runs it on its own thread.
"""

import collections
from datetime import datetime, timezone
import io
import os
import tempfile
import time

from PyQt6.QtWidgets import QApplication

import s3duck_cli
from core.point_in_time import DELETE, plan_point_in_time, restore_job
from tests.e2e.harness import ServerCase, make_model, requires_server
from tests.e2e.test_request_budget import RequestCounter
from workers.transfer import Worker


@requires_server
class WorkerRequestBudgetTests(ServerCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._app = QApplication.instance() or QApplication([])
        cls.counter = RequestCounter(cls.model.client)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def run_worker(self, method, job):
        worker = Worker(self.model, job)
        errors = []
        worker.error.connect(errors.append)
        self.counter.reset()
        getattr(worker, method)()
        self.assertEqual(errors, [])
        return self.counter.snapshot()

    def test_a_folder_download_lists_once(self):
        for i in range(6):
            self.put(f"dl/f{i}.bin", b"z" * i)
        ops = self.run_worker("download", [("dl/", None, 0, self.tmp.name)])
        self.assertEqual(ops, {"ListObjectsV2": 1, "GetObject": 6})

    def test_selected_small_files_cost_one_get_each(self):
        keys = [self.put(f"sel/f{i}.bin", b"x" * 50) for i in range(5)]
        job = [(k, os.path.join(self.tmp.name, os.path.basename(k)), 50,
                self.tmp.name) for k in keys]
        self.assertEqual(self.run_worker("download", job), {"GetObject": 5})

    def test_deleting_a_selection_is_one_request(self):
        keys = [self.put(f"del/f{i}") for i in range(30)]
        self.assertEqual(self.run_worker("delete", keys), {"DeleteObjects": 1})
        self.assertEqual(self.keys("del/"), [])

    def test_moving_files_removes_the_sources_in_one_request(self):
        keys = [self.put(f"mv/f{i}") for i in range(4)]
        job = [(k, "mv-to/" + k.split("/")[-1], False, None, "STANDARD")
               for k in keys]
        ops = self.run_worker("move", job)
        self.assertEqual(ops.get("DeleteObjects"), 1)
        self.assertNotIn("DeleteObject", ops)
        self.assertEqual(self.keys("mv/"), [])
        self.assertEqual(len(self.keys("mv-to/")), 4)

    def test_moving_a_folder_holding_an_xml_unsafe_key(self):
        bad = "m/ctrl\x01.txt"
        self.put(bad, b"1")
        self.put("m/ok.txt", b"2")
        self.run_worker("move", [("m/", "m2/", True, None, None)])
        self.assertEqual(self.keys("m/"), [])
        self.assertEqual(len(self.keys("m2/")), 2)


@requires_server
class PointInTimeRequestBudgetTests(ServerCase):
    """REGRESSION: rolling a folder back past files added since sent one
    DeleteObject per file; now the delete markers go in one DeleteObjects."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._app = QApplication.instance() or QApplication([])
        cls.model.client.put_bucket_versioning(
            Bucket=cls.bucket, VersioningConfiguration={"Status": "Enabled"})
        cls.counter = RequestCounter(cls.model.client)

    def test_files_added_since_are_marked_deleted_in_one_request(self):
        self.put("pit/keep.txt", b"old")
        time.sleep(1.1)
        moment = datetime.now(timezone.utc)
        time.sleep(1.1)
        added = [self.put(f"pit/new{i}.txt", b"n") for i in range(25)]
        versions = self.model.list_prefix_versions("pit/")
        job = restore_job(plan_point_in_time(versions, moment))
        self.assertEqual(sorted(k for k, a, _ in job if a == DELETE),
                         sorted(added))
        worker = Worker(self.model, job)
        errors = []
        worker.error.connect(errors.append)
        self.counter.reset()
        worker.restore_versions()
        self.assertEqual(errors, [])
        ops = self.counter.snapshot()
        self.assertEqual(ops.get("DeleteObjects"), 1, ops)
        self.assertNotIn("DeleteObject", ops)
        self.assertEqual(self.keys("pit/"), ["pit/keep.txt"])
        # markers, not removals: every added file is still in the history
        markers = self.model.client.list_object_versions(
            Bucket=self.bucket, Prefix="pit/new").get("DeleteMarkers", [])
        self.assertEqual(len(markers), 25)


@requires_server
class CliRequestBudgetTests(ServerCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.counters = []

    def run_cli(self, *argv):
        def factory(bucket):
            m = make_model(bucket=bucket)
            # Binding a bucket can replace the client, so every client the
            # model makes gets counted, not just the first.
            make = m._make_client

            def counted(*a, **kw):
                client = make(*a, **kw)
                self.counters.append(RequestCounter(client))
                return client
            m._make_client = counted
            m._client = None
            return m
        err = io.StringIO()
        code = s3duck_cli.main(["-q", "--endpoint", "http://unused", *argv],
                               out=io.StringIO(), err=err,
                               model_factory=factory)
        ops = collections.Counter()
        for counter in self.counters:
            ops.update(counter.snapshot())
        return code, dict(ops), err.getvalue()

    def test_cp_recursive_download_is_a_get_per_file(self):
        for i in range(8):
            self.put(f"cli/f{i}", b"y" * i)
        code, ops, err = self.run_cli("cp", "-r", f"s3://{self.bucket}/cli/",
                                      os.path.join(self.tmp.name, "out"))
        self.assertEqual(code, 0, err)
        self.assertEqual(ops.get("GetObject"), 8)
        self.assertNotIn("HeadObject", ops)
        self.assertEqual(
            sorted(os.listdir(os.path.join(self.tmp.name, "out"))),
            [f"f{i}" for i in range(8)])

    def test_sync_delete_removes_extras_in_one_request(self):
        for i in range(6):
            self.put(f"sync/x{i}")
        local = os.path.join(self.tmp.name, "src")
        os.makedirs(local)
        with open(os.path.join(local, "keep"), "wb") as handle:
            handle.write(b"k")
        code, ops, err = self.run_cli("sync", "--delete", "--force", local,
                                      f"s3://{self.bucket}/sync/")
        self.assertEqual(code, 0, err)
        self.assertEqual(ops.get("DeleteObjects"), 1)
        self.assertNotIn("DeleteObject", ops)
        self.assertEqual(self.keys("sync/"), ["sync/keep"])
