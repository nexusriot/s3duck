"""What the common operations cost in requests, against a real server.

A functional test passes whether a folder download makes N requests or 2N;
over a 140 ms link the second one is twice as slow, and on S3 it is billed.
These pin the budgets down at the model layer (no Qt here, like the rest of
this suite); tests/e2e_gui/test_request_budget.py does the same for the
transfer worker and the CLI. Requests are counted on the client's own event
hooks, so the ones s3transfer makes on its worker threads are included.

Also the corner cases the batching meets on a real server: keys XML cannot
carry, sizes that went stale between the listing and the download.
"""

import collections
from concurrent.futures import ThreadPoolExecutor
import os
import tempfile
import threading

from tests.e2e.harness import (
    ServerCase, make_model, purge_bucket, requires_server, unique_bucket,
)


class RequestCounter:
    """Counts the S3 calls one client makes, by operation name."""

    def __init__(self, client):
        self.ops = collections.Counter()
        self._lock = threading.Lock()
        client.meta.events.register("before-call.s3", self._count)

    def _count(self, model=None, **_kwargs):
        with self._lock:
            self.ops[model.name] += 1

    def reset(self):
        with self._lock:
            self.ops.clear()

    def snapshot(self) -> dict:
        with self._lock:
            return dict(self.ops)


@requires_server
class ModelRequestBudgetTests(ServerCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.counter = RequestCounter(cls.model.client)

    def setUp(self):
        self.counter.reset()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_a_folder_download_is_one_listing_and_one_get_per_file(self):
        for i in range(12):
            self.put(f"dl/f{i}.bin", os.urandom(100 + i))
        self.put("dl/empty.bin", b"")
        self.counter.reset()
        self.model.download_file("dl/", None, self.tmp.name)
        self.assertEqual(self.counter.snapshot(),
                         {"ListObjectsV2": 1, "GetObject": 13})
        out = os.path.join(self.tmp.name, "dl")
        self.assertEqual(os.path.getsize(os.path.join(out, "f11.bin")), 111)
        self.assertEqual(os.path.getsize(os.path.join(out, "empty.bin")), 0)

    def test_a_known_small_size_costs_one_get(self):
        key = self.put("one/f.bin", b"x" * 50)
        self.counter.reset()
        out = os.path.join(self.tmp.name, "f.bin")
        self.model.download_file(key, out, self.tmp.name, size=50)
        self.assertEqual(self.counter.snapshot(), {"GetObject": 1})
        self.assertEqual(os.path.getsize(out), 50)

    def test_an_unknown_size_still_asks_first(self):
        key = self.put("one/g.bin", b"x" * 50)
        self.counter.reset()
        self.model.download_file(key, os.path.join(self.tmp.name, "g.bin"),
                                 self.tmp.name)
        self.assertEqual(self.counter.snapshot().get("HeadObject"), 1)

    def test_deleting_a_selection_is_one_request(self):
        keys = [self.put(f"del/f{i}") for i in range(30)]
        self.counter.reset()
        self.model.delete_keys(keys)
        self.assertEqual(self.counter.snapshot(), {"DeleteObjects": 1})
        self.assertEqual(self.keys("del/"), [])

    def test_overwrite_check_lists_a_nested_tree_once(self):
        self.put("ow/a")
        self.put("ow/s/b")
        self.counter.reset()
        found = self.model.existing_keys(["ow/a", "ow/s/b", "ow/s/t/c"])
        self.assertEqual(found, {"ow/a", "ow/s/b"})
        self.assertEqual(self.counter.snapshot(), {"ListObjectsV2": 1})

    def _wide_folder(self):
        """1,200 objects: more than one listing page. Seeded once."""
        if getattr(type(self), "_wide_done", False):
            return
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda i: self.put(f"wide/o{i:05d}", b"x"),
                          range(1200)))
        type(self)._wide_done = True
        self.counter.reset()

    def test_overwrite_check_of_one_file_in_a_big_folder_is_one_request(self):
        self._wide_folder()
        self.counter.reset()
        self.assertEqual(self.model.existing_keys(["wide/o00007"]),
                         {"wide/o00007"})
        self.assertEqual(self.model.existing_keys(["wide/o00007.bak"]), set())
        self.assertEqual(self.counter.snapshot(), {"ListObjectsV2": 2})

    def test_overwrite_check_of_a_few_files_does_not_page_a_big_folder(self):
        self._wide_folder()
        self.counter.reset()
        found = self.model.existing_keys(
            ["wide/o00001", "wide/o01199", "wide/absent"])
        self.assertEqual(found, {"wide/o00001", "wide/o01199"})
        # first page, then one probe per key still unknown (<= 2 here)
        self.assertLessEqual(self.counter.snapshot()["ListObjectsV2"], 3)

    def test_overwrite_check_of_a_tree_of_leaf_folders_is_one_listing(self):
        keys = [f"tr/d{d}/s{s}/f{i}" for d in range(3) for s in range(2)
                for i in range(5)]
        for k in keys:
            self.put(k)
        self.counter.reset()
        found = self.model.existing_keys(keys + ["tr/d0/s0/new"])
        self.assertEqual(found, set(keys))
        self.assertEqual(self.counter.snapshot(), {"ListObjectsV2": 1})

    def test_a_size_that_went_stale_still_downloads_every_byte(self):
        key = self.put("stale/obj", b"short")
        self.put(key, b"much longer than the listing said" * 100)
        out = os.path.join(self.tmp.name, "obj")
        self.model.download_file(key, out, self.tmp.name, size=5)
        with open(out, "rb") as handle:
            self.assertEqual(handle.read(),
                             b"much longer than the listing said" * 100)

    def test_an_object_gone_since_the_listing_is_an_error(self):
        out = os.path.join(self.tmp.name, "gone")
        with self.assertRaises(Exception):
            self.model.download_file("stale/never-there", out, self.tmp.name,
                                     size=10)
        self.assertFalse(os.path.exists(out))


@requires_server
class XmlUnsafeKeyTests(ServerCase):
    """REGRESSION: a key holding U+0001 is legal in S3 and illegal in XML.
    One such key made DeleteObjects refuse the whole batch as MalformedXML:
    the folder could not be deleted, nor the bucket emptied, and a moved
    folder was copied and then never removed from its old place."""

    BAD = "ctrl\x01name.txt"

    def test_deleting_a_folder_that_holds_one(self):
        self.put("f/" + self.BAD)
        self.put("f/ok.txt")
        self.model.delete("f/")
        self.assertEqual(self.keys("f/"), [])

    def test_deleting_a_selection_that_holds_one(self):
        keys = [self.put("s/" + self.BAD), self.put("s/a&b<c>.txt"),
                self.put("s/üñí ©.txt")]
        self.model.delete_keys(keys)
        self.assertEqual(self.keys("s/"), [])

    def test_a_moved_folders_manifest_that_holds_one(self):
        self.put("m/" + self.BAD, b"1")
        self.put("m/ok.txt", b"2")
        manifest = self.model.copy_prefix("m/", "m2/")
        self.model.delete_exact(manifest)
        self.assertEqual(self.keys("m/"), [])
        self.assertEqual(sorted(self.keys("m2/")),
                         sorted(["m2/" + self.BAD, "m2/ok.txt"]))

    def test_emptying_a_bucket_that_holds_one(self):
        other = make_model()
        name = unique_bucket("xml")
        other.client.create_bucket(Bucket=name)
        try:
            other.client.put_object(Bucket=name, Key=self.BAD, Body=b"x")
            other.client.put_object(Bucket=name, Key="ok", Body=b"x")
            other.empty_bucket(name)
            listed = other.client.list_objects_v2(Bucket=name)
            self.assertEqual(listed.get("KeyCount"), 0)
        finally:
            purge_bucket(other.client, name)
