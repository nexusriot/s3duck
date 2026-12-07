"""How many requests an operation costs, not just whether it works.

Each of these was found by counting requests against a real server over a
high-latency link: the operation was correct, and paid a round trip it did
not need -- a HEAD per downloaded file, a DeleteObject per selected file, a
second listing of a folder that had just been listed.
"""

import datetime
import io
import os
import tempfile
import threading
import unittest

import botocore.session
from botocore.response import StreamingBody
from botocore.stub import Stubber

from core.errors import TransferCancelled
from s3.delete import _xml_safe
from s3.listing import _common_folder, _outermost_prefixes
from tests.support import FakeS3Client, _ensure_qapp, make_model
from workers.transfer import Worker


def _contents(*pairs):
    when = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
    return [{"Key": k, "Size": s, "LastModified": when, "ETag": '"e"'}
            for k, s in pairs]


def _model(client):
    m = make_model(bucket="b")
    m._client = client
    m.parallel_files = 1
    return m


class DeleteKeysBatchesTests(unittest.TestCase):

    def test_selected_files_are_one_delete_objects(self):
        c = FakeS3Client()
        done = []
        _model(c).delete_keys(["a.txt", "b/c.txt", "d.txt"], done_cb=done.append)
        self.assertEqual(c.calls_of("delete_object"), [])
        [call] = c.calls_of("delete_objects")
        self.assertEqual([o["Key"] for o in call["Delete"]["Objects"]],
                         ["a.txt", "b/c.txt", "d.txt"])
        self.assertEqual(sorted(done), [0, 1, 2])

    def test_more_than_a_batch_is_split(self):
        c = FakeS3Client()
        m = _model(c)
        m.delete_keys([f"k{i}" for i in range(m.DELETE_BATCH_SIZE + 5)])
        sizes = [len(call["Delete"]["Objects"])
                 for call in c.calls_of("delete_objects")]
        self.assertEqual(sizes, [m.DELETE_BATCH_SIZE, 5])

    def test_a_folder_in_the_selection_is_still_walked(self):
        c = FakeS3Client(list_pages=[{"Contents": _contents(
            ("dir/x", 1), ("dir/y", 1))}])
        done = []
        _model(c).delete_keys(["dir/", "f.txt"], done_cb=done.append)
        deleted = [o["Key"] for call in c.calls_of("delete_objects")
                   for o in call["Delete"]["Objects"]]
        self.assertEqual(sorted(deleted), ["dir/x", "dir/y", "f.txt"])
        self.assertEqual(sorted(done), [0, 1])

    def test_cancel_stops_before_the_batch(self):
        c = FakeS3Client()
        event = threading.Event()
        event.set()
        with self.assertRaises(TransferCancelled):
            _model(c).delete_keys(["a", "b"], cancel_event=event)
        self.assertEqual(c.calls_of("delete_objects"), [])

    def test_a_read_only_profile_refuses_before_any_request(self):
        c = FakeS3Client()
        m = _model(c)
        m.read_only = True
        with self.assertRaises(Exception):
            m.delete_keys(["a"])
        self.assertEqual(c.calls, [])


class XmlUnsafeKeysTests(unittest.TestCase):
    """REGRESSION: one key holding U+0001 got the WHOLE DeleteObjects batch
    refused as MalformedXML, so nothing in that folder could be deleted and
    a moved folder was copied but never removed (found against MinIO)."""

    def test_the_predicate(self):
        for ok in ("plain", "tab\there", "lf\nhere", "cr\rhere", "üñí©ødé",
                   "amp&<lt>\"'"):
            self.assertTrue(_xml_safe(ok), repr(ok))
        for bad in ("ctrl\x01", "nul\x00", "esc\x1b", "￾", "￿"):
            self.assertFalse(_xml_safe(bad), repr(bad))

    def test_unsafe_keys_go_alone_and_the_rest_stay_batched(self):
        c = FakeS3Client()
        _model(c).delete_exact(["ok1", "bad\x01", "ok2"])
        self.assertEqual([kw["Key"] for kw in c.calls_of("delete_object")],
                         ["bad\x01"])
        [call] = c.calls_of("delete_objects")
        self.assertEqual([o["Key"] for o in call["Delete"]["Objects"]],
                         ["ok1", "ok2"])

    def test_a_batch_of_only_unsafe_keys_sends_no_delete_objects(self):
        c = FakeS3Client()
        _model(c).delete_exact(["bad\x01", "bad\x02"])
        self.assertEqual(len(c.calls_of("delete_object")), 2)
        self.assertEqual(c.calls_of("delete_objects"), [])

    def test_emptying_a_bucket_routes_them_the_same_way(self):
        class _Client(FakeS3Client):
            def list_object_versions(self, **_kw):
                return {}

        c = _Client(list_pages=[{"Contents": _contents(
            ("ok", 1), ("bad\x01", 1))}], versions_pages=[{}], mpu_pages=[{}])
        m = _model(c)
        m._purge_bucket_contents("b", c)
        self.assertEqual([kw["Key"] for kw in c.calls_of("delete_object")],
                         ["bad\x01"])
        [call] = c.calls_of("delete_objects")
        self.assertEqual([o["Key"] for o in call["Delete"]["Objects"]], ["ok"])


class WorkerDeletesInBatchesTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_a_delete_job_of_files_is_one_request(self):
        c = FakeS3Client()
        worker = Worker(_model(c), ["a", "b", "c"])
        done = []
        worker.item_done.connect(done.append)
        worker.delete()
        self.assertEqual(c.calls_of("delete_object"), [])
        self.assertEqual(len(c.calls_of("delete_objects")), 1)
        self.assertEqual(sorted(done), [0, 1, 2])

    def test_a_move_of_files_removes_sources_in_one_request(self):
        c = FakeS3Client(head_object_resp={"ContentLength": 1})
        Worker(_model(c), [("a", "x/a", False, None, "STANDARD"),
                           ("b", "x/b", False, None, "STANDARD")]).move()
        self.assertEqual(len(c.calls_of("copy_object")), 2)
        self.assertEqual(c.calls_of("delete_object"), [])
        [call] = c.calls_of("delete_objects")
        self.assertEqual([o["Key"] for o in call["Delete"]["Objects"]],
                         ["a", "b"])

    def test_sync_remote_deletions_are_one_request(self):
        c = FakeS3Client()
        job = [("delete_remote", "g1", "", "p/g1", 0),
               ("delete_remote", "g2", "", "p/g2", 0)]
        worker = Worker(_model(c), job)
        done = []
        worker.item_done.connect(done.append)
        worker.sync()
        self.assertEqual(c.calls_of("delete_object"), [])
        [call] = c.calls_of("delete_objects")
        self.assertEqual([o["Key"] for o in call["Delete"]["Objects"]],
                         ["p/g1", "p/g2"])
        self.assertEqual(sorted(done), [0, 1])


class FolderListedOnceTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_a_folder_download_lists_the_folder_once(self):
        c = FakeS3Client(list_pages=[{"Contents": _contents(
            ("dir/a", 1), ("dir/b", 2))}])
        with tempfile.TemporaryDirectory() as tmp:
            Worker(_model(c), [("dir/", None, 0, tmp)]).download()
        self.assertEqual(len(c.calls_of("get_paginator")), 1)
        self.assertEqual(len(c.calls_of("download_file")), 2)


class OverwriteCheckPrefixesTests(unittest.TestCase):

    def test_nested_prefixes_collapse_into_the_outermost(self):
        self.assertEqual(sorted(_outermost_prefixes(
            ["a/b/", "a/", "a/b/c/", "z/"])), ["a/", "z/"])
        self.assertEqual(_outermost_prefixes(["a/", ""]), [""])
        # A shared name is not containment: "ab/" is not inside "a/".
        self.assertEqual(sorted(_outermost_prefixes(["a/", "ab/"])),
                         ["a/", "ab/"])

    def test_existing_keys_lists_a_nested_tree_once(self):
        c = FakeS3Client(list_pages=[{"Contents": _contents(
            ("t/a", 1), ("t/s/b", 1))}])
        found = _model(c).existing_keys(["t/a", "t/s/b", "t/s/u/c"])
        self.assertEqual(found, {"t/a", "t/s/b"})
        self.assertEqual(len(c.calls_of("list_objects_v2")), 1)


class KnownSizeDownloadTests(unittest.TestCase):
    """A real botocore client behind a Stubber, so what s3transfer sends is
    what is counted: a known small size means GetObject alone."""

    def _client(self):
        session = botocore.session.get_session()
        client = session.create_client(
            "s3", region_name="us-east-1", aws_access_key_id="AK",
            aws_secret_access_key="SK")
        return client, Stubber(client)

    @staticmethod
    def _get(body):
        return {"Body": StreamingBody(io.BytesIO(body), len(body)),
                "ContentLength": len(body), "ETag": '"x"'}

    def test_a_selected_small_file_costs_one_get(self):
        client, stub = self._client()
        stub.add_response("get_object", self._get(b"hello"))
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k.txt")
            _model(client).download_file("k.txt", out, tmp, size=5)
            with open(out, "rb") as handle:
                self.assertEqual(handle.read(), b"hello")
        stub.assert_no_pending_responses()

    def test_an_empty_object_costs_one_get(self):
        client, stub = self._client()
        stub.add_response("get_object", self._get(b""))
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "e")
            _model(client).download_file("e", out, tmp, size=0)
            self.assertEqual(os.path.getsize(out), 0)
        stub.assert_no_pending_responses()

    def test_a_listing_size_that_went_stale_still_gets_every_byte(self):
        """The object grew after the listing: one GET still writes all of
        it, because a single GET is not split by the size it was told."""
        client, stub = self._client()
        stub.add_response("get_object", self._get(b"0123456789" * 10))
        with stub, tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k")
            _model(client).download_file("k", out, tmp, size=3)
            self.assertEqual(os.path.getsize(out), 100)

    def test_an_unknown_size_still_asks_first(self):
        c = FakeS3Client(head_object_resp={"ContentLength": 5, "ETag": '"x"'})
        with tempfile.TemporaryDirectory() as tmp:
            _model(c).download_file("k", os.path.join(tmp, "k"), tmp)
        self.assertEqual(len(c.calls_of("head_object")), 1)

    def test_a_file_row_passes_its_size_down(self):
        _ensure_qapp()
        seen = []

        class _M:
            parallel_files = 1

            def download_file(self, key, local, folder, **kw):
                seen.append((key, kw.get("size"), kw.get("entries")))

        with tempfile.TemporaryDirectory() as tmp:
            Worker(_M(), [("k", os.path.join(tmp, "k"), 42, tmp)]).download()
        self.assertEqual(seen, [("k", 42, None)])


class SyncDownloadPassesSizeTests(unittest.TestCase):
    """REGRESSION (cost): a sync download dropped the size its plan carried,
    so every small file paid two HEADs (ours and s3transfer's) on top of
    its GET."""

    def test_the_plan_size_reaches_download_file(self):
        _ensure_qapp()
        seen = []

        class _M:
            parallel_files = 1

            def download_file(self, key, local, folder, **kw):
                seen.append((key, kw.get("size")))

        with tempfile.TemporaryDirectory() as tmp:
            job = [("download", "a.txt", os.path.join(tmp, "a.txt"),
                    "p/a.txt", 7)]
            Worker(_M(), job).sync()
        self.assertEqual(seen, [("p/a.txt", 7)])


if __name__ == "__main__":
    unittest.main()


class _PagedClient(FakeS3Client):
    """A bucket that serves its listing a page at a time, like S3 does."""

    def __init__(self, keys, page=1000):
        super().__init__()
        self.keys = sorted(keys)
        self.page = page

    def list_objects_v2(self, **kw):
        self.calls.append(("list_objects_v2", kw))
        prefix = kw.get("Prefix") or ""
        limit = min(int(kw.get("MaxKeys") or 1000), self.page)
        start = int(kw.get("ContinuationToken") or 0)
        hits = [k for k in self.keys if k.startswith(prefix)]
        chunk = hits[start:start + limit]
        out = {"Contents": [{"Key": k, "Size": 1} for k in chunk],
               "KeyCount": len(chunk),
               "IsTruncated": start + limit < len(hits)}
        if out["IsTruncated"]:
            out["NextContinuationToken"] = str(start + limit)
        return out


class ExistenceCheckInABigFolderTests(unittest.TestCase):
    """One upload into a folder of thousands used to read every page of it."""

    def _bucket(self, n=5000):
        return [f"big/o{i:05d}" for i in range(n)]

    def test_one_file_is_one_probe_however_big_the_folder(self):
        c = _PagedClient(self._bucket())
        m = _model(c)
        self.assertEqual(m.existing_keys(["big/o00042"]), {"big/o00042"})
        self.assertEqual(m.existing_keys(["big/new.bin"]), set())
        self.assertEqual(len(c.calls_of("list_objects_v2")), 2)

    def test_a_probe_does_not_mistake_a_longer_name_for_the_key(self):
        c = _PagedClient(["d/a.txt.bak"])
        self.assertEqual(_model(c).existing_keys(["d/a.txt"]), set())

    def test_a_few_files_stop_paging_after_the_first_page(self):
        c = _PagedClient(self._bucket())
        found = _model(c).existing_keys(
            ["big/o00001", "big/o04999", "big/nope"])
        self.assertEqual(found, {"big/o00001", "big/o04999"})
        # one page, then one probe per key still unknown -- not 5 pages
        self.assertLessEqual(len(c.calls_of("list_objects_v2")), 1 + 2)

    def test_many_files_keep_reading_the_listing(self):
        keys = self._bucket(3000)
        c = _PagedClient(keys)
        wanted = keys[::100] + ["big/zzz-absent"]       # 31 keys
        found = _model(c).existing_keys(wanted)
        self.assertEqual(found, set(keys[::100]))
        self.assertEqual(len(c.calls_of("list_objects_v2")), 3)

    def test_a_small_folder_is_still_one_request(self):
        c = _PagedClient([f"s/f{i}" for i in range(20)])
        found = _model(c).existing_keys(["s/f1", "s/f2", "s/x"])
        self.assertEqual(found, {"s/f1", "s/f2"})
        self.assertEqual(len(c.calls_of("list_objects_v2")), 1)

    def test_siblings_in_two_folders_are_asked_per_folder(self):
        c = _PagedClient(["a/x", "b/y"])
        self.assertEqual(_model(c).existing_keys(["a/x", "b/z"]), {"a/x"})


class SiblingFoldersShareOneListingTests(unittest.TestCase):

    def test_common_folder(self):
        self.assertEqual(_common_folder(["t/a/", "t/b/", "t/c/x/"]), "t/")
        self.assertEqual(_common_folder(["t/a/b/", "t/a/c/"]), "t/a/")
        self.assertIsNone(_common_folder(["a/", "b/"]))
        self.assertIsNone(_common_folder(["", "a/"]))

    def test_six_leaf_folders_are_one_request(self):
        keys = [f"t/d{d}/s{s}/f{i}" for d in range(3) for s in range(2)
                for i in range(20)]
        c = _PagedClient(keys)
        found = _model(c).existing_keys(keys[:5] + ["t/d0/s0/new"])
        self.assertEqual(found, set(keys[:5]))
        self.assertEqual(len(c.calls_of("list_objects_v2")), 1)

    def test_a_huge_parent_gives_up_and_falls_back_to_per_folder(self):
        # 6 folders, parent holds 6000 keys (6 pages) > budget of 3 pages
        keys = [f"t/d{d}/f{i:04d}" for d in range(6) for i in range(1000)]
        c = _PagedClient(keys)
        wanted = [f"t/d{d}/f0007" for d in range(6)] + ["t/d3/none"]
        found = _model(c).existing_keys(wanted)
        self.assertEqual(found, {f"t/d{d}/f0007" for d in range(6)})
        n = len(c.calls_of("list_objects_v2"))
        self.assertLessEqual(n, 3 + 6 * 2, n)

    def test_two_folders_are_not_merged(self):
        c = _PagedClient(["t/a/x", "t/b/y"])
        self.assertEqual(_model(c).existing_keys(["t/a/x", "t/b/z"]),
                         {"t/a/x"})
        self.assertEqual(len(c.calls_of("list_objects_v2")), 2)
