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
import time
import unittest
import zipfile

import botocore.session
from botocore.response import StreamingBody
from botocore.exceptions import ClientError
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


class _StubbedClientCase(unittest.TestCase):
    """A real botocore client behind a Stubber, so what s3transfer sends is
    what is counted."""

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


class KnownSizeDownloadTests(_StubbedClientCase):
    """A known small size means GetObject alone."""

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


class _Store(FakeS3Client):
    """A listing server with pages: keys, and versions newest first."""

    def __init__(self, objects=(), versions=(), page=1000):
        super().__init__()
        self.objects, self.page = dict(objects), page
        self.versions = list(versions)      # (key, version id, is marker)

    def list_objects_v2(self, **kw):
        self.calls.append(("list_objects_v2", kw))
        prefix, delimiter = kw.get("Prefix") or "", kw.get("Delimiter")
        rows = []
        for key in sorted(self.objects):
            if not key.startswith(prefix):
                continue
            cut = key.find(delimiter, len(prefix)) if delimiter else -1
            row = ("p", key[:cut + 1]) if cut >= 0 else ("k", key)
            if row not in rows:
                rows.append(row)
        start = int(kw.get("ContinuationToken") or 0)
        limit = int(kw.get("MaxKeys") or self.page)
        part = rows[start:start + limit]
        more = start + limit < len(rows)
        return {
            "Contents": [{"Key": k, "Size": self.objects[k]}
                         for kind, k in part if kind == "k"],
            "CommonPrefixes": [{"Prefix": k}
                               for kind, k in part if kind == "p"],
            "KeyCount": len(part), "IsTruncated": more,
            **({"NextContinuationToken": str(start + limit)} if more else {})}

    def get_paginator(self, name):
        store = self
        if name == "list_objects_v2":
            class _Listing:
                def paginate(self, **kw):
                    page = {"NextContinuationToken": None}
                    while page:
                        page = store.list_objects_v2(**kw)
                        yield page
                        kw["ContinuationToken"] = page.get(
                            "NextContinuationToken")
                        page = page["IsTruncated"]

            return _Listing()

        class _Pages:
            def paginate(self, Bucket, Prefix=""):
                rows = [(key, version, marker, index == 0 or
                         store.versions[index - 1][0] != key)
                        for index, (key, version, marker)
                        in enumerate(store.versions)]
                rows = [row for row in rows if row[0].startswith(Prefix)]
                for start in range(0, max(1, len(rows)), store.page):
                    store.calls.append(
                        ("list_object_versions", {"Prefix": Prefix}))
                    page = {"Versions": [], "DeleteMarkers": []}
                    for key, version, marker, latest in rows[
                            start:start + store.page]:
                        page["DeleteMarkers" if marker else "Versions"].append(
                            {"Key": key, "VersionId": version,
                             "IsLatest": latest})
                    yield page

        return _Pages()


class LookedUpTogetherTests(unittest.TestCase):
    """Names given one by one are looked up by what they share."""

    def test_sizes_of_files_side_by_side_are_one_listing(self):
        c = _Store({f"d/{i}": i for i in range(20)})
        sizes = _model(c).object_sizes([f"d/{i}" for i in range(25)])
        self.assertEqual(sizes, {f"d/{i}": i for i in range(20)})
        self.assertEqual(len(c.calls), 1)

    def test_one_key_is_not_a_walk_through_its_namesakes(self):
        c = _Store({"app": 0, **{f"app.{i}": 1 for i in range(30)}}, page=10)
        self.assertEqual(_model(c).object_sizes(["app"]), {"app": 0})
        self.assertEqual([kw.get("MaxKeys") for _n, kw in c.calls], [1])

    def test_what_a_large_folder_leaves_open_is_asked_by_name(self):
        c = _Store({f"d/{i:03d}": i for i in range(100)}, page=10)
        wanted = ["d/001", "d/050", "d/099", "d/none"]
        self.assertEqual(_model(c).object_sizes(wanted),
                         {"d/001": 1, "d/050": 50, "d/099": 99})
        self.assertEqual(len(c.calls), 4)

    def test_sibling_folders_are_one_listing_of_their_parent(self):
        c = _Store({"up/a/x": 1, "up/b/": 0, "up/c/d/": 0, "up/file": 1})
        names = ["up/a/", "up/b/", "up/c/", "up/none/", "up/file/"]
        self.assertEqual(_model(c).existing_keys(names),
                         {"up/a/", "up/b/", "up/c/"})
        # "up/file/" is no folder, and beside "up/file" that takes asking.
        self.assertEqual([(kw["Prefix"], kw.get("Delimiter"))
                          for kw in c.calls_of("list_objects_v2")],
                         [("up/", "/"), ("up/file/", None)])

    def test_folders_of_a_new_parent_cost_one_question_more(self):
        c = _Store({"other": 1})
        self.assertEqual(
            _model(c).existing_keys([f"new/{i}/" for i in range(9)]), set())
        self.assertEqual(len(c.calls), 2)

    def test_folders_beyond_the_first_page_are_still_found(self):
        c = _Store({f"up/{i:03d}/x": 1 for i in range(50)}, page=10)
        names = ["up/001/", "up/040/", "up/049/", "up/none/"]
        self.assertEqual(_model(c).existing_keys(names), set(names[:3]))
        self.assertEqual(len(c.calls), 4)

    def test_a_folder_with_an_empty_name_is_not_taken_for_its_parent(self):
        c = _Store({"a//x": 1, "b/x": 1})
        self.assertEqual(_model(c).existing_keys(["a//", "b/", "c/", "d//"]),
                         {"a//", "b/"})


    def test_a_file_of_the_same_name_may_hide_the_folder(self):
        """MinIO leaves "up/b/" out of a listing that has a file "up/b"."""
        class _Hides(_Store):
            def list_objects_v2(self, **kw):
                page = super().list_objects_v2(**kw)
                page["CommonPrefixes"] = [
                    row for row in page["CommonPrefixes"]
                    if row["Prefix"][:-1] not in self.objects]
                return page

        c = _Hides({"up/a/x": 1, "up/b": 1, "up/b/x": 1, "up/c": 1})
        self.assertEqual(_model(c).existing_keys(["up/a/", "up/b/", "up/c/"]),
                         {"up/a/", "up/b/"})


class OverlappingSelectionTests(unittest.TestCase):

    def test_what_a_selected_folder_holds_is_deleted_once(self):
        c = _Store({"d/a": 1, "d/e/b": 1, "f": 1, "g/h": 1})
        done = []
        _model(c).delete_keys(["d/a", "d/", "f", "d/e/", "d/", "g/"],
                              done_cb=done.append)
        self.assertEqual(sorted(done), list(range(6)))
        gone = [o["Key"] for call in c.calls_of("delete_objects")
                for o in call["Delete"]["Objects"]]
        self.assertEqual(sorted(gone), ["d/a", "d/e/b", "f", "g/h"])
        self.assertEqual(len(c.calls_of("list_objects_v2")), 2)


class UndoTogetherTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    @staticmethod
    def _removed(client):
        return sorted((o["Key"], o["VersionId"])
                      for call in client.calls_of("delete_objects")
                      for o in call["Delete"]["Objects"])

    def test_selected_files_are_one_listing_and_one_delete(self):
        rows = [row for i in range(20)
                for row in ((f"d/{i:02d}", f"m{i}", True),
                            (f"d/{i:02d}", f"v{i}", False))]
        c = _Store(versions=rows + [("d/other", "mx", True)])
        Worker(_model(c), [(f"d/{i:02d}", None) for i in range(20)]).undelete()
        self.assertEqual(len(c.calls_of("list_object_versions")), 1)
        self.assertEqual(len(c.calls_of("delete_objects")), 1)
        self.assertEqual(self._removed(c),
                         sorted((f"d/{i:02d}", f"m{i}") for i in range(20)))

    def test_a_key_is_settled_without_paging_through_its_namesakes(self):
        c = _Store(versions=[("app", "m", True), ("app", "v", False)] + [
            (f"app.{i:03d}", "v", False) for i in range(50)], page=10)
        self.assertEqual(_model(c).undelete("app"), 1)
        self.assertEqual(len(c.calls_of("list_object_versions")), 1)

    def test_files_a_crowded_folder_hides_are_asked_by_name(self):
        rows = [(f"d/{i:03d}", "v", False) for i in range(200)]
        for at in (150, 100, 2):
            rows.insert(at, (rows[at][0], "m", True))
        keys = [rows[at][0] for at in (2, 101, 152)]
        c = _Store(versions=rows, page=10)
        self.assertEqual(
            _model(c).undelete_rows([(key, None) for key in keys]), 3)
        self.assertEqual(self._removed(c), [(key, "m") for key in keys])
        # One page together, then one each for the two it did not reach.
        self.assertEqual(len(c.calls_of("list_object_versions")), 3)

    def test_an_older_marker_is_not_an_undo(self):
        """The file was deleted and uploaded again since."""
        c = _Store(versions=[("a", "v2", False), ("a", "m", True),
                             ("b", "m", True), ("c", "m", True)])
        self.assertEqual(_model(c).undelete_rows(
            [("a", None), ("b", None), ("c", None)]), 2)
        self.assertEqual(self._removed(c), [("b", "m"), ("c", "m")])

    def test_a_folder_and_a_file_in_it_count_once(self):
        c = _Store(versions=[("d/a", "m", True), ("d/b", "m", True)])
        self.assertEqual(
            _model(c).undelete_rows([("d/", None), ("d/a", None)]), 2)

    def test_cancel_removes_nothing(self):
        c = _Store(versions=[("a", "m", True)])
        event = threading.Event()
        event.set()
        with self.assertRaises(TransferCancelled):
            _model(c).undelete_rows([("a", None)], cancel_event=event)
        self.assertEqual(c.calls_of("delete_objects"), [])


class NothingToWriteTests(unittest.TestCase):

    class _Tags(FakeS3Client):
        def get_object_tagging(self, **kw):
            self.calls.append(("get_object_tagging", kw))
            return {"TagSet": [{"Key": "a", "Value": "1"},
                               {"Key": "b", "Value": ""}]}

        def put_object_tagging(self, **kw):
            self.calls.append(("put_object_tagging", kw))

    def test_tags_already_there_are_not_written_again(self):
        for change, writes in (({"add": {"a": "1"}}, 0),
                               ({"remove": ["none"]}, 0),
                               ({"add": {"a": "2"}}, 1),
                               ({"add": {"c": ""}}, 1),
                               ({"remove": ["b"]}, 1),
                               ({"add": {"a": "1"}, "replace": True}, 1)):
            c = self._Tags()
            _model(c).update_object_tags("k", **change)
            self.assertEqual(
                len(c.calls_of("put_object_tagging")), writes, change)

    def test_a_move_to_a_profile_removes_sources_in_one_request(self):
        _ensure_qapp()
        c = FakeS3Client()
        m = _model(c)
        m.copy_to_model = lambda *_a, **_kw: None
        m.copy_prefix_to_model = lambda *_a, **_kw: ["d/", "d/x"]
        there = _model(FakeS3Client())
        there.bucket = "other"
        Worker(m, [("a", "a", False), ("d/", "d/", True), ("b", "b", False)],
               dest_model=there).move_to_profile()
        self.assertEqual(c.calls_of("delete_object"), [])
        [call] = c.calls_of("delete_objects")
        self.assertEqual([o["Key"] for o in call["Delete"]["Objects"]],
                         ["a", "d/", "d/x", "b"])

    def test_a_backend_without_conditional_writes_is_asked_once(self):
        """Each refusal came after the whole body had been sent."""
        class _Client(FakeS3Client):
            def put_object(self, **kw):
                self.calls.append(("put_object", kw))
                raise ClientError({"Error": {"Code": "NotImplemented"}},
                                  "PutObject")

        c = _Client()
        m = _model(c)
        m.supports_conditional_create = lambda: True
        with tempfile.NamedTemporaryFile() as handle:
            for key in "abc":
                m.upload_file(handle.name, key, if_none_match=True)
        self.assertEqual(len(c.calls_of("put_object")), 1)
        self.assertEqual(len(c.calls_of("upload_file")), 3)
        self.assertTrue(m.clone_for_worker()._conditional_writes_refused())


class OldVersionDownloadTests(_StubbedClientCase):

    def _download(self, client, size=None):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "k")
            _model(client).download_object_version("k", "v1", out, size=size)
            with open(out, "rb") as handle:
                return handle.read()

    def test_a_known_size_costs_one_get_of_that_version(self):
        client, stub = self._client()
        stub.add_response("get_object", self._get(b"old"), {
            "Bucket": "b", "Key": "k", "VersionId": "v1"})
        with stub:
            self.assertEqual(self._download(client, size=3), b"old")
        stub.assert_no_pending_responses()

    def test_an_unknown_size_is_asked_for_once(self):
        client, stub = self._client()
        stub.add_response("head_object", {"ContentLength": 3, "ETag": '"x"'})
        stub.add_response("get_object", self._get(b"old"))
        with stub:
            self.assertEqual(self._download(client), b"old")
        stub.assert_no_pending_responses()


class ZipReadsAheadTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    class _Model:
        parallel_files = 4

        def __init__(self, fail=""):
            self.fail, self.lock = fail, threading.Lock()
            self.open, self.most, self.started = 0, 0, []

        def stream_object(self, key, cancel_event=None):
            with self.lock:
                self.started.append(key)
                self.open += 1
                self.most = max(self.most, self.open)
            time.sleep(0.01)
            with self.lock:
                self.open -= 1
            if key == self.fail:
                raise OSError("gone")
            yield key.encode()
            yield b"!"

    def _zip(self, model, tmp, size=5, count=30):
        path = os.path.join(tmp, "a.zip")
        worker = Worker(model, [(path, "", f"k{i:02d}", False, size)
                                for i in range(count)])
        errors = []
        worker.error.connect(errors.append)
        worker.zip_download()
        return path, errors

    def test_small_files_are_fetched_side_by_side_and_kept_in_order(self):
        model = self._Model()
        with tempfile.TemporaryDirectory() as tmp:
            path, errors = self._zip(model, tmp)
            self.assertEqual(errors, [])
            with zipfile.ZipFile(path) as archive:
                names = archive.namelist()
                self.assertEqual(names, [f"k{i:02d}" for i in range(30)])
                for name in names:
                    self.assertEqual(archive.read(name),
                                     name.encode() + b"!")
        self.assertEqual(sorted(model.started), names)
        self.assertGreater(model.most, 1)
        self.assertLessEqual(model.most, 4)

    def test_large_files_are_streamed_one_at_a_time(self):
        model = self._Model()
        with tempfile.TemporaryDirectory() as tmp:
            self._zip(model, tmp, size=Worker.ZIP_AHEAD_BYTES + 1, count=5)
        self.assertEqual(model.most, 1)

    def test_a_failure_leaves_no_archive_and_stops_reading_ahead(self):
        model = self._Model(fail="k02")
        with tempfile.TemporaryDirectory() as tmp:
            _path, errors = self._zip(model, tmp, count=100)
            self.assertEqual(len(errors), 1)
            self.assertEqual(os.listdir(tmp), [])
        self.assertLess(len(model.started), 20)
