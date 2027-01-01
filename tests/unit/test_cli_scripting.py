"""s3duck-cli for scripts: --json, cat, stat, verify and restore."""

import contextlib
import hashlib
import io
import json
import os
import tempfile
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import botocore.exceptions

import s3duck_cli

from core.entries import Item
from core.manifest import build_manifest
from core.objects import restore_refusal_is_a_skip
from model import FSObjectType, Model
from s3duck_cli import EXIT_FAILED, EXIT_OK, EXIT_USAGE, main
from tests.support import make_model

WHEN = datetime(2026, 1, 31, 12, 0, tzinfo=timezone.utc)


def _md5(body) -> str:
    return hashlib.md5(body).hexdigest()


def _missing():
    return botocore.exceptions.ClientError(
        {"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")


class _Bucket:
    """The Model calls these commands make, over ``{key: bytes}``."""

    metadata_from_head = Model.metadata_from_head
    stored_checksum = staticmethod(Model.stored_checksum)
    _sse_args = staticmethod(Model._sse_args)

    def __init__(self, case, bucket):
        self.case, self.bucket = case, bucket
        self.read_only = case.read_only
        self.parallel_files = 4

    def enter_bucket(self, bucket):
        self.bucket = bucket

    def _rows(self, prefix=""):
        return [(k, v) for k, v in sorted(self.case.store.items())
                if k.startswith(prefix)]

    def list_buckets(self):
        return [Item("one", FSObjectType.BUCKET, "", 0)]

    def list(self, prefix):
        out = [Item("sub", FSObjectType.FOLDER, "", 0)]
        return out + [Item(k[len(prefix):], FSObjectType.FILE, WHEN, len(v),
                           storage_class="STANDARD", etag=_md5(v))
                      for k, v in self._rows(prefix)
                      if "/" not in k[len(prefix):]]

    def list_tree(self, prefix="", with_etag=False):
        return {k[len(prefix):]: (len(v), 100.0) + (
            # Under SSE-KMS the ETag is no digest of the bytes.
            (_md5(b"kms" + v if k in self.case.opaque else v),)
            if with_etag else ())
            for k, v in self._rows(prefix) if not k.endswith("/")}

    def scan_prefix(self, prefix=""):
        for k, v in self._rows(prefix):
            yield k, len(v), self.case.classes.get(k, "STANDARD"), _md5(v), WHEN

    def list_object_digests(self, prefix=""):
        return [(k, len(v), _md5(v), WHEN) for k, v in self._rows(prefix)]

    def get_keys(self, prefix, log_fn=None):
        return [(k, len(v)) for k, v in self._rows(prefix)]

    def head_with_checksum(self, key):
        if key not in self.case.store:
            raise _missing()
        body = self.case.store[key]
        return {"ContentLength": len(body), "ETag": f'"{_md5(body)}"',
                "LastModified": WHEN, **self.case.heads.get(key, {})}

    def object_properties(self, key):
        head = self.head_with_checksum(key)
        if key in self.case.classes:
            head["StorageClass"] = self.case.classes[key]
        return head

    def digest_verdict(self, path, etag, head=None, key=""):
        if key in self.case.opaque:
            return None
        with open(path, "rb") as handle:
            return _md5(handle.read()) == etag

    def stream_object(self, key):
        if key not in self.case.store:
            raise _missing()
        body = self.case.store[key]
        yield body[:3]
        yield body[3:]

    def restore_object(self, key, days=7, tier="Standard"):
        self.case.restored.append((key, days, tier))
        return self.case.restore_answers.get(key, (True, None))

    def upload_file(self, path, key, **_kw):
        if "bad" in key:
            raise OSError("no space")
        with open(path, "rb") as handle:
            self.case.store[key] = handle.read()

    def download_file(self, key, local_name, folder_path, **_kw):
        with open(local_name, "wb") as handle:
            handle.write(self.case.store[key])

    def copy_object(self, src_key, dst_key, dst_bucket=None, **_kw):
        self.case.store[dst_key] = self.case.store[src_key]

    def delete_keys(self, keys, done_cb=None, **_kw):
        for index, key in enumerate(keys):
            if "stuck" in key:
                raise PermissionError("denied")
            self.case.store.pop(key, None)
            done_cb(index)

    def delete_exact(self, keys, **_kw):
        for key in keys:
            self.case.store.pop(key, None)

    def presigned_get_url(self, key, expires_sec=3600):
        return f"https://signed/{key}"


class _Case(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store, self.classes, self.heads = {}, {}, {}
        self.opaque, self.restored, self.restore_answers = set(), [], {}
        self.read_only = False

    def raw(self, *argv):
        raw, err = io.BytesIO(), io.StringIO()
        out = io.TextIOWrapper(raw, encoding="ascii", write_through=True)
        code = main(["--endpoint", "http://x", *argv], out=out, err=err,
                    model_factory=lambda bucket: _Bucket(self, bucket))
        out.flush()
        return code, raw.getvalue(), err.getvalue()

    def cli(self, *argv):
        code, out, err = self.raw(*argv)
        return code, out.decode(), err

    def json(self, *argv):
        code, out, _err = self.cli(*argv, "--json")
        return code, [json.loads(line) for line in out.splitlines()]

    def write(self, rel, body):
        path = os.path.join(self.tmp.name, *rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(body)
        return path


class JsonTests(_Case):
    def test_ls(self):
        self.store = {"p/a\u00e9\n.txt": b"abc", "p/sub/b": b"z"}
        listed = {"type": "object", "bucket": "b", "key": "p/a\u00e9\n.txt",
                  "size": 3, "modified": "2026-01-31T12:00:00Z",
                  "storage_class": "STANDARD", "etag": _md5(b"abc")}
        code, rows = self.json("ls", "s3://b/p/")
        self.assertEqual(EXIT_OK, code)
        self.assertEqual(
            [{"type": "prefix", "bucket": "b", "key": "p/sub/"}, listed], rows)
        _code, rows = self.json("ls", "-r", "s3://b/p/")
        self.assertEqual(listed, rows[0])
        self.assertEqual("p/sub/b", rows[1]["key"])
        self.assertEqual([{"type": "bucket", "name": "one"}],
                         self.json("ls")[1])

    def test_the_flag_works_before_the_command_too(self):
        _code, out, _err = self.cli("--json", "ls")
        self.assertEqual("one", json.loads(out)["name"])

    def test_du_and_presign(self):
        self.store = {"p/a": b"abc", "p/d/b": b"z"}
        _code, rows = self.json("du", "-b", "s3://b/p/")
        self.assertEqual(
            [("direct", "s3://b/p/", 3, 1), ("folder", "s3://b/p/d/", 1, 1),
             ("total", "s3://b/p/", 4, 2)],
            [(r["scope"], r["location"], r["bytes"], r["objects"])
             for r in rows])
        self.assertEqual(
            [{"type": "link", "location": "s3://b/p/a",
              "url": "https://signed/p/a", "expires_in": 60}],
            self.json("presign", "s3://b/p/a", "--expires", "60")[1])

    def test_cp_reports_each_file_and_a_summary(self):
        self.write("src/bad.txt", b"1")
        good = self.write("src/good.txt", b"2")
        code, rows = self.json("cp", "-r", os.path.dirname(good), "s3://b/up/")
        self.assertEqual(EXIT_FAILED, code)
        by_status = {r["status"]: r for r in rows if r["type"] == "result"}
        self.assertEqual(
            {"type": "result", "action": "upload", "status": "ok",
             "source": good, "destination": "s3://b/up/good.txt"},
            by_status["ok"])
        self.assertEqual("no space", by_status["failed"]["error"])
        self.assertEqual({"type": "summary", "total": 2, "failed": 1,
                          "dry_run": False}, rows[-1])

    def test_quiet_keeps_failures_plans_and_the_summary(self):
        self.write("src/bad.txt", b"1")
        folder = os.path.dirname(self.write("src/good.txt", b"2"))
        _code, rows = self.json("-q", "cp", "-r", folder, "s3://b/up/")
        self.assertEqual(["failed", None], [r.get("status") for r in rows])
        _code, rows = self.json("-q", "cp", "-r", "--dry-run", folder,
                                "s3://b/up/")
        self.assertEqual(["planned", "planned", None],
                         [r.get("status") for r in rows])
        self.assertTrue(rows[-1]["dry_run"])

    def test_mv_is_ok_only_once_the_source_is_gone(self):
        self.store = {"in/a": b"1", "in/stuck": b"2"}
        code, rows = self.json("mv", "-r", "s3://b/in/", "s3://b/out/")
        self.assertEqual(EXIT_FAILED, code)
        status = {r["source"]: r["status"] for r in rows
                  if r["type"] == "result"}
        self.assertEqual({"s3://b/in/a": "ok", "s3://b/in/stuck": "failed"},
                         status)
        self.assertEqual(1, rows[-1]["failed"])

    def test_rm(self):
        self.store = {"t/": b"", "t/a": b"1", "t/stuck": b"2"}
        code, rows = self.json("rm", "-r", "-f", "s3://b/t/")
        self.assertEqual(EXIT_FAILED, code)
        self.assertEqual(
            {"s3://b/t/": "ok", "s3://b/t/a": "ok", "s3://b/t/stuck": "failed"},
            {r["location"]: r["status"] for r in rows[:-1]})
        self.assertEqual((3, 1), (rows[-1]["total"], rows[-1]["failed"]))

    def test_sync_names_both_ends(self):
        path = self.write("src/a.txt", b"1")
        self.store = {"s/old": b"x"}
        code, rows = self.json("sync", "--delete", "--force",
                               os.path.dirname(path), "s3://b/s/")
        self.assertEqual(EXIT_OK, code)
        self.assertEqual(
            [{"type": "result", "action": "upload", "status": "ok",
              "source": path, "destination": "s3://b/s/a.txt"},
             {"type": "result", "action": "delete_remote", "status": "ok",
              "location": "s3://b/s/old"}], rows[:-1])
        self.assertEqual(2, rows[-1]["total"])

    def test_sync_between_prefixes_and_down(self):
        self.store = {"s/a": b"1"}
        _code, rows = self.json("sync", "s3://b/s/", "s3://b/t/")
        self.assertEqual(("copy", "s3://b/s/a", "s3://b/t/a"),
                         tuple(rows[0][k] for k in
                               ("action", "source", "destination")))
        _code, rows = self.json("sync", "--dry-run", "s3://b/s/",
                                self.tmp.name)
        self.assertEqual(("planned", os.path.join(self.tmp.name, "a")),
                         (rows[0]["status"], rows[0]["destination"]))

    def test_an_error_is_json_as_well(self):
        code, rows = self.json("cp", "-r", "s3://b/none/", self.tmp.name)
        self.assertEqual(EXIT_FAILED, code)
        self.assertEqual("error", rows[-1]["type"])
        self.assertEqual(EXIT_FAILED, rows[-1]["exit_status"])


class CatTests(_Case):
    def test_bytes_come_out_unchanged(self):
        self.store = {"a": b"\x00\xff\r\nend", "c": b"more"}
        code, out, err = self.raw("cat", "s3://b/a", "s3://b/c")
        self.assertEqual((EXIT_OK, b"\x00\xff\r\nendmore", ""),
                         (code, out, err))

    def test_refusals(self):
        code, out, err = self.raw("cat", "s3://b/none")
        self.assertEqual((EXIT_FAILED, b""), (code, out))
        self.assertIn("no such object: s3://b/none", err)
        self.store = {"a": b"1"}
        for argv in (["cat", "s3://b/p/"], ["cat", "s3://b/*.gz"],
                     ["cat", "file"], ["--json", "cat", "s3://b/a"],
                     ["cat", "s3://b/a", "s3://b/p/"]):
            code, out, _err = self.raw(*argv)
            self.assertEqual(EXIT_USAGE, code, argv)
            self.assertNotIn(b"1", out.split(b"{")[0])

    def test_a_closed_pipe_is_quiet(self):
        self.store = {"a": b"1"}
        with patch.object(_Bucket, "stream_object",
                          side_effect=BrokenPipeError):
            self.assertEqual((EXIT_FAILED, b"", ""),
                             self.raw("cat", "s3://b/a"))


class StatTests(_Case):
    def test_json_and_text(self):
        self.store = {"a": b"abc"}
        self.heads["a"] = {
            "ContentType": "text/plain", "Metadata": {"owner": "me"},
            "StorageClass": "GLACIER", "Restore": 'ongoing-request="true"',
            "ServerSideEncryption": "AES256", "ChecksumCRC32": "AAAA"}
        code, rows = self.json("stat", "s3://b/a")
        self.assertEqual(EXIT_OK, code)
        for name, value in {
                "type": "object", "key": "a", "size": 3,
                "storage_class": "GLACIER", "restore": "in-progress",
                "encryption": "AES256", "checksum_algorithm": "CRC32",
                "checksum": "AAAA", "metadata": {"owner": "me"},
                "modified": "2026-01-31T12:00:00Z"}.items():
            self.assertEqual(value, rows[0][name], name)
        _code, out, _err = self.cli("stat", "s3://b/a")
        self.assertIn("s3://b/a\n  size: 3\n", out)
        self.assertIn("  x-amz-meta-owner: me\n", out)
        self.assertNotIn("kms-key", out)

    def test_one_missing_does_not_hide_the_others(self):
        self.store = {"a": b"abc"}
        code, rows = self.json("stat", "s3://b/none", "s3://b/a")
        self.assertEqual(EXIT_FAILED, code)
        self.assertEqual("no such object", rows[0]["error"])
        self.assertEqual("a", rows[1]["key"])


class VerifyTests(_Case):
    def _tree(self):
        for rel, body in {"ok": b"same", "d/diff": b"here", "size": b"12",
                          "gone": b"x", "kms": b"k"}.items():
            self.write("t/" + rel, body)
        self.store = {"p/ok": b"same", "p/d/diff": b"HERE", "p/size": b"1",
                      "p/kms": b"k", "p/more": b"m"}
        self.opaque = {"p/kms"}
        return os.path.join(self.tmp.name, "t")

    def _statuses(self, rows, strip):
        return {r["location"][len(strip):]: r["status"] for r in rows[:-1]}

    def test_upward(self):
        root = self._tree()
        code, rows = self.json("verify", root, "s3://b/p/")
        self.assertEqual(EXIT_FAILED, code)
        self.assertEqual(
            {"ok": "ok", "d/diff": "mismatch", "size": "mismatch",
             "gone": "missing", "kms": "unverified"},
            self._statuses(rows[:-2] + rows[-1:], root + os.sep))
        self.assertEqual(("extra", "s3://b/p/more"),
                         (rows[-2]["status"], rows[-2]["location"]))
        self.assertEqual(
            (6, 3, 2, 1), tuple(rows[-1][k] for k in
                                ("total", "failed", "mismatch", "missing")))

    def test_downward(self):
        root = self._tree()
        _code, rows = self.json("verify", "s3://b/p/", root)
        self.assertEqual(
            {"ok": "ok", "d/diff": "mismatch", "size": "mismatch",
             "more": "missing", "kms": "unverified"},
            self._statuses(rows[:-2] + rows[-1:], "s3://b/p/"))
        self.assertEqual(os.path.join(root, "gone"), rows[-2]["location"])

    def test_strict_and_filters(self):
        root = self._tree()
        only = ("--exclude", "*", "--include", "ok", "--include", "kms")
        self.assertEqual(
            EXIT_OK, self.cli("verify", *only, root, "s3://b/p/")[0])
        code, out, _err = self.cli("verify", "--strict", *only, root,
                                   "s3://b/p/")
        self.assertEqual(EXIT_FAILED, code)
        self.assertIn("unverified\t", out)

    def test_a_listed_md5_settles_it_without_a_request(self):
        """A HEAD is for what the listing leaves open: a file that differs
        from its ETag, or an object whose ETag is no digest."""
        root = self._tree()
        asked = []
        real = _Bucket.head_with_checksum
        with patch.object(_Bucket, "head_with_checksum", autospec=True,
                          side_effect=lambda model, key:
                          asked.append(key) or real(model, key)):
            self.cli("verify", root, "s3://b/p/")
        self.assertEqual(["p/d/diff", "p/kms"], sorted(asked))

    def test_an_encrypted_bucket_is_hashed_once(self):
        """After the first opaque ETag the rest are not tried against
        theirs first."""
        for i in range(6):
            self.write(f"k/{i}", b"body")
            self.store[f"k/{i}"] = b"body"
        self.opaque = set(self.store)
        self.heads = {key: {"ServerSideEncryption": "aws:kms"}
                      for key in self.store}
        with patch.object(_Bucket, "parallel_files", 1, create=True), \
                patch.object(s3duck_cli.Cli, "_workers", return_value=1), \
                patch.object(s3duck_cli, "file_matches_etag",
                             return_value=False) as tried:
            self.cli("verify", os.path.join(self.tmp.name, "k"), "s3://b/k/")
        self.assertEqual(1, tried.call_count)

    def test_nothing_checked_is_a_failure(self):
        root = self._tree()
        code, _out, err = self.cli("verify", "--exclude", "*", root,
                                   "s3://b/p/")
        self.assertEqual(EXIT_FAILED, code)
        self.assertIn("nothing to verify", err)

    def test_one_file(self):
        path = self.write("one", b"same")
        self.store = {"p/one": b"same"}
        for argv in ((path, "s3://b/p/one"), (path, "s3://b/p/"),
                     ("s3://b/p/one", path)):
            self.assertEqual(EXIT_OK, self.cli("verify", *argv)[0], argv)
        self.assertEqual(EXIT_FAILED,
                         self.cli("verify", path, "s3://b/none")[0])

    def test_an_object_that_cannot_be_read_is_an_error(self):
        path = self.write("one", b"same")
        with patch.object(_Bucket, "head_with_checksum",
                          side_effect=PermissionError("denied")):
            code, _out, err = self.cli("verify", path, "s3://b/one")
        self.assertEqual(EXIT_FAILED, code)
        self.assertIn("denied", err)

    def _manifest(self):
        text = build_manifest(
            [("p/a", 1, _md5(b"1"), WHEN), ("p/gone", 1, "x", WHEN),
             ("p/new", 3, _md5(b"old"), WHEN)], "b", "p/")
        return self.write("m.csv", text.encode())

    def test_manifest(self):
        self.store = {"p/a": b"1", "p/new": b"new", "p/more": b"", "q": b""}
        code, rows = self.json("verify", "--manifest", self._manifest())
        self.assertEqual(EXIT_FAILED, code)
        self.assertEqual({"a": "ok", "gone": "missing", "new": "mismatch",
                          "more": "extra"}, self._statuses(rows, "s3://b/p/"))

    def test_manifest_below_a_narrower_prefix(self):
        """Keys outside the prefix asked about are not missing."""
        self.store = {"p/a": b"1"}
        code, _rows = self.json("verify", "--manifest", self._manifest(),
                                "--exclude", "gone", "--exclude", "new",
                                "s3://other/p/")
        self.assertEqual(EXIT_OK, code)

    def test_usage(self):
        bad = self.write("x.csv", b"key,size\n")
        for argv, code in (
                (["a", "b"], EXIT_USAGE), (["s3://b/a"], EXIT_USAGE),
                (["s3://b/a", "s3://b/c"], EXIT_USAGE),
                (["--manifest", bad], EXIT_FAILED),
                (["--manifest", bad, "s3://b/", "s3://c/"], EXIT_USAGE)):
            self.assertEqual(code, self.cli("verify", *argv)[0], argv)


class VerdictTests(unittest.TestCase):
    """What could not be compared passes a download and not a verify."""

    def test_an_opaque_etag_is_neither_right_nor_wrong(self):
        model = make_model(bucket="b")
        with tempfile.NamedTemporaryFile() as handle:
            handle.write(b"abc")
            handle.flush()
            kms = {"ServerSideEncryption": "aws:kms"}
            self.assertIsNone(
                model.digest_verdict(handle.name, "0" * 32, head=kms))
            self.assertIs(
                True, model.verify_download(handle.name, "0" * 32, head=kms))
            self.assertIsNone(
                model.digest_verdict(handle.name, "0" * 32 + "-2"))
            self.assertIs(
                True, model.digest_verdict(handle.name, _md5(b"abc")))
            self.assertIs(
                False, model.digest_verdict(handle.name, "0" * 32))
            self.assertIs(
                False, model.verify_download(handle.name, "0" * 32))


class RestoreTests(_Case):
    def setUp(self):
        super().setUp()
        self.store = {"c/": b"", "c/cold": b"1", "c/deep": b"2",
                      "c/hot": b"3"}
        self.classes = {"c/cold": "GLACIER", "c/deep": "DEEP_ARCHIVE"}

    def test_only_archived_objects_are_asked_for(self):
        code, rows = self.json("restore", "-r", "--days", "3", "--tier",
                               "Bulk", "s3://b/c/")
        self.assertEqual(EXIT_OK, code)
        self.assertEqual([("c/cold", 3, "Bulk"), ("c/deep", 3, "Bulk")],
                         sorted(self.restored))
        self.assertEqual((3, 2, 1), tuple(
            rows[-1][k] for k in ("total", "requested", "skipped")))

    def test_dry_run_and_wildcard(self):
        code, out, _err = self.cli("restore", "--dry-run", "s3://b/c/*")
        self.assertEqual(EXIT_OK, code)
        self.assertIn("restore\ts3://b/c/cold\n", out)
        self.assertNotIn("hot", out)
        self.assertEqual([], self.restored)

    def test_running_is_skipped_and_refused_fails(self):
        self.restore_answers = {
            "c/cold": (False, "Restore is already in progress for this object.")}
        self.assertEqual(EXIT_OK, self.cli("restore", "s3://b/c/cold")[0])
        self.restore_answers["c/deep"] = (False, "AccessDenied: no")
        code, _out, err = self.cli("restore", "-r", "s3://b/c/")
        self.assertEqual(EXIT_FAILED, code)
        self.assertIn("AccessDenied", err)

    def test_refusals(self):
        self.assertEqual(EXIT_USAGE, self.cli("restore", "s3://b/c/")[0])
        self.assertEqual(EXIT_FAILED, self.cli("restore", "s3://b/none")[0])
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(
                EXIT_USAGE,
                self.cli("restore", "--days", "0", "s3://b/c/cold")[0])
        self.read_only = True
        self.assertEqual(EXIT_FAILED, self.cli("restore", "s3://b/c/cold")[0])
        self.assertEqual([], self.restored)

    def test_the_rule_shared_with_the_window(self):
        self.assertTrue(restore_refusal_is_a_skip("InvalidObjectState: x"))
        self.assertFalse(restore_refusal_is_a_skip("SlowDown: x"))


if __name__ == "__main__":
    unittest.main()
