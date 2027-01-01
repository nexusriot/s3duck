"""s3duck-cli: the profile's transfer settings, rm / mv / du
/ presign, wildcards, include/exclude rules, --checksum and s3-to-s3."""

import hashlib
import io
import os
import tempfile
import unittest
from datetime import datetime
from unittest.mock import patch

from PyQt6.QtCore import QSettings

import s3duck_cli
from core.transfer_settings import (
    apply_transfer_settings, rate_limit_now, read_transfer_settings,
)
from model import Model
from s3duck_cli import EXIT_FAILED, EXIT_OK, EXIT_USAGE, main
from utils import Crypto, set_session_key


def _md5(body) -> str:
    return hashlib.md5(body).hexdigest()


class _Bucket:
    """One bucket of a shared in-memory store, with the Model calls the CLI
    makes. ``store`` maps ``(bucket, key)`` to bytes."""

    def __init__(self, store, bucket, log, read_only=False, etags=None):
        self.store, self.bucket, self.log = store, bucket, log
        self.read_only = read_only
        self.etags = etags if etags is not None else {}
        self.parallel_files = 2

    def enter_bucket(self, bucket):
        self.bucket = bucket

    def _guard(self):
        if self.read_only:
            raise PermissionError("read-only profile")

    def _mine(self, prefix=""):
        return sorted((key, body) for (bucket, key), body in self.store.items()
                      if bucket == self.bucket and key.startswith(prefix))

    def list_tree(self, prefix="", with_etag=False):
        out = {}
        for key, body in self._mine(prefix):
            if key.endswith("/") or key == prefix:
                continue
            entry = (len(body), 100.0)
            if with_etag:
                entry += (self.etags.get((self.bucket, key), _md5(body)),)
            out[key[len(prefix):]] = entry
        return out

    def get_keys(self, prefix, log_fn=None):
        return [(key, len(body)) for key, body in self._mine(prefix)]

    def object_sizes(self, keys):
        return {key: len(body) for key, body in self._mine() if key in keys}

    def upload_file(self, path, key, **_kw):
        self._guard()
        with open(path, "rb") as handle:
            self.store[(self.bucket, key)] = handle.read()
        self.log.append(("upload", self.bucket, key))

    def download_file(self, key, local_name, folder_path, **_kw):
        with open(local_name, "wb") as handle:
            handle.write(self.store[(self.bucket, key)])
        self.log.append(("download", self.bucket, key))

    def copy_object(self, src_key, dst_key, dst_bucket=None, **kw):
        self._guard()
        target = (dst_bucket or self.bucket, dst_key)
        self.store[target] = self.store[(self.bucket, src_key)]
        self.log.append(("copy", self.bucket, src_key, *target,
                         kw.get("size")))

    def delete_keys(self, keys, done_cb=None, **_kw):
        self._guard()
        self.log.append(("delete_keys", self.bucket, tuple(keys)))
        for index, key in enumerate(keys):
            if key.endswith("/"):
                raise AssertionError("a marker went to the prefix-walk delete")
            self.store.pop((self.bucket, key), None)
            if done_cb is not None:
                done_cb(index)
        return True

    def delete_exact(self, keys, **_kw):
        self._guard()
        self.log.append(("delete_exact", self.bucket, tuple(keys)))
        for key in keys:
            self.store.pop((self.bucket, key), None)
        return True

    def presigned_get_url(self, key, expires_sec=3600):
        return f"https://signed/{self.bucket}/{key}?expires={expires_sec}"


class _Case(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = {}
        self.etags = {}
        self.log = []
        self.read_only = False

    def put(self, bucket, **objects):
        for key, body in objects.items():
            self.store[(bucket, key)] = body

    def keys(self, bucket, prefix=""):
        return sorted(key for (b, key) in self.store
                      if b == bucket and key.startswith(prefix))

    def cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        code = main(
            ["--endpoint", "http://x", *argv], out=out, err=err,
            model_factory=lambda bucket: _Bucket(
                self.store, bucket, self.log, self.read_only, self.etags))
        return code, out.getvalue(), err.getvalue()

    def path(self, *parts):
        return os.path.join(self.tmp.name, *parts)

    def write(self, rel, body, mtime=None):
        path = self.path(*rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(body)
        if mtime is not None:
            os.utime(path, (mtime, mtime))
        return path


class RateScheduleTests(unittest.TestCase):

    VALUES = {"rate_limit_kbps": 500, "rate_schedule": [(1320, 360, 0)]}

    def test_the_schedule_is_read_and_beats_the_plain_limit(self):
        raw = {"rate_limit_kbps": 500, "rate_limit_schedule": "22:00-06:00 = 0"}
        values = read_transfer_settings(raw.get)
        self.assertEqual(rate_limit_now(values, datetime(2026, 1, 1, 2)), 0)
        self.assertEqual(rate_limit_now(values, datetime(2026, 1, 1, 12)), 500)

    def test_a_long_run_follows_the_clock(self):
        model = Model("http://x", "us-east-1", "a", "b", "bkt", False, True)
        model.set_rate_limit(500 * 1024)
        held = model.rate_limiter
        ticks = iter([None, None])

        def _sleep(_seconds):
            next(ticks)

        with patch("s3duck_cli.rate_limit_now", side_effect=[500, 0, 200]):
            with self.assertRaises(StopIteration):
                s3duck_cli.follow_rate_schedule(model, self.VALUES, _sleep)
        self.assertEqual(held.rate_bps, 0)
        self.assertEqual(model.rate_limiter.rate_bps, 200 * 1024)


class CaseFoldingDiskTests(_Case):

    def test_names_that_are_one_file_there_are_refused(self):
        self.put("b", **{"d/Readme": b"1", "d/README": b"2"})
        with patch("s3duck_cli.sys.platform", "darwin"):
            code, _out, err = self.cli(
                "mv", "-r", "s3://b/d/", self.path("out"))
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("more than one source", err)
        self.assertEqual(len(self.keys("b")), 2)


class TransferSettingsTests(unittest.TestCase):
    """REGRESSION: model_for_profile built its Model with none of the
    Transfer settings, so a cron upload ignored the storage class, upload
    rules, part size, limits and verification the window applies."""

    SAVED = {
        "transfer_concurrency": "7", "parallel_files": "3",
        "rate_limit_kbps": "512", "verify_downloads": "true",
        "resumable_uploads": "false", "multipart_threshold_mb": "64",
        "multipart_chunksize_mb": "32", "upload_storage_class": "STANDARD_IA",
        "upload_sse": "aws:kms", "upload_kms_key": "key-1",
        "upload_checksum": "SHA256", "detect_content_type": "false",
        "content_type_overrides": "log = text/plain",
        "upload_rules": "archive/* -> class=GLACIER, tag:team=infra",
    }

    def _model(self):
        return Model("http://minio:9000", "us-east-1", "AK", "SK", "",
                     False, True)

    def _check(self, model):
        self.assertEqual(model.transfer_concurrency, 7)
        self.assertEqual(model.parallel_files, 3)
        self.assertEqual(int(model.rate_limiter.rate_bps), 512 * 1024)
        self.assertTrue(model.verify_downloads)
        self.assertFalse(model.resumable_uploads)
        self.assertEqual((model.multipart_threshold_mb,
                          model.multipart_chunksize_mb), (64, 32))
        self.assertEqual(model.upload_extra_args["StorageClass"],
                         "STANDARD_IA")
        self.assertEqual(model.upload_extra_args["ServerSideEncryption"],
                         "aws:kms")
        self.assertEqual(model.upload_extra_args["SSEKMSKeyId"], "key-1")
        self.assertEqual(model.upload_extra_args["ChecksumAlgorithm"],
                         "SHA256")
        self.assertFalse(model.detect_content_type)
        self.assertEqual(model.content_type_overrides, {"log": "text/plain"})
        self.assertEqual(
            [(r["pattern"], r["storage_class"], r["tags"])
             for r in model.upload_rules],
            [("archive/*", "GLACIER", {"team": "infra"})])

    def test_saved_values_reach_the_model(self):
        model = self._model()
        apply_transfer_settings(
            model, read_transfer_settings(
                lambda key, default=None: self.SAVED.get(key, default)))
        self._check(model)

    def test_nothing_saved_leaves_the_defaults(self):
        model = self._model()
        apply_transfer_settings(
            model, read_transfer_settings(lambda key, default=None: default))
        self.assertEqual(model.transfer_concurrency,
                         Model.DEFAULT_TRANSFER_CONCURRENCY)
        self.assertEqual(model.parallel_files, Model.DEFAULT_PARALLEL_FILES)
        self.assertIsNone(model.rate_limiter)
        self.assertFalse(model.verify_downloads)
        self.assertTrue(model.resumable_uploads)
        self.assertEqual(model.multipart_chunksize_mb,
                         Model.DEFAULT_MULTIPART_CHUNKSIZE_MB)
        self.assertEqual(model.upload_extra_args, {})
        self.assertEqual(model.upload_rules, [])

    def test_a_hand_edited_number_does_not_raise(self):
        values = read_transfer_settings(
            lambda key, default=None: "four" if "parallel" in key
            or "kbps" in key else default)
        self.assertIsNone(values["parallel_files"])
        self.assertEqual(values["rate_limit_kbps"], 0)

    def test_model_for_profile_applies_them(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.addCleanup(set_session_key, "")
        ini = os.path.join(tmp.name, "s3duck.ini")
        key = Crypto.generate_key()
        crypto = Crypto(key)
        settings = QSettings(ini, QSettings.Format.IniFormat)
        settings.beginGroup("common")
        settings.setValue("key", key)
        for name, value in self.SAVED.items():
            settings.setValue(name, value)
        settings.endGroup()
        settings.beginGroup("profiles")
        settings.beginWriteArray("profiles", 1)
        settings.setArrayIndex(0)
        for name, value in (("name", "prod"), ("url", "http://minio:9000"),
                            ("region", "eu-west-1"), ("use_path", "true"),
                            ("read_only", "false"), ("no_ssl_check", "false")):
            settings.setValue(name, value)
        settings.setValue("access_key", crypto.encrypt("AK"))
        settings.setValue("secret_key", crypto.encrypt("SK"))
        settings.endArray()
        settings.endGroup()
        settings.sync()
        self._check(s3duck_cli.model_for_profile(
            QSettings(ini, QSettings.Format.IniFormat), "prod"))


class FilterAndWildcardTests(_Case):

    def test_the_last_matching_rule_wins(self):
        only_jpg = s3duck_cli.build_filter(
            [("exclude", "*"), ("include", "*.jpg")])
        self.assertFalse(only_jpg("a/b.jpg"))
        self.assertTrue(only_jpg("a/b.txt"))
        nothing = s3duck_cli.build_filter(
            [("include", "*.jpg"), ("exclude", "*")])
        self.assertTrue(nothing("a/b.jpg"))
        self.assertFalse(s3duck_cli.build_filter([])("anything"))

    def test_the_command_line_keeps_the_rules_in_order(self):
        args = s3duck_cli.build_parser().parse_args(
            ["cp", "--exclude", "*", "--include", "*.jpg", "--exclude",
             "tmp/", "a", "s3://b/"])
        self.assertEqual(args.filters, [("exclude", "*"), ("include", "*.jpg"),
                                        ("exclude", "tmp/")])

    def test_wildcard_split_and_match(self):
        self.assertEqual(s3duck_cli.split_wildcard("logs/2024/*.gz"),
                         ("logs/2024/", "*.gz"))
        self.assertEqual(s3duck_cli.split_wildcard("*.gz"), ("", "*.gz"))
        match = s3duck_cli.wildcard_matcher("a[1]-?.gz")
        self.assertTrue(match("a[1]-x.gz"))
        self.assertFalse(match("a1-x.gz"), "a bracket was read as a class")
        self.assertFalse(match("A[1]-x.gz"))

    def test_a_remote_wildcard_downloads_only_what_matches(self):
        self.put("b", **{"logs/a.gz": b"A", "logs/b.txt": b"B",
                         "logs/d/c.gz": b"C", "logsx/z.gz": b"Z"})
        code, _out, err = self.cli("cp", "s3://b/logs/*.gz", self.path("dl"))
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(sorted(os.listdir(self.path("dl"))), ["a.gz", "d"])
        self.assertTrue(os.path.exists(self.path("dl", "d", "c.gz")))

    def test_a_wildcard_matching_nothing_fails(self):
        self.put("b", **{"logs/a.txt": b"A"})
        code, _out, err = self.cli("cp", "s3://b/logs/*.gz", self.path("dl"))
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("nothing matches s3://b/logs/*.gz", err)

    def test_a_quoted_local_wildcard_and_several_sources(self):
        self.write("in/a.gz", b"A")
        self.write("in/b.gz", b"B")
        self.write("in/c.txt", b"C")
        code, _out, err = self.cli("cp", self.path("in", "*.gz"),
                                   "s3://b/up")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.keys("b"), ["up/a.gz", "up/b.gz"])
        code, _out, err = self.cli("cp", self.path("in", "a.gz"),
                                   self.path("in", "c.txt"), "s3://b/two/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.keys("b", "two/"), ["two/a.gz", "two/c.txt"])

    def test_include_and_exclude_on_cp(self):
        self.write("tree/a.jpg", b"A")
        self.write("tree/sub/b.jpg", b"B")
        self.write("tree/sub/c.txt", b"C")
        self.write("tree/tmp/d.jpg", b"D")
        code, _out, err = self.cli(
            "cp", "-r", "--exclude", "*", "--include", "*.jpg", "--exclude",
            "tmp/", self.path("tree"), "s3://b/p/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.keys("b"), ["p/a.jpg", "p/sub/b.jpg"])

    def test_include_on_sync_spares_excluded_extras_from_delete(self):
        self.write("src/a.jpg", b"A")
        self.put("b", **{"p/old.jpg": b"O", "p/notes.txt": b"N"})
        code, _out, err = self.cli(
            "sync", "--delete", "--force", "--exclude", "*", "--include",
            "*.jpg", self.path("src"), "s3://b/p/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.keys("b"), ["p/a.jpg", "p/notes.txt"])

    def test_two_sources_with_one_name_are_refused(self):
        self.write("x/a.txt", b"1")
        self.write("y/a.txt", b"2")
        code, _out, err = self.cli("mv", self.path("x", "a.txt"),
                                   self.path("y", "a.txt"), "s3://b/in/")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("more than one source", err)
        self.assertTrue(os.path.exists(self.path("x", "a.txt")))
        self.assertEqual(self.keys("b"), [])

    def test_a_dry_run_copy_changes_nothing(self):
        self.write("one.txt", b"1")
        code, out, _err = self.cli("cp", "--dry-run", self.path("one.txt"),
                                   "s3://b/in/")
        self.assertEqual(code, EXIT_OK)
        self.assertIn("upload\t", out)
        self.assertIn("s3://b/in/one.txt", out)
        self.assertEqual(self.keys("b"), [])


class RemoteToRemoteTests(_Case):

    def test_cp_one_object_and_a_prefix_server_side(self):
        self.put("b", **{"p/a.txt": b"A", "p/sub/b.txt": b"BB"})
        code, _out, err = self.cli("cp", "s3://b/p/a.txt", "s3://b/q/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.store[("b", "q/a.txt")], b"A")
        code, _out, err = self.cli("cp", "-r", "s3://b/p", "s3://other/copy")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.keys("other"), ["copy/a.txt", "copy/sub/b.txt"])
        self.assertFalse([e for e in self.log if e[0] in ("upload", "download")],
                         "bytes went through the client")
        self.assertIn(("copy", "b", "p/sub/b.txt", "other", "copy/sub/b.txt", 2),
                      self.log, "the listing's size did not reach the copy")

    def test_a_copy_onto_its_own_source_is_refused(self):
        self.put("b", **{"p/a.txt": b"A", "p/p/a.txt": b"inner"})
        for argv in (("mv", "s3://b/p/a.txt", "s3://b/p/a.txt"),
                     ("mv", "-r", "s3://b/p/", "s3://b/p/p/")):
            code, _out, err = self.cli(*argv)
            self.assertEqual(code, EXIT_FAILED, argv)
            self.assertIn("overlaps the source", err)
        self.assertEqual(self.store, {("b", "p/a.txt"): b"A",
                                      ("b", "p/p/a.txt"): b"inner"})

    def test_sync_copies_what_differs_and_deletes_extras_in_one_batch(self):
        self.put("b", **{"src/a": b"A", "src/b": b"BB", "src/c": b"C",
                         "dst/a": b"A", "dst/b": b"B", "dst/x": b"X",
                         "dst/y": b"Y"})
        code, out, _err = self.cli("sync", "--delete", "--dry-run",
                                   "s3://b/src/", "s3://b/dst/")
        self.assertEqual(code, EXIT_OK)
        self.assertIn("copy\tb\n", out)
        self.assertIn("copy\tc\n", out)
        self.assertIn("delete_remote\tx\n", out)
        self.assertNotIn("copy\ta\n", out)
        self.assertEqual(self.log, [])
        code, _out, err = self.cli("sync", "--delete", "--force",
                                   "s3://b/src/", "s3://b/dst/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual({k: self.store[("b", k)] for k in self.keys("b", "dst/")},
                         {"dst/a": b"A", "dst/b": b"BB", "dst/c": b"C"})
        self.assertEqual([e for e in self.log if e[0] == "delete_keys"],
                         [("delete_keys", "b", ("dst/x", "dst/y"))])

    def test_sync_between_buckets_and_the_delete_guard(self):
        self.put("b", **{"src/a": b"A"})
        self.put("c", **{f"dst/x{i}": b"X" for i in range(20)})
        code, _out, err = self.cli("sync", "--delete", "s3://b/src/",
                                   "s3://c/dst/")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("refusing to delete 20 of 20", err)
        self.assertEqual(len(self.keys("c")), 20)

    def test_overlapping_prefixes_are_a_usage_error(self):
        code, _out, err = self.cli("sync", "s3://b/p/", "s3://b/p/sub/")
        self.assertEqual(code, EXIT_USAGE)
        self.assertIn("overlap", err)

    def test_checksum_compares_etags(self):
        self.put("b", **{"src/same": b"AAAA", "src/diff": b"BBBB",
                         "src/multi": b"CCCC",
                         "dst/same": b"AAAA", "dst/diff": b"bbbb",
                         "dst/multi": b"CCCC"})
        # Without --checksum equal sizes and times are "up to date".
        code, out, _err = self.cli("sync", "--dry-run", "s3://b/src/",
                                   "s3://b/dst/")
        self.assertIn("0 change(s)", out)
        # Two multipart ETags that differ prove nothing: copied.
        self.etags[("b", "src/multi")] = "0" * 32 + "-2"
        self.etags[("b", "dst/multi")] = "1" * 32 + "-3"
        code, out, _err = self.cli("sync", "--checksum", "--dry-run",
                                   "s3://b/src/", "s3://b/dst/")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(sorted(out.splitlines()[:-1]),
                         ["copy\tdiff", "copy\tmulti"])


class ChecksumSyncTests(_Case):

    def test_same_size_newer_file_is_skipped_when_the_bytes_match(self):
        self.write("src/a.txt", b"AAAA", mtime=10 ** 9)   # newer than 100.0
        self.put("b", **{"p/a.txt": b"AAAA"})
        for mode in ((), ("--checksum",)):
            # Plain sync asks too before it sends a file for its time alone.
            code, out, _err = self.cli("sync", *mode, "--dry-run",
                                       self.path("src"), "s3://b/p/")
            self.assertEqual(code, EXIT_OK)
            self.assertIn("0 change(s)", out)

    def test_a_newer_file_with_other_bytes_is_sent(self):
        self.write("src/a.txt", b"AAAA", mtime=10 ** 9)
        self.put("b", **{"p/a.txt": b"BBBB"})
        _code, out, _err = self.cli("sync", "--dry-run", self.path("src"),
                                    "s3://b/p/")
        self.assertIn("upload\ta.txt", out)

    def test_same_size_older_file_is_sent_when_the_bytes_differ(self):
        self.write("src/a.txt", b"AAAA", mtime=50)        # older than 100.0
        self.put("b", **{"p/a.txt": b"BBBB"})
        code, out, _err = self.cli("sync", "--dry-run", self.path("src"),
                                   "s3://b/p/")
        self.assertIn("0 change(s)", out, "plain sync goes by time")
        code, _out, err = self.cli("sync", "--checksum", self.path("src"),
                                   "s3://b/p/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.store[("b", "p/a.txt")], b"AAAA")

    def test_an_etag_that_cannot_be_reproduced_means_transfer(self):
        self.write("src/kms.bin", b"AAAA", mtime=50)
        self.write("src/multi.bin", b"BBBB", mtime=50)
        self.put("b", **{"p/kms.bin": b"AAAA", "p/multi.bin": b"BBBB"})
        self.etags[("b", "p/kms.bin")] = "f" * 32          # SSE-KMS: opaque
        self.etags[("b", "p/multi.bin")] = "0" * 32 + "-7"  # unknown parts
        code, out, _err = self.cli("sync", "--checksum", "--dry-run",
                                   self.path("src"), "s3://b/p/")
        self.assertEqual(sorted(out.splitlines()[:-1]),
                         ["upload\tkms.bin", "upload\tmulti.bin"])

    def test_download_direction(self):
        self.write("dst/same.txt", b"AAAA", mtime=50)     # older than remote
        self.write("dst/diff.txt", b"xxxx", mtime=10 ** 9)  # newer than remote
        self.put("b", **{"p/same.txt": b"AAAA", "p/diff.txt": b"BBBB"})
        code, _out, err = self.cli("sync", "--checksum", "s3://b/p/",
                                   self.path("dst"))
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual([e for e in self.log if e[0] == "download"],
                         [("download", "b", "p/diff.txt")])
        with open(self.path("dst", "diff.txt"), "rb") as handle:
            self.assertEqual(handle.read(), b"BBBB")


class MoveTests(_Case):

    def test_local_to_s3_removes_the_local_file(self):
        path = self.write("one.txt", b"1")
        code, _out, err = self.cli("mv", path, "s3://b/in/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.store[("b", "in/one.txt")], b"1")
        self.assertFalse(os.path.exists(path))

    def test_s3_to_local_deletes_the_objects_in_one_batch(self):
        self.put("b", **{"p/a.txt": b"A", "p/sub/b.txt": b"BB",
                         "keep/c.txt": b"C"})
        code, _out, err = self.cli("mv", "-r", "s3://b/p/", self.path("out"))
        self.assertEqual(code, EXIT_OK, err)
        with open(self.path("out", "sub", "b.txt"), "rb") as handle:
            self.assertEqual(handle.read(), b"BB")
        self.assertEqual(self.keys("b"), ["keep/c.txt"])
        self.assertEqual(len([e for e in self.log if e[0] == "delete_keys"]), 1)

    def test_s3_to_s3_is_a_server_side_copy_then_delete(self):
        self.put("b", **{"p/a.txt": b"A"})
        code, _out, err = self.cli("mv", "s3://b/p/a.txt", "s3://c/q/b.txt")
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(self.store, {("c", "q/b.txt"): b"A"})

    def test_a_failed_transfer_keeps_its_source(self):
        good = self.write("src/good.txt", b"G")
        bad = self.write("src/bad.txt", b"B")
        real = _Bucket.upload_file

        def flaky(model, path, key, **kw):
            if key.endswith("bad.txt"):
                raise RuntimeError("SlowDown")
            return real(model, path, key, **kw)

        with patch.object(_Bucket, "upload_file", flaky):
            code, _out, err = self.cli("mv", "-r", self.path("src"),
                                       "s3://b/in/")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("bad.txt failed: SlowDown", err)
        self.assertTrue(os.path.exists(bad), "the source of a failed move went")
        self.assertFalse(os.path.exists(good))
        self.assertEqual(self.keys("b"), ["in/good.txt"])

    def test_a_read_only_profile_refuses_before_downloading(self):
        self.put("b", **{"p/a.txt": b"A"})
        self.read_only = True
        code, _out, err = self.cli("mv", "s3://b/p/a.txt", self.path("a.txt"))
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("read-only", err)
        self.assertFalse(os.path.exists(self.path("a.txt")))

    def test_a_dry_run_moves_nothing(self):
        self.put("b", **{"p/a.txt": b"A"})
        code, out, _err = self.cli("mv", "--dry-run", "s3://b/p/a.txt",
                                   "s3://b/q/")
        self.assertEqual(code, EXIT_OK)
        self.assertIn("move\ts3://b/p/a.txt\ts3://b/q/a.txt", out)
        self.assertEqual(self.keys("b"), ["p/a.txt"])

    def test_local_to_local_is_a_usage_error(self):
        code, _out, err = self.cli("mv", "a", "b")
        self.assertEqual(code, EXIT_USAGE)
        self.assertIn("at least one side", err)


class RemoveTests(_Case):

    def setUp(self):
        super().setUp()
        self.put("b", **{"p/": b"", "p/a.txt": b"A", "p/a.txt.bak": b"AB",
                         "p/sub/": b"", "p/sub/b.log": b"BBB",
                         "other/c.txt": b"C"})

    def _tty(self, answer):
        stdin = io.StringIO(answer)
        stdin.isatty = lambda: True
        return patch.object(s3duck_cli.sys, "stdin", stdin)

    def _no_tty(self):
        stdin = io.StringIO("")
        stdin.isatty = lambda: False
        return patch.object(s3duck_cli.sys, "stdin", stdin)

    def test_without_a_terminal_it_refuses_unless_forced(self):
        with self._no_tty():
            code, _out, err = self.cli("rm", "s3://b/p/a.txt")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("--force", err)
        self.assertIn("p/a.txt", self.keys("b"))
        code, _out, err = self.cli("rm", "--force", "s3://b/p/a.txt")
        self.assertEqual(code, EXIT_OK, err)
        self.assertNotIn("p/a.txt", self.keys("b"))
        self.assertIn("p/a.txt.bak", self.keys("b"),
                      "a key was deleted as a prefix of its neighbour")

    def test_the_question_names_the_count_and_no_keeps_everything(self):
        before = dict(self.store)
        with self._tty("n\n"):
            code, _out, err = self.cli("rm", "-r", "s3://b/p")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("delete 5 object(s)", err)
        self.assertIn("nothing was deleted", err)
        self.assertEqual(self.store, before)
        with self._tty("y\n"):
            code, out, err = self.cli("rm", "-r", "s3://b/p")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn("5 of 5 object(s) deleted", out)
        self.assertEqual(self.keys("b"), ["other/c.txt"])

    def test_folder_markers_are_deleted_as_exact_keys(self):
        code, _out, err = self.cli("rm", "-r", "-f", "s3://b/p/")
        self.assertEqual(code, EXIT_OK, err)
        self.assertIn(("delete_exact", "b", ("p/", "p/sub/")), self.log)
        self.assertEqual(len([e for e in self.log if e[0] == "delete_keys"]), 1)

    def test_a_dry_run_lists_and_deletes_nothing(self):
        before = dict(self.store)
        with self._no_tty():
            code, out, _err = self.cli("rm", "-r", "--dry-run", "s3://b/p/")
        self.assertEqual(code, EXIT_OK)
        self.assertIn("delete\ts3://b/p/sub/b.log", out)
        self.assertIn("dry run: 5 object(s)", out)
        self.assertEqual(self.store, before)

    def test_a_prefix_wants_r_and_a_missing_key_fails(self):
        code, _out, err = self.cli("rm", "-f", "s3://b/p/")
        self.assertEqual(code, EXIT_USAGE)
        self.assertIn("use -r", err)
        code, _out, err = self.cli("rm", "-f", "s3://b/p/typo.txt")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("nothing found at s3://b/p/typo.txt", err)
        code, _out, err = self.cli("rm", "-f", "-r", "s3://b/typo")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("nothing found under s3://b/typo/", err)
        code, _out, err = self.cli("rm", "-f", self.tmp.name)
        self.assertEqual(code, EXIT_USAGE)

    def test_wildcard_and_filters(self):
        code, _out, err = self.cli("rm", "-f", "s3://b/p/*.log")
        self.assertEqual(code, EXIT_OK, err)
        self.assertNotIn("p/sub/b.log", self.keys("b"))
        code, _out, err = self.cli("rm", "-f", "-r", "--exclude", "*.bak",
                                   "s3://b/p/")
        self.assertEqual(code, EXIT_OK, err)
        # Under a filter the folder markers stay: a folder may still hold
        # what the filter kept.
        self.assertEqual(self.keys("b", "p/"), ["p/", "p/a.txt.bak", "p/sub/"])

    def test_a_failed_delete_exits_one(self):
        self.read_only = True
        code, _out, err = self.cli("rm", "-f", "s3://b/p/a.txt")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("delete failed in s3://b/ for 1 file(s)", err)


class UsageAndPresignTests(_Case):

    def setUp(self):
        super().setUp()
        self.put("b", **{"p/a.txt": b"A" * 1024, "p/x/b.bin": b"B" * 2048,
                         "p/x/c.bin": b"C" * 1024, "p/y/d.log": b"D" * 10,
                         "p/x/": b""})

    def test_du_totals_in_human_sizes(self):
        code, out, _err = self.cli("du", "s3://b/p")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(out.split(), ["4.0", "KB", "4", "s3://b/p/"])

    def test_du_breakdown_and_bytes(self):
        code, out, _err = self.cli("du", "--breakdown", "--bytes", "s3://b/p/")
        self.assertEqual(code, EXIT_OK)
        rows = [line.split(None, 2) for line in out.splitlines()]
        self.assertEqual(rows, [
            ["1024", "1", "s3://b/p/ (files directly here)"],
            ["3072", "2", "s3://b/p/x/"],
            ["10", "1", "s3://b/p/y/"],
            ["4106", "4", "s3://b/p/"]])

    def test_du_wildcard_filter_and_empty(self):
        code, out, _err = self.cli("du", "--bytes", "s3://b/p/*.bin")
        self.assertEqual(out.split(), ["3072", "2", "s3://b/p/*.bin"])
        code, out, _err = self.cli("du", "--bytes", "--exclude", "x/",
                                   "s3://b/p/")
        self.assertEqual(out.split()[:2], ["1034", "2"])
        code, out, _err = self.cli("du", "--bytes", "s3://b/none/")
        self.assertEqual((code, out.split()[:2]), (EXIT_OK, ["0", "0"]))

    def test_presign_prints_the_link_even_when_quiet(self):
        code, out, _err = self.cli("-q", "presign", "s3://b/p/a.txt")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(out.strip(), "https://signed/b/p/a.txt?expires=3600")
        code, out, _err = self.cli("presign", "--expires", "12h",
                                   "s3://b/p/a.txt")
        self.assertIn("expires=43200", out)

    def test_presign_wants_one_object(self):
        for location in ("s3://b/p/", "s3://b/", "s3://b/p/*.txt", "local"):
            code, _out, _err = self.cli("presign", location)
            self.assertEqual(code, EXIT_USAGE, location)

    def test_expires(self):
        self.assertEqual(s3duck_cli.parse_expires("900"), 900)
        self.assertEqual(s3duck_cli.parse_expires("15m"), 900)
        self.assertEqual(s3duck_cli.parse_expires("7d"), 7 * 86400)
        for bad in ("0", "8d", "soon", "-5"):
            with self.assertRaises(Exception):
                s3duck_cli.parse_expires(bad)


if __name__ == "__main__":
    unittest.main()
