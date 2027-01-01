"""s3duck-cli against a real server, through its own connection path.

Here rather than in tests/e2e because the CLI reads the app's saved profiles
through QSettings, so it needs PyQt6's core module, which the model runner
deliberately does not install. It is still driven by --endpoint and
environment keys, the route an unattended cron job takes.
"""

import io
import json
import os
import tempfile
import unittest
from unittest.mock import patch

import s3duck_cli
from tests.e2e.harness import ServerCase, _env, endpoint


class CommandLineTests(ServerCase):
    """The CLI's own connection path (--endpoint and environment keys), not a
    model handed to it: that is the route a cron job takes."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.env = {"AWS_ACCESS_KEY_ID": _env("S3DUCK_TEST_ACCESS_KEY", "minioadmin"),
                    "AWS_SECRET_ACCESS_KEY": _env("S3DUCK_TEST_SECRET_KEY",
                                                  "minioadmin")}
        saved = {k: os.environ.get(k) for k in self.env}
        os.environ.update(self.env)

        def _restore():
            for key, value in saved.items():
                if value is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = value
        self.addCleanup(_restore)

    def cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        code = s3duck_cli.main(
            ["--endpoint", endpoint(), "--path-style", "--no-verify-ssl",
             "--region", _env("S3DUCK_TEST_REGION", "us-east-1"), *argv],
            out=out, err=err)
        return code, out.getvalue(), err.getvalue()

    def _tree(self, root, files):
        for rel, body in files.items():
            path = os.path.join(root, *rel.split("/"))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as handle:
                handle.write(body)

    def test_sync_up_then_down(self):
        src = os.path.join(self.tmp.name, "src")
        self._tree(src, {"a.txt": b"alpha", "deep/b.txt": b"beta"})
        code, _out, err = self.cli("sync", src, f"s3://{self.bucket}/cli/")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.keys("cli/"), ["cli/a.txt", "cli/deep/b.txt"])

        code, out, err = self.cli("sync", src, f"s3://{self.bucket}/cli/")
        self.assertEqual(code, 0, err)
        self.assertIn("0 change(s)", out, "an unchanged tree was sent again")

        dst = os.path.join(self.tmp.name, "dst")
        code, _out, err = self.cli("sync", f"s3://{self.bucket}/cli/", dst)
        self.assertEqual(code, 0, err)
        with open(os.path.join(dst, "deep", "b.txt"), "rb") as handle:
            self.assertEqual(handle.read(), b"beta")

    def test_sync_delete_removes_what_the_source_dropped(self):
        src = os.path.join(self.tmp.name, "del")
        self._tree(src, {"keep.txt": b"k", "drop.txt": b"d"})
        self.assertEqual(self.cli("sync", src, f"s3://{self.bucket}/del/")[0], 0)
        os.remove(os.path.join(src, "drop.txt"))
        code, out, _ = self.cli("sync", "--delete", "--dry-run", src,
                                f"s3://{self.bucket}/del/")
        self.assertIn("delete_remote\tdrop.txt", out)
        self.assertEqual(self.keys("del/"), ["del/drop.txt", "del/keep.txt"])
        self.assertEqual(self.cli("sync", "--delete", src,
                                  f"s3://{self.bucket}/del/")[0], 0)
        self.assertEqual(self.keys("del/"), ["del/keep.txt"])

    def test_cp_and_ls(self):
        path = os.path.join(self.tmp.name, "one.txt")
        with open(path, "wb") as handle:
            handle.write(b"one")
        self.assertEqual(self.cli("cp", path, f"s3://{self.bucket}/cp/")[0], 0)
        code, out, _ = self.cli("ls", f"s3://{self.bucket}/cp/")
        self.assertEqual(code, 0)
        self.assertIn("cp/one.txt", out)
        back = os.path.join(self.tmp.name, "back.txt")
        self.assertEqual(self.cli("cp", f"s3://{self.bucket}/cp/one.txt", back)[0], 0)
        with open(back, "rb") as handle:
            self.assertEqual(handle.read(), b"one")

    def _json(self, *argv):
        code, out, err = self.cli("--json", *argv)
        return code, [json.loads(line) for line in out.splitlines()], err

    def test_cat_is_byte_for_byte(self):
        body = bytes(range(256)) * 9000
        self.put("cat/blob", body)
        raw = io.BytesIO()
        out = io.TextIOWrapper(raw, encoding="ascii")
        code = s3duck_cli.main(
            ["--endpoint", endpoint(), "--path-style", "--region",
             _env("S3DUCK_TEST_REGION", "us-east-1"), "cat",
             f"s3://{self.bucket}/cat/blob"], out=out, err=io.StringIO())
        self.assertEqual(code, 0)
        self.assertEqual(raw.getvalue(), body)

    def test_ls_and_stat_agree_in_json(self):
        self.put("js/a.txt", b"alpha", ContentType="text/plain",
                 Metadata={"owner": "me"})
        code, flat, err = self._json("ls", "-r", f"s3://{self.bucket}/js/")
        self.assertEqual(code, 0, err)
        _code, level, _err = self._json("ls", f"s3://{self.bucket}/js/")
        self.assertEqual(flat, level)
        code, stat, err = self._json("stat", f"s3://{self.bucket}/js/a.txt")
        self.assertEqual(code, 0, err)
        for name in ("key", "size", "etag", "modified", "storage_class"):
            self.assertEqual(flat[0][name], stat[0][name], name)
        self.assertEqual(stat[0]["metadata"], {"owner": "me"})
        self.assertEqual(
            self.cli("stat", f"s3://{self.bucket}/js/none")[0], 1)

    def test_verify_after_cp_with_a_multipart_object(self):
        src = os.path.join(self.tmp.name, "ver")
        self._tree(src, {"small.txt": b"s", "d/big.bin": b"b" * (20 << 20)})
        there = f"s3://{self.bucket}/ver/"
        self.assertEqual(self.cli("cp", "-r", src, there)[0], 0)
        for pair in ((src, there), (there, src)):
            code, rows, err = self._json("verify", *pair)
            self.assertEqual(code, 0, (rows, err))
            self.assertEqual(rows[-1]["total"], 2)
            self.assertEqual(rows[-1]["mismatch"], 0)
        self.put("ver/small.txt", b"S")
        code, rows, _err = self._json("verify", src, there)
        self.assertEqual((code, rows[-1]["mismatch"]), (1, 1))

    def test_restore_leaves_what_is_not_archived(self):
        self.put("res/a", b"x")
        code, rows, err = self._json("restore", "-r",
                                     f"s3://{self.bucket}/res/")
        self.assertEqual(code, 0, err)
        self.assertEqual((rows[-1]["skipped"], rows[-1]["requested"]), (1, 0))

    def test_a_missing_object_exits_one(self):
        code, _out, err = self.cli("cp", f"s3://{self.bucket}/nope/x.txt",
                                   os.path.join(self.tmp.name, "x.txt"))
        self.assertEqual(code, 1)
        self.assertTrue(err)

    def test_cp_and_sync_between_two_prefixes_are_server_side(self):
        self.put("s2s/src/a.txt", b"alpha")
        self.put("s2s/src/deep/b.txt", b"beta")
        self.put("s2s/dst/extra.txt", b"x")
        here = f"s3://{self.bucket}/s2s"
        code, _out, err = self.cli("cp", "-r", f"{here}/src/", f"{here}/cp/")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.keys("s2s/cp/"),
                         ["s2s/cp/a.txt", "s2s/cp/deep/b.txt"])
        code, _out, err = self.cli("sync", "--delete", "--force",
                                   f"{here}/src/", f"{here}/dst/")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.keys("s2s/dst/"),
                         ["s2s/dst/a.txt", "s2s/dst/deep/b.txt"])
        self.assertEqual(self.body("s2s/dst/deep/b.txt"), b"beta")
        code, out, err = self.cli("sync", f"{here}/src/", f"{here}/dst/")
        self.assertEqual(code, 0, err)
        self.assertIn("0 change(s)", out, "an unchanged prefix was copied again")

    def test_wildcard_and_include_pick_the_files(self):
        for key in ("wild/a.gz", "wild/b.txt", "wild/deep/c.gz"):
            self.put(key, b"z")
        dst = os.path.join(self.tmp.name, "wild")
        code, _out, err = self.cli("cp", f"s3://{self.bucket}/wild/*.gz", dst)
        self.assertEqual(code, 0, err)
        self.assertTrue(os.path.exists(os.path.join(dst, "a.gz")))
        self.assertTrue(os.path.exists(os.path.join(dst, "deep", "c.gz")))
        self.assertFalse(os.path.exists(os.path.join(dst, "b.txt")))
        only = os.path.join(self.tmp.name, "only")
        code, _out, err = self.cli(
            "cp", "-r", "--exclude", "*", "--include", "*.txt",
            f"s3://{self.bucket}/wild/", only)
        self.assertEqual(code, 0, err)
        self.assertEqual(os.listdir(only), ["b.txt"])

    def test_mv_up_and_between_keys(self):
        path = os.path.join(self.tmp.name, "move.txt")
        with open(path, "wb") as handle:
            handle.write(b"moved")
        code, _out, err = self.cli("mv", path, f"s3://{self.bucket}/mv/")
        self.assertEqual(code, 0, err)
        self.assertFalse(os.path.exists(path))
        code, _out, err = self.cli("mv", f"s3://{self.bucket}/mv/move.txt",
                                   f"s3://{self.bucket}/mv/renamed.txt")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.keys("mv/"), ["mv/renamed.txt"])
        self.assertEqual(self.body("mv/renamed.txt"), b"moved")

    def test_rm_dry_run_then_force(self):
        for key in ("rm/a.txt", "rm/deep/b.txt", "rm/"):
            self.put(key, b"" if key.endswith("/") else b"r")
        code, out, err = self.cli("rm", "-r", "--dry-run",
                                  f"s3://{self.bucket}/rm/")
        self.assertEqual(code, 0, err)
        self.assertIn(f"delete\ts3://{self.bucket}/rm/deep/b.txt", out)
        self.assertEqual(len(self.keys("rm/")), 3)
        # With no terminal to ask on, it must refuse without --force.
        with patch.object(s3duck_cli.sys, "stdin", io.StringIO("")):
            code, _out, err = self.cli("rm", "-r", f"s3://{self.bucket}/rm/")
        self.assertEqual(code, 1)
        self.assertEqual(len(self.keys("rm/")), 3)
        code, _out, err = self.cli("rm", "-r", "--force",
                                   f"s3://{self.bucket}/rm/")
        self.assertEqual(code, 0, err)
        self.assertEqual(self.keys("rm/"), [])

    def test_du_and_presign(self):
        self.put("du/a.bin", b"a" * 1000)
        self.put("du/x/b.bin", b"b" * 24)
        code, out, err = self.cli("du", "--bytes", "--breakdown",
                                  f"s3://{self.bucket}/du/")
        self.assertEqual(code, 0, err)
        self.assertEqual(out.splitlines()[-1].split()[:2], ["1024", "2"])
        self.assertIn(f"s3://{self.bucket}/du/x/", out)
        code, out, err = self.cli("presign", "--expires", "5m",
                                  f"s3://{self.bucket}/du/a.bin")
        self.assertEqual(code, 0, err)
        self.assertIn("du/a.bin", out)
        self.assertIn("X-Amz-Expires=300", out)

    def test_sync_checksum_ignores_a_touched_file_and_sees_a_changed_one(self):
        src = os.path.join(self.tmp.name, "sum")
        self._tree(src, {"same.txt": b"same", "edit.txt": b"aaaa"})
        self.assertEqual(self.cli("sync", src, f"s3://{self.bucket}/sum/")[0], 0)
        # Touched, bytes unchanged: newer by time, equal by content.
        os.utime(os.path.join(src, "same.txt"), None)
        # Rewritten at the same size and given an OLD time: equal by time.
        edited = os.path.join(src, "edit.txt")
        with open(edited, "wb") as handle:
            handle.write(b"bbbb")
        os.utime(edited, (1, 1))
        code, out, err = self.cli("sync", "--checksum", "--dry-run", src,
                                  f"s3://{self.bucket}/sum/")
        self.assertEqual(code, 0, err)
        self.assertIn("upload\tedit.txt", out)
        self.assertNotIn("same.txt", out)

    @unittest.skipIf(os.name == "nt", "POSIX symlinks")
    def test_sync_delete_keeps_what_a_dangling_link_points_at(self):
        """REGRESSION (data loss): a file symlinked to an unmounted drive
        dropped out of the strict scan as if deleted, and --delete removed
        its only reachable copy from the bucket."""
        src = os.path.join(self.tmp.name, "linked")
        self._tree(src, {"keep.txt": b"k", "photo.jpg": b"jpeg"})
        self.assertEqual(self.cli("sync", src, f"s3://{self.bucket}/lnk/")[0], 0)
        os.remove(os.path.join(src, "photo.jpg"))
        os.symlink(os.path.join(self.tmp.name, "unmounted", "photo.jpg"),
                   os.path.join(src, "photo.jpg"))
        code, _out, err = self.cli("sync", "--delete", src,
                                   f"s3://{self.bucket}/lnk/")
        self.assertEqual(code, 1)
        self.assertTrue(err)
        self.assertEqual(self.keys("lnk/"), ["lnk/keep.txt", "lnk/photo.jpg"])
