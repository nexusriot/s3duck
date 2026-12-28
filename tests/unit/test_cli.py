"""s3duck-cli: argument handling, profiles, and the copy/sync routes."""

import io
import os
import tempfile
import unittest
from PyQt6.QtCore import QSettings
from core.entries import Item
from model import FSObjectType
import s3duck_cli
from tests.support import PerKeyDeleteFake
from s3duck_cli import EXIT_FAILED, EXIT_OK, EXIT_USAGE, main
from utils import Crypto, set_session_key
import shutil


class _FakeModel:
    """An in-memory bucket with the Model calls the CLI makes."""

    def __init__(self, objects=None, read_only=False):
        self.objects = dict(objects or {})
        self.read_only = read_only
        self.bucket = ""

    def enter_bucket(self, bucket):
        self.bucket = bucket

    def list_buckets(self):
        return [Item("one", FSObjectType.BUCKET, "", 0),
                Item("two", FSObjectType.BUCKET, "", 0)]

    def list(self, prefix):
        names, out = set(), []
        for key, body in sorted(self.objects.items()):
            if not key.startswith(prefix):
                continue
            rest = key[len(prefix):]
            head, sep, _tail = rest.partition("/")
            if sep:
                if head not in names:
                    names.add(head)
                    out.append(Item(head, FSObjectType.FOLDER, "", 0))
            else:
                out.append(Item(rest, FSObjectType.FILE, "", len(body)))
        return out

    def list_tree(self, prefix="", with_etag=False):
        return {k[len(prefix):]: (len(v), 0) for k, v in self.objects.items()
                if k.startswith(prefix) and not k.endswith("/")}

    def upload_file(self, path, key, **_kw):
        if self.read_only:
            raise PermissionError("read-only profile")
        with open(path, "rb") as handle:
            self.objects[key] = handle.read()

    def download_file(self, key, local_name, folder_path, **kw):
        self.sizes_passed = getattr(self, "sizes_passed", {})
        self.sizes_passed[key] = kw.get("size")
        with open(local_name, "wb") as handle:
            handle.write(self.objects[key])

    def delete(self, key, **_kw):
        self.objects.pop(key, None)
        return True

    def delete_keys(self, keys, done_cb=None, **_kw):
        self.batched_deletes = getattr(self, "batched_deletes", 0) + 1
        for index, key in enumerate(keys):
            self.objects.pop(key, None)
            if done_cb is not None:
                done_cb(index)
        return True


class CliTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.model = _FakeModel({"p/a.txt": b"A", "p/sub/b.txt": b"BB",
                                 "../evil": b"x"})

    def run_cli(self, *argv, model=None):
        out, err = io.StringIO(), io.StringIO()
        target = model or self.model
        code = main(["--endpoint", "http://x", *argv], out=out, err=err,
                    model_factory=lambda bucket: target)
        return code, out.getvalue(), err.getvalue()

    def path(self, *parts):
        return os.path.join(self.tmp.name, *parts)

    def write(self, rel, body):
        path = self.path(*rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(body)
        return path

    def test_usage_errors(self):
        self.assertEqual(main([], out=io.StringIO(), err=io.StringIO()),
                         EXIT_USAGE)
        code, _out, err = self.run_cli("cp", "a", "b")
        self.assertEqual(code, EXIT_USAGE)
        self.assertIn("at least one side", err)
        code, _out, err = self.run_cli("cp", self.tmp.name, "s3://b/x/")
        self.assertEqual(code, EXIT_USAGE)
        self.assertIn("use -r", err)

    def test_ls(self):
        code, out, _ = self.run_cli("ls")
        self.assertEqual((code, out.split()), (EXIT_OK, ["one", "two"]))
        code, out, _ = self.run_cli("ls", "s3://b/p/")
        self.assertIn("PRE  p/sub/", out)
        self.assertIn("1  p/a.txt", out)
        code, out, _ = self.run_cli("ls", "-r", "s3://b/p/")
        self.assertIn("p/sub/b.txt", out)

    def test_upload_file_and_folder(self):
        path = self.write("one.txt", b"1")
        self.assertEqual(self.run_cli("-q", "cp", path, "s3://b/in/")[0], EXIT_OK)
        self.assertEqual(self.model.objects["in/one.txt"], b"1")
        self.write("tree/x/y.txt", b"Y")
        code, _out, _err = self.run_cli("cp", "-r", self.path("tree"), "s3://b/t")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(self.model.objects["t/x/y.txt"], b"Y")

    def test_download_file_and_prefix(self):
        code, _o, _e = self.run_cli("cp", "s3://b/p/a.txt", self.tmp.name)
        self.assertEqual(code, EXIT_OK)
        with open(self.path("a.txt"), "rb") as handle:
            self.assertEqual(handle.read(), b"A")
        code, _o, _e = self.run_cli("cp", "-r", "s3://b/p/", self.path("dl"))
        self.assertEqual(code, EXIT_OK)
        with open(self.path("dl", "sub", "b.txt"), "rb") as handle:
            self.assertEqual(handle.read(), b"BB")

    def test_a_key_escaping_the_folder_is_refused(self):
        code, _out, err = self.run_cli("cp", "-r", "s3://b/", self.path("all"))
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("escapes", err)
        self.assertFalse(os.path.exists(self.path("evil")))

    def test_sync_up_with_delete_and_dry_run(self):
        self.write("src/a.txt", b"A")
        self.write("src/new.txt", b"N")
        code, out, _ = self.run_cli("sync", "--delete", "--dry-run",
                                    self.path("src"), "s3://b/p/")
        self.assertEqual(code, EXIT_OK)
        self.assertIn("upload\tnew.txt", out)
        self.assertIn("delete_remote\tsub/b.txt", out)
        self.assertIn("p/sub/b.txt", self.model.objects, "a dry run changed something")
        code, _out, _err = self.run_cli("sync", "--delete", self.path("src"),
                                        "s3://b/p/")
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(self.model.objects["p/new.txt"], b"N")
        self.assertNotIn("p/sub/b.txt", self.model.objects)

    def test_remote_extras_go_in_one_batched_delete(self):
        """REGRESSION (cost): `sync --delete` removed each remote extra
        with its own DeleteObject; a thousand extras were a thousand
        round trips instead of one DeleteObjects."""
        model = _FakeModel({"p/x1": b"1", "p/x2": b"2", "p/x3": b"3"})
        os.makedirs(self.path("empty-but-one"))
        self.write("empty-but-one/keep.txt", b"K")
        code, _out, err = self.run_cli("sync", "--delete", "--force",
                                       self.path("empty-but-one"),
                                       "s3://b/p/", model=model)
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(model.batched_deletes, 1)
        self.assertEqual(sorted(model.objects), ["p/keep.txt"])

    def test_a_failed_batch_delete_counts_what_was_left(self):
        model = _FakeModel({"p/x1": b"1", "p/x2": b"2"})

        def refuse(keys, done_cb=None, **_kw):
            done_cb(0)
            raise RuntimeError("AccessDenied")
        model.delete_keys = refuse
        os.makedirs(self.path("none"))
        code, _out, err = self.run_cli("sync", "--delete", "--force",
                                       self.path("none"), "s3://b/p/",
                                       model=model)
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("failed for 1 file(s)", err)

    def test_downloads_reuse_the_listing_size(self):
        """Each file's size from the listing reaches download_file, which is
        what spares it the HEAD a size-less download pays."""
        code, _o, _e = self.run_cli("cp", "-r", "s3://b/p/", self.path("dl2"))
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(self.model.sizes_passed,
                         {"p/a.txt": 1, "p/sub/b.txt": 2})
        self.model.sizes_passed = {}
        code, _o, _e = self.run_cli("sync", "s3://b/p/", self.path("mirror2"))
        self.assertEqual(code, EXIT_OK)
        self.assertEqual(self.model.sizes_passed,
                         {"p/a.txt": 1, "p/sub/b.txt": 2})

    def test_parallel_transfers_still_do_every_file(self):
        model = _FakeModel({f"p/f{i}": bytes([i]) for i in range(20)})
        model.parallel_files = 4
        code, _o, err = self.run_cli("cp", "-r", "s3://b/p/",
                                     self.path("par"), model=model)
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(len(os.listdir(self.path("par"))), 20)
        code, _o, err = self.run_cli("cp", "-r", self.path("par"),
                                     "s3://b/up/", model=model)
        self.assertEqual(code, EXIT_OK, err)
        self.assertEqual(sum(k.startswith("up/") for k in model.objects), 20)

    def test_sync_down_and_exclude(self):
        code, _out, _err = self.run_cli("sync", "--exclude", "sub/", "s3://b/p/",
                                        self.path("mirror"))
        self.assertEqual(code, EXIT_OK)
        self.assertTrue(os.path.exists(self.path("mirror", "a.txt")))
        self.assertFalse(os.path.exists(self.path("mirror", "sub", "b.txt")))

    def test_a_failed_operation_exits_one(self):
        self.write("src/a.txt", b"changed")
        code, _out, err = self.run_cli(
            "sync", self.path("src"), "s3://b/p/",
            model=_FakeModel({"p/a.txt": b"A"}, read_only=True))
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("read-only", err)

    def test_no_connection_is_a_usage_error(self):
        err = io.StringIO()
        self.assertEqual(main(["ls"], out=io.StringIO(), err=err), EXIT_USAGE)
        self.assertIn("--profile", err.getvalue())

    def test_endpoint_needs_keys_in_the_environment(self):
        args = s3duck_cli.build_parser().parse_args(["--endpoint", "http://x", "ls"])
        with self.assertRaises(s3duck_cli.CliError):
            s3duck_cli.model_for_args(args, environ={})
        model = s3duck_cli.model_for_args(args, environ={
            "AWS_ACCESS_KEY_ID": "AK", "AWS_SECRET_ACCESS_KEY": "SK"})
        self.assertEqual(model.access_key, "AK")


class CliProfileTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.ini = os.path.join(self.tmp.name, "s3duck.ini")
        self.addCleanup(set_session_key, "")
        key = Crypto.generate_key()
        crypto = Crypto(key)
        settings = QSettings(self.ini, QSettings.Format.IniFormat)
        settings.beginGroup("common")
        settings.setValue("key", key)
        settings.endGroup()
        settings.beginGroup("profiles")
        settings.beginWriteArray("profiles", 1)
        settings.setArrayIndex(0)
        for name, value in (("name", "prod"), ("url", "http://minio:9000"),
                            ("region", "eu-west-1"), ("use_path", "true"),
                            ("read_only", "true"), ("no_ssl_check", "false")):
            settings.setValue(name, value)
        settings.setValue("access_key", crypto.encrypt("AKPROD"))
        settings.setValue("secret_key", crypto.encrypt("SKPROD"))
        settings.endArray()
        settings.endGroup()
        settings.sync()

    def test_a_saved_profile_is_decrypted_with_its_flags(self):
        settings = QSettings(self.ini, QSettings.Format.IniFormat)
        model = s3duck_cli.model_for_profile(settings, "prod", "bkt")
        self.assertEqual((model.access_key, model.secret_key),
                         ("AKPROD", "SKPROD"))
        self.assertTrue(model.read_only)
        self.assertEqual(model.bucket, "bkt")
        with self.assertRaises(s3duck_cli.CliError):
            s3duck_cli.model_for_profile(settings, "missing")

    def test_profiles_lists_them(self):
        out = io.StringIO()
        code = main(["--settings", self.ini, "profiles"], out=out,
                    err=io.StringIO())
        self.assertEqual(code, EXIT_OK)
        self.assertIn("prod\thttp://minio:9000\teu-west-1\t[read-only]",
                      out.getvalue())


class CliSyncAndCopyTests(unittest.TestCase):
    """REGRESSIONS in s3duck-cli, the form of the app that runs unattended:
    a recursive download of a prefix that does not exist exited 0, and the
    download containment check was applied to uploads and remote deletes."""

    class _Model(PerKeyDeleteFake):
        def __init__(self, tree=None):
            self.tree = dict(tree or {})
            self.uploaded, self.deleted = [], []
            self.bucket = ""

        def enter_bucket(self, _bucket, **_kw):
            return None

        def list_tree(self, _prefix, **_kw):
            return dict(self.tree)

        def upload_file(self, path, key, **_kw):
            self.uploaded.append((path, key))

        def delete(self, key, **_kw):
            self.deleted.append(key)

        def download_file(self, *_a, **_kw):
            raise AssertionError("nothing to download in these tests")

    def _run(self, argv, model):
        out, err = io.StringIO(), io.StringIO()

        def factory(bucket):
            model.bucket = bucket
            return model

        code = s3duck_cli.main(argv, out=out, err=err, model_factory=factory)
        return code, out.getvalue(), err.getvalue()

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def test_a_recursive_download_of_nothing_is_a_failure(self):
        dst = os.path.join(self.dir, "out")
        code, _out, err = self._run(
            ["--endpoint", "http://x", "cp", "-r", "s3://b/typo", dst],
            self._Model())
        self.assertEqual(code, s3duck_cli.EXIT_FAILED)
        self.assertIn("nothing found under s3://b/typo/", err)

    @unittest.skipUnless(hasattr(os, "symlink"), "needs symlinks")
    def test_a_symlinked_source_file_is_uploaded_by_sync(self):
        src = os.path.join(self.dir, "src")
        os.makedirs(src)
        real = os.path.join(self.dir, "real.txt")
        with open(real, "w") as handle:
            handle.write("data")
        os.symlink(real, os.path.join(src, "link.txt"))
        model = self._Model()
        code, _out, err = self._run(
            ["--endpoint", "http://x", "sync", src, "s3://b/p/"], model)
        self.assertEqual(err, "")
        self.assertEqual(code, s3duck_cli.EXIT_OK)
        self.assertEqual([key for _p, key in model.uploaded], ["p/link.txt"])

    def test_a_remote_extra_with_an_unsafe_name_is_still_deleted(self):
        src = os.path.join(self.dir, "src")
        os.makedirs(src)
        model = self._Model({"../escape.txt": (1, 1.0)})
        code, _out, err = self._run(
            ["--endpoint", "http://x", "sync", "--delete", "--force",
             src, "s3://b/p/"], model)
        self.assertEqual(err, "")
        self.assertEqual(code, s3duck_cli.EXIT_OK)
        self.assertEqual(model.deleted, ["p/../escape.txt"])


class CliGuardTests(unittest.TestCase):
    """REGRESSION (data loss): an unattended `sync --delete` against a
    typo'd prefix or an unmounted folder deleted the whole destination and
    exited 0; and an exclude containing a space was split in two."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def _run(self, model, *argv):
        out, err = io.StringIO(), io.StringIO()
        code = s3duck_cli.main(["--endpoint", "http://x", *argv], out=out,
                               err=err, model_factory=lambda bucket: model)
        return code, out.getvalue(), err.getvalue()

    def _local(self, count):
        for i in range(count):
            with open(os.path.join(self.tmp.name, f"f{i}.txt"), "wb") as handle:
                handle.write(b"x")

    def test_a_mass_local_delete_is_refused(self):
        self._local(50)
        code, _out, err = self._run(_FakeModel(), "sync", "--delete",
                                    "s3://b/typo/", self.tmp.name)
        self.assertEqual(code, 1)
        self.assertIn("refusing to delete 50 of 50", err)
        self.assertEqual(len(os.listdir(self.tmp.name)), 50)

    def test_a_mass_remote_delete_is_refused_and_force_overrides(self):
        empty = os.path.join(self.tmp.name, "mnt")
        os.makedirs(empty)
        model = _FakeModel({f"p/{i}": b"x" for i in range(20)})
        code, _out, _err = self._run(model, "sync", "--delete", empty, "s3://b/p/")
        self.assertEqual(code, 1)
        self.assertEqual(len(model.objects), 20)
        code, _out, _err = self._run(model, "sync", "--delete", "--force",
                                     empty, "s3://b/p/")
        self.assertEqual(code, 0)
        self.assertEqual(model.objects, {})

    def test_a_dry_run_is_never_refused(self):
        self._local(50)
        code, out, _ = self._run(_FakeModel(), "sync", "--delete", "--dry-run",
                                 "s3://b/typo/", self.tmp.name)
        self.assertEqual(code, 0)
        self.assertEqual(out.count("delete_local\t"), 50)

    def test_an_exclude_with_a_space_stays_one_pattern(self):
        folder = os.path.join(self.tmp.name, "My Documents")
        os.makedirs(folder)
        with open(os.path.join(folder, "keep.txt"), "wb") as handle:
            handle.write(b"k")
        code, out, _ = self._run(_FakeModel({"p/other": b"o"}), "sync",
                                 "--delete", "--dry-run", "--exclude",
                                 "My Documents/", "s3://b/p/", self.tmp.name)
        self.assertEqual(code, 0)
        self.assertNotIn("My Documents/keep.txt", out)



if __name__ == "__main__":
    unittest.main()
