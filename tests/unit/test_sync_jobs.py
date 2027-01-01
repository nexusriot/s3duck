"""Saved sync jobs: what is stored, the CLI that runs them, the dialogs."""

import hashlib
import io
import json
import os
import shlex
import tempfile
import threading
import unittest
from unittest.mock import patch

from PyQt6.QtCore import QSettings
from PyQt6.QtWidgets import QApplication, QInputDialog, QMessageBox

import s3duck
from core.sync_jobs import (
    cli_program, job_command, make_job, parse_jobs, put_job, read_jobs, serialize_jobs,
    write_jobs,
)
from core.two_way import load_state
from s3duck_cli import EXIT_FAILED, EXIT_OK, EXIT_USAGE, build_parser, main
from settings_store import SettingsStore
from tests.support import (
    _ensure_qapp, _FakeMainWindow, _FakeSyncModel, _pump, _StubWindowCase,
)
from ui.dialogs.compare import SyncDialog
from ui.dialogs.sync_jobs import SyncJobsDialog
from ui.window import two_way

YES, NO = QMessageBox.StandardButton.Yes, QMessageBox.StandardButton.No


def _job(name="photos", **over):
    fields = {"bucket": "bkt", "prefix": "p/", "local": "/data/photos",
              "direction": "upload"}
    fields.update(over)
    return make_job(name, **fields)


class StoredJobTests(unittest.TestCase):

    def test_round_trip(self):
        job = _job(exclude='*.tmp "My Documents/"', delete=True, checksum=True)
        self.assertEqual(parse_jobs(serialize_jobs([job])), [job])

    def test_a_relative_folder_is_made_absolute(self):
        # Cron starts somewhere else.
        self.assertEqual(_job(local="here")["local"], os.path.abspath("here"))

    def test_a_two_way_job_has_no_delete_or_checksum_switch(self):
        job = _job(direction="both", delete=True, checksum=True)
        self.assertEqual((job["delete"], job["checksum"]), (False, False))

    def test_a_name_is_one_line(self):
        self.assertEqual(_job(" a\tb\n c ")["name"], "a b c")

    def test_a_job_that_is_not_clear_is_dropped_not_guessed(self):
        good = _job()
        for field, value in (("direction", "sideways"), ("direction", None),
                             ("delete", "false"), ("local", "relative"),
                             ("local", ""), ("bucket", ""), ("name", " "),
                             ("exclude", ["*.tmp"]), ("prefix", None)):
            with self.subTest(field=field, value=value):
                text = json.dumps([dict(good, **{field: value}), good, 7])
                self.assertEqual(parse_jobs(text), [good])
        for text in ("", None, "{", "{}", "3"):
            self.assertEqual(parse_jobs(text), [])

    def test_the_same_name_replaces(self):
        jobs = put_job([_job("b"), _job("a")], _job("b", prefix="new/"))
        self.assertEqual([(j["name"], j["prefix"]) for j in jobs],
                         [("a", "p/"), ("b", "new/")])

    def test_the_command_parses_back_to_the_job(self):
        for profile, name in (("prod", "photos"), ("my prod", "it's $HOME"),
                              ("-p", "--dry-run")):
            with self.subTest(name=name):
                words = shlex.split(job_command(profile, name))
                args = build_parser().parse_args(words[1:])
                self.assertEqual((args.profile, args.name), (profile, name))
                self.assertFalse(args.dry_run)

    def test_an_appimage_names_itself_as_the_command(self):
        """It installs no s3duck-cli for cron to find."""
        env = {"APPIMAGE": "/home/u/My Apps/s3duck.AppImage",
               "APPDIR": "/tmp/.mount_s3duckX"}
        inside = "/tmp/.mount_s3duckX/usr/lib/s3duck/core/sync_jobs.py"
        self.assertEqual(cli_program(env, inside), [env["APPIMAGE"], "--cli"])
        # Started from a terminal that is itself an AppImage.
        for other in ("/usr/lib/s3duck/core/sync_jobs.py",
                      "/tmp/.mount_s3duckXY/core/sync_jobs.py"):
            self.assertEqual(cli_program(env, other), ["s3duck-cli"])
        self.assertEqual(cli_program({}, inside), ["s3duck-cli"])


class _Server:
    """The Model calls a sync makes, over ``{key: bytes}``."""

    parallel_files = 2
    multipart_chunksize_bytes = 8 << 20
    profile_endpoint_url = "http://s3.test"

    def __init__(self, store):
        self.store, self.bucket, self.lock = store, "", threading.Lock()
        self.fail = set()

    def enter_bucket(self, bucket):
        self.bucket = bucket

    def _rows(self, prefix):
        return [(k, v, hashlib.md5(v).hexdigest())
                for k, v in sorted(self.store.items()) if k.startswith(prefix)]

    def list_tree(self, prefix="", with_etag=False):
        return {k[len(prefix):]: (len(v), 100.0, tag)
                for k, v, tag in self._rows(prefix)}

    def list_object_digests(self, prefix, cancel_event=None):
        for k, v, tag in self._rows(prefix):
            yield k, len(v), tag, None

    def upload_file(self, path, key):
        if key in self.fail:
            raise OSError("no")
        with open(path, "rb") as handle, self.lock:
            self.store[key] = handle.read()

    def download_file(self, key, path, root, size=None):
        assert size == len(self.store[key])
        with open(path, "wb") as handle:
            handle.write(self.store[key])

    def delete_keys(self, keys, done_cb=None):
        for index, key in enumerate(keys):
            del self.store[key]
            done_cb(index)


class RunJobTests(unittest.TestCase):

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        home = patch.dict(os.environ, {"HOME": tmp.name,
                                       "USERPROFILE": tmp.name})
        home.start()
        self.addCleanup(home.stop)
        self.home = tmp.name
        self.local = os.path.join(tmp.name, "local")
        os.makedirs(self.local)
        self.ini = os.path.join(tmp.name, "s.ini")
        settings = QSettings(self.ini, QSettings.Format.IniFormat)
        settings.beginGroup("profiles")
        settings.beginWriteArray("profiles", 1)
        settings.setArrayIndex(0)
        settings.setValue("name", "prod")
        settings.endArray()
        settings.endGroup()
        settings.sync()
        self.server = _Server({})

    def _save(self, *jobs, profile="prod"):
        settings = QSettings(self.ini, QSettings.Format.IniFormat)
        write_jobs(SettingsStore(settings, profile), jobs)

    def _write(self, rel, body, when=None):
        path = os.path.join(self.local, *rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(body)
        if when:
            os.utime(path, (when, when))

    def _read(self, rel):
        with open(os.path.join(self.local, rel), "rb") as handle:
            return handle.read()

    def _run(self, *argv, profile="prod"):
        out, err = io.StringIO(), io.StringIO()
        who = ["--profile", profile] if profile else []
        code = main(["--settings", self.ini, *who, *argv], out=out, err=err,
                    model_factory=lambda _bucket: self.server)
        return code, out.getvalue(), err.getvalue()

    def _here(self, name="photos", **over):
        return _job(name, local=self.local, **over)

    def test_jobs_lists_them(self):
        self._save(self._here(delete=True, exclude="*.tmp"), self._here("z"))
        code, out, err = self._run("jobs")
        self.assertEqual((code, err), (EXIT_OK, ""))
        self.assertEqual(out.splitlines()[0].split("\t"), [
            "photos", "upload", self.local, "s3://bkt/p/",
            "[delete extras, exclude *.tmp]"])
        _code, out, _err = self._run("jobs", "--json")
        self.assertEqual(json.loads(out.splitlines()[0]),
                         {"type": "job", **self._here(delete=True,
                                                      exclude="*.tmp")})

    def test_who_and_what_must_be_named(self):
        self._save(self._here())
        self.assertEqual(self._run("run", "photos", profile="")[0], EXIT_USAGE)
        code, _out, err = self._run("run", "nope")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("no sync job named 'nope'", err)
        self.assertIn("no profile named",
                      self._run("jobs", profile="other")[2])

    def test_upload_with_deletes_and_excludes(self):
        self._save(self._here(delete=True, exclude='*.tmp "My Docs/"'))
        self._write("a.txt", b"a")
        self._write("x.tmp", b"x")
        self.server.store.update({"p/old": b"o", "p/My Docs/keep": b"k",
                                  "other/z": b"z"})
        code, _out, err = self._run("run", "photos", "--dry-run")
        self.assertEqual((code, err), (EXIT_OK, ""))
        self.assertIn("p/old", self.server.store)
        code, _out, err = self._run("run", "photos")
        self.assertEqual((code, err), (EXIT_OK, ""))
        self.assertEqual(self.server.store, {
            "p/a.txt": b"a", "p/My Docs/keep": b"k", "other/z": b"z"})

    def test_extras_stay_unless_the_job_says_delete(self):
        self._save(self._here())
        self._write("a.txt", b"a")
        self.server.store["p/old"] = b"o"
        self.assertEqual(self._run("run", "photos")[0], EXIT_OK)
        self.assertEqual(set(self.server.store), {"p/a.txt", "p/old"})

    def test_download(self):
        self._save(self._here(direction="download"))
        self.server.store["p/d/a"] = b"remote"
        self.assertEqual(self._run("run", "photos")[0], EXIT_OK)
        self.assertEqual(self._read("d/a"), b"remote")

    def test_checksum_is_honoured(self):
        self._write("a", b"new", when=50)     # older, same size: time says skip
        self.server.store["p/a"] = b"old"
        self._save(self._here("t"), self._here("c", checksum=True))
        self._run("run", "t")
        self.assertEqual(self.server.store["p/a"], b"old")
        self._run("run", "c")
        self.assertEqual(self.server.store["p/a"], b"new")

    def test_an_emptied_folder_does_not_empty_the_bucket(self):
        self.server.store.update({f"p/{i}": b"x" for i in range(40)})
        self._save(self._here(delete=True))
        code, _out, err = self._run("run", "photos")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("refusing to delete 40 of 40", err)
        self.assertEqual(len(self.server.store), 40)
        self.assertEqual(self._run("run", "photos", "--force")[0], EXIT_OK)
        self.assertEqual(self.server.store, {})

    def _two_way(self):
        self._save(self._here(direction="both", exclude="*.tmp"))
        self._write("mine", b"m")
        self._write("x.tmp", b"x")
        self.server.store["p/theirs"] = b"t"
        code, _out, err = self._run("run", "photos")
        self.assertEqual((code, err), (EXIT_OK, ""))

    def _states(self):
        folder = os.path.join(self.home, ".config", "s3duck", "two_way")
        return [load_state(os.path.join(folder, name))
                for name in (os.listdir(folder)
                             if os.path.isdir(folder) else [])]

    def test_two_way_copies_then_propagates_a_deletion(self):
        self._two_way()
        self.assertEqual(self.server.store, {"p/mine": b"m", "p/theirs": b"t"})
        self.assertEqual(self._read("theirs"), b"t")
        self.assertEqual([sorted(s) for s in self._states()],
                         [["mine", "theirs"]])
        os.remove(os.path.join(self.local, "mine"))
        del self.server.store["p/theirs"]
        self.assertEqual(self._run("run", "photos")[0], EXIT_OK)
        self.assertEqual(self.server.store, {})
        self.assertEqual(os.listdir(self.local), ["x.tmp"])

    def test_a_two_way_run_with_nothing_to_do_lists_once(self):
        """A pass that moved nothing has just seen what it would record."""
        self._two_way()
        before = self._states()
        with patch("ui.window.two_way.remote_digest_tree",
                   wraps=two_way.remote_digest_tree) as listed:
            self.assertEqual(self._run("run", "photos")[0], EXIT_OK)
            self.assertEqual(listed.call_count, 1)
            self._write("new", b"n")
            self.assertEqual(self._run("run", "photos")[0], EXIT_OK)
            self.assertEqual(listed.call_count, 3)
        self.assertEqual([sorted(s) for s in before], [["mine", "theirs"]])
        self.assertEqual([sorted(s) for s in self._states()],
                         [["mine", "new", "theirs"]])

    def test_two_way_dry_run_changes_and_records_nothing(self):
        self._save(self._here(direction="both"))
        self._write("mine", b"m")
        code, out, _err = self._run("run", "photos", "--dry-run")
        self.assertEqual(code, EXIT_OK)
        self.assertIn("upload\tmine", out)
        self.assertEqual((self.server.store, self._states()), ({}, []))

    def test_a_conflict_is_left_alone_and_fails_every_run(self):
        self._two_way()
        self._write("mine", b"local edit")
        self._write("extra", b"e")
        self.server.store["p/mine"] = b"bucket edit"
        for _again in range(2):
            code, out, err = self._run("run", "photos", "--json")
            self.assertEqual(code, EXIT_FAILED)
            self.assertIn("conflict mine: changed on both sides", err)
            rows = [json.loads(line) for line in out.splitlines()]
            self.assertEqual(rows[-1]["conflicts"], 1)
            self.assertIn("conflict", [r.get("status") for r in rows])
            self.assertEqual(self._read("mine"), b"local edit")
            self.assertEqual(self.server.store["p/mine"], b"bucket edit")
        self.assertEqual(self.server.store["p/extra"], b"e")

    def test_a_failed_two_way_run_keeps_the_old_state(self):
        self._two_way()
        before = self._states()
        self._write("mine", b"changed here")
        self.server.fail.add("p/mine")
        code, _out, err = self._run("run", "photos")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("previous two-way state is kept", err)
        self.assertEqual(self._states(), before)

    def test_two_way_refuses_to_empty_a_side(self):
        self._save(self._here(direction="both"))
        for i in range(40):
            self._write(f"f{i}", b"x")
        self.assertEqual(self._run("run", "photos")[0], EXIT_OK)
        for i in range(40):
            os.remove(os.path.join(self.local, f"f{i}"))
        code, _out, err = self._run("run", "photos")
        self.assertEqual(code, EXIT_FAILED)
        self.assertIn("refusing to delete 40", err)
        self.assertEqual(len(self.server.store), 40)


class SaveFromDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.local = tmp.name
        self.mw = _FakeMainWindow()
        self.jobs = []
        self.mw.load_sync_jobs = lambda: self.jobs
        self.mw.save_sync_job = lambda job: self.jobs.append(job)

    def _dialog(self, job=None):
        dlg = SyncDialog(None, self.mw, _FakeSyncModel({"old": (1, 1.0)}),
                         "pre/", job=job)
        self.addCleanup(dlg.close)
        return dlg

    def _save(self, dlg, name, ok=True, answer=YES):
        with patch.object(QInputDialog, "getText", return_value=(name, ok)), \
                patch.object(QMessageBox, "question",
                             return_value=answer) as asked:
            dlg._save_job()
        return asked

    def test_the_form_is_saved_and_comes_back(self):
        for direction in ("upload", "download", "both"):
            with self.subTest(direction):
                self.jobs.clear()
                job = make_job("nightly", bucket="b", prefix="pre/",
                               local=self.local, direction=direction,
                               exclude="*.tmp", delete=True, checksum=True)
                dlg = self._dialog(job)
                self._save(dlg, "nightly")
                self.assertEqual(self.jobs, [job])

    def test_nothing_is_saved_without_a_folder_or_a_name(self):
        dlg = self._dialog()
        self._save(dlg, "x")
        self.assertIn("existing local folder", dlg._info.text())
        dlg._local.setText(self.local)
        self._save(dlg, "  ")
        self._save(dlg, "x", ok=False)
        self.assertEqual(self.jobs, [])

    def test_replacing_asks(self):
        dlg = self._dialog()
        dlg._local.setText(self.local)
        self._save(dlg, "x").assert_not_called()
        self._save(dlg, "x", answer=NO).assert_called_once()
        self.assertEqual(len(self.jobs), 1)

    def test_saving_keeps_the_reviewed_plan(self):
        dlg = self._dialog()
        dlg._local.setText(self.local)
        dlg._delete_extra.setChecked(True)
        dlg.start_preview()
        self.assertTrue(_pump(self._app, lambda: dlg._thread is None))
        self._save(dlg, "x")
        self.assertTrue(dlg._btn_run.isEnabled())


class WindowJobTests(_StubWindowCase):

    def test_jobs_are_kept_per_profile(self):
        win = self._window()
        win.save_sync_job(_job())
        self.assertEqual(win.load_sync_jobs(), [_job()])
        self.assertEqual(read_jobs(SettingsStore(self.settings, "prof")),
                         [_job()])
        self.assertEqual(read_jobs(SettingsStore(self.settings, "else")), [])
        win.delete_sync_job("photos")
        self.assertEqual(win.load_sync_jobs(), [])

    def test_the_manager_runs_copies_and_deletes(self):
        win = self._window()
        dlg = SyncJobsDialog(win, win)
        self.assertFalse(dlg._btn_run.isEnabled())
        win.save_sync_job(_job("a"))
        win.save_sync_job(_job("b"))
        dlg.reload()
        dlg._table.selectRow(1)
        dlg._copy()
        self.assertEqual(QApplication.clipboard().text(),
                         "s3duck-cli --profile=prof run b")
        with patch.object(QMessageBox, "question", return_value=NO):
            dlg._delete()
        self.assertEqual(len(win.load_sync_jobs()), 2)
        with patch.object(QMessageBox, "question", return_value=YES):
            dlg._delete()
        self.assertEqual([j["name"] for j in win.load_sync_jobs()], ["a"])
        dlg._run()
        self.assertEqual(dlg.chosen["name"], "a")

    def test_a_job_opens_on_its_own_bucket(self):
        win = self._window()
        win.data_model.region_name = "eu-west-1"
        seen = []

        def _exec(dlg):
            seen.append((dlg._model.bucket, dlg._prefix, dlg._local.text(),
                         dlg._model.region_name))
            return 0

        with patch.object(SyncDialog, "exec", _exec), \
                patch.object(SyncDialog, "start_preview"):
            win.run_sync_job(_job(bucket="elsewhere"))
        self.assertEqual(seen, [("elsewhere", "p/", "/data/photos",
                                 win.data_model.profile_region)])
        self.assertEqual(win.data_model.bucket, "bkt")


class ProfileJobsTests(unittest.TestCase):
    """The launcher's half: jobs follow a rename and go with a delete."""

    def setUp(self):
        _ensure_qapp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.settings = QSettings(os.path.join(tmp.name, "s.ini"),
                                  QSettings.Format.IniFormat)
        cls = next(c for c in vars(s3duck).values() if isinstance(c, type)
                   and "_rename_profile_state" in vars(c))
        self.window = cls.__new__(cls)
        self.window.settings = self.settings

    def _jobs(self, name):
        return read_jobs(SettingsStore(self.settings, name))

    def test_rename_then_delete(self):
        write_jobs(SettingsStore(self.settings, "old"), [_job()])
        self.window._rename_profile_state("old", "new")
        self.assertEqual((self._jobs("old"), self._jobs("new")), ([], [_job()]))
        self.window._forget_profile_state("new")
        self.assertEqual(self._jobs("new"), [])


if __name__ == "__main__":
    unittest.main()
