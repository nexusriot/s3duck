"""A sync saved in the real window, run by s3duck-cli from the same settings
file against a real server: the whole point of a saved job."""

import io
import os
import tempfile
from unittest.mock import patch

from PyQt6.QtWidgets import QInputDialog

import s3duck_cli
from settings_store import SettingsStore
from tests.e2e_gui.harness import GuiServerCase, _env, endpoint
from ui.dialogs.compare import SyncDialog
from utils import Crypto


class SavedSyncJobTests(GuiServerCase):

    def setUp(self):
        super().setUp()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.local = os.path.join(self.tmp.name, "local")
        os.makedirs(self.local)
        self.window.TWO_WAY_STATE_DIR = os.path.join(
            self.tmp.name, ".config", "s3duck", "two_way")
        home = patch.dict(os.environ, {"HOME": self.tmp.name})
        home.start()
        self.addCleanup(home.stop)
        self.navigate("")
        self._save_profile()

    def _save_profile(self):
        settings = self.window.settings
        key = Crypto.generate_key()
        crypto = Crypto(key)
        with SettingsStore(settings).group("common"):
            settings.setValue("key", key)
        with SettingsStore(settings).group("profiles"):
            settings.beginWriteArray("profiles", 1)
            settings.setArrayIndex(0)
            for name, value in {
                    "name": self.window.profile_name, "url": endpoint(),
                    "region": _env("S3DUCK_TEST_REGION", "us-east-1"),
                    "use_path": "true",
                    "access_key": crypto.encrypt(
                        _env("S3DUCK_TEST_ACCESS_KEY", "minioadmin")),
                    "secret_key": crypto.encrypt(
                        _env("S3DUCK_TEST_SECRET_KEY", "minioadmin"))}.items():
                settings.setValue(name, value)
            settings.endArray()
        settings.sync()

    def _write(self, rel, body):
        with open(os.path.join(self.local, rel), "wb") as handle:
            handle.write(body)

    def _save_job(self, name, prefix, **checked):
        dlg = SyncDialog(self.window, self.window, self.window.data_model,
                         prefix)
        self.addCleanup(dlg.close)
        dlg._local.setText(self.local)
        dlg._exclude.setText("*.tmp")
        for widget, value in checked.items():
            getattr(dlg, widget).setChecked(value)
        with patch.object(QInputDialog, "getText", return_value=(name, True)):
            dlg._save_job()

    def _cli(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        code = s3duck_cli.main(
            ["--settings", self.window.settings.fileName(),
             "--profile", self.window.profile_name, *argv], out=out, err=err)
        return code, out.getvalue(), err.getvalue()

    def test_a_job_saved_in_the_window_runs_from_the_command_line(self):
        self._write("a.txt", b"alpha")
        self._write("x.tmp", b"scratch")
        self.put("job/old.txt", b"extra")
        self._save_job("mirror", "job/", _delete_extra=True)
        code, out, err = self._cli("run", "mirror", "--dry-run")
        self.assertEqual(code, 0, err)
        self.assertEqual(sorted(out.splitlines()[:2]),
                         ["delete_remote\told.txt", "upload\ta.txt"])
        code, _out, err = self._cli("run", "mirror")
        self.assertEqual(code, 0, err)
        self.assertEqual(sorted(self.keys("job/")), ["job/a.txt"])
        self.assertEqual(self.body("job/a.txt"), b"alpha")

    def test_the_window_runs_a_job_through_its_queue(self):
        self._write("w.txt", b"window")
        self._save_job("win", "jobwin/")
        job = self.window.load_sync_jobs()[-1]
        self.assertEqual(job["name"], "win")

        def _answer(dlg):
            self.pump(lambda: dlg._thread is None, what="the comparison")
            dlg._run()
            return 1

        with self.recording_messages(), self.confirming(), \
                patch.object(SyncDialog, "exec", _answer):
            self.window.run_sync_job(job)
            self.await_transfers()
        self.assertEqual(self.body("jobwin/w.txt"), b"window")

    def test_two_way_state_is_shared_with_the_window(self):
        self._write("mine.txt", b"mine")
        self.put("jobtw/theirs.txt", b"theirs")
        self._save_job("both", "jobtw/", _both=True)
        code, _out, err = self._cli("run", "both")
        self.assertEqual(code, 0, err)
        os.remove(os.path.join(self.local, "mine.txt"))
        # The window reads what the command line recorded: a deletion here,
        # not a new file there.
        dlg = SyncDialog(self.window, self.window, self.window.data_model,
                         "jobtw/", job=self.window.load_sync_jobs()[0])
        self.addCleanup(dlg.close)
        dlg.start_preview()
        self.pump(lambda: dlg._thread is None, what="the comparison")
        self.assertEqual({a["rel"]: a["action"] for a in dlg._actions},
                         {"mine.txt": "delete_remote", "theirs.txt": "skip"})
        code, _out, err = self._cli("run", "both")
        self.assertEqual(code, 0, err)
        self.assertEqual(sorted(self.keys("jobtw/")), ["jobtw/theirs.txt"])

    def test_a_symlinked_folder_keeps_its_copy_in_the_bucket(self):
        self._write("a.txt", b"alpha")
        elsewhere = os.path.join(self.tmp.name, "elsewhere")
        os.makedirs(elsewhere)
        os.symlink(elsewhere, os.path.join(self.local, "album"))
        self.put("joblink/album/1.jpg", b"kept")
        self.put("joblink/old.txt", b"extra")
        self._save_job("link", "joblink/", _delete_extra=True)
        code, _out, err = self._cli("run", "link")
        self.assertEqual(code, 0, err)
        self.assertIn("album (symlinked folder", err)
        self.assertEqual(sorted(self.keys("joblink/")),
                         ["joblink/a.txt", "joblink/album/1.jpg"])
