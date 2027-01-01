"""Usage scans of a real bucket, from the window and the command line, and
the growth between them."""

import io
import os
import tempfile
from unittest.mock import patch

import s3duck_cli
from core.usage_history import history_dir, load_history
from tests.e2e_gui.harness import GuiServerCase, _env, endpoint
from ui.dialogs.usage_history import UsageHistoryDialog


class UsageHistoryTests(GuiServerCase):

    def setUp(self):
        super().setUp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        env = patch.dict(os.environ, {
            "S3DUCK_USAGE_DIR": tmp.name,
            "AWS_ACCESS_KEY_ID": _env("S3DUCK_TEST_ACCESS_KEY", "minioadmin"),
            "AWS_SECRET_ACCESS_KEY": _env("S3DUCK_TEST_SECRET_KEY",
                                          "minioadmin")})
        env.start()
        self.addCleanup(env.stop)

    def _scan(self):
        self.window.request_bucket_usage()
        self.addCleanup(self.window._bucket_usage_dialog.hide)
        self.pump(lambda: self.window._bucket_usage_thread is None,
                  what="the usage scan")

    def test_the_window_and_the_command_line_share_a_history(self):
        self.put("grow/a", b"x" * 1000)
        self.put("still/b", b"x" * 500)
        self.put("top.txt", b"x" * 10)
        self.navigate("")
        self.window.listview.selectionModel().clear()
        self._scan()
        self.put("grow/c", b"x" * 3000)
        self._scan()
        out, err = io.StringIO(), io.StringIO()
        code = s3duck_cli.main(
            ["--endpoint", endpoint(), "--path-style", "--region",
             _env("S3DUCK_TEST_REGION", "us-east-1"), "du", "--save",
             f"s3://{self.bucket}/"], out=out, err=err)
        self.assertEqual(code, 0, err.getvalue())
        snaps = load_history(history_dir(), endpoint(), self.bucket, "")
        self.assertEqual([snap.total for snap in snaps], [1510, 4510, 4510])
        self.assertEqual(snaps[1].folders, snaps[2].folders)

        dlg = UsageHistoryDialog(
            self.window, history_dir(),
            self.window.data_model.profile_endpoint_url, self.bucket, "")
        self.addCleanup(dlg.close)
        self.assertEqual([dlg.table.item(row, 0).text() for row in range(3)],
                         ["grow/", "(files directly here)", "still/"])
        self.assertEqual(dlg._rows[0].growth, 3000)
