"""A ZIP on a real server, listed and extracted by ranges."""

import io
import os
import random
import tempfile
import zipfile

from PyQt6.QtWidgets import QDialog

from tests.e2e_gui.harness import GuiServerCase
from ui.dialogs.archive import ArchivePreviewDialog


class ArchiveTests(GuiServerCase):

    def test_browse_preview_and_extract_without_downloading_it(self):
        noise = random.Random(1).randbytes(12_000_000)
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as handle:
            handle.writestr("big.bin", noise)
            for index in range(40):
                handle.writestr(f"docs/{index:02d}.txt", f"page {index}\n" * 9)
            handle.writestr("more.bin", noise)
        key = self.put("z/pack.zip", out.getvalue())
        model = self.window.data_model
        received = []
        clone_for_worker = model.clone_for_worker

        def _counting_clone():
            clone = clone_for_worker()
            check = clone._check_ranged_reply

            def _check(name, resp, start, end, data):
                received.append(len(data))
                return check(name, resp, start, end, data)
            clone._check_ranged_reply = _check
            return clone
        model.clone_for_worker = _counting_clone
        self.addCleanup(model.__dict__.pop, "clone_for_worker", None)

        self.window.open_or_preview(key)
        dlg = self.window._archive_windows[-1]
        self.addCleanup(self.window.close_archives)
        self.pump(lambda: not dlg.busy(), what="the listing")
        self.assertEqual(
            [dlg.tree.topLevelItem(row).text(0) for row in range(3)],
            ["docs/", "big.bin", "more.bin"])

        entry = dlg._archive.under("docs")[7]
        shown = ArchivePreviewDialog(self.window, dlg._archive, entry)
        self.addCleanup(QDialog.close, shown)
        self.pump(lambda: shown._thread is None, what="the preview")
        self.assertIn("page 7", shown._text.toPlainText())

        with tempfile.TemporaryDirectory() as folder:
            dlg.extract_to(dlg._archive.under("docs"), "", folder)
            self.pump(lambda: not dlg.busy(), what="the extraction")
            self.assertEqual(len(os.listdir(os.path.join(folder, "docs"))), 40)
            with open(os.path.join(folder, "docs", "39.txt")) as handle:
                self.assertEqual(handle.read(), "page 39\n" * 9)
        self.assertLess(sum(received), 300_000)
        self.assertLessEqual(len(received), 4)

        self.put(key, out.getvalue() + b" ")
        with tempfile.TemporaryDirectory() as folder, \
                self.recording_messages() as seen:
            dlg.extract_to([dlg._archive.entries[0]], "", folder)
            self.pump(lambda: not dlg.busy(), what="the refusal")
            self.assertEqual(os.listdir(folder), [])
        self.assertIn("has changed on the server", seen[0][2])
