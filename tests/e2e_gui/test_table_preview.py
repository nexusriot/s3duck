"""The table preview over real objects: a ranged read that cuts a record,
and an edit that goes back to the server and into the table."""

from PyQt6.QtWidgets import QDialog

from tests.e2e_gui.harness import GuiServerCase
from ui.dialogs.preview import PreviewDialog


class TablePreviewTests(GuiServerCase):

    def _open(self, key):
        dlg = PreviewDialog(self.window, self.window.data_model, key)
        self.addCleanup(QDialog.close, dlg)
        self.pump(lambda: dlg._thread is None, what="the preview")
        return dlg

    def test_an_object_past_the_limit_shows_its_whole_rows_only(self):
        row = "%07d,%s\n"
        body = "id,text\n" + "".join(row % (i, "x" * 92) for i in range(20_000))
        dlg = self._open(self.put("t/big.csv", body.encode()))
        self.assertEqual(dlg._stack.currentIndex(), dlg._table_page)
        model = dlg._table.model
        # 1 MiB ends inside a 101-byte record; that one is not shown.
        self.assertEqual(model.rowCount(), ((1 << 20) - 8) // 101)
        last = model.index(model.rowCount() - 1, 1).data()
        self.assertEqual(last, "x" * 92)
        self.assertIn("not the whole object", dlg._table.info.text())

    def test_an_edit_is_written_and_shown(self):
        dlg = self._open(self.put("t/small.csv", b"a,b\n1,2\n",
                                  ContentType="text/csv"))
        dlg._edit_btn.click()
        dlg._text.setPlainText("a,b\n1,2\n3,4\n")
        dlg._save_btn.click()
        self.pump(lambda: dlg._save_thread is None, what="the save")
        self.assertEqual(self.body("t/small.csv"), b"a,b\n1,2\n3,4\n")
        self.assertEqual(dlg._table.model.rowCount(), 2)
