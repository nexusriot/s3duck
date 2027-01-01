"""CSV, TSV and JSON Lines as a table: the parsing, the widget, the dialog."""

import time
import unittest

from PyQt6.QtCore import QPoint, Qt
from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication

from core.table import (
    MAX_COLUMNS, as_number, guess_delimiter, parse_table, table_format,
    visible_rows,
)
from tests.support import _ensure_qapp
from ui.dialogs.preview import PreviewDialog
from ui.widgets.data_table import DataTable

CSV = ("id,name,size\n"
       "007,Zed,10\n"
       "2,alpha,9\n"
       "3,,\n"
       "4,Beta,1e2\n")


def _grid(table):
    return [[table.cell(row, column) for column in range(len(table.columns))]
            for row in range(len(table.rows))]


class FormatTests(unittest.TestCase):

    def test_by_extension_then_by_type(self):
        for key, ctype, want in (
                ("a/B.CSV", "", "csv"), ("a.tsv", "", "tsv"),
                ("a.ndjson", "", "jsonl"), ("a.jsonl", "", "jsonl"),
                ("export", "text/csv; charset=utf-8", "csv"),
                ("notes.txt", "text/csv", ""), ("a.json", "", ""),
                ("a.b/export", "", "")):
            with self.subTest(key=key):
                self.assertEqual(table_format(key, ctype), want)


class SeparatedTests(unittest.TestCase):

    def test_quotes_newlines_and_a_byte_order_mark(self):
        table = parse_table('\ufeffa,b\r\n"1,5","x\r\ny"\r\n\r\n2,"q""q"\r\n',
                            "csv")
        self.assertEqual(table.columns, ["a", "b"])
        self.assertEqual(_grid(table), [["1,5", "x\r\ny"], ["2", 'q"q']])

    def test_ragged_rows_and_nameless_columns(self):
        table = parse_table("a,,\n1\n1,2,3,4\n", "csv")
        self.assertEqual(table.columns, ["a", "Column 2", "Column 3",
                                         "Column 4"])
        self.assertEqual(_grid(table), [["1", "", "", ""],
                                        ["1", "2", "3", "4"]])

    def test_without_a_header(self):
        table = parse_table("1,2\n3,4\n", "csv", header=False)
        self.assertEqual(table.columns, ["Column 1", "Column 2"])
        self.assertEqual(len(table.rows), 2)

    def test_the_separator_is_recognised(self):
        for text, want in (("a;b\n1,5;2", ";"), ("a\tb", "\t"), ("a|b", "|"),
                           ("a,b;c", ","), ("single", ","), ("", ","),
                           ('"x;y",b', ",")):
            with self.subTest(text=text):
                self.assertEqual(guess_delimiter(text), want)

    def test_a_tsv_is_never_split_on_commas(self):
        self.assertEqual(parse_table("a,b\n1,2\n", "tsv").columns, ["a,b"])

    def test_a_cut_record_is_left_out(self):
        table = parse_table("a,b\n1,2\n3,41", "csv", truncated=True)
        self.assertEqual(_grid(table), [["1", "2"]])

    def test_what_is_not_a_table_says_why(self):
        for text in ("", "\n\n", "x," * (MAX_COLUMNS + 1),
                     "a\n" + "x" * 200_000):
            with self.subTest(text=text[:8]), self.assertRaises(ValueError):
                parse_table(text, "csv")


class JsonLinesTests(unittest.TestCase):

    def test_columns_are_the_union_of_the_keys(self):
        table = parse_table('{"a":1.10,"b":"x"}\r\n\n'
                            '{"c":{"k":[1,"é"]},"a":null}\n{"b":true}\n',
                            "jsonl")
        self.assertEqual(table.columns, ["a", "b", "c"])
        self.assertEqual(_grid(table), [
            ["1.10", "x", ""], ["null", "", '{"k": [1, "é"]}'],
            ["", "true", ""]])
        self.assertEqual(table.numbers, [1, 3, 4])

    def test_arrays_and_scalars(self):
        table = parse_table('[1,2]\n"x"\n', "jsonl")
        self.assertEqual(table.columns, ["Column 1", "Column 2", "value"])

    def test_bad_lines_are_counted(self):
        table = parse_table('{"a":1}\n{"a":\n{"a":"\u2028"}\n', "jsonl")
        self.assertEqual((len(table.rows), table.skipped), (2, 1))
        with self.assertRaises(ValueError):
            parse_table("not\njson\n", "jsonl")
        table = parse_table('{"a":1}\n{"a":2', "jsonl", truncated=True)
        self.assertEqual((len(table.rows), table.skipped), (1, 0))

    def test_hostile_lines_do_not_raise(self):
        text = '{"a":1}\n' + "[" * 100_000 + "\n" + '{"a":2}\n'
        self.assertEqual(parse_table(text, "jsonl").skipped, 1)
        with self.assertRaises(ValueError):
            parse_table("\n".join('{"k%d":1}' % i for i in range(2000)),
                        "jsonl")


class SortAndFilterTests(unittest.TestCase):

    def setUp(self):
        self.table = parse_table(CSV, "csv")

    def _ids(self, filters=None, *sort):
        return [self.table.cell(row, 0)
                for row in visible_rows(self.table, filters, *sort)]

    def test_numbers_by_value_text_by_letter_and_empty_last(self):
        self.assertEqual(self._ids(None, 2), ["2", "007", "4", "3"])
        self.assertEqual(self._ids(None, 2, True), ["4", "007", "2", "3"])
        self.assertEqual(self._ids(None, 1), ["2", "4", "007", "3"])
        self.assertEqual(self._ids(None, -1), ["007", "2", "3", "4"])

    def test_filters(self):
        for column, text, want in (
                (1, "ALPH", ["2"]), (2, ">9", ["007", "4"]),
                (2, ">=9", ["007", "2", "4"]), (2, "<10", ["2"]),
                (2, "<= 10", ["007", "2"]), (2, "=100", ["4"]),
                (1, "=beta", ["4"]), (1, "=", ["3"]),
                (1, "!=", ["007", "2", "4"]),
                (1, "!=zed", ["2", "3", "4"]), (1, ">b", ["007", "4"]),
                (1, ">", ["007", "2", "3", "4"]), (0, "0", ["007"])):
            with self.subTest(text=text):
                self.assertEqual(self._ids({column: text}), want)
        self.assertEqual(self._ids({1: "e", 2: ">10"}), ["4"])

    def test_dates_compare_as_text(self):
        self.table = parse_table("d\n2026-01-31\n2026-02-01\n", "csv")
        self.assertEqual(self._ids({0: ">2026-01-31"}), ["2026-02-01"])

    def test_numbers(self):
        self.assertNotEqual(as_number("12345678901234567890"),
                            as_number("12345678901234567891"))
        for text in ("1_000", "nan", "inf", "", "1,5", "١", "1e9999999999"):
            self.assertIsNone(as_number(text), text)
        self.table = parse_table("p;q\n10,5;a\n9,75;b\n", "csv")
        self.assertEqual(self._ids(None, 0), ["9,75", "10,5"])


class DataTableTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _widget(self, text=CSV, kind="csv"):
        widget = DataTable()
        self.addCleanup(widget.close)
        widget.resize(420, 300)
        widget.show_table(parse_table(text, kind))
        widget.show()
        self._app.processEvents()
        return widget

    def _column(self, widget, column=0):
        return [widget.model.index(row, column).data()
                for row in range(widget.model.rowCount())]

    def _click_header(self, widget, column):
        header = widget.header
        QTest.mouseClick(
            header.viewport(), Qt.MouseButton.LeftButton, pos=QPoint(
                header.sectionViewportPosition(column) + 20,
                header.viewport().height() // 2))

    def test_clicks_sort_reverse_and_give_the_file_order_back(self):
        widget = self._widget()
        self.assertTrue(widget.header.isSortIndicatorShown())
        seen = []
        for _click in range(3):
            self._click_header(widget, 2)
            seen.append(self._column(widget))
        self.assertEqual(seen, [["2", "007", "4", "3"], ["4", "007", "2", "3"],
                                ["007", "2", "3", "4"]])

    def test_typing_filters_and_keeps_sorting_and_widths(self):
        widget = self._widget()
        self._click_header(widget, 2)
        widget.header.resizeSection(0, 133)
        QTest.keyClicks(widget.header.editors[2], ">=9")
        QTest.qWait(widget.FILTER_DELAY_MS + 100)
        self.assertEqual(self._column(widget), ["2", "007", "4"])
        self.assertEqual(widget.header.sectionSize(0), 133)
        self.assertIn("3 of 4 rows, 3 columns", widget.info.text())
        # Row labels still say where in the file each one was.
        self.assertEqual(widget.model.headerData(
            0, Qt.Orientation.Vertical), "2")
        widget.header.editors[2].clear()
        widget.apply_filters()
        self.assertEqual(len(self._column(widget)), 4)

    def test_every_filter_sits_under_its_column(self):
        names = ",".join(f"c{i}" for i in range(20))
        widget = self._widget(f"{names}\n{names}\n")
        header = widget.header

        def _check():
            for column, editor in enumerate(header.editors):
                self.assertEqual(
                    (editor.x(), editor.width()),
                    (header.sectionViewportPosition(column),
                     header.sectionSize(column)))
                self.assertGreaterEqual(editor.y(),
                                        header.viewport().geometry().bottom())
        _check()
        widget.view.horizontalScrollBar().setValue(300)
        header.resizeSection(1, 200)
        _check()
        # The scroll range follows the resize on the next event loop turn.
        self._app.processEvents()
        header._reveal(19)
        last = header.editors[19]
        self.assertGreaterEqual(last.x(), 0)
        self.assertLessEqual(last.x() + last.width(),
                             header.viewport().width() + 1)

    def test_cells_are_clipped_to_look_at_and_whole_to_copy(self):
        long = "x" * 1000
        widget = self._widget(f'a,b\n"{long}","<b>two\nlines</b> and more"\n')
        first = widget.model.index(0, 0)
        self.assertLess(len(first.data()), 400)
        second = widget.model.index(0, 1)
        self.assertNotIn("\n", second.data())
        self.assertIn("&lt;b&gt;two",
                      second.data(Qt.ItemDataRole.ToolTipRole))
        widget.view.selectRow(0)
        widget.copy_selection()
        self.assertEqual(QApplication.clipboard().text(),
                         f'{long}\t"<b>two\nlines</b> and more"\n')
        widget.view.clearSelection()
        widget.view.setCurrentIndex(second)
        widget.copy_selection()
        self.assertEqual(QApplication.clipboard().text(),
                         "<b>two\nlines</b> and more")

    def test_an_unpaired_surrogate_is_shown_not_fatal(self):
        widget = self._widget('{"a":"x\\ud800y"}\n', "jsonl")
        widget.grab()
        widget.view.selectAll()
        widget.copy_selection()

    def test_a_full_preview_stays_responsive(self):
        lines = ["id,group,value"]
        lines += [f"{i},g{i % 7},{i * 37 % 1000}" for i in range(65_000)]
        started = time.monotonic()
        widget = self._widget("\n".join(lines))
        widget.model.sort(2)
        widget.header.editors[1].setText("g3")
        widget.apply_filters()
        self.assertEqual(widget.model.rowCount(), 9286)
        self.assertLess(time.monotonic() - started, 15)


class _Model:
    bucket = "b"
    read_only = False

    def __init__(self, data, ctype="", truncated=False, size=None):
        self.result = {"data": data, "content_type": ctype, "etag": "e",
                       "truncated": truncated, "size": size or len(data)}
        self.saved = []

    def clone_for_worker(self):
        return self

    def get_object_preview(self, _key, _max_bytes):
        return dict(self.result)

    def put_object_body(self, _key, payload, **_kw):
        self.saved.append(payload)
        return "e2"


class PreviewTableTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _wait(self, dlg, attr):
        deadline = time.monotonic() + 5
        while getattr(dlg, attr) is not None and time.monotonic() < deadline:
            self._app.processEvents()
        self._app.processEvents()

    def _dlg(self, model, key="a.csv"):
        dlg = PreviewDialog(None, model, key)
        self.addCleanup(dlg.close)
        self._wait(dlg, "_thread")
        return dlg

    def _page(self, dlg):
        return "table" if dlg._stack.currentIndex() == dlg._table_page \
            else dlg._stack.currentIndex()

    def test_a_csv_opens_as_a_table_and_switches(self):
        dlg = self._dlg(_Model(CSV.encode()))
        self.assertEqual(self._page(dlg), "table")
        self.assertEqual(dlg._table.model.rowCount(), 4)
        dlg._view_btn.click()
        self.assertEqual(self._page(dlg), 2)
        self.assertEqual(dlg._text.toPlainText(), CSV)
        self.assertTrue(dlg._header_box.isHidden())
        self.assertEqual(dlg._view_btn.text(), "Show as table")
        dlg._view_btn.click()
        dlg._header_box.click()
        self.assertEqual(dlg._table.model.rowCount(), 5)

    def test_what_will_not_parse_stays_text(self):
        for key, body in (("a.jsonl", b"plain words\n"), ("a.csv", b""),
                          ("a.txt", CSV.encode())):
            with self.subTest(key=key):
                dlg = self._dlg(_Model(body), key)
                self.assertEqual(self._page(dlg), 2)
                self.assertTrue(dlg._view_btn.isHidden())

    def test_a_cut_object_says_so(self):
        dlg = self._dlg(_Model(b"a\n1\n2", truncated=True, size=5 << 20))
        self.assertEqual(dlg._table.model.rowCount(), 1)
        self.assertIn("first 1.0 MB of 5.0 MB", dlg._table.info.text())
        self.assertFalse(dlg._editable)

    def test_editing_is_done_in_the_text_and_returns_to_the_table(self):
        model = _Model(b"a,b\n1,2\n", ctype="text/csv")
        dlg = self._dlg(model, "export")       # known by its type alone
        dlg._edit_btn.click()
        self.assertEqual(self._page(dlg), 2)
        self.assertTrue(dlg._view_btn.isHidden())
        dlg._text.setPlainText("a,b\n1,2\n3,4\n")
        dlg._save_btn.click()
        self._wait(dlg, "_save_thread")
        self.assertEqual(model.saved, [b"a,b\n1,2\n3,4\n"])
        self.assertEqual(self._page(dlg), "table")
        self.assertEqual(dlg._table.model.rowCount(), 2)
        dlg._edit_btn.click()
        dlg._edit_btn.click()                  # cancel: loads it again
        self._wait(dlg, "_thread")
        self.assertEqual(self._page(dlg), "table")
        self.assertEqual(dlg._table.model.rowCount(), 1)


if __name__ == "__main__":
    unittest.main()
