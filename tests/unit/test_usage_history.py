"""Usage history: the files, the comparison, the chart and who adds to it."""

import io
import json
import os
import tempfile
import types
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from PyQt6.QtCore import QEvent, QPointF, Qt
from PyQt6.QtGui import QColor, QMouseEvent, QPalette
from PyQt6.QtWidgets import QMessageBox

from core.usage_history import (
    DAY, MAX_FOLDERS, REPORT, SCAN, compare_snapshots, default_baseline,
    history_file, load_history, make_snapshot, nearest_location,
    save_snapshot, saved_locations, size_ticks,
)
from s3duck_cli import EXIT_USAGE, main
from tests.support import _ensure_qapp, _StubWindowCase
from ui.dialogs.usage_history import UsageHistoryDialog
from ui.widgets.usage_chart import UsageChart

URL = "http://s3.test"
GB = 1024 ** 3
START = 1_750_000_000.0


def _snap(day, folders, source=SCAN):
    sizes = {name: (size, count) for name, (size, count) in folders.items()}
    return make_snapshot(START + day * DAY, source,
                         sum(s for s, _ in sizes.values()),
                         sum(c for _, c in sizes.values()), sizes)


class _Folder(unittest.TestCase):

    def setUp(self):
        super().setUp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = os.path.join(tmp.name, "usage")
        env = patch.dict(os.environ, {"S3DUCK_USAGE_DIR": self.dir})
        env.start()
        self.addCleanup(env.stop)

    def _save(self, *snaps, bucket="bkt", prefix="", url=URL):
        for snap in snaps:
            save_snapshot(self.dir, url, bucket, prefix, snap)

    def _load(self, bucket="bkt", prefix="", url=URL):
        return load_history(self.dir, url, bucket, prefix)


class StoreTests(_Folder):

    def test_round_trip_in_order_of_time(self):
        late, early = _snap(9, {"a/": (5, 1)}), _snap(1, {"": (3, 2)}, REPORT)
        self._save(late, early, early)      # one report, read twice
        self.assertEqual(self._load(), [early, late])
        self.assertEqual(self._load(url=URL + "/"), [early, late])
        self.assertEqual(self._load(prefix="a/"), [])
        self.assertEqual(self._load(url="http://other"), [])

    def test_a_damaged_line_costs_itself_only(self):
        self._save(_snap(1, {"a/": (5, 1)}))
        path = history_file(self.dir, URL, "bkt", "")
        good = json.loads(open(path, encoding="utf-8").read())
        with open(path, "a", encoding="utf-8") as handle:
            for field, value in (("at", "NaN"), ("folders", []), ("rest", []),
                                 ("total", None), ("folders", {"a": [1]})):
                handle.write(json.dumps(dict(good, **{field: value})) + "\n")
            handle.write('[]\n{"at": 1, "tot')     # cut by a crash
        self._save(_snap(2, {"a/": (6, 1)}))
        self.assertEqual([snap.total for snap in self._load()], [5, 6])

    def test_only_the_owner_can_read_it(self):
        self._save(_snap(1, {}))
        if os.name == "posix":
            path = history_file(self.dir, URL, "bkt", "")
            self.assertEqual(os.stat(path).st_mode & 0o077, 0)

    def test_locations(self):
        self._save(_snap(1, {}))
        self._save(_snap(1, {}), prefix="logs/")
        self._save(_snap(1, {}), bucket="far", url="http://other")
        with open(os.path.join(self.dir, "junk.jsonl"), "w") as handle:
            handle.write("nonsense\n")
        places = saved_locations(self.dir, URL)
        self.assertEqual(places, [("bkt", ""), ("bkt", "logs/")])
        for prefix, want in (("", ""), ("logs/2026/", "logs/"), ("x/", "")):
            self.assertEqual(nearest_location(places, "bkt", prefix),
                             ("bkt", want))
        self.assertIsNone(nearest_location(places, "nope", ""))
        self.assertEqual(saved_locations("", URL), [])


class CompareTests(unittest.TestCase):

    def test_growth_new_and_gone(self):
        rows = compare_snapshots(
            _snap(0, {"a/": (10, 1), "b/": (10, 2), "gone/": (7, 7)}),
            _snap(1, {"a/": (15, 3), "b/": (10, 2), "new/": (9, 1)}))
        self.assertEqual(
            [(r.folder, r.growth, r.percent, r.objects) for r in rows],
            [("new/", 9, None, 1), ("a/", 5, 50.0, 2), ("b/", 0, 0.0, 0),
             ("gone/", -7, -100.0, -7)])

    def test_a_folder_lost_in_the_rest_is_unknown_not_empty(self):
        many = {f"{i:04d}/": (1000 - i, 1) for i in range(MAX_FOLDERS + 2)}
        old, new = _snap(0, many), _snap(1, {"0501/": (9999, 1)})
        self.assertEqual(old.rest, (499 + 500, 2, 2))
        self.assertEqual(len(old.folders), MAX_FOLDERS)
        self.assertIsNone(old.size_of("0501/"))
        self.assertEqual(new.size_of("0000/"), 0)
        last = compare_snapshots(old, new)[-1]
        self.assertEqual((last.folder, last.growth, last.after),
                         ("0501/", None, 9999))

    def test_the_baseline_is_a_month_back_or_the_oldest(self):
        self.assertEqual(default_baseline(
            [_snap(day, {}) for day in (0, 5, 20, 36)]), 1)
        self.assertEqual(default_baseline([_snap(0, {}), _snap(3, {})]), 0)
        self.assertEqual(default_baseline([_snap(0, {})]), 0)

    def test_ticks_are_round_and_reach_the_top(self):
        for largest in (0, 1, 3, 999, 1023, 1024, 1500, 10 * GB, 999 * GB,
                        7 * 1024 ** 5, 5000 * 1024 ** 5):
            with self.subTest(largest=largest):
                ticks = size_ticks(largest)
                self.assertEqual(ticks[0][0], 0)
                self.assertGreaterEqual(ticks[-1][0], largest)
                self.assertTrue(2 <= len(ticks) <= 6, ticks)
                self.assertEqual(len({label for _v, label in ticks}),
                                 len(ticks))
        self.assertEqual([label for _v, label in size_ticks(10 * GB)],
                         ["0 GB", "5 GB", "10 GB"])


class DialogTests(_Folder):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, bucket="bkt", prefix=""):
        dlg = UsageHistoryDialog(None, self.dir, URL, bucket, prefix)
        self.addCleanup(dlg.close)
        return dlg

    def _three(self):
        self._save(_snap(0, {"a/": (GB, 1), "b/": (4 * GB, 2)}),
                   _snap(10, {"a/": (2 * GB, 1), "b/": (4 * GB, 2)}),
                   _snap(40, {"a/": (3 * GB, 9), "b/": (2 * GB, 1)}))

    def _column(self, dlg, column=0):
        return [dlg.table.item(row, column).text()
                for row in range(dlg.table.rowCount())]

    def test_it_opens_on_a_month_and_compares_others(self):
        self._three()
        dlg = self._dialog()
        self.assertEqual((dlg.before.currentIndex(),
                          dlg.after.currentIndex()), (1, 2))
        self.assertEqual(self._column(dlg), ["a/", "b/"])
        self.assertEqual(self._column(dlg, 3), ["+1.0 GB", "-2.0 GB"])
        self.assertIn("-1.0 GB (-16.7%) and +7 object(s) over 30.0 day(s)",
                      dlg.summary.text())
        dlg.before.setCurrentIndex(0)
        self.assertEqual(self._column(dlg, 4), ["+200.0%", "-50.0%"])

    def test_sorting_keeps_the_chosen_folder(self):
        self._three()
        dlg = self._dialog()
        dlg.table.selectRow(0)
        self.assertEqual([size for _at, size in dlg.chart._points],
                         [GB, 2 * GB, 3 * GB])
        self.assertIn("s3://bkt/a/", dlg.chart_title.text())
        dlg.table.horizontalHeader().setSortIndicator(
            3, Qt.SortOrder.AscendingOrder)
        self.assertEqual(self._column(dlg), ["b/", "a/"])
        self.assertEqual(dlg.table.currentRow(), 1)
        dlg.total_btn.click()
        self.assertEqual(dlg.chart._points[-1][1], 5 * GB)

    def test_a_place_never_counted_shows_no_one_elses_figures(self):
        self._three()
        dlg = self._dialog("other", "x/")
        self.assertEqual(dlg.location(), ("other", "x/"))
        self.assertIn("not been counted yet", dlg.summary.text())
        self.assertEqual(dlg.table.rowCount(), 0)
        dlg.grab()
        # A folder inside a counted bucket is answered from the bucket.
        self.assertEqual(self._dialog("bkt", "a/").location(), ("bkt", ""))
        self._dialog("", "").grab()

    def test_one_count_says_there_is_nothing_to_compare(self):
        self._save(_snap(0, {"": (5, 1)}))
        dlg = self._dialog()
        dlg.grab()
        self.assertIn("once so far", dlg.summary.text())
        self.assertEqual(self._column(dlg), ["(files directly here)"])

    def test_delete_asks(self):
        self._three()
        dlg = self._dialog()
        self.assertFalse(dlg._delete_btn.autoDefault())
        with patch.object(QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.No):
            dlg._delete()
        self.assertEqual(len(self._load()), 3)
        with patch.object(QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.Yes):
            dlg._delete()
        self.assertEqual(self._load(), [])
        self.assertFalse(dlg._delete_btn.isEnabled())


class ChartTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _chart(self, points):
        chart = UsageChart()
        self.addCleanup(chart.close)
        chart.resize(500, 220)
        chart.set_points(points)
        return chart

    def test_points_sit_to_scale_and_a_gap_breaks_the_line(self):
        chart = self._chart([(0, 0), (10 * DAY, 50), (30 * DAY, None),
                             (40 * DAY, 100)])
        plot, spots = chart._plot(), chart._places()
        self.assertEqual(sorted(spots), [0, 1, 3])
        self.assertAlmostEqual(spots[0].y(), plot.bottom())
        self.assertAlmostEqual(spots[3].y(), plot.top())
        self.assertAlmostEqual(spots[1].x(), plot.left() + plot.width() / 4)
        self.assertEqual(chart._runs(), [[0, 1], [3]])
        chart.grab()

    def test_the_pointer_reads_the_nearest_point(self):
        chart = self._chart([(0, 10), (DAY, None), (9 * DAY, 20)])
        at = QPointF(chart._places()[2].x() - 30, 50)
        chart.mouseMoveEvent(QMouseEvent(
            QEvent.Type.MouseMove, at, at, Qt.MouseButton.NoButton,
            Qt.MouseButton.NoButton, Qt.KeyboardModifier.NoModifier))
        self.assertEqual(chart._hover, 2)
        chart.grab()

    def test_odd_data_and_a_dark_palette_draw(self):
        for points in ([], [(5, None)], [(5, 0)], [(5, 7), (5, 9)],
                       [(i * 3600, i) for i in range(2000)]):
            self._chart(points).grab()
        chart = self._chart([(0, 1), (DAY, 2)])
        palette = QPalette()
        palette.setColor(QPalette.ColorRole.Base, QColor("#202020"))
        chart.setPalette(palette)
        self.assertEqual(chart.grab().toImage().pixelColor(1, 1).name(),
                         "#191919")


class WindowHistoryTests(_Folder, _StubWindowCase):

    RESULT = {"total": 30, "count": 3,
              "folders": {"a/": [20, 2], "": [10, 1]}}

    def test_scans_and_reports_are_kept(self):
        win = self._window()
        win._remember_usage(URL, "bkt", "", self.RESULT)
        day = datetime(2026, 1, 2, tzinfo=timezone.utc)
        win._remember_usage(URL, "bkt", "", self.RESULT, {"when": day})
        win._remember_usage(URL, "bkt", "", self.RESULT, {"when": None})
        report, scan = self._load()
        self.assertEqual((report.source, report.at),
                         (REPORT, day.timestamp()))
        self.assertEqual((scan.source, scan.total), (SCAN, 30))
        self.assertEqual(scan.folders, {"a/": (20, 2), "": (10, 1)})

    def test_it_can_be_off_and_a_full_disk_is_only_logged(self):
        win = self._window()
        logs = []
        win.log = logs.append
        with patch("ui.window.usage.save_snapshot",
                   side_effect=OSError("disk full")):
            win._remember_usage(URL, "bkt", "", self.RESULT)
        self.assertIn("disk full", logs[0])
        with patch.dict(os.environ, {"S3DUCK_USAGE_DIR": ""}):
            win._remember_usage(URL, "bkt", "", self.RESULT)
            self.assertEqual(saved_locations(self.dir, URL), [])


class CommandLineTests(_Folder):

    def _du(self, *argv):
        tree = {"a/1": (20, 1.0), "a/b/2": (5, 1.0), "top": (10, 1.0)}
        model = types.SimpleNamespace(
            profile_endpoint_url=URL, enter_bucket=lambda _b: None,
            list_tree=lambda _prefix: tree)
        err = io.StringIO()
        code = main(["du", *argv], out=io.StringIO(), err=err,
                    model_factory=lambda _bucket: model)
        return code, err.getvalue()

    def test_save_adds_what_the_window_would(self):
        self.assertEqual(self._du("s3://bkt/p/")[0], 0)
        self.assertEqual(self._load(prefix="p/"), [])
        self.assertEqual(self._du("s3://bkt/p", "--save"), (0, ""))
        [snap] = self._load(prefix="p/")
        self.assertEqual((snap.total, snap.count), (35, 3))
        self.assertEqual(snap.folders, {"a/": (25, 2), "": (10, 1)})

    def test_a_partial_count_is_refused(self):
        for argv in (("s3://bkt/*.gz",), ("s3://bkt/", "--exclude", "*.tmp")):
            code, err = self._du(*argv, "--save")
            self.assertEqual(code, EXIT_USAGE)
            self.assertIn("whole prefixes", err)
        with patch.dict(os.environ, {"S3DUCK_USAGE_DIR": ""}):
            self.assertIn("turned off", self._du("s3://bkt/", "--save")[1])


if __name__ == "__main__":
    unittest.main()
