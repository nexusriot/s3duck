"""What the window saves: requests, layout passes and waiting.

Requests saved by passing on what the window already knows,
requests moved off the GUI thread, the log that no longer costs a
layout pass and a file open per line, share links for a selection and the
bandwidth schedule.
"""

import csv
import io
import json
import main_window
import os
import shutil
import tempfile
import threading
import time
import types
import unittest
import utils
from datetime import datetime, timezone
from PyQt6.QtCore import QItemSelectionModel, QSettings
from PyQt6.QtWidgets import QApplication, QDialog, QMessageBox
from core.bandwidth_schedule import (
    format_schedule, limit_at, minute_of_day, parse_schedule,
    parse_schedule_lines, rule_covers,
)
from core.entries import Item
from core.job_footprint import job_footprint
from core.queue_state import parse_pending, restore_rows, serialize_pending
from core.share_links import expiry_stamp, links_csv, links_text
from core.trash import TRASH_PREFIX
from model import FSObjectType, Model
from tests.support import (
    PROJECT_ROOT, FakeS3Client, _StubModel, _ensure_qapp, _pump,
    make_main_window, make_model,
)
from ui.dialogs.preview import PreviewDialog
from ui.dialogs.share_links import ShareLinksDialog
from ui.dialogs.transfer_settings import TransferSettingsDialog
from unittest.mock import Mock, patch
from workers.transfer import Worker


def _inline(_self, _title, fn):
    """_run_with_progress, but on this thread and with no dialog."""
    try:
        return fn(None), None
    except Exception as exc:
        return None, exc


class BandwidthScheduleTests(unittest.TestCase):

    def test_lines_parse_into_minutes_and_a_limit(self):
        self.assertEqual(
            parse_schedule("09:00-18:00 = 500\n22:30 - 6:00 = 0\n"),
            [(540, 1080, 500), (1350, 360, 0)])

    def test_the_other_spellings_a_user_reaches_for(self):
        self.assertEqual(
            parse_schedule("9:00 to 18:00 -> 500 KB/s\n"
                           "00:00–24:00 → unlimited"),
            [(540, 1080, 500), (0, 0, 0)])

    def test_blank_lines_and_comments_are_skipped(self):
        rules, rejected = parse_schedule_lines(
            "\n# office hours\n09:00-18:00 = 500\n")
        self.assertEqual(rules, [(540, 1080, 500)])
        self.assertEqual(rejected, [])

    def test_a_line_that_does_not_parse_is_reported_not_dropped(self):
        rules, rejected = parse_schedule_lines(
            "09:00-18:00 = 500\nlunch = 5\n25:00-26:00 = 1\n"
            "09:61-10:00 = 1\n24:00-01:00 = 1\n10:00-11:00 = -5")
        self.assertEqual(rules, [(540, 1080, 500)])
        self.assertEqual(rejected, ["lunch = 5", "25:00-26:00 = 1",
                                    "09:61-10:00 = 1", "24:00-01:00 = 1",
                                    "10:00-11:00 = -5"])

    def test_format_reads_back_as_the_same_rules(self):
        rules = [(540, 1080, 500), (1350, 360, 0)]
        self.assertEqual(format_schedule(rules),
                         "09:00-18:00 = 500\n22:30-06:00 = 0")
        self.assertEqual(parse_schedule(format_schedule(rules)), rules)
        self.assertEqual(format_schedule([]), "")
        self.assertEqual(format_schedule(None), "")

    def test_a_window_holds_its_start_and_not_its_end(self):
        rule = (540, 1080, 500)
        self.assertFalse(rule_covers(rule, 539))
        self.assertTrue(rule_covers(rule, 540))
        self.assertTrue(rule_covers(rule, 1079))
        self.assertFalse(rule_covers(rule, 1080))

    def test_a_window_can_run_past_midnight(self):
        rule = (1320, 360, 0)       # 22:00-06:00
        self.assertTrue(rule_covers(rule, 1320))
        self.assertTrue(rule_covers(rule, 0))
        self.assertTrue(rule_covers(rule, 359))
        self.assertFalse(rule_covers(rule, 360))
        self.assertFalse(rule_covers(rule, 720))

    def test_a_window_that_ends_where_it_starts_is_the_whole_day(self):
        for minute in (0, 1, 600, 1439):
            self.assertTrue(rule_covers((600, 600, 1), minute))

    def test_the_plain_limit_applies_outside_every_window(self):
        rules = [(540, 1080, 500)]
        self.assertEqual(limit_at(rules, 600, 2000), 500)
        self.assertEqual(limit_at(rules, 1200, 2000), 2000)
        self.assertEqual(limit_at([], 600, 2000), 2000)
        self.assertEqual(limit_at(None, 600, None), 0)

    def test_a_window_can_lift_the_plain_limit(self):
        self.assertEqual(limit_at([(1320, 360, 0)], 60, 2000), 0)

    def test_the_first_window_that_covers_the_minute_wins(self):
        rules = [(720, 780, 100), (540, 1080, 500)]     # lunch, inside the day
        self.assertEqual(limit_at(rules, 750, 0), 100)
        self.assertEqual(limit_at(rules, 600, 0), 500)

    def test_minute_of_day(self):
        self.assertEqual(minute_of_day(datetime(2026, 1, 2, 9, 30, 59)), 570)


class ShareLinkTextTests(unittest.TestCase):

    ROWS = [("a.txt", "https://h/a.txt?sig=1"),
            ('odd, "name".txt', "https://h/odd?sig=2")]

    def test_the_clipboard_gets_one_link_per_line_in_order(self):
        self.assertEqual(links_text(self.ROWS),
                         "https://h/a.txt?sig=1\nhttps://h/odd?sig=2")
        self.assertEqual(links_text([]), "")

    def test_the_csv_names_the_key_and_when_the_link_dies(self):
        now = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        rows = list(csv.reader(io.StringIO(links_csv(self.ROWS, 3600, now))))
        self.assertEqual(rows[0], ["key", "url", "expires_utc"])
        self.assertEqual(rows[1], ["a.txt", "https://h/a.txt?sig=1",
                                   "2026-01-02T04:04:05Z"])
        # A key with a comma and quotes survives the round trip.
        self.assertEqual(rows[2][0], 'odd, "name".txt')
        self.assertEqual(expiry_stamp(60, now), "2026-01-02T03:05:05Z")


class LogFileHandleTests(unittest.TestCase):
    """The file used to be opened, appended to and closed per line."""

    def _path(self):
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        return os.path.join(directory, "s3duck.log")

    def _log(self, path, **kw):
        log = utils.LogFile(path, **kw)
        self.addCleanup(log.close)
        return log

    def test_many_lines_cost_one_open(self):
        path = self._path()
        log = self._log(path)
        with patch.object(utils, "open", wraps=open, create=True) as opened:
            for index in range(500):
                self.assertTrue(log.write(f"line {index}"))
        self.assertEqual(opened.call_count, 1)

    def test_flush_puts_what_was_written_on_disk(self):
        path = self._path()
        log = self._log(path)
        log.write("held in the buffer")
        self.assertTrue(log.flush())
        with open(path, encoding="utf-8") as handle:
            self.assertEqual(handle.read(), "held in the buffer\n")

    def test_tail_never_misses_a_line_still_in_the_buffer(self):
        log = self._log(self._path())
        log.write("first")
        log.write("second")
        self.assertEqual(log.tail().splitlines(), ["first", "second"])

    def test_close_loses_nothing_and_a_later_write_reopens(self):
        path = self._path()
        log = self._log(path)
        log.write("before")
        log.close()
        with open(path, encoding="utf-8") as handle:
            self.assertEqual(handle.read(), "before\n")
        self.assertTrue(log.write("after"))
        log.close()
        with open(path, encoding="utf-8") as handle:
            self.assertEqual(handle.read(), "before\nafter\n")

    def test_a_file_renamed_under_the_handle_is_reopened(self):
        """Another window rotating the shared log must not leave this one
        writing into the backup for the rest of the session."""
        path = self._path()
        log = self._log(path)
        log.write("old")
        log.flush()
        os.replace(path, path + ".1")
        log.write("lands in the renamed file")
        log.flush()             # notices, and lets go of the old file
        log.write("new")
        log.flush()
        with open(path, encoding="utf-8") as handle:
            self.assertEqual(handle.read(), "new\n")
        with open(path + ".1", encoding="utf-8") as handle:
            self.assertEqual(handle.read(),
                             "old\nlands in the renamed file\n")

    def test_a_deleted_file_is_created_again(self):
        path = self._path()
        log = self._log(path)
        log.write("old")
        log.flush()
        os.remove(path)
        log.flush()
        log.write("new")
        self.assertEqual(log.tail(), "new\n")

    def test_rotation_moves_everything_written_so_far(self):
        path = self._path()
        log = self._log(path, max_bytes=100)
        written = [f"line {index:03d}" for index in range(60)]
        for line in written:
            log.write(line)
        log.close()
        self.assertTrue(os.path.exists(path + ".1"))
        with open(path + ".1", encoding="utf-8") as handle:
            backup = handle.read().splitlines()
        with open(path, encoding="utf-8") as handle:
            current = handle.read().splitlines()
        # One backup is kept, so older lines are gone -- but what the two
        # files hold is the unbroken end of what was written.
        self.assertEqual(backup + current, written[-len(backup + current):])
        self.assertTrue(current)

    def test_writes_from_several_threads_all_arrive(self):
        log = self._log(self._path())

        def _write(tag):
            for index in range(200):
                log.write(f"{tag}-{index}")

        threads = [threading.Thread(target=_write, args=(tag,))
                   for tag in "abcd"]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(len(log.tail(10000).splitlines()), 800)

    def test_a_disabled_file_flushes_and_closes_quietly(self):
        log = utils.LogFile("")
        self.assertFalse(log.flush())
        log.close()
        self.assertEqual(log.tail(), "")


class _WindowCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def setUp(self):
        self.settings = QSettings("s3duck-tests-plan", "s3duck-tests-plan")
        self.settings.clear()
        self.addCleanup(self.settings.clear)

    def _window(self, **kw):
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, self.settings, **kw)
        self.addCleanup(win.close)
        # Never touch the real log file from a test.
        win.log_file = utils.LogFile("")
        _pump(self._app, lambda: win.listview.isEnabled())
        win.data_model.bucket = "bkt"
        win.data_model.current_folder = "pre/"
        win._listing_location = ("bkt", "pre/")
        return win

    def _listed(self, win):
        win.modelToListView([
            Item("cold.tif", FSObjectType.FILE, "2026-01-01", 10,
                 "STANDARD_IA"),
            Item("warm.txt", FSObjectType.FILE, "2026-01-01", 2048,
                 "STANDARD"),
            Item("empty.bin", FSObjectType.FILE, "2026-01-01", 0, "STANDARD"),
            Item("dir", FSObjectType.FOLDER, "", 0),
        ])

    def _select(self, win, *names):
        sm = win.listview.selectionModel()
        sm.clearSelection()
        for row in range(win.proxy.rowCount()):
            index = win.proxy.index(row, 0)
            if index.data() in names:
                sm.select(index,
                          QItemSelectionModel.SelectionFlag.Select
                          | QItemSelectionModel.SelectionFlag.Rows)

    def _queued(self, win):
        """Record what would be queued instead of running it."""
        calls = []
        win.assign_thread_operation = (
            lambda method, job, **kw: calls.append((method, job, kw)))
        return calls


class BufferedLogViewTests(_WindowCase):
    """One appendPlainText per line was a layout pass per object."""

    def _log_file(self, win):
        path = os.path.join(tempfile.mkdtemp(), "s.log")
        self.addCleanup(shutil.rmtree, os.path.dirname(path),
                        ignore_errors=True)
        win.log_file = utils.LogFile(path)
        self.addCleanup(win.log_file.close)
        return path

    def _quiet(self, win):
        """Past any flush the window's own start-up logging set off."""
        win.flush_log()
        win._log_timer.stop()

    def test_a_line_after_a_quiet_spell_shows_at_once(self):
        win = self._window()
        self._quiet(win)
        win.log("first of its kind")
        self.assertIn("first of its kind", win.logview.toPlainText())

    def test_a_burst_is_one_append(self):
        win = self._window()
        self._quiet(win)
        win.log("leads")
        with patch.object(win.logview, "appendPlainText",
                          wraps=win.logview.appendPlainText) as append:
            for index in range(500):
                win.log(f"object {index}")
            self.assertEqual(append.call_count, 0)      # held
            self.assertTrue(win._log_timer.isActive())
            self.assertLessEqual(win._log_timer.interval(), 200)
            self.assertTrue(_pump(self._app,
                                  lambda: not win._log_pending, timeout=3))
            self.assertEqual(append.call_count, 1)
        lines = win.logview.toPlainText().splitlines()
        tail = [line.split("] ", 1)[1] for line in lines[-501:]]
        self.assertEqual(tail,
                         ["leads"] + [f"object {i}" for i in range(500)])

    def test_the_timer_runs_on_while_lines_keep_coming(self):
        win = self._window()
        self._quiet(win)
        win.log("a")
        win.log("b")
        win._on_log_timer()
        self.assertTrue(win._log_timer.isActive())
        self.assertFalse(win._log_pending)
        # Nothing new arrived: the next firing is the last.
        win._log_timer.stop()
        win._on_log_timer()
        self.assertFalse(win._log_timer.isActive())

    def test_more_than_the_view_keeps_is_not_laid_out(self):
        win = self._window()
        self._quiet(win)
        cap = win.logview.maximumBlockCount()
        win.log("leads")
        with patch.object(win.logview, "appendPlainText",
                          wraps=win.logview.appendPlainText) as append:
            for index in range(cap + 50):
                win.log(f"n{index}")
            win.flush_log()
        self.assertEqual(len(append.call_args.args[0].splitlines()), cap)
        self.assertTrue(win.logview.toPlainText().endswith(f"n{cap + 49}"))

    def test_the_file_gets_every_line_at_once_with_its_profile(self):
        win = self._window(profile_name="prod")
        path = self._log_file(win)
        self._quiet(win)
        win.log("one")
        win.log("two")      # held back from the view, not from the file
        tail = win.log_file.tail()
        self.assertIn("one  [prod]", tail)
        self.assertIn("two  [prod]", tail)
        self.assertTrue(os.path.exists(path))

    def test_flush_log_puts_the_file_on_disk(self):
        win = self._window()
        path = self._log_file(win)
        self._quiet(win)
        win.log("one")
        win.log("two")
        win.flush_log()
        with open(path, encoding="utf-8") as handle:
            text = handle.read()
        self.assertIn("one", text)
        self.assertIn("two", text)

    def test_closing_the_window_loses_nothing(self):
        win = self._window()
        path = self._log_file(win)
        self._quiet(win)
        for index in range(20):
            win.log(f"late {index}")
        win.close()
        self.assertFalse(win._log_pending)
        self.assertIn("late 19", win.logview.toPlainText())
        self.assertIsNone(win.log_file._handle)
        with open(path, encoding="utf-8") as handle:
            self.assertIn("late 19", handle.read())

    def test_a_line_logged_while_closing_is_not_held(self):
        win = self._window()
        self._quiet(win)
        win.log("leads")
        win._closing = True
        win.log("on the way out")
        self.assertIn("on the way out", win.logview.toPlainText())
        win._closing = False

    def test_a_line_from_another_thread_reaches_the_view(self):
        win = self._window()
        self._quiet(win)
        with patch.object(win.logview, "appendPlainText",
                          wraps=win.logview.appendPlainText) as append:
            thread = threading.Thread(target=win.log, args=("off-thread",))
            thread.start()
            thread.join()
            # Not touched from that thread: the flush is queued to this one.
            self.assertEqual(append.call_count, 0)
            self.assertTrue(_pump(
                self._app,
                lambda: "off-thread" in win.logview.toPlainText(), timeout=3))

    def test_the_readers_of_the_log_see_what_is_held(self):
        win = self._window()
        self._quiet(win)
        win.log("leads")
        win.log("held")
        self.assertIn("held", win.build_problem_report())
        win.log("leads again")
        win.log("held too")
        out = os.path.join(tempfile.mkdtemp(), "saved.txt")
        self.addCleanup(shutil.rmtree, os.path.dirname(out),
                        ignore_errors=True)
        with patch.object(main_window.QFileDialog, "getSaveFileName",
                          return_value=(out, "")):
            win.save_log()
        with open(out, encoding="utf-8") as handle:
            self.assertIn("held too", handle.read())

    def test_changing_the_setting_closes_the_old_file_complete(self):
        win = self._window()
        path = self._log_file(win)
        old = win.log_file
        self._quiet(win)
        win.log("before the switch")
        with patch.object(main_window.TransferSettingsDialog, "exec",
                          lambda _s: QDialog.DialogCode.Accepted), \
             patch.object(main_window.LogFile, "default_path",
                          staticmethod(lambda: "")):
            win.transfer_settings()
        self.assertIsNone(old._handle)
        with open(path, encoding="utf-8") as handle:
            self.assertIn("before the switch", handle.read())


class ReadOnlyDialogsKeepTheCacheTests(_WindowCase):

    def test_properties_does_not_clear_the_listing_cache(self):
        win = self._window()
        win.invalidate_listing_cache = Mock()
        with patch.object(main_window, "PropertiesWindow") as dialog:
            win.properties(win.data_model, "pre/a.txt")
        dialog.return_value.exec.assert_called_once()
        win.invalidate_listing_cache.assert_not_called()

    def _preview(self, win, saved):
        fake = types.SimpleNamespace(exec=Mock(), saved=saved)
        with patch.object(main_window, "PreviewDialog",
                          return_value=fake) as dialog:
            win.open_or_preview("pre/a.txt")
        dialog.assert_called_once_with(win, win.data_model, "pre/a.txt")
        fake.exec.assert_called_once()

    def test_a_preview_that_only_looked_keeps_the_cache(self):
        win = self._window()
        win.invalidate_listing_cache = Mock()
        self._preview(win, saved=False)
        win.invalidate_listing_cache.assert_not_called()

    def test_a_preview_that_saved_clears_it(self):
        win = self._window()
        win.invalidate_listing_cache = Mock()
        self._preview(win, saved=True)
        win.invalidate_listing_cache.assert_called_once()

    def test_a_save_is_remembered_even_when_the_dialog_raises(self):
        win = self._window()
        win.invalidate_listing_cache = Mock()
        fake = types.SimpleNamespace(
            exec=Mock(side_effect=RuntimeError("boom")), saved=True)
        with patch.object(main_window, "PreviewDialog", return_value=fake):
            with self.assertRaises(RuntimeError):
                win.open_or_preview("pre/a.txt")
        win.invalidate_listing_cache.assert_called_once()

    def test_the_preview_dialog_reports_a_save_and_only_a_save(self):
        fake_window = types.SimpleNamespace(statusBar=lambda: Mock())
        dlg = PreviewDialog.__new__(PreviewDialog)
        # Only the part of the dialog _on_saved touches.
        dlg._save_thread = dlg._save_worker = None
        dlg._save_btn = Mock()
        dlg._text = Mock()
        dlg._edit_btn = Mock()
        dlg._mw = fake_window
        dlg._model = types.SimpleNamespace(bucket="bkt")
        dlg._key = "a.txt"
        dlg.saved = False
        with patch("ui.dialogs.preview.QMessageBox"):
            PreviewDialog._on_saved(dlg, None, RuntimeError("denied"))
        self.assertFalse(dlg.saved)
        dlg._offer_table = lambda _text: None
        PreviewDialog._on_saved(dlg, '"etag"', None)
        self.assertTrue(dlg.saved)


class DeadImportTests(unittest.TestCase):

    def test_the_window_module_no_longer_imports_qtpdf(self):
        self.assertFalse(hasattr(main_window, "QPdfDocument"))
        self.assertFalse(hasattr(main_window, "QPdfView"))
        with open(main_window.__file__, encoding="utf-8") as handle:
            self.assertNotIn("QtPdf", handle.read())


class KnownFactsArePassedOnTests(_WindowCase):
    """A request spent on something the listing already said."""


    def _class_dialog(self, win, items=None):
        win.data_model.object_properties = Mock(
            return_value={"StorageClass": "GLACIER"})
        with patch.object(main_window.QInputDialog, "getItem",
                          return_value=("", False)) as ask:
            win.change_storage_class_ui(items)
        classes = list(win.data_model.STORAGE_CLASSES)
        return classes[ask.call_args.args[4]]

    def test_the_class_dialog_reads_the_row_instead_of_a_head(self):
        win = self._window()
        self._listed(win)
        self._select(win, "cold.tif")
        self.assertEqual(self._class_dialog(win), "STANDARD_IA")
        win.data_model.object_properties.assert_not_called()

    def test_targets_from_elsewhere_are_still_asked_about(self):
        """Search results carry no class, and the selection behind the
        search dialog says nothing about them."""
        win = self._window()
        self._listed(win)
        self._select(win, "cold.tif")
        chosen = self._class_dialog(
            win, [("x.bin", "other/x.bin", False)])
        self.assertEqual(chosen, "GLACIER")
        win.data_model.object_properties.assert_called_once_with("other/x.bin")

    def test_a_row_with_no_class_falls_back_to_the_head(self):
        win = self._window()
        win._collect_selected_targets = lambda: [("a", "pre/a", False)]
        win._selected_storage_classes = lambda: {}
        self.assertEqual(self._class_dialog(win), "GLACIER")
        win.data_model.object_properties.assert_called_once_with("pre/a")


    def test_sizes_are_read_off_the_selected_rows(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt", "empty.bin", "dir")
        # An empty file is a known size of 0, not an unknown one.
        self.assertEqual(win._selected_sizes(),
                         {"pre/warm.txt": 2048, "pre/empty.bin": 0})

    def test_the_selection_helpers_agree_on_what_is_selected(self):
        win = self._window()
        self._listed(win)
        self._select(win, "cold.tif", "dir")
        self.assertEqual(sorted(win._collect_selected_targets()),
                         [("cold.tif", "pre/cold.tif", False),
                          ("dir", "pre/dir/", True)])
        self.assertEqual(win._selected_storage_classes(),
                         {"pre/cold.tif": "STANDARD_IA"})
        self.assertEqual(win._selected_sizes(), {"pre/cold.tif": 10})


    def test_zip_rows_carry_the_size_of_each_file(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt", "empty.bin", "dir")
        calls = self._queued(win)
        with patch.object(main_window.QFileDialog, "getSaveFileName",
                          return_value=("/out/a", "")):
            win.download_as_zip()
        method, job, kw = calls[0]
        self.assertEqual(method, "zip_download")
        self.assertEqual(sorted(job, key=lambda row: row[2]), [
            ("/out/a.zip", "pre/", "pre/dir/", True, None),
            ("/out/a.zip", "pre/", "pre/empty.bin", False, 0),
            ("/out/a.zip", "pre/", "pre/warm.txt", False, 2048)])

    def test_a_zip_row_without_a_known_size_says_so(self):
        win = self._window()
        win._collect_selected_targets = lambda: [("a", "pre/a", False)]
        win._selected_sizes = lambda: {}
        calls = self._queued(win)
        with patch.object(main_window.QFileDialog, "getSaveFileName",
                          return_value=("/out/a.zip", "")):
            win.download_as_zip()
        self.assertEqual(calls[0][1], [("/out/a.zip", "pre/", "pre/a",
                                        False, None)])

    def test_the_zip_worker_asks_for_no_size_it_was_given(self):
        model = types.SimpleNamespace(
            get_size=Mock(return_value=7),
            get_keys=Mock(return_value=[]),
            stream_object=lambda key, cancel_event=None: iter([b"x"]))
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        path = os.path.join(directory, "a.zip")
        worker = Worker(model, [(path, "pre/", "pre/known", False, 1),
                                (path, "pre/", "pre/zero", False, 0),
                                (path, "pre/", "pre/unknown", False, None),
                                (path, "pre/", "pre/old-row", False)])
        errors = []
        worker.error.connect(errors.append)
        worker.zip_download()
        self.assertEqual(errors, [])
        self.assertEqual([call.args[0] for call in model.get_size.call_args_list],
                         ["pre/unknown", "pre/old-row"])

    def test_the_extra_field_survives_the_stored_queue(self):
        job = [("/out/a.zip", "pre/", "pre/a", False, 2048),
               ("/out/a.zip", "pre/", "pre/dir/", True, None)]
        entry = main_window._QEntry(1, "zip_download", job, bucket="bkt",
                                    origin={"profile": "p"})
        records, skipped = serialize_pending([entry])
        self.assertEqual(skipped, [])
        stored = parse_pending(json.dumps(records))
        self.assertEqual(restore_rows(stored[0]["job"]), job)
        # Rows written before the size was carried still restore and plan.
        old = [("/out/a.zip", "pre/", "pre/a", False)]
        self.assertEqual(job_footprint("zip_download", old, "bkt"),
                         job_footprint("zip_download", job[:1], "bkt"))
        self.assertTrue(job_footprint("zip_download", job, "bkt"))


    def _to_local_pane(self, win, directory):
        win.toggle_dual_pane()
        win.second_pane.set_local(directory)
        calls = self._queued(win)
        win.pane_transfer(move=False)
        return calls

    def test_a_pane_download_carries_the_listed_size(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt", "empty.bin")
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        calls = self._to_local_pane(win, directory)
        method, job, kw = calls[0]
        self.assertEqual(method, "download")
        self.assertEqual(sorted(job), [
            ("pre/empty.bin", os.path.join(directory, "empty.bin"), 0,
             directory),
            ("pre/warm.txt", os.path.join(directory, "warm.txt"), 2048,
             directory)])
        self.assertEqual(kw["prelisted"], {})

    def test_a_pane_folder_download_hands_over_its_listing(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt", "dir")
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        listing = [("pre/dir/", 0), ("pre/dir/a", 3)]
        asked = []
        with patch.object(main_window.MainWindow, "_run_with_progress",
                          _inline), \
             patch.object(_StubModel, "get_keys",
                          lambda _s, p, **kw: asked.append(p) or list(listing),
                          create=True):
            calls = self._to_local_pane(win, directory)
        _method, job, kw = calls[0]
        self.assertEqual(asked, ["pre/dir/"])
        index = job.index(("pre/dir/", None, None, directory))
        self.assertEqual(kw["prelisted"], {index: listing})


class FolderDownloadListsOnceTests(_WindowCase):
    """The overwrite check listed each folder, then the worker did."""

    LISTING = [("pics/", 0), ("pics/a.jpg", 3), ("pics/sub/b.jpg", 4)]

    def _check(self, win, entries, listing=None):
        asked = []
        listing = self.LISTING if listing is None else listing
        with patch.object(main_window.MainWindow, "_run_with_progress",
                          _inline), \
             patch.object(_StubModel, "get_keys",
                          lambda _s, p, **kw: asked.append(p) or list(listing),
                          create=True):
            hits = win._folder_download_conflicts(entries)
        return hits, asked

    def test_the_check_keeps_what_it_listed_by_row(self):
        win = self._window()
        job = [("a.txt", "/out/a.txt", 1, "/out"),
               ("pics/", None, None, "/out")]
        hits, asked = self._check(win, [job[1]])
        self.assertEqual(hits, set())
        self.assertEqual(asked, ["pics/"])
        self.assertEqual(win._take_folder_listings(job), {1: self.LISTING})

    def test_a_listing_is_handed_out_once(self):
        win = self._window()
        job = [("pics/", None, None, "/out")]
        self._check(win, job)
        self.assertEqual(win._take_folder_listings(job), {0: self.LISTING})
        self.assertEqual(win._take_folder_listings(job), {})

    def test_rows_skipped_by_the_overwrite_prompt_shift_the_index(self):
        win = self._window()
        rows = [("old/", None, None, "/out"), ("pics/", None, None, "/out")]
        self._check(win, rows)
        self.assertEqual(win._take_folder_listings(rows[1:]),
                         {0: self.LISTING})

    def test_a_new_check_forgets_the_last_one(self):
        win = self._window()
        self._check(win, [("pics/", None, None, "/out")])
        self._check(win, [])
        self.assertEqual(
            win._take_folder_listings([("pics/", None, None, "/out")]), {})

    def test_a_failed_or_cancelled_check_hands_over_nothing(self):
        win = self._window()
        job = [("pics/", None, None, "/out")]

        def _half(_self, _title, fn):
            fn(None)                # the scan ran, then the user cancelled
            return None, None

        with patch.object(main_window.MainWindow, "_run_with_progress",
                          _half), \
             patch.object(_StubModel, "get_keys",
                          lambda _s, p, **kw: list(self.LISTING),
                          create=True):
            self.assertIsNone(win._folder_download_conflicts(job))
        self.assertEqual(win._take_folder_listings(job), {})

    def test_a_key_the_worker_would_list_differently_is_not_handed_over(self):
        """The check lists 'pics/'; the worker lists the row's key as
        written, and 'pics' also matches 'pics-old/'."""
        win = self._window()
        job = [("pics", None, None, "/out")]
        self._check(win, job)
        self.assertEqual(win._take_folder_listings(job), {})

    def test_download_passes_the_listing_to_the_job(self):
        win = self._window()
        self._listed(win)
        self._select(win, "dir", "warm.txt")
        calls = self._queued(win)
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        listing = [("pre/dir/x", 5)]
        asked = []
        with patch.object(main_window.QFileDialog, "getExistingDirectory",
                          return_value=directory), \
             patch.object(main_window.MainWindow, "_run_with_progress",
                          _inline), \
             patch.object(_StubModel, "get_keys",
                          lambda _s, p, **kw: asked.append(p) or list(listing),
                          create=True):
            win.download()
        method, job, kw = calls[0]
        self.assertEqual(method, "download")
        self.assertEqual(asked, ["pre/dir/"])
        index = job.index(("pre/dir/", None, None, directory))
        self.assertEqual(kw["prelisted"], {index: listing})
        self.assertFalse(kw["need_refresh"])

    def _run_job(self, win, method, job, model, **kw):
        with patch.object(type(win.data_model), "clone_for_worker",
                          lambda _s: model):
            entry = win.assign_thread_operation(
                method, job, need_refresh=False, **kw)
            self.assertTrue(_pump(
                self._app,
                lambda: entry.status not in ("queued", "running"),
                timeout=10), entry.status)
            _pump(self._app, lambda: not win.transfers_active(), timeout=10)
        return entry

    def test_the_first_run_does_not_list_and_a_retry_does(self):
        win = self._window()
        model = types.SimpleNamespace(
            bucket="bkt", binding_cache={}, parallel_files=1,
            get_keys=Mock(return_value=[("pics/later", 2)]),
            download_file=Mock())
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        job = [("pics/", None, None, directory)]
        entry = self._run_job(win, "download", job, model,
                              prelisted={0: [("pics/a", 1)]})
        self.assertEqual(entry.status, "done", entry.error)
        model.get_keys.assert_not_called()
        self.assertEqual(model.download_file.call_args.kwargs["entries"],
                         [("pics/a", 1)])
        # Taken off the entry as it was handed to the worker.
        self.assertIsNone(entry.prelisted)
        # Retried as if the folder had not finished: there is no listing
        # left to hand over, so this run lists for itself.
        entry.done_items = set()
        again = win._requeue(entry)
        self.assertTrue(_pump(
            self._app,
            lambda: again.status not in ("queued", "running"), timeout=10))
        _pump(self._app, lambda: not win.transfers_active(), timeout=10)
        self.assertEqual(model.get_keys.call_count, 1)
        self.assertEqual(model.get_keys.call_args.args[0], "pics/")
        self.assertEqual(model.download_file.call_args.kwargs["entries"],
                         [("pics/later", 2)])

    def test_a_job_restored_from_disk_has_no_listing(self):
        win = self._window()
        win.assign_thread_operation(
            "download", [("pics/", None, None, "/out")],
            need_refresh=False, prelisted={0: [("pics/a", 1)]},
            start_paused=True)
        stored = win.load_pending_queue()
        self.assertEqual(len(stored), 1)
        self.assertNotIn("prelisted", json.dumps(stored))


class EmptyTrashListsOnceTests(_WindowCase):
    """Measuring the trash listed it; the delete listed it again."""

    LISTING = [(".trash/", 0), (".trash/a", 10), (".trash/d/", 0),
               (".trash/d/b", 5)]

    def _empty(self, win, listing):
        calls = self._queued(win)
        with patch.object(main_window.MainWindow, "_run_with_progress",
                          _inline), \
             patch.object(_StubModel, "get_keys",
                          lambda _s, p, **kw: list(listing), create=True), \
             patch.object(main_window.QMessageBox, "question",
                          return_value=QMessageBox.StandardButton.Yes) as ask:
            result = win.empty_trash()
        return result, calls, ask

    def test_the_delete_takes_the_listing_the_measurement_made(self):
        win = self._window()
        result, calls, ask = self._empty(win, self.LISTING)
        self.assertTrue(result)
        self.assertIn("2 object(s)", ask.call_args.args[2])
        self.assertEqual(calls, [("delete", [TRASH_PREFIX],
                                  {"prelisted": {0: self.LISTING}})])

    def test_an_empty_trash_queues_nothing(self):
        win = self._window()
        result, calls, _ask = self._empty(win, [])
        self.assertFalse(result)
        self.assertEqual(calls, [])

    def _worker(self, model, prelisted=None):
        worker = Worker(model, [TRASH_PREFIX, "plain.txt"])
        worker.prelisted = prelisted
        errors, done = [], []
        worker.error.connect(errors.append)
        worker.item_done.connect(done.append)
        worker.delete()
        self.assertEqual(errors, [])
        return done

    def test_the_worker_deletes_the_listed_keys_without_walking(self):
        model = Mock()
        done = self._worker(model, {0: self.LISTING})
        model.delete_exact.assert_called_once()
        # Folder markers too: nothing is left behind under the prefix.
        self.assertEqual(model.delete_exact.call_args.args[0],
                         [key for key, _size in self.LISTING])
        # The row nobody listed still goes the ordinary way.
        self.assertEqual(model.delete_keys.call_args.args[0], ["plain.txt"])
        model.delete_keys.call_args.kwargs["done_cb"](0)
        self.assertEqual(done, [0, 1])

    def test_without_a_listing_the_worker_walks_as_before(self):
        model = Mock()
        self._worker(model)
        model.delete_exact.assert_not_called()
        self.assertEqual(model.delete_keys.call_args.args[0],
                         [TRASH_PREFIX, "plain.txt"])

    def test_the_real_model_sends_no_list_request(self):
        client = FakeS3Client()
        model = make_model(bucket="bkt")
        model._client = client
        worker = Worker(model, [TRASH_PREFIX])
        worker.prelisted = {0: self.LISTING}
        errors = []
        worker.error.connect(errors.append)
        worker.delete()
        self.assertEqual(errors, [])
        self.assertEqual(client.calls_of("list_objects_v2"), [])
        sent = [obj["Key"] for call in client.calls_of("delete_objects")
                for obj in call["Delete"]["Objects"]]
        self.assertEqual(sent, [key for key, _size in self.LISTING])


class OffTheGuiThreadTests(_WindowCase):
    """Versioning status and make-public ran on the GUI thread."""

    def _threads(self, win, **methods):
        """A worker clone recording the thread each call arrives on."""
        seen = {}
        clone = types.SimpleNamespace()
        for name, result in methods.items():
            def _call(*args, _name=name, _result=result, **kw):
                seen[_name] = threading.current_thread()
                if isinstance(_result, Exception):
                    raise _result
                return _result(*args, **kw) if callable(_result) else _result
            setattr(clone, name, _call)
        win.data_model.clone_for_worker = lambda: clone
        return seen

    def _box(self, button):
        """Answer the versioning box by clicking *button* (None = cancel)."""
        def _exec(box):
            for candidate in box.buttons():
                if candidate.text().replace("&", "") == button:
                    candidate.click()
                    return 0
            box.reject()
            return 0
        return patch.object(QMessageBox, "exec", _exec)

    def test_versioning_status_is_read_on_a_worker_thread(self):
        win = self._window()
        seen = self._threads(win, get_bucket_versioning_status="Enabled",
                             set_bucket_versioning=None)
        shown = []
        with patch.object(QMessageBox, "exec",
                          lambda box: shown.append(box.text()) or 0):
            win.bucket_versioning_ui()
        self.assertIsNot(seen["get_bucket_versioning_status"],
                         threading.main_thread())
        self.assertIn("currently: Enabled", shown[0])
        self.assertNotIn("set_bucket_versioning", seen)

    def test_the_change_is_made_on_a_worker_thread_and_logged_here(self):
        win = self._window()

        def _set(status, log_fn=None):
            log_fn("region error, rebound")
            self.changed = status

        seen = self._threads(win, get_bucket_versioning_status="",
                             set_bucket_versioning=_set)
        win.data_model.set_bucket_versioning = Mock()   # must not be used
        logged = []
        win.log = lambda message: logged.append(
            (message, threading.current_thread()))
        with self._box("Suspend"):
            win.bucket_versioning_ui()
        self.assertEqual(self.changed, "Suspended")
        self.assertIsNot(seen["set_bucket_versioning"],
                         threading.main_thread())
        win.data_model.set_bucket_versioning.assert_not_called()
        self.assertEqual([message for message, _t in logged],
                         ["region error, rebound",
                          "bucket versioning suspended for bkt"])
        self.assertTrue(all(thread is threading.main_thread()
                            for _m, thread in logged))

    def test_a_refused_change_is_reported(self):
        win = self._window()
        self._threads(win, get_bucket_versioning_status="",
                      set_bucket_versioning=RuntimeError("AccessDenied"))
        with self._box("Enable"), \
             patch.object(main_window.QMessageBox, "warning") as warn:
            win.bucket_versioning_ui()
        self.assertIn("AccessDenied", warn.call_args.args[2])

    def test_a_cancelled_status_read_shows_no_dialog(self):
        win = self._window()
        win._run_with_progress = Mock(return_value=(None, None))
        with patch.object(QMessageBox, "exec") as shown:
            win.bucket_versioning_ui()
        shown.assert_not_called()

    def test_a_cancelled_change_claims_nothing(self):
        win = self._window()
        win._run_with_progress = Mock(
            side_effect=[("Enabled", None), (None, None)])
        logged = []
        win.log = logged.append
        with self._box("Suspend"):
            win.bucket_versioning_ui()
        self.assertEqual(logged, [])
        self.assertIn("Cancelled", win.statusBar().currentMessage())

    def test_an_unreadable_status_still_offers_the_change(self):
        win = self._window()
        win._run_with_progress = Mock(
            return_value=(None, RuntimeError("timeout")))
        shown = []
        with patch.object(QMessageBox, "exec",
                          lambda box: shown.append(box.text()) or 0):
            win.bucket_versioning_ui()
        self.assertIn("not enabled", shown[0])

    def test_make_public_runs_on_a_worker_thread(self):
        win = self._window()
        seen = self._threads(win, make_object_public=(True, None),
                             public_access_summary={"reasons": []})
        win.data_model.make_object_public = Mock()      # must not be used
        win.data_model.direct_object_url = lambda key: f"https://h/{key}"
        win.make_public_and_copy("pre/a.txt")
        self.assertIsNot(seen["make_object_public"], threading.main_thread())
        self.assertNotIn("public_access_summary", seen)
        win.data_model.make_object_public.assert_not_called()
        self.assertEqual(QApplication.clipboard().text(), "https://h/pre/a.txt")
        self.assertEqual(win.statusBar().currentMessage(), "Public URL copied")

    def test_a_refused_acl_is_explained_from_the_worker_thread_too(self):
        win = self._window()
        seen = self._threads(
            win, make_object_public=(False, "AccessDenied: no"),
            public_access_summary={"reasons": ["Block Public Access is on"]})
        win.data_model.public_access_summary = Mock()   # must not be used
        win.data_model.direct_object_url = lambda key: f"https://h/{key}"
        with patch.object(main_window.QMessageBox, "warning") as warn:
            win.make_public_and_copy("pre/b.txt")
        self.assertIsNot(seen["public_access_summary"],
                         threading.main_thread())
        win.data_model.public_access_summary.assert_not_called()
        text = warn.call_args.args[2]
        self.assertIn("AccessDenied: no", text)
        self.assertIn("Block Public Access is on", text)
        # The direct URL is copied anyway, as before.
        self.assertEqual(QApplication.clipboard().text(), "https://h/pre/b.txt")

    def test_a_failure_is_reported_and_nothing_is_copied(self):
        win = self._window()
        QApplication.clipboard().setText("untouched")
        self._threads(win, make_object_public=RuntimeError("read-only"))
        with patch.object(main_window.QMessageBox, "warning") as warn:
            win.make_public_and_copy("pre/a.txt")
        self.assertEqual(warn.call_args.args[1:], ("Public URL", "read-only"))
        self.assertEqual(QApplication.clipboard().text(), "untouched")

    def test_a_cancelled_make_public_copies_nothing(self):
        win = self._window()
        QApplication.clipboard().setText("untouched")
        win._run_with_progress = Mock(return_value=(None, None))
        win.make_public_and_copy("pre/a.txt")
        self.assertEqual(QApplication.clipboard().text(), "untouched")

    def test_the_up_entry_is_ignored(self):
        win = self._window()
        win._run_with_progress = Mock()
        win.make_public_and_copy("")
        win.make_public_and_copy(main_window.UP_ENTRY_LABEL)
        win._run_with_progress.assert_not_called()


class _PresignModel:
    def __init__(self, fail=None):
        self.calls = []
        self.fail = fail

    def presigned_get_url(self, key, expires_sec=3600):
        if self.fail:
            raise self.fail
        self.calls.append((key, expires_sec))
        return f"https://h/{key}?X-Amz-Expires={expires_sec}"


class ShareLinksDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dlg(self, keys, model=None):
        model = model or _PresignModel()
        dlg = ShareLinksDialog(None, model, keys)
        self.addCleanup(dlg.close)
        return dlg, model

    def test_one_link_per_file_in_selection_order(self):
        dlg, _model = self._dlg(["p/b.txt", "p/dir/", "p/a.txt", ""])
        self.assertEqual(dlg.links(), [
            ("p/b.txt", "https://h/p/b.txt?X-Amz-Expires=3600"),
            ("p/a.txt", "https://h/p/a.txt?X-Amz-Expires=3600")])
        self.assertEqual(
            dlg._links.toPlainText().splitlines(),
            ["https://h/p/b.txt?X-Amz-Expires=3600",
             "https://h/p/a.txt?X-Amz-Expires=3600"])
        self.assertIn("2 file(s)", dlg.windowTitle())

    def test_the_expiry_is_chosen_as_for_a_single_link(self):
        dlg, _model = self._dlg(["a"])
        self.assertEqual(dlg.expires_sec(), 3600)       # one hour
        dlg._amount.setValue(3)
        dlg._unit.setCurrentIndex(2)                    # days
        self.assertEqual(dlg.expires_sec(), 3 * 86400)
        self.assertIn("X-Amz-Expires=259200", dlg._links.toPlainText())

    def test_the_expiry_is_held_to_seven_days(self):
        dlg, _model = self._dlg(["a"])
        dlg._amount.setValue(30)
        dlg._unit.setCurrentIndex(2)
        self.assertEqual(dlg.expires_sec(), 7 * 86400)
        self.assertIn("Clamped", dlg._note.text())

    def test_copy_puts_every_link_on_the_clipboard(self):
        keys = [f"k{index}" for index in range(ShareLinksDialog.PREVIEW_ROWS + 5)]
        dlg, _model = self._dlg(keys)
        # The preview is capped; what is copied is not.
        self.assertEqual(len(dlg._links.toPlainText().splitlines()),
                         ShareLinksDialog.PREVIEW_ROWS)
        self.assertIn(f"all {len(keys)}", dlg._note.text())
        self.assertEqual(dlg.copy_links(), len(keys))
        copied = QApplication.clipboard().text().splitlines()
        self.assertEqual(len(copied), len(keys))
        self.assertEqual(copied[-1], f"https://h/{keys[-1]}?X-Amz-Expires=3600")

    def test_save_writes_key_url_and_expiry(self):
        dlg, _model = self._dlg(["p/a.txt", "p/b,c.txt"])
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        path = os.path.join(directory, "links.csv")
        self.assertEqual(dlg.save_csv(path), 2)
        with open(path, encoding="utf-8", newline="") as handle:
            rows = list(csv.reader(handle))
        self.assertEqual(rows[0], ["key", "url", "expires_utc"])
        self.assertEqual([row[0] for row in rows[1:]],
                         ["p/a.txt", "p/b,c.txt"])
        self.assertEqual(rows[2][1], "https://h/p/b,c.txt?X-Amz-Expires=3600")
        self.assertRegex(rows[1][2], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")

    def test_the_save_button_asks_where_and_reports(self):
        dlg, _model = self._dlg(["a", "b"])
        directory = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, directory, ignore_errors=True)
        path = os.path.join(directory, "x.csv")
        with patch("ui.dialogs.share_links.QFileDialog.getSaveFileName",
                   return_value=(path, "")):
            dlg._save()
        self.assertTrue(os.path.exists(path))
        self.assertIn("2 link(s) saved", dlg._note.text())
        with patch("ui.dialogs.share_links.QFileDialog.getSaveFileName",
                   return_value=("", "")):
            dlg._save()         # dismissed: nothing happens

    def test_an_unwritable_path_is_reported(self):
        dlg, _model = self._dlg(["a"])
        with patch("ui.dialogs.share_links.QFileDialog.getSaveFileName",
                   return_value=("/proc/nope/x.csv", "")), \
             patch("ui.dialogs.share_links.QMessageBox.warning") as warn:
            dlg._save()
        warn.assert_called_once()

    def test_a_refusal_to_sign_is_shown_and_disables_the_buttons(self):
        dlg, _model = self._dlg(
            ["a", "b"], _PresignModel(fail=ValueError("SSE-C key is set")))
        self.assertIn("SSE-C key is set", dlg._note.text())
        self.assertFalse(dlg._copy_btn.isEnabled())
        self.assertFalse(dlg._save_btn.isEnabled())
        self.assertEqual(dlg.copy_links(), 0)


class ShareLinksWindowTests(_WindowCase):
    """The menu entry and the window's routing."""

    def _opened(self):
        """Patch both dialogs; returns (single, many) class mocks."""
        return (patch.object(main_window, "PresignedLinkDialog"),
                patch.object(main_window, "ShareLinksDialog"))

    def test_one_selected_file_gets_the_single_link_dialog(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt")
        single, many = self._opened()
        with single as one, many as several:
            win.share_link("pre/warm.txt")
        one.assert_called_once_with(win, win.data_model, "pre/warm.txt")
        several.assert_not_called()

    def test_a_row_of_a_larger_selection_shares_the_selection(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt", "cold.tif", "dir")
        single, many = self._opened()
        with single as one, many as several:
            win.share_link("pre/warm.txt")
        one.assert_not_called()
        args = several.call_args.args
        self.assertEqual(args[:2], (win, win.data_model))
        # Files only: a folder has nothing to link to.
        self.assertEqual(sorted(args[2]), ["pre/cold.tif", "pre/warm.txt"])
        several.return_value.exec.assert_called_once()

    def test_a_key_outside_the_selection_is_shared_alone(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt", "cold.tif")
        single, many = self._opened()
        with single as one, many as several:
            win.share_link("elsewhere/x.txt")
        one.assert_called_once_with(win, win.data_model, "elsewhere/x.txt")
        several.assert_not_called()

    def test_folders_are_refused(self):
        win = self._window()
        single, many = self._opened()
        with single as one, many as several:
            win.share_link("pre/dir/")
        one.assert_not_called()
        several.assert_not_called()

    def test_the_tools_entry_shares_the_selection(self):
        win = self._window()
        self._listed(win)
        self._select(win, "warm.txt", "cold.tif", "empty.bin")
        single, many = self._opened()
        with single, many as several:
            win.actShareLinks.trigger()
        self.assertEqual(len(several.call_args.args[2]), 3)

    def test_the_tools_entry_with_one_file_or_none(self):
        win = self._window()
        self._listed(win)
        single, many = self._opened()
        self._select(win, "dir")
        with single as one, many as several:
            self.assertIsNone(win.share_links())
            one.assert_not_called()
            several.assert_not_called()
            self._select(win, "warm.txt")
            win.share_links()
        one.assert_called_once_with(win, win.data_model, "pre/warm.txt")
        several.assert_not_called()

    def test_the_real_dialog_signs_with_the_window_model(self):
        win = self._window()
        win.data_model.presigned_get_url = (
            lambda key, expires_sec=3600: f"https://signed/{key}")
        with patch.object(ShareLinksDialog, "exec", lambda _s: 0):
            dlg = win.share_links(["pre/a", "pre/b"])
        self.addCleanup(dlg.close)
        self.assertEqual(dlg.links(), [("pre/a", "https://signed/pre/a"),
                                       ("pre/b", "https://signed/pre/b")])


class TransferSettingsScheduleTests(unittest.TestCase):
    """The dialog's part."""

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dlg(self, **kw):
        opts = dict(concurrency=4, max_concurrency=16,
                    storage_classes=("",) + tuple(Model.STORAGE_CLASSES),
                    sse_modes=Model.SSE_MODES)
        opts.update(kw)
        dlg = TransferSettingsDialog(None, **opts)
        self.addCleanup(dlg.close)
        return dlg

    def test_no_schedule_by_default(self):
        dlg = self._dlg()
        self.assertEqual(dlg.rate_schedule(), [])
        self.assertEqual(dlg._rate_schedule.toPlainText(), "")

    def test_the_schedule_round_trips(self):
        rules = [(540, 1080, 500), (1320, 360, 0)]
        dlg = self._dlg(rate_schedule=rules)
        self.assertEqual(dlg._rate_schedule.toPlainText(),
                         "09:00-18:00 = 500\n22:00-06:00 = 0")
        self.assertEqual(dlg.rate_schedule(), rules)

    def test_a_line_that_does_not_parse_keeps_the_dialog_open(self):
        dlg = self._dlg()
        dlg._rate_schedule.setPlainText("09:00-18:00 = 500\nafter lunch")
        with patch("ui.dialogs.transfer_settings.QMessageBox.warning") as warn:
            dlg.accept()
        self.assertIn("after lunch", warn.call_args.args[2])
        self.assertNotEqual(dlg.result(), QDialog.DialogCode.Accepted)
        dlg._rate_schedule.setPlainText("09:00-18:00 = 500")
        with patch("ui.dialogs.transfer_settings.QMessageBox.warning") as warn:
            dlg.accept()
        warn.assert_not_called()
        self.assertEqual(dlg.result(), QDialog.DialogCode.Accepted)


class BandwidthScheduleWindowTests(_WindowCase):
    """The window applies the limit the schedule names for now."""

    def _store(self, kbps=0, schedule=""):
        store = main_window.SettingsStore(self.settings, "prof")
        with store.group():
            self.settings.setValue("rate_limit_kbps", kbps)
            self.settings.setValue("rate_limit_schedule", schedule)

    def _at(self, hour, minute=0):
        return datetime(2026, 6, 1, hour, minute)

    def _rate(self, win):
        limiter = win.data_model.rate_limiter
        return None if limiter is None else limiter.rate_bps

    def test_no_schedule_means_the_plain_limit_and_no_timer(self):
        self._store(kbps=300)
        win = self._window()
        self.assertEqual(self._rate(win), 300 * 1024)
        self.assertIsNone(getattr(win, "_rate_schedule_timer", None))

    def test_no_limit_at_all_is_still_no_limiter(self):
        win = self._window()
        self.assertIsNone(win.data_model.rate_limiter)

    def test_a_stored_schedule_is_loaded_and_watched(self):
        self._store(kbps=300, schedule="00:00-24:00 = 50")
        win = self._window()
        self.assertEqual(win._rate_schedule, [(0, 0, 50)])
        # The whole day is covered, so it is in force whenever this runs.
        self.assertEqual(self._rate(win), 50 * 1024)
        self.assertTrue(win._rate_schedule_timer.isActive())
        self.assertLessEqual(win._rate_schedule_timer.interval(), 60 * 1000)

    def test_the_limit_follows_the_clock(self):
        win = self._window()
        win._base_rate_kbps = 2000
        win._rate_schedule = parse_schedule(
            "09:00-18:00 = 500\n22:00-06:00 = 0")
        self.assertTrue(win._apply_scheduled_rate(self._at(8, 59)))
        self.assertEqual(self._rate(win), 2000 * 1024)
        self.assertTrue(win._apply_scheduled_rate(self._at(9)))
        self.assertEqual(self._rate(win), 500 * 1024)
        # Nothing to do while the same window lasts.
        self.assertFalse(win._apply_scheduled_rate(self._at(12)))
        self.assertTrue(win._apply_scheduled_rate(self._at(18)))
        self.assertEqual(self._rate(win), 2000 * 1024)
        self.assertTrue(win._apply_scheduled_rate(self._at(23)))
        self.assertIsNone(win.data_model.rate_limiter)
        self.assertFalse(win._apply_scheduled_rate(self._at(3)))
        self.assertTrue(win._apply_scheduled_rate(self._at(6)))
        self.assertEqual(self._rate(win), 2000 * 1024)

    def test_a_running_job_is_slowed_and_released_with_the_clock(self):
        """The limiter a transfer is in the middle of a file with is the
        one that has to change, not only the model's reference to it."""
        win = self._window()
        win._base_rate_kbps = 0
        win._rate_schedule = parse_schedule("09:00-18:00 = 500")
        win._apply_scheduled_rate(self._at(8))
        clone = win.data_model.clone_for_worker()
        entry = main_window._QEntry(1, "download", [], source_model=clone)
        win._transfer_queue.append(entry)
        self.addCleanup(win._transfer_queue.clear)
        self.assertIsNone(clone.rate_limiter)
        win._apply_scheduled_rate(self._at(9))
        held = clone.rate_limiter           # what an open stream keeps
        self.assertEqual(held.rate_bps, 500 * 1024)
        self.assertIs(held, win.data_model.rate_limiter)
        win._apply_scheduled_rate(self._at(18))
        self.assertIsNone(clone.rate_limiter)
        self.assertEqual(held.rate_bps, 0)  # and consume() no longer waits
        self.assertEqual(held.consume(10 ** 9), 0.0)

    def test_the_timer_tick_applies_and_says_so(self):
        win = self._window()
        logged = []
        win.log = logged.append
        win._base_rate_kbps = 0
        win._rate_schedule = [(0, 0, 70)]
        win._on_rate_schedule_tick()
        self.assertEqual(self._rate(win), 70 * 1024)
        self.assertEqual(logged, ["bandwidth limit now 70 KB/s (schedule)"])
        win._on_rate_schedule_tick()
        self.assertEqual(len(logged), 1)        # unchanged: nothing to say
        win._rate_schedule = [(0, 0, 0)]
        win._on_rate_schedule_tick()
        self.assertEqual(logged[-1], "bandwidth limit now unlimited (schedule)")

    def _settings_dialog(self, win, kbps, schedule_text):
        captured = {}

        def _exec(dlg):
            captured["shown"] = dlg._rate_schedule.toPlainText()
            dlg._rate_limit.setValue(kbps)
            dlg._rate_schedule.setPlainText(schedule_text)
            return QDialog.DialogCode.Accepted

        with patch.object(main_window.TransferSettingsDialog, "exec", _exec), \
             patch.object(main_window.LogFile, "default_path",
                          staticmethod(lambda: "")):
            win.transfer_settings()
        return captured["shown"]

    def test_the_settings_dialog_stores_and_applies_a_schedule(self):
        win = self._window()
        self.assertEqual(self._settings_dialog(
            win, 900, "0:00 to 24:00 = 40"), "")
        self.assertEqual(win._rate_schedule, [(0, 0, 40)])
        self.assertEqual(self._rate(win), 40 * 1024)
        self.assertTrue(win._rate_schedule_timer.isActive())
        with win.store.group():
            self.assertEqual(self.settings.value("rate_limit_schedule"),
                             "00:00-00:00 = 40")
            self.assertEqual(int(self.settings.value("rate_limit_kbps")), 900)
        # Shown again next time, and a new window starts from it.
        self.assertEqual(self._settings_dialog(win, 900, ""),
                         "00:00-00:00 = 40")
        # Cleared: back to the plain limit, and the timer stops.
        self.assertEqual(win._rate_schedule, [])
        self.assertEqual(self._rate(win), 900 * 1024)
        self.assertFalse(win._rate_schedule_timer.isActive())
        with win.store.group():
            self.assertEqual(self.settings.value("rate_limit_schedule"), "")

    def test_the_plain_limit_still_works_without_a_schedule(self):
        win = self._window()
        self._settings_dialog(win, 250, "")
        self.assertEqual(self._rate(win), 250 * 1024)
        self._settings_dialog(win, 0, "")
        self.assertIsNone(win.data_model.rate_limiter)

    def test_closing_the_window_stops_the_timer(self):
        self._store(schedule="00:00-24:00 = 50")
        win = self._window()
        timer = win._rate_schedule_timer
        self.assertTrue(timer.isActive())
        win.close()
        self.assertFalse(timer.isActive())


if __name__ == "__main__":
    unittest.main()
