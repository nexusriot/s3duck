"""Browsing ZIP objects: the ranged reader, the extraction and the window."""

import io
import os
import random
import struct
import tempfile
import threading
import time
import types
import unittest
import zipfile
from unittest.mock import patch

import botocore.exceptions
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QDialog, QFileDialog, QMessageBox

import main_window
from core.archive import (
    MAX_CONTENTS, TAIL, WINDOW, ArchiveError, RangeFile, ZipArchive,
    is_zip_name,
)
from core.errors import TransferCancelled
from s3.archive import extract_files, plan_extract
from s3.download import ObjectChangedDuringDownload
from tests.support import _ensure_qapp, _FakeMainWindow, _pump, make_model
from ui.dialogs.archive import ArchiveDialog, ArchivePreviewDialog
from ui.dialogs.history import OverwriteDialog

STAMP = (2024, 5, 6, 7, 8, 10)
NOISE = random.Random(7).randbytes(3_000_000)


def _zip(files, comment=b"", method=zipfile.ZIP_DEFLATED) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", method) as handle:
        for name, body in files:
            info = name
            if isinstance(name, str):
                info = zipfile.ZipInfo(name, STAMP)
                info.compress_type = method
            handle.writestr(info, body)
        handle.comment = comment
    return out.getvalue()


class _Client:
    """One object, served by ranges the way S3 does."""

    def __init__(self, body, etag="e1"):
        self.body, self.etag = body, etag
        self.ranges = []

    def head_object(self, **_kw):
        return {"ContentLength": len(self.body), "ETag": f'"{self.etag}"'}

    def get_object(self, Bucket, Key, Range, IfMatch=None):
        if IfMatch != f'"{self.etag}"':
            raise botocore.exceptions.ClientError(
                {"Error": {"Code": "PreconditionFailed"},
                 "ResponseMetadata": {"HTTPStatusCode": 412}}, "GetObject")
        start, end = map(int, Range[6:].split("-"))
        self.ranges.append((start, end + 1))
        data = self.body[start:end + 1]
        return {"Body": io.BytesIO(data), "ContentLength": len(data)}

    def fetched(self):
        return sum(end - start for start, end in self.ranges)


def _open(body):
    client = _Client(body)
    model = make_model(bucket="bkt")
    model._client = client
    return model.open_zip("a.zip"), client


class _Temp(unittest.TestCase):

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = os.path.join(tmp.name, "out")

    def _extract(self, archive, entries=None, base="", **kw):
        plan = plan_extract(
            archive.entries if entries is None else entries, base, self.dir)
        return plan, extract_files(archive, plan, **kw)

    def _read(self, *parts):
        with open(os.path.join(self.dir, *parts), "rb") as handle:
            return handle.read()


class ReaderTests(unittest.TestCase):

    def test_names(self):
        for key, want in (("a/B.ZIP", True), ("x.jar", True), ("zip", False),
                          ("a.zip/", False), ("a.docx", False), (None, False)):
            self.assertEqual(is_zip_name(key), want, key)

    def test_range_file_reads_like_a_file(self):
        body = NOISE[:300_000]
        fetched = []

        def _fetch(start, end, _cancel):
            fetched.append((start, end))
            return body[start:end]
        ours, real = RangeFile(_fetch, len(body)), io.BytesIO(body)
        rng = random.Random(3)
        for _ in range(300):
            at, count = rng.randrange(310_000), rng.randrange(60_000)
            ours.seek(at), real.seek(at)
            self.assertEqual(ours.read(count), real.read(count))
            self.assertEqual(ours.tell(), max(at, real.tell()))
        self.assertTrue(all(end <= len(body) for _start, end in fetched))

    def test_a_listing_takes_one_request(self):
        archive, client = _open(_zip(
            [(f"d{i % 7}/f{i}.txt", b"x" * i) for i in range(500)]
            + [("big.bin", NOISE)]))
        self.assertEqual(len(client.ranges), 1)
        self.assertEqual(client.fetched(), TAIL)
        top = archive.children()
        self.assertEqual([node.name for node in top],
                         [f"d{i}" for i in range(7)] + ["big.bin"])
        self.assertEqual(sum(node.files for node in top), 501)
        self.assertEqual(top[1].size, sum(range(1, 500, 7)))

    def test_one_file_costs_its_own_bytes(self):
        archive, client = _open(_zip(
            [("a.bin", NOISE), ("want.bin", NOISE[:50_000]),
             ("z.bin", NOISE)]))
        client.ranges.clear()
        entry = archive.entries[1]
        self.assertEqual(archive.read_start(entry, 10**6), NOISE[:50_000])
        self.assertEqual(len(client.ranges), 1)
        self.assertLess(client.fetched(), 50_000 + 200)
        client.ranges.clear()
        self.assertEqual(archive.read_start(archive.entries[2], 1000),
                         NOISE[:1000])
        self.assertLess(client.fetched(), 20_000)

    def test_every_method_and_an_archive_with_something_before_it(self):
        for method in (zipfile.ZIP_STORED, zipfile.ZIP_BZIP2,
                       zipfile.ZIP_LZMA, zipfile.ZIP_DEFLATED):
            body = b"#!/bin/sh\nrun me\n" + _zip(
                [("a/x.bin", NOISE[:9000])], b"a comment" * 50, method)
            archive, _client = _open(body)
            self.assertEqual(
                archive.read_start(archive.entries[0], 10**6), NOISE[:9000])

    def test_zip64(self):
        with patch.object(zipfile, "ZIP_FILECOUNT_LIMIT", 3):
            body = _zip([(f"{i}", b"x") for i in range(9)])
        self.assertIn(b"PK\x06\x06", body)
        self.assertEqual(len(_open(body)[0].entries), 9)

    def test_what_is_not_a_zip_says_so(self):
        whole = _zip([("a", b"hello")])
        for body in (b"", b"x", b"x" * 300_000, whole[:-30],
                     whole[:-10] + b"\xff" * 10):
            with self.subTest(len(body)), \
                    self.assertRaisesRegex(ArchiveError, "not a ZIP"):
                _open(body)

    def test_random_damage_never_escapes_as_another_error(self):
        whole = _zip([("a/b", b"hello" * 99), ("c", NOISE[:3000])])
        rng = random.Random(11)
        for _ in range(400):
            body = bytearray(whole)
            for _n in range(rng.randrange(1, 6)):
                body[rng.randrange(len(body))] = rng.randrange(256)
            try:
                archive, _client = _open(bytes(body))
                for entry in archive.entries:
                    try:
                        archive.read_start(entry, 10**6)
                    except ArchiveError:
                        pass
            except ArchiveError:
                pass

    def test_an_endless_table_of_contents_is_refused(self):
        source = RangeFile(lambda *_a: b"", MAX_CONTENTS * 4)
        with self.assertRaisesRegex(ArchiveError, "too large"):
            source.read(MAX_CONTENTS + 1)
        sizes = []

        def _zeros(start, end, _cancel):
            sizes.append(end - start)
            return bytes(end - start)
        RangeFile(_zeros, MAX_CONTENTS * 4).read(WINDOW * 2 + 5)
        self.assertEqual(max(sizes), WINDOW)

    def test_odd_names(self):
        deep = "/".join("d" * 200)
        archive, _client = _open(_zip(
            [("win\\dir\\f", b"1"), ("/abs", b"2"), ("./a//b", b"3"),
             (deep, b"4"), ("empty/", b""), ("dup", b"old"),
             ("dup", b"new!")]))
        self.assertEqual(
            [(node.name, node.is_dir) for node in archive.children()],
            [("a", True), ("empty", True), ("win", True), ("abs", False),
             (deep, False), ("dup", False)])
        self.assertEqual(archive.children("win/dir")[0].path, "win/dir/f")
        self.assertEqual(archive.children()[-1].size, 4)
        self.assertEqual([node.name for node in archive.find("F", "win")],
                         ["dir/f"])
        self.assertEqual([e.path for e in archive.under("empty")], ["empty"])

    def test_a_replaced_object_is_not_mixed_in(self):
        archive, client = _open(_zip([("a", NOISE), ("b", b"1")]))
        client.etag = "e2"
        with self.assertRaisesRegex(ObjectChangedDuringDownload, "Open it"):
            archive.read_start(archive.entries[0], 1000)

    def test_a_server_that_ignores_ranges_is_refused_unread(self):
        archive, client = _open(_zip([("a", NOISE), ("b", b"1")]))
        body = io.BytesIO(b"x" * 9)
        reply = {"Body": body, "ContentLength": 10**12}
        with patch.object(client, "get_object", return_value=reply) as get, \
                self.assertRaisesRegex(Exception, "not honour the range"):
            archive.read_start(archive.entries[0], 1000)
        self.assertEqual(get.call_count, 1)


class ExtractTests(_Temp):

    def test_a_folder_lands_with_its_dates(self):
        archive, _client = _open(_zip(
            [("top", b"0"), ("d/a", b"1"), ("d/e/b", b"22"), ("d/none/", b"")]))
        seen = []
        plan, result = self._extract(
            archive, archive.under("d"), "d",
            progress_cb=lambda done, total: seen.append((done, total)))
        self.assertEqual(result, {"files": 2, "bytes": 3, "failed": []})
        self.assertEqual((self._read("a"), self._read("e", "b")),
                         (b"1", b"22"))
        self.assertTrue(os.path.isdir(os.path.join(self.dir, "none")))
        self.assertEqual(sorted(os.listdir(self.dir)), ["a", "e", "none"])
        self.assertEqual(seen[-1], (3, 3))
        when = os.path.getmtime(os.path.join(self.dir, "a"))
        self.assertEqual(time.localtime(when)[:6], STAMP)

    def test_small_neighbours_share_requests(self):
        archive, client = _open(_zip(
            [(f"s/{i}", NOISE[i * 400:i * 400 + 400]) for i in range(2000)]
            + [("big", NOISE), ("t/last", b"x")]))
        client.ranges.clear()
        _plan, result = self._extract(archive, archive.under("s")
                                      + archive.under("t"))
        self.assertEqual((result["files"], result["failed"]), (2001, []))
        self.assertLessEqual(len(client.ranges), 3)
        self.assertLess(client.fetched(), 1_300_000, "read the gap too")
        self.assertEqual(self._read("s", "1999"), NOISE[799_600:800_000])

    def test_nothing_is_written_outside_or_through_a_link(self):
        link = zipfile.ZipInfo("link")
        link.create_system, link.external_attr = 3, 0o120777 << 16
        archive, _client = _open(_zip(
            [("../evil", b"1"), ("a/../../evil2", b"1"), (link, b"/etc"),
             ("sub/f", b"1"), ("ok", b"1")]))
        outside = os.path.join(os.path.dirname(self.dir), "outside")
        os.makedirs(self.dir), os.makedirs(outside)
        if hasattr(os, "symlink") and os.name == "posix":
            os.symlink(outside, os.path.join(self.dir, "sub"))
        plan, result = self._extract(archive)
        self.assertEqual(result["files"], 1 if os.name == "posix" else 2)
        self.assertEqual(os.listdir(outside), [])
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.dir))),
                         ["out", "outside"])
        reasons = dict(plan.skipped)
        self.assertEqual(reasons["link"], "a symbolic link")
        self.assertIn("../evil", reasons)

    def test_a_damaged_file_is_named_and_the_rest_extracted(self):
        body = bytearray(_zip([("a", b"A" * 50), ("bad", b"B" * 50),
                               ("c", b"C" * 50)], method=zipfile.ZIP_STORED))
        at = body.index(b"B" * 50)
        body[at] = 0
        archive, _client = _open(bytes(body))
        seen = []
        _plan, result = self._extract(
            archive, progress_cb=lambda done, _t: seen.append(done))
        self.assertEqual(result["files"], 2)
        self.assertEqual(result["failed"][0][0], "bad")
        self.assertIn("damaged", result["failed"][0][1])
        self.assertEqual(sorted(os.listdir(self.dir)), ["a", "c"])
        self.assertEqual(seen[-1], 150)

    def test_encrypted_and_unknown_methods_are_skipped(self):
        for offset, value, reason in ((8, 1, "encrypted"),
                                      (10, 99, "AES encryption")):
            body = bytearray(_zip([("a", b"1"), ("b", b"2")]))
            at = body.index(b"PK\x01\x02") + offset
            body[at:at + 2] = struct.pack("<H", value)
            archive, _client = _open(bytes(body))
            plan, result = self._extract(archive)
            self.assertEqual(result["files"], 1)
            self.assertIn(reason, plan.skipped[0][1])
            with self.assertRaises(ArchiveError):
                archive.read_start(archive.entries[0], 10)

    def test_cancelled_half_way_leaves_no_partial_file(self):
        archive, client = _open(_zip([("a", b"1"), ("big", NOISE)]))
        cancel = threading.Event()
        with self.assertRaises(TransferCancelled):
            self._extract(archive, cancel_event=cancel,
                          progress_cb=lambda done, _t:
                          cancel.set() if done > 1000 else None)
        self.assertEqual(os.listdir(self.dir), ["a"])

    def test_a_full_disk_ends_it(self):
        archive, _client = _open(_zip([("a", b"1"), ("b", b"2")]))
        with patch("s3.archive.os.replace",
                   side_effect=OSError(28, "No space left")):
            with self.assertRaisesRegex(OSError, "No space"):
                self._extract(archive)
        self.assertEqual(os.listdir(self.dir), [])


class WindowTests(_Temp):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, body, key="in/photos.zip"):
        model = make_model(bucket="bkt")
        model._client = self.client = _Client(body)
        dlg = ArchiveDialog(None, model, key)
        dlg.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose, False)
        dlg._mw = self.main = _FakeMainWindow()
        self.addCleanup(dlg.close)
        self._wait(dlg)
        return dlg

    def _wait(self, dlg):
        self.assertTrue(_pump(self._app, lambda: not dlg.busy()))

    def _names(self, dlg):
        return [dlg.tree.topLevelItem(row).text(0)
                for row in range(dlg.tree.topLevelItemCount())]

    FILES = [("b.txt", b"bb"), ("a/x.txt", b"x" * 90), ("a/y/z.txt", b"z"),
             ("c.txt", b"c" * 500)]

    def test_walking_sorting_and_finding(self):
        dlg = self._dialog(_zip(self.FILES))
        self.assertEqual(self._names(dlg), ["a/", "b.txt", "c.txt"])
        self.assertIn("4 file(s), 593", dlg.info.text())
        dlg.tree.sortByColumn(1, Qt.SortOrder.DescendingOrder)
        self.assertEqual(self._names(dlg), ["a/", "c.txt", "b.txt"])
        dlg._on_activated(dlg.tree.topLevelItem(0), 0)
        self.assertEqual(self._names(dlg), ["y/", "x.txt"])
        dlg.filter.setText("Z.T")
        self.assertEqual(self._names(dlg), ["y/z.txt"])
        dlg.go_up()
        self.assertEqual(dlg.filter.text(), "")
        self.assertEqual(dlg.selected()[0].path, "a")
        self.assertFalse(dlg.up.isEnabled())
        self.assertFalse(dlg.preview.isEnabled())

    def test_a_long_folder_is_cut_and_says_so(self):
        with patch("ui.dialogs.archive.MAX_ROWS", 3):
            dlg = self._dialog(_zip([(str(i), b"") for i in range(5)]))
            self.assertEqual(len(self._names(dlg)), 3)
            self.assertIn("first 3 of 5", dlg.info.text())

    def test_extract_selected_and_all(self):
        dlg = self._dialog(_zip(self.FILES))
        dlg.tree.topLevelItem(0).setSelected(True)
        with patch.object(QFileDialog, "getExistingDirectory",
                          return_value=self.dir):
            dlg.extract.click()
            self.assertTrue(dlg.busy())
            self.assertFalse(dlg.extract.isEnabled())
            self._wait(dlg)
            self.assertEqual(self._read("a", "y", "z.txt"), b"z")
            self.assertEqual(os.listdir(self.dir), ["a"])
            dlg.extract_all.click()
            self._wait(dlg)
        self.assertEqual(self._read("photos", "c.txt"), b"c" * 500)
        self.assertIn("Extracted 4 file(s)", dlg.info.text())
        self.assertIn("Extracted 4 file(s)", self.main.logs[-1])

    def test_existing_files_are_asked_about(self):
        dlg = self._dialog(_zip(self.FILES))
        os.makedirs(self.dir)
        for name in ("b.txt", "c.txt"):
            with open(os.path.join(self.dir, name), "w") as handle:
                handle.write("mine")
        with patch.object(OverwriteDialog, "exec",
                          return_value=QDialog.DialogCode.Rejected):
            dlg.extract_to(dlg._archive.entries, "", self.dir)
        self.assertFalse(dlg.busy())
        with patch.object(OverwriteDialog, "exec",
                          return_value=QDialog.DialogCode.Accepted), \
                patch.object(OverwriteDialog, "choice",
                             return_value=OverwriteDialog.SKIP):
            dlg.extract_to(dlg._archive.entries, "", self.dir)
            self._wait(dlg)
        self.assertEqual(self._read("b.txt"), b"mine")
        self.assertEqual(self._read("a", "x.txt"), b"x" * 90)

    def test_what_was_left_out_is_named(self):
        dlg = self._dialog(_zip([("../up", b"1"), ("ok", b"1")]))
        texts = []
        with patch.object(QMessageBox, "exec",
                          lambda box: texts.append(box.text())):
            dlg.extract_to(dlg._archive.entries, "", self.dir)
            self._wait(dlg)
        self.assertIn("../up: its name cannot be used", texts[0])

    def test_a_file_that_is_no_zip(self):
        dlg = self._dialog(b"hello")
        self.assertIn("not a ZIP archive", dlg.info.text())
        self.assertFalse(dlg.extract_all.isEnabled())

    def test_preview_reads_from_the_archive(self):
        dlg = self._dialog(_zip([("d/t.csv", b"a,b\n1,2\n"),
                                 ("d/v.mp4", b"\0\0film")]))
        for index, page in ((0, None), (1, 3)):
            entry = dlg._archive.entries[index]
            shown = ArchivePreviewDialog(None, dlg._archive, entry)
            self.addCleanup(shown.close)
            self.assertTrue(_pump(self._app, lambda: shown._thread is None))
            self.assertEqual(shown._stack.currentIndex(),
                             shown._table_page if page is None else page)
            self.assertTrue(shown._select_btn.isHidden())
            self.assertTrue(shown._edit_btn.isHidden())
            os.makedirs(self.dir, exist_ok=True)
            out = os.path.join(self.dir, "opened")
            shown._model.download_file("", out, self.dir,
                                       progress_cb=lambda *_a: None)
            self.assertEqual(len(self._read("opened")), entry.size)

    def test_closing_cancels(self):
        dlg = self._dialog(_zip(self.FILES))
        dlg._begin("…", lambda _w, cancel: cancel.wait(20), lambda *_a: None)
        cancel = dlg._cancel
        dlg.close()
        self.assertTrue(cancel.is_set())
        self.assertFalse(dlg.busy())

    def test_double_click_on_a_zip_opens_it_here(self):
        opened = []
        window = types.SimpleNamespace(open_archive=opened.append)
        with patch.object(main_window, "PreviewDialog") as preview:
            main_window.MainWindow.open_or_preview(window, "a/b.zip")
        self.assertEqual(opened, ["a/b.zip"])
        preview.assert_not_called()


if __name__ == "__main__":
    unittest.main()
