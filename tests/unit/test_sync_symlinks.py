"""A symlinked folder is not entered by a scan, and must not read as deleted."""

import copy
import os
import tempfile
import types
import unittest

from core.sync_plan import (
    LocalTree, build_sync_plan, describe_links, links_to_report,
)
from core.two_way import plan_two_way
from tests.support import (
    _ensure_qapp, _FakeMainWindow, _FakeSyncModel, _pump,
)
from tests.unit import test_sync_jobs
from ui.dialogs.compare import SyncDialog
from ui.window.watch import WatchMixin, scan_watch_pass
from utils import scan_local_tree


def _link(target, path):
    try:
        os.symlink(target, path, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        raise unittest.SkipTest(f"no symlinks here: {exc}")


class _LinkedFolder(unittest.TestCase):
    """local/{a.txt, sub/, album -> ../elsewhere}"""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.local = os.path.join(tmp.name, "local")
        elsewhere = os.path.join(tmp.name, "elsewhere")
        os.makedirs(os.path.join(self.local, "sub"))
        os.makedirs(elsewhere)
        for path in (os.path.join(self.local, "a.txt"),
                     os.path.join(elsewhere, "1.jpg")):
            with open(path, "wb") as handle:
                handle.write(b"x")
        _link(elsewhere, os.path.join(self.local, "album"))
        _link(elsewhere, os.path.join(self.local, "sub", "deep"))

    REMOTE = {"album/1.jpg": (1, 1.0), "album": (1, 1.0),
              "sub/deep/x/y": (1, 1.0), "album2/z": (1, 1.0),
              "sub/gone": (1, 1.0)}


class PlannerTests(_LinkedFolder):

    def test_the_scan_names_what_it_did_not_enter(self):
        tree = scan_local_tree(self.local, strict=True)
        self.assertEqual(tree, {"a.txt": tree["a.txt"]})
        self.assertEqual(tree.linked, ["album", "sub/deep"])
        self.assertEqual(copy.copy(tree).linked, tree.linked)

    def test_upload_deletes_only_what_is_really_gone(self):
        plan = build_sync_plan(scan_local_tree(self.local), self.REMOTE,
                               direction="upload", delete_extra=True)
        self.assertEqual(
            sorted(a["rel"] for a in plan if a["action"] == "delete_remote"),
            ["album2/z", "sub/gone"])

    def test_two_way_keeps_a_folder_that_became_a_link(self):
        entry = {"local": [1, 1.0], "remote": [1, "e"]}
        plan = plan_two_way(
            LocalTree({}, ["album"]),
            {"album/1.jpg": (1, "e"), "album/new": (1, "e"),
             "gone": (1, "e")},
            {"album/1.jpg": entry, "gone": entry})
        self.assertEqual([(a["action"], a["rel"]) for a in plan],
                         [("delete_remote", "gone")])

    def test_an_excluded_link_is_not_worth_a_message(self):
        tree = LocalTree({}, ["album", "sub/deep"])
        self.assertEqual(links_to_report(tree, "album/"), ["sub/deep"])
        self.assertIn("and 2 more", describe_links(list("abcdefg")))


class WatchLinkTests(_LinkedFolder):

    def test_a_pass_leaves_them_alone_and_does_not_count_them(self):
        result = scan_watch_pass(self.local, self.REMOTE,
                                 {"delete_extra": True, "exclude": ""})
        self.assertEqual(
            sorted(a["rel"] for a in result["plan"]
                   if a["action"] == "delete_remote"),
            ["album2/z", "sub/gone"])
        self.assertEqual(result["local_count"], 2)
        self.assertEqual(result["linked"], ["album", "sub/deep"])

    def test_the_watch_says_so_once(self):
        logs = []
        win = types.SimpleNamespace(
            _watch={}, _watch_scan_config={}, _watch_thread=None,
            log=logs.append, _sync_watch_events=lambda _dirs: None)
        win._watch = win._watch_scan_config = {"local": self.local}
        for _pass in range(3):
            WatchMixin._on_watch_planned(
                win, {"plan": [], "linked": ["album"]}, None)
        self.assertEqual(len(logs), 1)
        self.assertIn("album", logs[0])


class DialogLinkTests(_LinkedFolder):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _preview(self, direction):
        dlg = SyncDialog(None, _FakeMainWindow(), _FakeSyncModel(self.REMOTE),
                         "")
        self.addCleanup(dlg.close)
        dlg._local.setText(self.local)
        dlg._delete_extra.setChecked(True)
        (dlg._up if direction == "upload" else dlg._down).setChecked(True)
        dlg._preview()
        self.assertTrue(_pump(self._app, lambda: dlg._thread is None))
        return dlg

    def test_the_preview_names_them(self):
        dlg = self._preview("upload")
        self.assertIn("2 symlinked folder(s)", dlg._info.text())
        self.assertNotIn("album/1.jpg", [a["rel"] for a in dlg._actions])
        self.assertNotIn("symlinked", self._preview("download")._info.text())


class CommandLineLinkTests(unittest.TestCase):
    """Saved jobs and `sync`, over the fake server of test_sync_jobs."""

    setUp = test_sync_jobs.RunJobTests.setUp
    _save, _write = test_sync_jobs.RunJobTests._save, test_sync_jobs.RunJobTests._write
    _run, _here = test_sync_jobs.RunJobTests._run, test_sync_jobs.RunJobTests._here

    def _album(self):
        target = os.path.join(self.home, "elsewhere")
        os.makedirs(target)
        _link(target, os.path.join(self.local, "album"))
        self._write("a.txt", b"a")
        self.server.store.update({"p/album/1": b"1", "p/old": b"o"})

    def test_a_deleting_sync_spares_the_linked_folder(self):
        self._album()
        for argv in (("sync", self.local, "s3://bkt/p/", "--delete"),
                     ("sync", self.local, "s3://bkt/p/", "--delete",
                      "--checksum"),
                     ("run", "photos")):
            with self.subTest(argv=argv[-1]):
                self._save(self._here(delete=True))
                self.server.store["p/old"] = b"o"
                code, _out, err = self._run(*argv)
                self.assertEqual(code, 0, err)
                self.assertIn("album (symlinked folder", err)
                self.assertEqual(set(self.server.store),
                                 {"p/a.txt", "p/album/1"})

    def test_excluding_it_silences_the_message(self):
        self._album()
        self._save(self._here(delete=True, exclude="album/"))
        self.assertEqual(self._run("run", "photos")[2], "")
        self.assertIn("p/album/1", self.server.store)

    def test_a_two_way_job_keeps_its_history_for_it(self):
        self._save(self._here(direction="both"))
        self._write("album/1", b"1")
        self._write("a.txt", b"a")
        self.assertEqual(self._run("run", "photos")[0], 0)
        real = os.path.join(self.local, "album")
        moved = os.path.join(self.home, "moved")
        os.rename(real, moved)
        _link(moved, real)
        code, _out, err = self._run("run", "photos")
        self.assertEqual(code, 0, err)
        self.assertIn("symlinked folder", err)
        self.assertEqual(self.server.store["p/album/1"], b"1")
        # A real folder again: still in step, so neither copied nor a clash.
        os.unlink(real)
        os.rename(moved, real)
        code, out, err = self._run("run", "photos", "--dry-run")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("0 change(s)", out)


if __name__ == "__main__":
    unittest.main()
