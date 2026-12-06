"""core.job_footprint: which queued jobs may run side by side."""

import os
import types
import unittest

from core.job_footprint import (
    _norm_local,
    conflicts,
    EXCLUSIVE,
    job_footprint,
    MAX_SPANS,
    overlap,
    runnable,
    wait_reasons,
)
import sys
from unittest.mock import patch


def _fp(method, job, bucket="bkt", **kw):
    return job_footprint(method, job, bucket, **kw)


def _entry(fp):
    return types.SimpleNamespace(footprint=fp)


class FootprintConflictTests(unittest.TestCase):

    def test_uploads_to_different_folders_run_together(self):
        a = _fp("upload", [("photos/a.jpg", "/tmp/x/a.jpg")])
        b = _fp("upload", [("logs/b.txt", "/tmp/y/b.txt")])
        self.assertFalse(conflicts(a, b))

    def test_a_delete_of_what_an_upload_writes_waits(self):
        up = _fp("upload", [("photos/a.jpg", "/tmp/x/a.jpg")])
        rm = _fp("delete", ["photos/"])
        self.assertTrue(conflicts(up, rm))
        self.assertTrue(conflicts(rm, up))

    def test_two_reads_of_the_same_key_do_not_conflict(self):
        a = _fp("download", [("k.bin", "/tmp/one/k.bin", 1, None)])
        b = _fp("download", [("k.bin", "/tmp/two/k.bin", 1, None)])
        self.assertFalse(conflicts(a, b))

    def test_two_downloads_into_the_same_local_file_conflict(self):
        a = _fp("download", [("a/k.bin", "/tmp/out/k.bin", 1, None)])
        b = _fp("download", [("b/k.bin", "/tmp/out/k.bin", 1, None)])
        self.assertTrue(conflicts(a, b))

    def test_a_folder_download_covers_files_beneath_it(self):
        folder = _fp("download", [("data/", None, 0, "/tmp/out")])
        file_ = _fp("download", [("x.bin", "/tmp/out/data/x.bin", 1, None)])
        self.assertTrue(conflicts(folder, file_))

    def test_sibling_local_folders_do_not_overlap(self):
        a = _fp("download", [("p/", None, 0, "/tmp/out")])
        b = _fp("download", [("q/", None, 0, "/tmp/outer")])
        self.assertFalse(conflicts(a, b))

    def test_an_upload_reading_a_file_a_download_writes_conflicts(self):
        up = _fp("upload", [("dst/f.txt", "/tmp/w/f.txt")])
        down = _fp("download", [("src/f.txt", "/tmp/w/f.txt", 1, None)])
        self.assertTrue(conflicts(up, down))

    def test_same_key_in_another_bucket_is_independent(self):
        a = _fp("delete", ["k"], bucket="one")
        b = _fp("delete", ["k"], bucket="two")
        self.assertFalse(conflicts(a, b))

    def test_copy_reads_its_source_and_writes_its_destination(self):
        cp = _fp("copy", [("src/a", "dst/a", False, None, None)])
        read_src = _fp("download", [("src/a", "/tmp/a", 1, None)])
        write_dst = _fp("delete", ["dst/a"])
        self.assertFalse(conflicts(cp, read_src))
        self.assertTrue(conflicts(cp, write_dst))

    def test_move_writes_its_source(self):
        mv = _fp("move", [("src/a", "dst/a", False, None, None)])
        read_src = _fp("download", [("src/a", "/tmp/a", 1, None)])
        self.assertTrue(conflicts(mv, read_src))

    def test_copy_to_another_bucket_writes_there(self):
        cp = _fp("copy", [("a", "a", False, "other", None)], bucket="bkt")
        self.assertTrue(conflicts(cp, _fp("delete", ["a"], bucket="other")))

    def test_a_bucket_delete_covers_every_key_in_it(self):
        gone = _fp("delete_buckets", [("bkt", True)], bucket="")
        self.assertTrue(conflicts(gone, _fp("upload", [("x/y", "/tmp/y")])))

    def test_sync_rows_map_to_their_side(self):
        sync = _fp("sync", [
            ("upload", "a", "/tmp/s/a", "p/a", 1),
            ("delete_local", "b", "/tmp/s/b", "p/b", 0),
        ])
        self.assertTrue(conflicts(sync, _fp("delete", ["p/a"])))
        self.assertTrue(conflicts(
            sync, _fp("download", [("z", "/tmp/s/b", 1, None)])))
        self.assertFalse(conflicts(sync, _fp("delete", ["p/b"])))


class ExclusiveTests(unittest.TestCase):

    def test_unknown_method_is_exclusive(self):
        self.assertIs(_fp("frobnicate", [("a",)]), EXCLUSIVE)

    def test_unexpected_row_shape_is_exclusive(self):
        self.assertIs(_fp("download", [("only-a-key",)]), EXCLUSIVE)

    def test_cross_profile_is_exclusive(self):
        self.assertIs(
            _fp("copy", [("a", "b", False, None)], cross_profile=True),
            EXCLUSIVE)

    def test_unknown_bucket_is_exclusive(self):
        self.assertIs(job_footprint("delete", ["a"], None), EXCLUSIVE)

    def test_exclusive_conflicts_with_anything(self):
        other = _fp("delete", ["zzz"], bucket="elsewhere")
        self.assertTrue(conflicts(EXCLUSIVE, other))
        self.assertTrue(conflicts(other, EXCLUSIVE))


class CollapseTests(unittest.TestCase):

    def test_a_long_job_is_summarised_by_its_common_prefix(self):
        rows = [f"logs/2026/{i:05d}.gz" for i in range(MAX_SPANS * 4)]
        fp = _fp("delete", rows)
        self.assertEqual(len(fp.remote), 1)
        summary = fp.remote[0][1]
        self.assertTrue(summary.startswith("logs/2026/"))
        self.assertTrue(all(r.startswith(summary) for r in rows))
        # Wider, never narrower: still catches every original key.
        self.assertTrue(conflicts(fp, _fp("delete", [rows[-1]])))
        self.assertFalse(conflicts(fp, _fp("delete", ["photos/a"])))

    def test_many_local_paths_collapse_to_their_common_directory(self):
        base = os.path.abspath(os.sep + os.path.join("tmp", "dl"))
        rows = [(f"k{i}", os.path.join(base, f"f{i}"), 1, None)
                for i in range(MAX_SPANS + 1)]
        fp = _fp("download", rows)
        self.assertEqual([p for p, _m in fp.local],
                         [os.path.normcase(base)])


class RunnableTests(unittest.TestCase):

    def test_independent_jobs_fill_the_free_slots(self):
        q = [_entry(_fp("delete", [k])) for k in ("a/", "b/", "c/")]
        self.assertEqual(runnable(q, [], 2), q[:2])

    def test_no_free_slot_starts_nothing(self):
        running = [_entry(_fp("delete", ["x/"]))]
        q = [_entry(_fp("delete", ["a/"]))]
        self.assertEqual(runnable(q, running, 1), [])

    def test_a_job_conflicting_with_a_running_one_waits(self):
        running = [_entry(_fp("upload", [("a/f", "/tmp/f")]))]
        waits = _entry(_fp("delete", ["a/"]))
        free = _entry(_fp("delete", ["b/"]))
        self.assertEqual(runnable([waits, free], running, 4), [free])

    def test_queue_order_is_kept_between_conflicting_jobs(self):
        """A delete queued behind an upload must not overtake it, even when
        the upload itself is still waiting on something else."""
        running = [_entry(_fp("download", [("a/", None, 0, "/tmp/a")]))]
        # Waits on the running download (writes /tmp/a, which it reads)...
        upload = _entry(_fp("upload", [("a/f", "/tmp/a/f")]))
        # ...and the delete conflicts with that waiting upload, not with
        # anything running: it must still wait.
        delete = _entry(_fp("delete", ["a/f"]))
        self.assertEqual(runnable([upload, delete], running, 4), [])

    def test_an_exclusive_job_blocks_everything_behind_it(self):
        running = [_entry(_fp("delete", ["x/"]))]
        q = [_entry(EXCLUSIVE), _entry(_fp("delete", ["y/"]))]
        self.assertEqual(runnable(q, running, 4), [])

    def test_with_nothing_running_the_head_always_starts(self):
        q = [_entry(EXCLUSIVE), _entry(_fp("delete", ["y/"]))]
        self.assertEqual(runnable(q, [], 4), q[:1])


class FootprintPathTests(unittest.TestCase):
    def test_case_folding_on_case_insensitive_platforms(self):
        """normcase is a no-op on macOS, so Report.pdf and report.pdf ran
        side by side into the same file."""
        with patch.object(sys, "platform", "darwin"):
            self.assertEqual(_norm_local("/tmp/Report.pdf"),
                             _norm_local("/tmp/report.pdf"))


def _job(label, keys, method="delete", bucket="b"):
    return types.SimpleNamespace(
        label=label, footprint=job_footprint(method, keys, bucket))


class WaitReasonTests(unittest.TestCase):

    def test_overlap_names_the_shared_prefix(self):
        a = job_footprint("delete", ["photos/1.jpg"], "b")
        b = job_footprint("delete", ["photos"], "b")
        self.assertEqual(overlap(a, b), ("remote", "b/photos"))
        c = job_footprint("delete", ["logs/x"], "b")
        self.assertIsNone(overlap(a, c))
        self.assertEqual(overlap(EXCLUSIVE, c), ("exclusive", None))

    def test_a_conflicting_job_names_what_it_waits_for(self):
        running = _job("Delete 1 item(s)", ["photos/1.jpg"])
        waiting = _job("Delete photos", ["photos"])
        reasons = wait_reasons([waiting], [running], 4)
        self.assertIn("Delete 1 item(s)", reasons[id(waiting)])
        self.assertIn("b/photos", reasons[id(waiting)])

    def test_a_job_about_to_start_has_no_reason(self):
        waiting = _job("x", ["logs/"])
        self.assertEqual(wait_reasons([waiting], [], 2), {})

    def test_full_slots_are_the_reason_when_nothing_conflicts(self):
        running = [_job("a", ["a/"]), _job("b", ["b/"])]
        waiting = _job("c", ["c/"])
        text = wait_reasons([waiting], running, 2)[id(waiting)]
        self.assertIn("free slot", text)
        self.assertIn("2 of 2", text)

    def test_a_job_behind_a_conflicting_queued_job_says_so(self):
        # Slot limit 1 is taken; the first waiter waits for the slot, the
        # second for the first (same keys), in queue order.
        running = [_job("r", ["r/"])]
        first = _job("first", ["p/"])
        second = _job("second", ["p/q"])
        reasons = wait_reasons([first, second], running, 1)
        self.assertIn("free slot", reasons[id(first)])
        self.assertIn("“first”", reasons[id(second)])

    def test_reasons_agree_with_the_scheduler(self):
        running = [_job("r", ["a/"])]
        queued = [_job("1", ["a/x"]), _job("2", ["b/"]), _job("3", ["c/"]),
                  _job("4", ["b/z"])]
        started = {id(e) for e in runnable(queued, running, 3)}
        reasons = wait_reasons(queued, running, 3)
        for entry in queued:
            self.assertNotEqual(id(entry) in started, id(entry) in reasons,
                                entry.label)

    def test_exclusive_job_is_explained(self):
        running = [types.SimpleNamespace(label="cross", footprint=EXCLUSIVE)]
        waiting = _job("w", ["x/"])
        self.assertIn("runs alone", wait_reasons([waiting], running, 4)[id(waiting)])



if __name__ == "__main__":
    unittest.main()
