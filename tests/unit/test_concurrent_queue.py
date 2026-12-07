"""The transfer queue running more than one job at a time."""

import threading
import types
import time
import unittest
from unittest.mock import patch

from model import TransferCancelled
from tests.support import PerKeyDeleteFake
from tests.unit.test_queue_persistence import _QueueWindowCase


class _GatedDeletes(PerKeyDeleteFake):
    """A worker model whose delete of each key waits until it is let go.

    It records how many deletes were in flight at once, which is the
    observable difference between a queue that runs jobs side by side and one
    that runs them in turn.
    """

    def __init__(self):
        self.bucket = "bkt"
        self.deleted = []
        self._lock = threading.Lock()
        self._gates = {}
        self._reached = {}
        self.in_flight = 0
        self.peak = 0

    def _events(self, key):
        with self._lock:
            gate = self._gates.setdefault(key, threading.Event())
            reached = self._reached.setdefault(key, threading.Event())
        return gate, reached

    def reached(self, key):
        return self._events(key)[1].is_set()

    def release(self, key):
        self._events(key)[0].set()

    def delete(self, key, log_fn=None, cancel_event=None):
        gate, reached = self._events(key)
        with self._lock:
            self.in_flight += 1
            self.peak = max(self.peak, self.in_flight)
        try:
            reached.set()
            while not gate.is_set():
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                time.sleep(0.005)
            with self._lock:
                self.deleted.append(key)
        finally:
            with self._lock:
                self.in_flight -= 1


class ConcurrentQueueTests(_QueueWindowCase):

    def _window(self, jobs=2):
        win = super()._window()
        win.store.set("parallel_jobs", jobs)
        return win

    def _run(self, win, fake):
        return patch.object(type(win.data_model), "clone_for_worker",
                            lambda _s: fake)

    def _queue(self, win, key):
        return win.assign_thread_operation("delete", [key], need_refresh=False)

    def _idle(self, win):
        return not win.transfers_active() and not win._transfer_queue

    def test_independent_jobs_run_side_by_side(self):
        win = self._window(jobs=2)
        fake = _GatedDeletes()
        with self._run(win, fake):
            first = self._queue(win, "photos/1.jpg")
            second = self._queue(win, "logs/1.gz")
            self._pump(lambda: fake.reached("photos/1.jpg")
                       and fake.reached("logs/1.gz"))
            self.assertEqual({first.status, second.status}, {"running"})
            self.assertEqual(len(win._running_entries()), 2)
            fake.release("photos/1.jpg")
            fake.release("logs/1.gz")
            self._pump(lambda: self._idle(win))
        self.assertEqual(fake.peak, 2)
        self.assertEqual({first.status, second.status}, {"done"})
        self.assertIsNone(win._active_entry)
        self.assertIsNone(win.thread)

    def test_a_job_touching_the_same_keys_waits_its_turn(self):
        win = self._window(jobs=4)
        fake = _GatedDeletes()
        with self._run(win, fake):
            first = self._queue(win, "photos/1.jpg")
            second = self._queue(win, "photos")       # a prefix of the first
            self._pump(lambda: fake.reached("photos/1.jpg"))
            self.assertEqual(second.status, "queued")
            self.assertIn(second, win._transfer_queue)
            fake.release("photos/1.jpg")
            fake.release("photos")
            self._pump(lambda: self._idle(win))
        self.assertEqual(fake.peak, 1)
        self.assertEqual(fake.deleted, ["photos/1.jpg", "photos"])
        self.assertEqual({first.status, second.status}, {"done"})

    def test_a_limit_of_one_runs_jobs_in_turn(self):
        win = self._window(jobs=1)
        fake = _GatedDeletes()
        with self._run(win, fake):
            self._queue(win, "photos/1.jpg")
            second = self._queue(win, "logs/1.gz")
            self._pump(lambda: fake.reached("photos/1.jpg"))
            self.assertEqual(second.status, "queued")
            fake.release("photos/1.jpg")
            fake.release("logs/1.gz")
            self._pump(lambda: self._idle(win))
        self.assertEqual(fake.peak, 1)
        self.assertEqual(fake.deleted, ["photos/1.jpg", "logs/1.gz"])

    def test_a_queued_job_starts_as_soon_as_a_slot_frees(self):
        win = self._window(jobs=2)
        fake = _GatedDeletes()
        with self._run(win, fake):
            self._queue(win, "a/1")
            self._queue(win, "b/1")
            third = self._queue(win, "c/1")
            self._pump(lambda: fake.reached("a/1") and fake.reached("b/1"))
            self.assertEqual(third.status, "queued")
            fake.release("b/1")
            self._pump(lambda: fake.reached("c/1"))
            self.assertEqual(third.status, "running")
            fake.release("a/1")
            fake.release("c/1")
            self._pump(lambda: self._idle(win))
        self.assertEqual(sorted(fake.deleted), ["a/1", "b/1", "c/1"])

    def test_cancelling_one_running_job_leaves_the_other_running(self):
        win = self._window(jobs=2)
        fake = _GatedDeletes()
        with self._run(win, fake):
            first = self._queue(win, "a/1")
            second = self._queue(win, "b/1")
            self._pump(lambda: fake.reached("a/1") and fake.reached("b/1"))
            win._on_queue_cancel_requested(first.entry_id)
            self._pump(lambda: first.status == "cancelled")
            self.assertEqual(second.status, "running")
            self.assertTrue(win.transfers_active())
            fake.release("b/1")
            self._pump(lambda: self._idle(win))
        self.assertEqual(second.status, "done")
        self.assertEqual(fake.deleted, ["b/1"])

    def test_pause_all_parks_every_running_job(self):
        win = self._window(jobs=2)
        fake = _GatedDeletes()
        with self._run(win, fake):
            first = self._queue(win, "a/1")
            second = self._queue(win, "b/1")
            third = self._queue(win, "c/1")
            self._pump(lambda: fake.reached("a/1") and fake.reached("b/1"))
            win.pause_all_transfers()
            self._pump(lambda: self._idle(win))
        self.assertEqual({first.status, second.status, third.status},
                         {"paused"})
        # The queued one was paused first, so nothing started in its place.
        self.assertFalse(fake.reached("c/1"))

    def test_cancel_all_stops_every_running_job(self):
        win = self._window(jobs=2)
        fake = _GatedDeletes()
        with self._run(win, fake):
            first = self._queue(win, "a/1")
            second = self._queue(win, "b/1")
            self._pump(lambda: fake.reached("a/1") and fake.reached("b/1"))
            win.cancel_transfers()
            self._pump(lambda: self._idle(win))
        self.assertEqual({first.status, second.status}, {"cancelled"})

    def test_raising_the_limit_starts_what_is_waiting(self):
        win = self._window(jobs=1)
        fake = _GatedDeletes()
        with self._run(win, fake):
            self._queue(win, "a/1")
            second = self._queue(win, "b/1")
            self._pump(lambda: fake.reached("a/1"))
            self.assertEqual(second.status, "queued")
            win.store.set("parallel_jobs", 2)
            win._schedule_queue()
            self._pump(lambda: fake.reached("b/1"))
            fake.release("a/1")
            fake.release("b/1")
            self._pump(lambda: self._idle(win))
        self.assertEqual(fake.peak, 2)

    def test_closing_with_two_jobs_running_stops_both(self):
        win = self._window(jobs=2)
        fake = _GatedDeletes()
        with self._run(win, fake):
            first = self._queue(win, "a/1")
            second = self._queue(win, "b/1")
            self._pump(lambda: fake.reached("a/1") and fake.reached("b/1"))
            threads = [first.thread, second.thread]
            win.close()
            self._app.processEvents()
        for th in threads:
            self.assertTrue(th.wait(5000))
        self.assertEqual(fake.deleted, [])

    def test_the_status_bar_sums_every_job_and_never_runs_backwards(self):
        win = self._window()
        up = types.SimpleNamespace(entry_id=1, method="upload")
        down = types.SimpleNamespace(entry_id=2, method="download")
        win._bar_progress = {}
        win._on_entry_bytes(up, 10, 100)
        win._on_entry_bytes(down, 20, 200)
        self.assertEqual((win._smooth_done, win._smooth_total), (30, 300))
        win._on_entry_bytes(up, 100, 100)
        self.assertEqual((win._smooth_done, win._smooth_total), (120, 300))
        # Each job keeps its own count, which is what its history row records.
        self.assertEqual((up.bytes_done, down.bytes_done), (100, 20))
        self.assertEqual(win._bar_prefix([up]), "Uploading…")
        self.assertEqual(win._bar_prefix([up, down]), "2 transfers…")

    def test_the_bar_is_not_done_while_a_job_has_not_reported_its_size(self):
        """Seen in the real app: a 40 MB upload finished while the one beside
        it was still waiting for bandwidth, and the bar read '40 MB / 40 MB
        Done' -- the waiting job was not in the total yet."""
        win = self._window()
        done = types.SimpleNamespace(entry_id=1, method="upload",
                                     bytes_total=0)
        waiting = types.SimpleNamespace(entry_id=2, method="upload",
                                        bytes_total=0)
        win._bar_progress = {}
        win._status_prefix = "2 transfers…"
        win._on_entry_bytes(done, 40, 40)
        with patch.object(type(win), "_running_entries",
                          lambda _s: [waiting]):
            win._on_tick()
        self.assertEqual(win.pb.value(), 99)
        self.assertNotIn("Done", win.status_text.text())
        waiting.bytes_total = 40
        with patch.object(type(win), "_running_entries", lambda _s: []):
            win._on_tick()
        self.assertEqual(win.pb.value(), 100)
        self.assertIn("Done", win.status_text.text())

    def test_the_limit_is_clamped(self):
        win = self._window(jobs=999)
        self.assertEqual(win.max_parallel_jobs(), 8)
        win.store.set("parallel_jobs", "nonsense")
        self.assertEqual(win.max_parallel_jobs(), 2)
        win.store.set("parallel_jobs", 0)
        self.assertEqual(win.max_parallel_jobs(), 1)


class QueueWindowClarityTests(_QueueWindowCase):

    def _window(self, jobs=1):
        win = super()._window()
        win.store.set("parallel_jobs", jobs)
        return win

    def _run(self, win, fake):
        return patch.object(type(win.data_model), "clone_for_worker",
                            lambda _s: fake)

    def _idle(self, win):
        return not win.transfers_active() and not win._transfer_queue

    def test_waiting_rows_show_why_and_clear_once_started(self):
        win = self._window(jobs=2)
        fake = _GatedDeletes()
        with self._run(win, fake):
            first = win.assign_thread_operation("delete", ["photos/1.jpg"],
                                                need_refresh=False)
            second = win.assign_thread_operation("delete", ["photos"],
                                                 need_refresh=False)
            self._pump(lambda: fake.reached("photos/1.jpg"))
            why = win._queue_panel.wait_reason(second.entry_id)
            self.assertIn(first.label, why)
            self.assertIn("photos", why)
            self.assertEqual(win._queue_panel.wait_reason(first.entry_id), "")
            fake.release("photos/1.jpg")
            self._pump(lambda: second.status == "running")
            self.assertEqual(win._queue_panel.wait_reason(second.entry_id), "")
            fake.release("photos")
            self._pump(lambda: self._idle(win))

    def test_run_next_moves_a_job_ahead(self):
        win = self._window(jobs=1)
        fake = _GatedDeletes()
        with self._run(win, fake):
            win.assign_thread_operation("delete", ["a/1"], need_refresh=False)
            b = win.assign_thread_operation("delete", ["b/1"],
                                            need_refresh=False)
            c = win.assign_thread_operation("delete", ["c/1"],
                                            need_refresh=False)
            self._pump(lambda: fake.reached("a/1"))
            self.assertTrue(win.move_queued_entry(c.entry_id, "first"))
            self.assertEqual([e.entry_id for e in win._transfer_queue],
                             [c.entry_id, b.entry_id])
            order = win._queue_panel.row_order()
            self.assertLess(order.index(c.entry_id), order.index(b.entry_id))
            # Written down in the new order too.
            self.assertEqual([r["job"] for r in self._stored(win)][1:],
                             [["c/1"], ["b/1"]])
            fake.release("a/1")
            self._pump(lambda: fake.reached("c/1"))
            self.assertEqual(b.status, "queued")
            fake.release("c/1")
            fake.release("b/1")
            self._pump(lambda: self._idle(win))
        self.assertEqual(fake.deleted, ["a/1", "c/1", "b/1"])

    def test_move_down_and_bounds(self):
        win = self._window(jobs=1)
        fake = _GatedDeletes()
        with self._run(win, fake):
            win.assign_thread_operation("delete", ["a/1"], need_refresh=False)
            b = win.assign_thread_operation("delete", ["b/1"],
                                            need_refresh=False)
            c = win.assign_thread_operation("delete", ["c/1"],
                                            need_refresh=False)
            self._pump(lambda: fake.reached("a/1"))
            self.assertFalse(win.move_queued_entry(c.entry_id, "down"))
            self.assertTrue(win.move_queued_entry(b.entry_id, "down"))
            self.assertEqual([e.entry_id for e in win._transfer_queue],
                             [c.entry_id, b.entry_id])
            self.assertFalse(win.move_queued_entry(9999, "up"))
            win.cancel_transfers()
            for key in ("a/1", "b/1", "c/1"):
                fake.release(key)
            self._pump(lambda: self._idle(win))

    def test_finished_rows_are_written_down_while_the_job_runs(self):
        win = self._window(jobs=1)
        win.PERSIST_DONE_INTERVAL_MS = 10
        fake = _GatedDeletes()
        with self._run(win, fake):
            entry = win.assign_thread_operation(
                "delete", ["k/1", "k/2", "k/3"], need_refresh=False)
            fake.release("k/1")
            self._pump(lambda: fake.reached("k/2"))
            self._pump(lambda: self._stored(win)
                       and self._stored(win)[0]["job"] == ["k/2", "k/3"])
            fake.release("k/2")
            fake.release("k/3")
            self._pump(lambda: self._idle(win))
        self.assertEqual(entry.status, "done")



if __name__ == "__main__":
    unittest.main()
