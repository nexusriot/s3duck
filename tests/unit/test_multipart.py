"""core/multipart.py: telling orphaned multipart uploads from resumable
ones, the abort rule, and the incomplete uploads dialog."""

import json
import os
import tempfile
import time
import unittest
from PyQt6.QtWidgets import QMessageBox
from core.multipart import (
    abort_rule_days,
    ABORT_RULE_ID,
    classify_incomplete_uploads,
    ORPHAN,
    RESUMABLE,
    saved_upload_records,
    with_abort_rule,
)
from datetime import datetime, timedelta, timezone
from tests.support import _ensure_qapp, _FakeMainWindow, _FakeUploadsModel
from ui.dialogs.incomplete_uploads import IncompleteUploadsDialog
from unittest.mock import patch


class MultipartClassifyTests(unittest.TestCase):

    def test_records_and_classification(self):
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "a.json"), "w") as h:
                json.dump({"bucket": "b", "key": "k1", "upload_id": "U1"}, h)
            with open(os.path.join(d, "bad.json"), "w") as h:
                h.write("{nope")
            with open(os.path.join(d, "other.json"), "w") as h:
                json.dump({"bucket": "z", "key": "k2", "upload_id": "U2"}, h)
            records = saved_upload_records(d)
            self.assertEqual(len(records), 2)
            out = classify_incomplete_uploads(
                [{"key": "k1", "upload_id": "U1"},
                 {"key": "k2", "upload_id": "U2"},
                 {"key": "k3", "upload_id": "U3"}], records, "b")
        self.assertEqual([u["state"] for u in out],
                         [RESUMABLE, ORPHAN, ORPHAN])
        self.assertTrue(out[0]["record"].endswith("a.json"))
        self.assertEqual(saved_upload_records("/nonexistent/dir"), [])

    def test_abort_rule_days(self):
        self.assertIsNone(abort_rule_days([]))
        whole = {"ID": "x", "Status": "Enabled", "Filter": {"Prefix": ""},
                 "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 5}}
        narrow = dict(whole, Filter={"Prefix": "logs/"})
        off = dict(whole, Status="Disabled")
        self.assertEqual(abort_rule_days([whole]), 5)
        self.assertIsNone(abort_rule_days([narrow, off]))

    def test_with_abort_rule_keeps_others_and_replaces_its_own(self):
        other = {"ID": "keep", "Status": "Enabled", "Filter": {"Prefix": ""},
                 "Expiration": {"Days": 30}}
        rules = with_abort_rule([other], 7)
        rules = with_abort_rule(rules, 3)
        self.assertEqual([r["ID"] for r in rules], ["keep", ABORT_RULE_ID])
        self.assertEqual(abort_rule_days(rules), 3)


class _LifecycleUploadsModel(_FakeUploadsModel):
    def __init__(self, uploads, state_dir, rules=None):
        super().__init__(uploads)
        self.upload_state_dir = state_dir
        self.rules = list(rules or [])
        self.put = []

    def get_bucket_lifecycle(self):
        return list(self.rules)

    def put_bucket_lifecycle(self, rules, log_fn=None):
        self.put.append(list(rules))
        self.rules = list(rules)


class IncompleteUploadsOrphanTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _settle(self, dlg, timeout=5.0):
        deadline = time.monotonic() + timeout
        while dlg._thread is not None and time.monotonic() < deadline:
            self._app.processEvents()
        self._app.processEvents()

    def _setup(self, mw=None, rules=None):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        record = os.path.join(tmp.name, "r.json")
        with open(record, "w") as h:
            json.dump({"bucket": "b", "key": "res.bin", "upload_id": "U1"}, h)
        old = datetime.now(timezone.utc) - timedelta(days=3)
        uploads = [
            {"key": "res.bin", "upload_id": "U1", "initiated": old,
             "storage_class": "", "size": 10},
            {"key": "orphan.bin", "upload_id": "U2", "initiated": old,
             "storage_class": "", "size": 20},
            {"key": "fresh.bin", "upload_id": "U3",
             "initiated": datetime.now(timezone.utc),
             "storage_class": "", "size": 30},
        ]
        model = _LifecycleUploadsModel(uploads, tmp.name, rules)
        dlg = IncompleteUploadsDialog(None, mw or _FakeMainWindow(), model, "")
        self.addCleanup(dlg.close)
        self._settle(dlg)
        return dlg, model, record

    def _yes(self):
        return patch("ui.dialogs.incomplete_uploads.QMessageBox.question",
                     return_value=QMessageBox.StandardButton.Yes)

    def test_states_are_shown(self):
        dlg, _model, _ = self._setup()
        states = [dlg._table.item(r, 3).text()
                  for r in range(dlg._table.rowCount())]
        self.assertIn("resumable here", states)
        self.assertEqual(states.count("orphaned"), 2)
        self.assertIn("2 orphaned", dlg._info.text())
        self.assertIn("no lifecycle rule", dlg._info.text())

    def test_abort_orphaned_skips_resumable(self):
        dlg, model, record = self._setup()
        with self._yes():
            dlg._abort_orphans()
        self._settle(dlg)
        self.assertEqual(sorted(model.aborted),
                         [("fresh.bin", "U3"), ("orphan.bin", "U2")])
        self.assertTrue(os.path.exists(record))

    def test_abort_orphaned_leaves_recent_ones_while_transfers_run(self):
        mw = _FakeMainWindow()
        mw.transfers_active = lambda: True
        dlg, model, _ = self._setup(mw=mw)
        with self._yes():
            dlg._abort_orphans()
        self._settle(dlg)
        self.assertEqual(model.aborted, [("orphan.bin", "U2")])

    def test_aborting_a_resumable_upload_removes_its_record(self):
        dlg, model, record = self._setup()
        dlg._table.selectRow(
            next(r for r in range(dlg._table.rowCount())
                 if dlg._table.item(r, 0).text() == "res.bin"))
        with self._yes():
            dlg._abort_selected()
        self._settle(dlg)
        self.assertEqual(model.aborted, [("res.bin", "U1")])
        self.assertFalse(os.path.exists(record))

    def test_auto_clean_rule_is_added_keeping_other_rules(self):
        other = {"ID": "keep", "Status": "Enabled", "Filter": {"Prefix": ""},
                 "Expiration": {"Days": 30}}
        dlg, model, _ = self._setup(rules=[other])
        with patch("ui.dialogs.incomplete_uploads.QInputDialog.getInt",
                   return_value=(5, True)), self._yes():
            dlg._add_abort_rule()
        self._settle(dlg)
        self.assertEqual([r["ID"] for r in model.put[0]],
                         ["keep", ABORT_RULE_ID])
        self.assertIn("after 5 day(s)", dlg._info.text())



if __name__ == "__main__":
    unittest.main()
