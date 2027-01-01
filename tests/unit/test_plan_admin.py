"""Bucket totals, report-fed tools, lifecycle preview, ownership, archive
tiers and the access-log viewer."""

import csv
import gzip
import io
import os
import tempfile
import threading
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError
from botocore.response import StreamingBody
from botocore.stub import ANY, Stubber
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QMessageBox, QPushButton, QWidget

from core import access_log, bucket_metrics, report_source, tiering
from core.errors import ReadOnlyError, TransferCancelled
from core.inventory import summarize_configuration
from core.lifecycle_preview import (
    ALL_CLASSES_MINIMUM, VARIES_MINIMUM, LifecyclePreview, due_at,
)
from properties_window import PropertiesWindow
from tests.support import _ensure_qapp, _pump, make_model
from ui.dialogs import access_logs as access_logs_module
from ui.dialogs import bucket_settings as settings_module
from ui.dialogs import duplicates as duplicates_module
from ui.dialogs import tiering as tiering_module
from ui.dialogs import usage as usage_module
from ui.dialogs.access_logs import AccessLogDialog
from ui.dialogs.duplicates import DuplicateFinderDialog
from ui.dialogs.lifecycle_preview import LifecyclePreviewDialog, preview_html
from ui.dialogs.tiering import TieringDialog, TieringTab
from ui.dialogs.usage import SizeExplorerDialog
from ui.window.usage import UsageMixin

UTC = timezone.utc
NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)
YES = QMessageBox.StandardButton.Yes
NO = QMessageBox.StandardButton.No


def _body(data):
    return StreamingBody(io.BytesIO(data), len(data))


def _error(code, status=400):
    return ClientError({"Error": {"Code": code, "Message": code},
                        "ResponseMetadata": {"HTTPStatusCode": status}}, "Op")


def _days_ago(days, hour=0):
    return NOW.replace(hour=hour) - timedelta(days=days)


def _inline(_parent, _title, fn, *_a, **_kw):
    try:
        return fn(None), None
    except Exception as exc:
        return None, exc


class BucketMetricsTests(unittest.TestCase):

    def test_only_the_newest_day_is_added_up(self):
        old, new = _days_ago(2), _days_ago(1)
        got = bucket_metrics.summarize_metrics({
            "StandardStorage": [(old, 50.0), (new, 60.0)],
            "GlacierStorage": [(old, 999.0)],       # emptied since
            "IntelligentTieringFAStorage": [(new, 5.0)],
            "IntelligentTieringIAStorage": [(new, 6.0)],
            "GlacierObjectOverhead": [(new, 3.0)],
            "SomethingNewStorage": [(new, 7.0)],
            "AllStorageTypes": [(old, 1.0), (new, 4.0)]})
        self.assertEqual(got["total"], 78)
        self.assertEqual(got["by_class"], {
            "STANDARD": 60, "INTELLIGENT_TIERING": 11,
            "SomethingNewStorage": 7})
        self.assertEqual((got["count"], got["overhead"], got["date"]),
                         (4, 3, new))

    def test_no_datapoints_is_no_answer(self):
        self.assertEqual(bucket_metrics.summarize_metrics({}), {})
        self.assertEqual(bucket_metrics.summarize_metrics(
            {"AllStorageTypes": [(NOW, 1.0)]}), {})

    def _model(self, **kw):
        return make_model(bucket="bkt", region_name="eu-west-1",
                          endpoint_url="https://s3.eu-west-1.amazonaws.com",
                          **kw)

    def _stubbed(self, model):
        client = model._control_client("cloudwatch")
        stub = Stubber(client)
        stub.activate()
        self.addCleanup(stub.deactivate)
        return client, stub

    def test_the_request_names_the_bucket_and_no_listing_is_made(self):
        model = self._model(session_token="TOK")
        client, stub = self._stubbed(model)
        self.assertEqual(client.meta.region_name, "eu-west-1")
        stub.add_response("list_metrics", {"Metrics": [{
            "Namespace": "AWS/S3", "MetricName": "BucketSizeBytes",
            "Dimensions": [{"Name": "StorageType", "Value": "StandardStorage"},
                           {"Name": "BucketName", "Value": "bkt"}]}]},
            {"Namespace": "AWS/S3", "MetricName": "BucketSizeBytes",
             "Dimensions": [{"Name": "BucketName", "Value": "bkt"}]})
        day = _days_ago(1)
        stub.add_response("get_metric_data", {"MetricDataResults": [
            {"Id": "m0", "Label": "StandardStorage", "Timestamps": [day],
             "Values": [2048.0]},
            {"Id": "m1", "Label": "AllStorageTypes", "Timestamps": [day],
             "Values": [3.0]}]},
            {"MetricDataQueries": bucket_metrics.metric_queries(
                "bkt", ["StandardStorage"]),
             "StartTime": ANY, "EndTime": ANY})
        with Stubber(model.client):      # any S3 request would fail here
            got = model.bucket_metrics(now=NOW)
        self.assertEqual((got["total"], got["count"], got["date"]),
                         (2048, 3, day))
        stub.assert_no_pending_responses()
        self.assertEqual(model.region_name, "eu-west-1")

    def test_without_list_metrics_the_known_types_are_asked_for(self):
        model = self._model()
        _client, stub = self._stubbed(model)
        stub.add_client_error("list_metrics", "AccessDenied")
        stub.add_response("get_metric_data", {"MetricDataResults": []},
                          {"MetricDataQueries":
                           bucket_metrics.metric_queries("bkt"),
                           "StartTime": ANY, "EndTime": ANY})
        self.assertEqual(model.bucket_metrics(now=NOW), {})

    def test_the_client_keeps_the_profile_network_settings(self):
        model = self._model(session_token="TOK", no_ssl_check=True)
        model.proxy_url = "proxy:3128"
        session = MagicMock()
        model.session = session
        session.client.return_value.get_paginator.return_value \
            .paginate.return_value = []
        self.assertEqual(model.bucket_metrics(now=NOW), {})
        kw = session.client.call_args.kwargs
        self.assertEqual(kw["aws_session_token"], "TOK")
        self.assertEqual(kw["region_name"], "eu-west-1")
        self.assertIs(kw["verify"], False)
        self.assertEqual(kw["config"].proxies["https"], "http://proxy:3128")

    def test_it_is_refused_away_from_aws(self):
        model = make_model(bucket="bkt", endpoint_url="http://minio:9000")
        with self.assertRaisesRegex(ValueError, "CloudWatch"):
            model.bucket_metrics()

    def test_another_buckets_region_comes_from_its_binding_or_a_head(self):
        model = self._model()
        model.binding_cache["other"] = ("https://x", "ap-south-1", False)
        self.assertEqual(model._bucket_home_region("other"), "ap-south-1")
        with Stubber(model.client) as stub:
            stub.add_response("head_bucket", {"ResponseMetadata": {
                "HTTPHeaders": {"x-amz-bucket-region": "us-west-2"}}},
                {"Bucket": "third"})
            self.assertEqual(model._bucket_home_region("third"), "us-west-2")


SCHEMA = ["Bucket", "Key", "IsLatest", "IsDeleteMarker", "Size",
          "LastModifiedDate", "ETag", "StorageClass"]


def _report_file(rows):
    out = io.StringIO()
    csv.writer(out, quoting=csv.QUOTE_ALL).writerows(rows)
    return gzip.compress(out.getvalue().encode())


REPORT_ROWS = [
    ("b", "p/a+b.bin", "true", "false", "10", "2026-12-01T00:00:00.000Z",
     "e1", "STANDARD"),
    ("b", "p/a+b.bin", "false", "false", "99", "2026-11-01T00:00:00.000Z",
     "e0", "STANDARD"),
    ("b", "p/gone", "true", "true", "", "2026-12-01T00:00:00.000Z", "", ""),
    ("b", "p/c%2Fd.bin", "true", "false", "10", "2026-12-02T00:00:00.000Z",
     "e1", "GLACIER"),
    ("b", "q/e.bin", "true", "false", "7", "2026-12-02T00:00:00.000Z",
     "e2", "STANDARD"),
]
REPORT = {"config": "daily", "bucket": "reports", "key": "k", "when": NOW,
          "schema": SCHEMA, "files": ["data/1.csv.gz"]}


class ReportSourceTests(unittest.TestCase):

    def test_age(self):
        when = report_source.report_time("1798423200000", "")
        self.assertEqual(when.tzinfo, UTC)
        folder = report_source.report_time("", "x/2026-12-26T01-00Z/manifest.json")
        self.assertEqual(folder, datetime(2026, 12, 26, 1, tzinfo=UTC))
        self.assertIn("2 days old", report_source.age_text(folder, NOW))
        self.assertIn("5 hours old", report_source.age_text(
            NOW - timedelta(hours=5), NOW))
        self.assertIn("unknown", report_source.age_text(None))

    def test_a_configuration_that_cannot_answer_says_why(self):
        def _config(name, **kw):
            raw = {"Id": name, "IsEnabled": True,
                   "Destination": {"S3BucketDestination": {
                       "Bucket": "arn:aws:s3:::reports",
                       "Format": kw.get("fmt", "CSV")}},
                   "OptionalFields": kw.get("fields", ["Size", "ETag"])}
            if "scope" in kw:
                raw["Filter"] = {"Prefix": kw["scope"]}
            return summarize_configuration(raw)
        configs = [_config("ok"), _config("orc", fmt="ORC"),
                   _config("bare", fields=["Size"]),
                   _config("part", scope="logs/")]
        usable, reasons = report_source.usable_configurations(
            configs, "", report_source.DUPLICATE_FIELDS)
        self.assertEqual([c["id"] for c in usable], ["ok"])
        self.assertEqual(len(reasons), 3)
        usable, _r = report_source.usable_configurations(
            configs, "logs/2026/", report_source.USAGE_FIELDS)
        self.assertEqual([c["id"] for c in usable], ["ok", "bare", "part"])

    def test_rows_are_the_current_objects_a_scan_would_yield(self):
        rows = list(report_source.iter_report_rows(
            _report_file(REPORT_ROWS), SCHEMA, "p/"))
        self.assertEqual([r[:4] for r in rows], [
            ("p/a b.bin", 10, "STANDARD", "e1"),
            ("p/c/d.bin", 10, "GLACIER", "e1")])
        self.assertEqual(rows[0][4], datetime(2026, 12, 1, tzinfo=UTC))

    def test_a_survivor_must_still_be_there(self):
        groups = [{"members": [("a", None), ("b", None), ("c", None)]},
                  {"members": [("x", None), ("y", None)]},
                  {"members": [("m", None), ("n", None)]}]
        ok = report_source.LIVE_OK
        safe, dropped = report_source.settle_stale_selection(
            groups, ["b", "c", "x", "m", "n"],
            {"a": ok, "b": ok, "c": report_source.LIVE_CHANGED,
             "x": ok, "y": report_source.LIVE_MISSING, "m": ok})
        self.assertEqual(safe, ["b", "m"])
        self.assertEqual([k for k, _w in dropped], ["c", "x", "n"])

    def _model(self):
        return make_model(bucket="bkt")

    def _config(self, name, bucket="reports"):
        return {"Id": name, "IsEnabled": True, "IncludedObjectVersions": "All",
                "Destination": {"S3BucketDestination": {
                    "Bucket": f"arn:aws:s3:::{bucket}", "Format": "CSV"}},
                "OptionalFields": ["Size", "ETag"],
                "Schedule": {"Frequency": "Daily"}}

    def test_the_newest_report_across_configurations_is_used(self):
        model = self._model()
        manifest = (b'{"sourceBucket":"bkt","fileFormat":"CSV",'
                    b'"fileSchema":"Bucket, Key, Size, ETag",'
                    b'"creationTimestamp":"1798333200000",'
                    b'"files":[{"key":"d/1.csv.gz"}]}')
        with Stubber(model.client) as stub:
            stub.add_response("list_bucket_inventory_configurations", {
                "InventoryConfigurationList": [
                    self._config("a"), self._config("b")],
                "IsTruncated": False}, {"Bucket": "bkt"})
            for name, day in (("a", "2026-12-20"), ("b", "2026-12-27")):
                folder = f"bkt/{name}/{day}T01-00Z/"
                stub.add_response("list_objects_v2", {
                    "CommonPrefixes": [{"Prefix": folder}]},
                    {"Bucket": "reports", "Prefix": f"bkt/{name}/",
                     "Delimiter": "/"})
                stub.add_response("head_object", {}, {
                    "Bucket": "reports", "Key": folder + "manifest.json"})
            stub.add_response("get_object", {"Body": _body(manifest)}, {
                "Bucket": "reports",
                "Key": "bkt/b/2026-12-27T01-00Z/manifest.json"})
            report, reason = model.latest_inventory_report()
            stub.assert_no_pending_responses()
        self.assertEqual((report["config"], reason), ("b", ""))
        self.assertEqual(report["files"], ["d/1.csv.gz"])

    def test_no_configuration_is_a_reason_not_an_error(self):
        model = self._model()
        with Stubber(model.client) as stub:
            stub.add_client_error("list_bucket_inventory_configurations",
                                  "NotImplemented")
            report, reason = model.latest_inventory_report()
        self.assertIsNone(report)
        self.assertIn("No inventory", reason)

    def test_a_report_scan_streams_and_is_not_shared(self):
        model = self._model()
        with Stubber(model.client) as stub:
            stub.add_response("get_object", {
                "Body": _body(_report_file(REPORT_ROWS))},
                {"Bucket": "reports", "Key": "data/1.csv.gz"})
            seen = []
            rows = list(model.inventory_scan(
                REPORT, "", progress_cb=lambda *a: seen.append(a)))
        self.assertEqual(len(rows), 3)
        self.assertEqual(seen, [(3, 27)])
        self.assertIsNone(model._take_shared_scan(
            model._shared_scan_key("bkt"), "", "usage", None))
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(TransferCancelled):
            list(model.inventory_scan(REPORT, cancel_event=cancel))

    def test_recheck_compares_size_and_etag(self):
        model = self._model()
        answers = {"same": {"ContentLength": 5, "ETag": '"e"'},
                   "grown": {"ContentLength": 6, "ETag": '"e"'},
                   "edited": {"ContentLength": 5, "ETag": '"f"'},
                   "gone": _error("404", 404), "denied": _error("403", 403)}

        def _head(Bucket, Key):
            if isinstance(answers[Key], Exception):
                raise answers[Key]
            return answers[Key]
        model._client = types.SimpleNamespace(head_object=_head)
        got = model.recheck_objects({key: (5, "e") for key in answers})
        self.assertEqual(got["same"], report_source.LIVE_OK)
        self.assertEqual(got["grown"], report_source.LIVE_CHANGED)
        self.assertEqual(got["edited"], report_source.LIVE_CHANGED)
        self.assertEqual(got["gone"], report_source.LIVE_MISSING)
        self.assertIn("could not be checked", got["denied"])


MB = 1024 * 1024


class _ReportModel:
    """A model answering for metrics, a report and a live scan."""

    bucket = "bkt"

    profile_endpoint_url = "http://s3.test"

    def __init__(self, figures=None, report=None, aws=True, states=None):
        self.figures = figures
        self.report = report
        self.aws = aws
        self.states = states or {}
        self.scans = []
        self.report_scans = []
        self.rechecked = []
        self.gate = None

    def clone_for_worker(self):
        return self

    def bound_to_bucket(self, _name=""):
        return self

    def is_aws_endpoint(self):
        return self.aws

    def bucket_metrics(self, _name=""):
        if isinstance(self.figures, Exception):
            raise self.figures
        return dict(self.figures or {})

    def latest_inventory_report(self, prefix="", fields=(), cancel_event=None):
        return self.report, "" if self.report else "none"

    @staticmethod
    def report_age(_report):
        return "2026-12-26 (2 days old)"

    def inventory_scan(self, report, prefix="", cancel_event=None,
                       progress_cb=None, log_fn=None):
        self.report_scans.append(prefix)
        when = NOW - timedelta(days=9)
        yield ("p/a", 2 * MB, "STANDARD", "e1", when)
        yield ("p/b", 2 * MB, "STANDARD", "e1", NOW)

    def shared_prefix_scan(self, prefix="", *, consumer, bucket_name=None,
                           stamp=None, cancel_event=None, progress_cb=None,
                           log_fn=None):
        self.scans.append(consumer)
        if self.gate is not None:
            self.gate.wait(5)
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")
        yield ("p/live", 100, "STANDARD", "e9", NOW)

    def recheck_objects(self, expected, cancel_event=None):
        self.rechecked.append(dict(expected))
        return {key: self.states.get(key, report_source.LIVE_OK)
                for key in expected}


class _UsageWindow(UsageMixin, QWidget):
    prefix = ""
    profile = "one"

    def __init__(self, model):
        super().__init__()
        self.data_model = model
        self._closing = False
        self._bucket_usage_dialog = None
        self._bucket_usage_thread = None
        self._bucket_usage_worker = None
        self.btnBucketUsage = QPushButton(self)
        self.logs = []

    def log(self, text):
        self.logs.append(text)

    def _transfer_origin(self):
        return {"profile": self.profile}

    def statusBar(self):
        return types.SimpleNamespace(showMessage=lambda *_a: None)

    def _usage_target_from_selection(self):
        return "bkt", self.prefix


FIGURES = {"total": 3 * MB, "count": 12, "by_class": {"STANDARD": 3 * MB},
           "overhead": 0, "date": datetime(2026, 12, 27, tzinfo=UTC)}


class UsageSourcesTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _run(self, model, prefix=""):
        win = _UsageWindow(model)
        win.prefix = prefix
        self.addCleanup(win.close)
        win.request_bucket_usage()
        self._settle(win)
        self.addCleanup(win._bucket_usage_dialog.close)
        return win, win._bucket_usage_dialog

    def _settle(self, win):
        _pump(self._app, lambda: win._bucket_usage_thread is None)
        self._app.processEvents()

    def test_metrics_answer_without_a_scan_and_carry_their_date(self):
        model = _ReportModel(FIGURES)
        win, dlg = self._run(model)
        self.assertEqual(model.scans, [])
        self.assertIn("3.0 MB", dlg.total_lbl.text())
        self.assertIn("2026-12-27", dlg.source_lbl.text())
        self.assertFalse(dlg.scan_btn.isHidden())
        self.assertTrue(dlg.report_btn.isHidden())
        dlg.scan_btn.click()
        self._settle(win)
        self.assertEqual(model.scans, ["usage"])
        self.assertEqual(dlg.source_lbl.text(), "")
        self.assertIn("100", dlg.total_lbl.text())

    def test_a_profile_switch_ends_the_offer(self):
        model = _ReportModel(FIGURES)
        win, dlg = self._run(model)
        win.profile = "another"
        with patch("ui.window.usage.QMessageBox.information") as told:
            dlg.scan_btn.click()
        told.assert_called_once()
        self.assertEqual(model.scans, [])

    def test_a_report_is_offered_and_used_only_when_asked_for(self):
        model = _ReportModel(FIGURES, REPORT)
        win, dlg = self._run(model)
        self.assertEqual(model.report_scans, [])
        self.assertIn("2 days old", dlg.report_btn.text())
        dlg.report_btn.click()
        self._settle(win)
        self.assertEqual((model.scans, model.report_scans), ([], [""]))
        self.assertIn("4.0 MB", dlg.total_lbl.text())
        self.assertIn("2 days old", dlg.source_lbl.text())

    def test_with_nothing_to_offer_the_scan_starts_by_itself(self):
        model = _ReportModel(_error("AccessDenied"))
        win, dlg = self._run(model)
        _pump(self._app, lambda: model.scans and
              win._bucket_usage_thread is None)
        self.assertEqual(model.scans, ["usage"])
        self.assertTrue(any("AccessDenied" in line for line in win.logs))
        self.assertTrue(win.btnBucketUsage.isEnabled())

    def test_metrics_do_not_answer_for_a_folder(self):
        model = _ReportModel(FIGURES)
        win, _dlg = self._run(model, prefix="p/")
        _pump(self._app, lambda: model.scans and
              win._bucket_usage_thread is None)
        self.assertEqual(model.scans, ["usage"])

    def test_other_servers_are_scanned_at_once(self):
        model = _ReportModel(FIGURES, REPORT, aws=False)
        _win, dlg = self._run(model)
        self.assertEqual(model.scans, ["usage"])
        self.assertTrue(dlg.scan_btn.isHidden())


class ReportFedDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def test_the_size_explorer_drops_its_scan_for_the_report(self):
        model = _ReportModel(report=REPORT)
        model.gate = threading.Event()
        dlg = SizeExplorerDialog(None, types.SimpleNamespace(), model, "")
        self.addCleanup(dlg.close)
        with patch.object(usage_module, "choose_inventory_report",
                          return_value=REPORT):
            threading.Timer(0.1, model.gate.set).start()
            self.assertTrue(dlg.use_report())
        _pump(self._app, lambda: dlg._thread is None)
        self._app.processEvents()
        self.assertEqual(dlg.current_node()["size"], 4 * MB)
        self.assertIn("2 days old", dlg._info.text())

    def _duplicates(self, states=None):
        model = _ReportModel(report=REPORT, states=states)
        mw = types.SimpleNamespace(is_read_only=lambda: False, deleted=[])
        mw.delete_duplicate_keys = lambda keys: mw.deleted.append(list(keys))
        dlg = DuplicateFinderDialog(None, mw, model, "")
        self.addCleanup(dlg.close)
        with patch.object(duplicates_module, "choose_inventory_report",
                          return_value=REPORT):
            self.assertTrue(dlg.scan_report())
        _pump(self._app, lambda: dlg._thread is None)
        self.assertIn("2 days old", dlg._info.text())
        dlg._auto_select("newest")
        self.assertEqual(dlg.selected_keys(), ["p/a"])
        return dlg, mw, model

    def _delete(self, dlg, answer=YES):
        asked = []
        with patch.object(duplicates_module.QMessageBox, "question",
                          side_effect=lambda *a, **k: asked.append(a[2])
                          or answer), \
                patch.object(duplicates_module.QMessageBox, "information",
                             side_effect=lambda *a, **k: asked.append(a[2])):
            dlg._delete_selected()
            _pump(self._app, lambda: dlg._thread is None)
            self._app.processEvents()
        return asked

    def test_deleting_from_a_report_checks_the_group_live_first(self):
        dlg, mw, model = self._duplicates()
        asked = self._delete(dlg)
        self.assertEqual(model.rechecked, [
            {"p/a": (2 * MB, "e1"), "p/b": (2 * MB, "e1")}])
        self.assertIn("delete 1 object(s)", asked[0])
        self.assertEqual(mw.deleted, [["p/a"]])

    def test_a_vanished_survivor_stops_the_delete(self):
        dlg, mw, _model = self._duplicates(
            {"p/b": report_source.LIVE_MISSING})
        asked = self._delete(dlg)
        self.assertEqual(mw.deleted, [])
        self.assertIn("Nothing to delete", asked[0])


def _rule(**kw):
    rule = {"ID": "r", "Status": "Enabled", "Filter": {"Prefix": "logs/"}}
    rule.update(kw)
    return rule


def _version(days, size=10, latest=False, marker=False, storage="STANDARD"):
    return {"size": size, "storage_class": storage,
            "last_modified": _days_ago(days), "is_latest": latest,
            "is_delete_marker": marker}


class LifecyclePreviewCoreTests(unittest.TestCase):

    def test_age_is_rounded_up_to_midnight(self):
        self.assertEqual(due_at(datetime(2026, 1, 1, 10, tzinfo=UTC), 3),
                         datetime(2026, 1, 5, tzinfo=UTC))
        self.assertEqual(due_at(datetime(2026, 1, 1, tzinfo=UTC), 3),
                         datetime(2026, 1, 4, tzinfo=UTC))

    def test_expiration_by_age_and_prefix(self):
        preview = LifecyclePreview(_rule(Expiration={"Days": 30}), now=NOW)
        preview.add_current("logs/a/1", 5, "STANDARD", _days_ago(40))
        preview.add_current("logs/2", 7, "STANDARD", _days_ago(29, 13))
        preview.add_current("other/3", 9, "STANDARD", _days_ago(400))
        action = preview.actions["Delete objects"]
        self.assertEqual((action["now"], action["now_bytes"]), (1, 5))
        self.assertEqual((action["later"], action["next"]),
                         (1, datetime(2026, 12, 30, tzinfo=UTC)))
        self.assertEqual(preview.top_prefixes(), [("a/", 1, 5)])
        self.assertEqual((preview.matched, preview.seen), (2, 3))

    def test_transitions_only_go_colder_and_deletion_wins(self):
        preview = LifecyclePreview(_rule(
            Transitions=[{"Days": 30, "StorageClass": "STANDARD_IA"},
                         {"Days": 90, "StorageClass": "GLACIER"}],
            Expiration={"Days": 365}), now=NOW)
        preview.add_current("logs/1", MB, "STANDARD", _days_ago(100))
        preview.add_current("logs/2", MB, "DEEP_ARCHIVE", _days_ago(100))
        preview.add_current("logs/3", MB, "STANDARD_IA", _days_ago(40))
        preview.add_current("logs/4", MB, "STANDARD", _days_ago(400))
        self.assertEqual(preview.actions["Move to GLACIER"]["now"], 1)
        self.assertEqual(preview.actions["Move to GLACIER"]["later"], 1)
        self.assertEqual(preview.actions["Move to STANDARD_IA"]["now"], 0)
        self.assertEqual(preview.actions["Delete objects"]["now"], 1)

    def test_small_objects_follow_the_buckets_minimum(self):
        rule = _rule(Transitions=[{"Days": 1, "StorageClass": "GLACIER"}])
        for minimum, moved in ((ALL_CLASSES_MINIMUM, 0), (VARIES_MINIMUM, 1),
                               ("", 1)):
            with self.subTest(minimum=minimum):
                preview = LifecyclePreview(rule, now=NOW, minimum=minimum)
                preview.add_current("logs/1", 10, "STANDARD", _days_ago(9))
                self.assertEqual(
                    preview.actions["Move to GLACIER"]["now"], moved)
                self.assertEqual(preview.too_small, 1 - moved)

    def test_old_versions_age_from_their_replacement(self):
        preview = LifecyclePreview(_rule(NoncurrentVersionExpiration={
            "NoncurrentDays": 30, "NewerNoncurrentVersions": 1}), now=NOW)
        preview.add_versions("logs/k", [
            _version(50, latest=True),
            _version(60, size=1),      # replaced 50 days ago, but kept
            _version(70, size=2),      # replaced 60 days ago
            _version(400, size=4)])
        preview.add_versions("logs/fresh", [
            _version(1, latest=True), _version(300), _version(400, size=8)])
        action = preview.actions["Delete old versions"]
        self.assertEqual((action["now"], action["now_bytes"]), (3, 14))

    def test_expired_markers_and_uploads(self):
        preview = LifecyclePreview(_rule(
            Expiration={"ExpiredObjectDeleteMarker": True},
            AbortIncompleteMultipartUpload={"DaysAfterInitiation": 7}),
            now=NOW)
        preview.add_versions("logs/m", [_version(1, latest=True, marker=True)])
        preview.add_versions("logs/n", [_version(1, latest=True, marker=True),
                                        _version(2)])
        preview.add_upload("logs/u", _days_ago(20))
        preview.add_upload("logs/v", _days_ago(2))
        self.assertEqual(
            preview.actions["Remove expired delete markers"]["now"], 1)
        self.assertEqual(preview.actions["Abort incomplete uploads"]["now"], 1)

    def test_it_says_what_it_cannot_evaluate(self):
        rule = _rule(Status="Disabled", Expiration={"Days": 1}, Filter={
            "And": {"Prefix": "logs/", "Tags": [{"Key": "a", "Value": "b"}]}})
        preview = LifecyclePreview(rule, now=NOW)
        preview.versioning = "Enabled"
        text = " ".join(preview.caveats())
        for word in ("tag", "disabled", "versioned", "Object Lock"):
            self.assertIn(word, text)


class LifecyclePreviewModelTests(unittest.TestCase):

    def _version(self, key, vid, days, latest=False):
        return {"Key": key, "VersionId": vid, "Size": 3, "IsLatest": latest,
                "LastModified": _days_ago(days), "StorageClass": "STANDARD"}

    def test_a_history_split_over_pages_is_one_group(self):
        model = make_model(bucket="bkt")
        with Stubber(model.client) as stub:
            stub.add_response("list_object_versions", {
                "IsTruncated": True, "NextKeyMarker": "logs/b",
                "NextVersionIdMarker": "2", "Versions": [
                    self._version("logs/a", "1", 5, True),
                    self._version("logs/b", "2", 5, True)]},
                {"Bucket": "bkt", "Prefix": "logs/"})
            stub.add_response("list_object_versions", {
                "IsTruncated": False,
                "Versions": [self._version("logs/b", "3", 50)],
                "DeleteMarkers": [{"Key": "logs/b", "VersionId": "4",
                                   "IsLatest": False,
                                   "LastModified": _days_ago(20)}]},
                {"Bucket": "bkt", "Prefix": "logs/", "KeyMarker": "logs/b",
                 "VersionIdMarker": "2"})
            groups = dict(model.scan_version_groups("logs/"))
        self.assertEqual(len(groups["logs/a"]), 1)
        self.assertEqual([r["is_delete_marker"] for r in groups["logs/b"]],
                         [False, True, False])

    def test_no_version_api_still_counts_the_current_objects(self):
        model = make_model(bucket="bkt", endpoint_url="http://minio:9000",
                           use_path=True)
        with Stubber(model.client) as stub:
            stub.add_response("get_bucket_versioning", {}, {"Bucket": "bkt"})
            stub.add_client_error("list_object_versions", "NotImplemented")
            stub.add_response("list_objects_v2", {"Contents": [
                {"Key": "logs/a", "Size": 4, "LastModified": _days_ago(90)}]},
                {"Bucket": "bkt", "Prefix": "logs/"})
            preview = model.preview_lifecycle_rule(_rule(
                Expiration={"Days": 30},
                NoncurrentVersionExpiration={"NoncurrentDays": 1}), now=NOW)
        self.assertEqual(preview.actions["Delete objects"]["now"], 1)
        self.assertIn("NotImplemented", preview.caveats()[0])

    def test_the_default_minimum_is_read_for_transitions(self):
        model = make_model(bucket="bkt")
        with Stubber(model.client) as stub:
            stub.add_client_error("get_bucket_lifecycle_configuration",
                                  "NoSuchLifecycleConfiguration")
            stub.add_response("get_bucket_versioning", {}, {"Bucket": "bkt"})
            stub.add_response("list_objects_v2", {"Contents": [
                {"Key": "logs/a", "Size": 4, "LastModified": _days_ago(90)}]},
                {"Bucket": "bkt", "Prefix": "logs/"})
            preview = model.preview_lifecycle_rule(_rule(Transitions=[
                {"Days": 1, "StorageClass": "GLACIER"}]), now=NOW)
        self.assertEqual(preview.too_small, 1)


class LifecyclePreviewDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _model(self, run):
        model = types.SimpleNamespace(bucket="bkt", preview_lifecycle_rule=run)
        model.clone_for_worker = lambda: model
        return model

    def test_figures_and_caveats_are_shown(self):
        def _run(rule, cancel_event=None, progress_cb=None):
            preview = LifecyclePreview(rule, now=NOW)
            preview.add_current("logs/<x>/1", MB, "STANDARD", _days_ago(90))
            progress_cb(preview)
            return preview
        dlg = LifecyclePreviewDialog(
            None, self._model(_run), _rule(Expiration={"Days": 30}))
        self.addCleanup(dlg.close)
        _pump(self._app, lambda: dlg._thread is None)
        self.assertIn("1 (1.0 MB) at the next run", dlg.figures.text())
        self.assertIn("&lt;x&gt;", dlg.figures.text())
        self.assertIn("Object Lock", dlg.caveats.text())

    def test_stopping_keeps_the_partial_count_and_says_so(self):
        started = threading.Event()

        def _run(rule, cancel_event=None, progress_cb=None):
            progress_cb(LifecyclePreview(rule, now=NOW))
            started.set()
            cancel_event.wait(5)
            raise TransferCancelled("cancelled")
        dlg = LifecyclePreviewDialog(
            None, self._model(_run), _rule(Expiration={"Days": 30}))
        self.addCleanup(dlg.close)
        _pump(self._app, started.is_set)
        self._app.processEvents()
        dlg.stop()
        _pump(self._app, lambda: dlg._thread is None)
        self.assertIn("only the part", dlg.status.text())
        self.assertIn("Delete objects", dlg.figures.text())

    def test_the_rule_editor_previews_the_form(self):
        dlg = settings_module.LifecycleRuleDialog(
            None, _rule(Expiration={"Days": 30}), model=MagicMock())
        dlg._expire_days.setValue(5)
        with patch.object(settings_module, "LifecyclePreviewDialog") as shown:
            self.assertTrue(dlg.preview())
        self.assertEqual(shown.call_args.args[2]["Expiration"], {"Days": 5})
        plain = settings_module.LifecycleRuleDialog(None)
        self.assertTrue(plain._btn_preview.isHidden())

    def test_an_empty_preview_renders(self):
        self.assertIn("no action", preview_html(LifecyclePreview({}, now=NOW)))


class StorageRulesModelTests(unittest.TestCase):

    def test_ownership_round_trip(self):
        model = make_model(bucket="bkt")
        with Stubber(model.client) as stub:
            stub.add_response("get_bucket_ownership_controls", {
                "OwnershipControls": {"Rules": [
                    {"ObjectOwnership": "ObjectWriter"}]}}, {"Bucket": "bkt"})
            stub.add_client_error("get_bucket_ownership_controls",
                                  "OwnershipControlsNotFoundError")
            stub.add_client_error("get_bucket_ownership_controls",
                                  "NotImplemented")
            stub.add_response("put_bucket_ownership_controls", {}, {
                "Bucket": "bkt", "OwnershipControls": {"Rules": [
                    {"ObjectOwnership": "BucketOwnerEnforced"}]}})
            stub.add_client_error("put_bucket_ownership_controls",
                                  "InvalidBucketAclWithObjectOwnership")
            self.assertEqual(model.get_object_ownership(), "ObjectWriter")
            self.assertEqual(model.get_object_ownership(), "")
            with self.assertRaises(ClientError):
                model.get_object_ownership()
            model.put_object_ownership("BucketOwnerEnforced")
            with self.assertRaisesRegex(ValueError, "own ACL"):
                model.put_object_ownership("BucketOwnerEnforced")
        with self.assertRaises(ValueError):
            model.put_object_ownership("Nobody")

    def test_tiering_requests(self):
        model = make_model(bucket="bkt")
        config = tiering.build_tiering("old", prefix="a/", archive_days=90)
        with Stubber(model.client) as stub:
            stub.add_response(
                "list_bucket_intelligent_tiering_configurations",
                {"IsTruncated": True, "NextContinuationToken": "t",
                 "IntelligentTieringConfigurationList": [config]},
                {"Bucket": "bkt"})
            stub.add_response(
                "list_bucket_intelligent_tiering_configurations",
                {"IsTruncated": False}, {"Bucket": "bkt",
                                         "ContinuationToken": "t"})
            stub.add_response(
                "put_bucket_intelligent_tiering_configuration", {},
                {"Bucket": "bkt", "Id": "old",
                 "IntelligentTieringConfiguration": config})
            stub.add_response(
                "delete_bucket_intelligent_tiering_configuration", {},
                {"Bucket": "bkt", "Id": "old"})
            self.assertEqual(model.list_tiering_configurations(), [config])
            model.put_tiering_configuration(config)
            model.delete_tiering_configuration("old")
            stub.assert_no_pending_responses()

    def test_read_only_and_other_servers_are_refused(self):
        model = make_model(bucket="bkt")
        model.read_only = True
        for call in (lambda: model.put_object_ownership("ObjectWriter"),
                     lambda: model.put_tiering_configuration({"Id": "x"}),
                     lambda: model.delete_tiering_configuration("x")):
            with self.assertRaises(ReadOnlyError):
                call()
        other = make_model(bucket="bkt", endpoint_url="http://minio:9000")
        with self.assertRaisesRegex(ValueError, "AWS"):
            other.list_tiering_configurations()


class TieringCoreTests(unittest.TestCase):

    def test_limits(self):
        for kw in ({"archive_days": 89}, {"deep_days": 179},
                   {"deep_days": 731}, {},
                   {"archive_days": 200, "deep_days": 200}):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                tiering.build_tiering("x", **kw)
        with self.assertRaises(ValueError):
            tiering.build_tiering("a b", archive_days=90)
        got = tiering.build_tiering("x", archive_days=90, deep_days=180,
                                    base={"Id": "x", "Future": 1})
        self.assertNotIn("Filter", got)
        self.assertEqual(got["Future"], 1)
        self.assertEqual(tiering.tiering_problem(got), "")

    def test_tag_filters_are_not_representable(self):
        for node in ({"Tag": {"Key": "a", "Value": "b"}},
                     {"And": {"Prefix": "p/", "Tags": [
                         {"Key": "a", "Value": "b"}]}}):
            config = {"Id": "x", "Filter": node, "Tierings": [
                {"Days": 90, "AccessTier": tiering.ARCHIVE}]}
            self.assertIn("tag", tiering.tiering_problem(config))
            self.assertIn("tagged a=b", tiering.summarize_tiering(config))

    def test_archive_status(self):
        self.assertIn("Deep Archive", tiering.describe_archive_status(
            {"ArchiveStatus": "DEEP_ARCHIVE_ACCESS"}))
        self.assertIn("Not archived", tiering.describe_archive_status(
            {"StorageClass": "INTELLIGENT_TIERING"}))
        self.assertEqual(tiering.describe_archive_status({}), "")

    def test_properties_show_the_tier(self):
        _ensure_qapp()
        model = MagicMock()
        model.parse_restore_status.return_value = ""
        model.direct_object_url.return_value = ""
        with patch.object(PropertiesWindow, "_start_head"):
            dlg = PropertiesWindow(None, settings=(model, "k"))
        self.addCleanup(dlg.close)
        dlg._show_head({"StorageClass": "INTELLIGENT_TIERING",
                        "ArchiveStatus": "ARCHIVE_ACCESS",
                        "ContentLength": 1})
        self.assertIn("Archive Access", dlg.archiveTier.text())


class _SettingsModel:
    bucket = "bkt"
    current_folder = ""

    def __init__(self, ownership="ObjectWriter", configs=()):
        self.ownership = ownership
        self.configs = list(configs)
        self.written = []

    def clone_for_worker(self):
        return self

    def get_object_ownership(self):
        if isinstance(self.ownership, Exception):
            raise self.ownership
        return self.ownership

    def put_object_ownership(self, mode, log_fn=None):
        self.written.append(mode)
        self.ownership = mode

    def list_tiering_configurations(self):
        return list(self.configs)

    def put_tiering_configuration(self, config, log_fn=None):
        self.written.append(config)

    def delete_tiering_configuration(self, name, log_fn=None):
        self.written.append(("delete", name))


class SettingsDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def setUp(self):
        for module in (settings_module, tiering_module):
            patcher = patch.object(module, "run_with_progress", _inline)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _window(self, read_only=False):
        window = MagicMock()
        window.is_read_only.return_value = read_only
        return window

    def _dialog(self, model, read_only=False):
        # Every document this model has no getter for reads as an error,
        # which is what the guard is about.
        dlg = settings_module.BucketSettingsDialog(
            None, self._window(read_only), model)
        self.addCleanup(dlg.close)
        return dlg

    def _save(self, dlg, answer):
        asked = []
        with patch.object(settings_module.QMessageBox, "question",
                          side_effect=lambda *a, **k: asked.append(a[2])
                          or answer):
            done = dlg.save_object_ownership()
        return done, asked

    def test_enforcing_ownership_spells_out_the_consequence(self):
        model = _SettingsModel()
        dlg = self._dialog(model)
        self.assertEqual(self._save(dlg, YES), (False, []))    # unchanged
        dlg._ownership.setCurrentIndex(
            dlg._ownership.findData("BucketOwnerEnforced"))
        done, asked = self._save(dlg, NO)
        self.assertFalse(done)
        self.assertIn("ACLs are DISABLED", asked[0])
        self.assertEqual(model.written, [])
        self.assertTrue(self._save(dlg, YES)[0])
        self.assertEqual(model.written, ["BucketOwnerEnforced"])
        dlg._ownership.setCurrentIndex(
            dlg._ownership.findData("ObjectWriter"))
        self.assertIn("take effect again", self._save(dlg, NO)[1][0])

    def test_unread_or_unknown_ownership_is_not_writable(self):
        for value in (_error("AccessDenied"), "SomethingNew"):
            with self.subTest(value=value):
                dlg = self._dialog(_SettingsModel(value))
                self.assertFalse(dlg._btn_ownership_save.isEnabled())
                self.assertFalse(dlg.save_object_ownership())
        dlg = self._dialog(_SettingsModel(""))
        self.assertTrue(dlg._btn_ownership_save.isEnabled())
        self.assertIn("Not set", dlg._ownership_status.text())
        dlg = self._dialog(_SettingsModel(), read_only=True)
        self.assertFalse(dlg._btn_ownership_save.isEnabled())

    TAGGED = {"Id": "tagged", "Status": "Enabled", "Filter": {
        "Tag": {"Key": "a", "Value": "b"}}, "Tierings": [
            {"Days": 90, "AccessTier": "ARCHIVE_ACCESS"}]}

    def _tab(self, configs, writable=True):
        model = _SettingsModel(configs=configs)
        reloads = []
        tab = TieringTab(self._window(), model, writable,
                         lambda: reloads.append(1))
        self.addCleanup(tab.deleteLater)
        return tab, model, reloads

    def test_the_tab_is_locked_until_read(self):
        tab, _model, _r = self._tab([])
        self.assertFalse(tab.add_btn.isEnabled())
        self.assertFalse(tab.add())
        tab.apply([], "denied")
        self.assertFalse(tab.add_btn.isEnabled())
        tab.apply([])
        self.assertTrue(tab.add_btn.isEnabled())

    def test_a_tag_filter_can_be_removed_but_not_edited(self):
        tab, model, reloads = self._tab([self.TAGGED])
        tab.apply([self.TAGGED])
        tab.list.setCurrentRow(0)
        with patch.object(tiering_module.QMessageBox, "information") as told:
            self.assertFalse(tab.edit())
        self.assertIn("tag", told.call_args.args[2])
        with patch.object(tiering_module.QMessageBox, "question",
                          return_value=YES):
            self.assertTrue(tab.remove())
        self.assertEqual(model.written, [("delete", "tagged")])
        self.assertEqual(reloads, [1])

    def test_the_editor_refuses_a_name_already_taken(self):
        dlg = TieringDialog(None, taken=["old"])
        self.addCleanup(dlg.close)
        dlg.name.setText("old")
        dlg.archive.setChecked(True)
        with self.assertRaisesRegex(ValueError, "already"):
            dlg.config()
        dlg.name.setText("new")
        self.assertEqual(dlg.config()["Tierings"], [
            {"Days": 90, "AccessTier": "ARCHIVE_ACCESS"}])


LINE = (
    'owner bkt [{when}] 192.0.2.3 {who} REQ1 REST.GET.OBJECT {key} '
    '"GET /bkt/x HTTP/1.1" {status} {error} 113 2000 7 5 "-" '
    '"{agent}" - hostid= SigV4 CIPHER AuthHeader bkt.s3.amazonaws.com '
    'TLSv1.3 - Yes us-east-1 brand-new')


def _line(when="27/Dec/2026:10:00:00 +0000", who="arn:me", key="a%20b.txt",
          status="200", error="-", agent="curl"):
    return LINE.format(when=when, who=who, key=key, status=status,
                       error=error, agent=agent)


class AccessLogCoreTests(unittest.TestCase):

    def test_a_record(self):
        record = access_log.parse_line(_line(agent='we"ird agent'))
        self.assertEqual(record["key"], "a b.txt")
        self.assertEqual(record["time"],
                         datetime(2026, 12, 27, 10, tzinfo=UTC))
        self.assertEqual((record["bytes"], record["error"]), (113, ""))
        self.assertEqual(record["user_agent"], 'we"ird agent')
        self.assertEqual(record["request_uri"], "GET /bkt/x HTTP/1.1")
        self.assertEqual(record["tls"], "TLSv1.3")
        self.assertEqual(record["access_point"], "")
        self.assertEqual(record["extra"], ["us-east-1", "brand-new"])

    def test_older_lines_have_fewer_fields_and_junk_is_counted(self):
        short = _line().split(" hostid=")[0]
        records, bad = access_log.parse_log(short + "\nnot a record\n\n")
        self.assertEqual((len(records), bad), (1, 1))
        self.assertEqual(records[0]["tls"], "")

    def test_target_layouts(self):
        def _target(fmt=None):
            enabled = {"TargetBucket": "logs", "TargetPrefix": "p/"}
            if fmt is not None:
                enabled["TargetObjectKeyFormat"] = fmt
            return access_log.summarize_target(
                {"LoggingEnabled": enabled})["layout"]
        self.assertEqual(_target(), access_log.SIMPLE)
        self.assertEqual(_target({"SimplePrefix": {}}), access_log.SIMPLE)
        self.assertEqual(_target({"PartitionedPrefix": {}}),
                         access_log.PARTITIONED_DELIVERY)
        self.assertEqual(_target({"PartitionedPrefix": {
            "PartitionDateSource": "EventTime"}}),
            access_log.PARTITIONED_EVENT)
        self.assertEqual(access_log.summarize_target({}), {})

    def test_the_search_starts_at_the_window(self):
        start = datetime(2026, 12, 26, 23, tzinfo=UTC)
        end = datetime(2026, 12, 27, 1, tzinfo=UTC)
        self.assertEqual(
            access_log.search_plan(access_log.SIMPLE, "l-", start, end),
            [("l-", "l-2026-12-26-23-00-00")])
        self.assertEqual(
            access_log.search_plan(
                access_log.PARTITIONED_EVENT, "r/", start, end),
            [("r/2026/12/26/", "r/2026/12/26/2026-12-26-00-00-00"),
             ("r/2026/12/27/", "")])

    def test_filters_and_summary(self):
        records = [access_log.parse_line(line) for line in (
            _line(), _line(who="-", status="403", error="AccessDenied"),
            _line(key="z.txt", status="500"))]
        self.assertEqual(len(access_log.filter_records(records, "get b.txt")), 2)
        self.assertEqual(
            len(access_log.filter_records(records, status="45")), 2)
        self.assertEqual(
            len(access_log.filter_records(records, "accessdenied",
                                          status="4")), 1)
        totals = access_log.summarize_records(records)
        self.assertEqual((totals["requests"], totals["errors"],
                          totals["bytes"]), (3, 2, 339))

    def test_the_export_holds_no_formula(self):
        record = access_log.parse_line(_line(
            key="%3DHYPERLINK(1)", agent="@SUM(A1)"))
        rows = list(csv.DictReader(io.StringIO(
            access_log.records_csv([record]))))
        self.assertEqual(rows[0]["key"], "'=HYPERLINK(1)")
        self.assertEqual(rows[0]["user_agent"], "'@SUM(A1)")
        self.assertEqual(rows[0]["time"], "2026-12-27T10:00:00Z")


START = datetime(2026, 12, 27, 9, tzinfo=UTC)
END = datetime(2026, 12, 27, 11, tzinfo=UTC)


class AccessLogModelTests(unittest.TestCase):

    def _model(self):
        return make_model(bucket="bkt")

    def test_a_flat_layout(self):
        model = self._model()
        names = ["l/2026-12-27-10-30-00-AAAA", "l/2026-12-27-12-00-00-BBBB",
                 "l/2026-12-27-23-00-00-CCCC"]
        with Stubber(model.client) as stub:
            stub.add_response("get_bucket_logging", {"LoggingEnabled": {
                "TargetBucket": "logs", "TargetPrefix": "l/"}},
                {"Bucket": "bkt"})
            stub.add_response("list_objects_v2", {"Contents": [
                {"Key": name, "Size": 10} for name in names]},
                {"Bucket": "logs", "Prefix": "l/",
                 "StartAfter": "l/2026-12-27-09-00-00"})
            bodies = {
                names[1]: _line() + "\n" + _line().replace(
                    " bkt ", " other ", 1) + "\n",
                names[0]: _line(when="27/Dec/2026:08:00:00 +0000") + "\nbad\n"}
            for name in (names[1], names[0]):
                stub.add_response("get_object", {
                    "Body": _body(bodies[name].encode())},
                    {"Bucket": "logs", "Key": name})
            model.ACCESS_LOG_WORKERS = 1
            got = model.read_access_logs(START, END)
            stub.assert_no_pending_responses()
        self.assertEqual((got["files_found"], got["files_read"]), (2, 2))
        self.assertEqual(len(got["records"]), 1)
        self.assertEqual((got["unreadable"], got["limits"]), (1, []))

    def test_a_partitioned_layout_finds_its_own_folder(self):
        model = self._model()
        target = {"bucket": "logs", "prefix": "l/",
                  "layout": access_log.PARTITIONED_DELIVERY}
        root = "l/111122223333/us-east-1/bkt/"
        with Stubber(model.client) as stub:
            stub.add_response("list_objects_v2", {"CommonPrefixes": [
                {"Prefix": "l/111122223333/"}, {"Prefix": "l/junk/"}]},
                {"Bucket": "logs", "Prefix": "l/", "Delimiter": "/"})
            stub.add_response("list_objects_v2", {"CommonPrefixes": [
                {"Prefix": "l/111122223333/us-east-1/"}]},
                {"Bucket": "logs", "Prefix": "l/111122223333/",
                 "Delimiter": "/"})
            stub.add_response("list_objects_v2", {"Contents": [
                {"Key": root + "2026/12/27/2026-12-27-10-00-00-AA",
                 "Size": 1}]},
                {"Bucket": "logs", "Prefix": root + "2026/12/27/",
                 "StartAfter": root + "2026/12/27/2026-12-27-09-00-00"})
            got = model.find_access_logs(target, START, END)
        self.assertEqual(len(got["files"]), 1)

    def test_the_caps_are_stated_and_a_bad_file_is_reported(self):
        model = self._model()
        target = {"bucket": "logs", "prefix": "", "layout": access_log.SIMPLE}
        files = [(f"2026-12-27-10-0{n}-00-AA", 10) for n in range(5)]
        model.find_access_logs = lambda *_a: {
            "files": files, "listing_capped": True}
        read = []

        def _get(Bucket, Key):
            read.append(Key)
            if Key.startswith("2026-12-27-10-04"):
                raise _error("AccessDenied")
            return {"Body": _body(_line().encode())}
        model._client = types.SimpleNamespace(get_object=_get)
        model.ACCESS_LOG_MAX_FILES = 3
        got = model.read_access_logs(START, END, target=target)
        self.assertEqual(sorted(read), sorted(k for k, _s in files[2:]))
        self.assertEqual(len(got["limits"]), 2)
        self.assertEqual(len(got["failed"]), 1)
        self.assertEqual(got["files_read"], 2)
        model.ACCESS_LOG_MAX_BYTES = 25
        got = model.read_access_logs(START, END, target=target)
        self.assertIn("newest 2 of 5", got["limits"][1])

    def test_logging_off_and_cancelled(self):
        model = self._model()
        with Stubber(model.client) as stub:
            stub.add_response("get_bucket_logging", {}, {"Bucket": "bkt"})
            with self.assertRaisesRegex(ValueError, "off"):
                model.read_access_logs(START, END)
        cancel = threading.Event()
        cancel.set()
        model.find_access_logs = lambda *_a: {
            "files": [("2026-12-27-10-00-00-AA", 1)] * 2,
            "listing_capped": False}
        with self.assertRaises(TransferCancelled):
            model.read_access_logs(
                START, END, target={"bucket": "logs"}, cancel_event=cancel)


class AccessLogDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, records=(), error=None):
        def _read(start, end, cancel_event=None, progress_cb=None):
            self.window = (start, end)
            if error is not None:
                raise error
            progress_cb(1, 1)
            return {"target": {"bucket": "logs", "prefix": "l/",
                               "layout": access_log.SIMPLE},
                    "records": list(records), "files_found": 2,
                    "files_read": 1, "bytes_read": 10, "unreadable": 1,
                    "failed": [("k", "denied")], "limits": ["Capped."]}
        model = types.SimpleNamespace(bucket="bkt", read_access_logs=_read)
        model.clone_for_worker = lambda: model
        dlg = AccessLogDialog(None, model)
        self.addCleanup(dlg.close)
        dlg.load()
        _pump(self._app, lambda: dlg._thread is None)
        self._app.processEvents()
        return dlg

    def test_load_filter_sort_and_export(self):
        dlg = self._dialog([access_log.parse_line(line) for line in (
            _line(when="27/Dec/2026:10:00:00 +0000"),
            _line(when="27/Dec/2026:11:00:00 +0000", who="-", status="403"))])
        self.assertEqual(self.window[1] - self.window[0], timedelta(hours=24))
        for text in ("Capped.", "could not be read", "not log records"):
            self.assertIn(text, dlg.status.text())
        table = dlg.table_model
        self.assertEqual(table.rowCount(), 2)
        self.assertEqual(table.data(table.index(0, 0)), "2026-12-27 11:00:00")
        self.assertEqual(table.data(table.index(0, 1)), "(anonymous)")
        table.sort(0, Qt.SortOrder.AscendingOrder)
        self.assertEqual(table.data(table.index(0, 0)), "2026-12-27 10:00:00")
        dlg.status_choice.setCurrentIndex(1)
        self.assertEqual(table.rowCount(), 1)
        self.assertIn("1 of 2 request(s)", dlg.summary.text())
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "out.csv")
            with patch.object(access_logs_module.QFileDialog,
                              "getSaveFileName", return_value=(path, "")):
                self.assertTrue(dlg.export_csv())
            with open(path, encoding="utf-8", newline="") as handle:
                self.assertEqual(len(list(csv.reader(handle))), 2)

    def test_a_failure_is_readable(self):
        dlg = self._dialog(error=ValueError("logging is off"))
        self.assertIn("logging is off", dlg.status.text())
        self.assertTrue(dlg.load_btn.isEnabled())
        self.assertFalse(dlg.export_btn.isEnabled())

    def test_a_custom_window_is_utc(self):
        dlg = self._dialog()
        dlg.window_choice.setCurrentIndex(dlg.window_choice.count() - 1)
        self.assertTrue(dlg.start.isEnabled())
        dlg.start.setDateTime(dlg.start.dateTime().addDays(-3))
        start, end = dlg.time_window()
        self.assertEqual(start.tzinfo, UTC)
        self.assertEqual((end - start).days, 4)


if __name__ == "__main__":
    unittest.main()
