"""Bulk edits and what surrounds them.

S3 Batch Operations offered for very large selections, the versions
browser, metadata, ACLs, holds and retention over a selection, and filters on
plain uploads and downloads.
"""

import boto3
import botocore.exceptions
import json
import os
import shutil
import tempfile
import threading
import types
import unittest
from botocore.validate import ParamValidator
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from PyQt6.QtCore import QItemSelectionModel, QSettings
from PyQt6.QtWidgets import QDialog, QMessageBox

import main_window
from core.batch_offer import (
    BATCH_OFFER_THRESHOLD, job_fee, offer_text, prefix_is_expressible,
    restore_preset, storage_class_preset, tags_preset,
)
from core.bulk_edit import apply_metadata_edit, is_noop, metadata_edit
from core.entries import Item
from core.job_footprint import job_footprint
from core.object_versions import (
    plan_restore, purge_job, purge_summary, sort_versions, version_file_name,
)
from core.queue_state import parse_pending, restore_rows, serialize_pending
from core.transfer_filter import (
    TransferFilter, build_filter, parse_age, parse_rule_lines, parse_size,
)
from model import FSObjectType, Model
from s3.bulk import BulkUnsupported
from tests.support import (
    PROJECT_ROOT, _ensure_qapp, _pump, _StubModel, make_main_window,
    make_model,
)
from ui.dialogs.batch import BatchJobDialog
from ui.dialogs.bulk_edit import (
    BulkAclDialog, BulkLegalHoldDialog, BulkMetadataDialog,
    BulkRetentionDialog,
)
from ui.dialogs.transfer_filter import TransferFilterDialog
from ui.dialogs.typed_confirm import TypedConfirmDialog
from ui.dialogs.version_browser import SHOW_DELETED
from ui.window.version_browser import purge_text
from workers.transfer import Worker


def _error(code, message="refused", status=400, operation="Op"):
    return botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": message},
         "ResponseMetadata": {"HTTPStatusCode": status}}, operation)


def _at(day, hour=12):
    return datetime(2026, 1, day, hour, tzinfo=timezone.utc)


_SERVICE = boto3.client(
    "s3", region_name="us-east-1", aws_access_key_id="AK",
    aws_secret_access_key="SK").meta.service_model


class _CheckedClient:
    """Answers from *handlers*, after checking the parameters of every call
    against botocore's own model -- a misspelt one fails here as it would in
    the SDK."""

    def __init__(self, **handlers):
        self.handlers = handlers
        self.calls = []
        self._lock = threading.Lock()

    def _call(self, name, kwargs):
        operation = "".join(part.capitalize() for part in name.split("_"))
        shape = _SERVICE.operation_model(operation).input_shape
        # botocore serialises a CopySource dict before it validates.
        checked = {k: "source" if k == "CopySource" else v
                   for k, v in kwargs.items()}
        report = ParamValidator().validate(checked, shape)
        if report.has_errors():
            raise AssertionError(f"{operation}: {report.generate_report()}")
        with self._lock:
            self.calls.append((name, kwargs))
        handler = self.handlers.get(name)
        if isinstance(handler, Exception):
            raise handler
        return handler(kwargs) if callable(handler) else (handler or {})

    def get_paginator(self, name):
        def paginate(**kwargs):
            yield self._call(name, kwargs)
        return types.SimpleNamespace(paginate=paginate)

    def __getattr__(self, name):
        if name.startswith("_") or name == "meta":
            raise AttributeError(name)
        return lambda **kwargs: self._call(name, kwargs)

    def of(self, name):
        return [kwargs for n, kwargs in self.calls if n == name]


def _model(client, **attrs):
    model = make_model(bucket="bkt")
    model._client = client
    for name, value in attrs.items():
        setattr(model, name, value)
    return model


def _run(worker, method):
    """Run one job on this thread; returns what it signalled."""
    seen = types.SimpleNamespace(log=[], errors=[], done=[], finished=[])
    worker.progress.connect(seen.log.append)
    worker.error.connect(seen.errors.append)
    worker.item_done.connect(seen.done.append)
    worker.finished.connect(seen.finished.append)
    getattr(worker, method)()
    return seen


def _row(key, version, day=1, latest=False, marker=False, size=10,
         storage_class="STANDARD"):
    return {"key": key, "version_id": version, "last_modified": _at(day),
            "size": 0 if marker else size, "is_latest": latest,
            "is_delete_marker": marker, "etag": "",
            "storage_class": "" if marker else storage_class}


class TransferFilterTests(unittest.TestCase):

    def test_the_last_matching_rule_decides(self):
        rules = parse_rule_lines("- *\n+ *.jpg\n# note\n\n- draft/")
        self.assertEqual(rules, [("exclude", "*"), ("include", "*.jpg"),
                                 ("exclude", "draft/")])
        excluded = build_filter(rules)
        self.assertFalse(excluded("a/b.jpg"))
        self.assertTrue(excluded("a/b.png"))
        self.assertTrue(excluded("draft/b.jpg"))

    def test_a_rule_without_a_sign_is_refused_not_guessed(self):
        for text in ("*.jpg", "-", "+  "):
            with self.subTest(text=text), self.assertRaises(ValueError):
                parse_rule_lines(text)

    def test_sizes_and_ages(self):
        self.assertEqual([parse_size(t) for t in
                          ("", "500", "10 KB", "1.5G", "2MiB", "1,5k")],
                         [None, 500, 10240, 1610612736, 2097152, 1536])
        self.assertEqual([parse_age(t) for t in ("", "30m", "12h", "7d", "2w")],
                         [None, 1800, 43200, 604800, 1209600])
        for bad in ("ten", "-5", "5 parsecs"):
            with self.assertRaises(ValueError):
                parse_size(bad)
            with self.assertRaises(ValueError):
                parse_age(bad)

    def test_size_and_age_bounds(self):
        passes = TransferFilter(min_size=10, max_size=20, newer_than=100,
                                older_than=10).matcher(now=1000)
        self.assertTrue(passes("a", 10, 950))
        self.assertTrue(passes("a", 20, 900))
        self.assertFalse(passes("a", 9, 950))
        self.assertFalse(passes("a", 21, 950))
        self.assertFalse(passes("a", 15, 899))
        self.assertFalse(passes("a", 15, 995))

    def test_what_is_not_known_does_not_pass(self):
        self.assertFalse(TransferFilter(min_size=1).matcher()("a", None, 5))
        self.assertFalse(TransferFilter(newer_than=1).matcher()("a", 5, None))

    def test_a_filter_nothing_can_pass_says_so(self):
        self.assertTrue(TransferFilter(min_size=5, max_size=4).problem())
        self.assertTrue(TransferFilter(newer_than=5, older_than=9).problem())
        self.assertEqual(
            TransferFilter(newer_than=9, older_than=5).problem(), "")


class MetadataEditTests(unittest.TestCase):

    CURRENT = {"content_type": "text/plain", "cache_control": "no-cache",
               "content_disposition": "", "content_encoding": "gzip",
               "content_language": "en", "expires": None,
               "website_redirect": "/x", "storage_class": "STANDARD_IA",
               "metadata": {"owner": "me", "old": "1"},
               "sse": {"ServerSideEncryption": "AES256"}}

    def test_only_what_is_named_changes(self):
        edit = metadata_edit({"cache_control": "max-age=60",
                              "content_encoding": None},
                             {"X-Amz-Meta-Team": "a"}, ["OLD"])
        out = apply_metadata_edit(self.CURRENT, edit)
        self.assertEqual(out["cache_control"], "max-age=60")
        self.assertIsNone(out["content_encoding"])
        self.assertEqual(out["metadata"], {"owner": "me", "team": "a"})
        for name in ("content_type", "content_language", "website_redirect",
                     "storage_class", "sse"):
            self.assertEqual(out[name], self.CURRENT[name], name)

    def test_an_object_already_as_asked_is_not_rewritten(self):
        self.assertIsNone(apply_metadata_edit(self.CURRENT, metadata_edit(
            {"cache_control": "no-cache", "content_disposition": None},
            {"owner": "me"}, ["missing"])))

    def test_expires_survives_the_queue_as_json(self):
        edit = json.loads(json.dumps(metadata_edit({"expires": "2027-01-31"})))
        out = apply_metadata_edit(self.CURRENT, edit)
        self.assertEqual(out["expires"],
                         datetime(2027, 1, 31, tzinfo=timezone.utc))

    def test_invalid_edits_are_refused(self):
        for args in (({"expires": "soon"},), ({"cache_control": " "},),
                     ({"content_type": "a\nb"},), ({}, {"a b": "1"}),
                     ({}, {"a": "é"}), ({}, {"a": "1"}, ["A"]),
                     ({}, {"a": "x" * 3000}), ({}, {"a": "1", "A": "2"})):
            with self.subTest(args=args), self.assertRaises(ValueError):
                metadata_edit(*args)
        self.assertTrue(is_noop(metadata_edit()))


class BulkMetadataRequestTests(unittest.TestCase):

    HEAD = {"ContentType": "text/plain", "ContentLanguage": "en",
            "StorageClass": "STANDARD_IA", "Metadata": {"owner": "me"},
            "ServerSideEncryption": "aws:kms", "SSEKMSKeyId": "key-1",
            "ContentLength": 5}

    def test_a_rewrite_restates_everything_it_does_not_change(self):
        client = _CheckedClient(head_object=self.HEAD)
        edit = metadata_edit({"cache_control": "max-age=1"})
        self.assertEqual(
            _model(client).edit_object_metadata("k", edit), "changed")
        copy, = client.of("copy_object")
        self.assertEqual(copy["MetadataDirective"], "REPLACE")
        self.assertEqual(copy["CacheControl"], "max-age=1")
        self.assertEqual(copy["ContentType"], "text/plain")
        self.assertEqual(copy["ContentLanguage"], "en")
        self.assertEqual(copy["StorageClass"], "STANDARD_IA")
        self.assertEqual(copy["SSEKMSKeyId"], "key-1")
        self.assertEqual(copy["Metadata"], {"owner": "me"})
        # Left to S3's default, which is to copy the tags.
        self.assertNotIn("TaggingDirective", copy)

    def test_no_copy_when_nothing_changes(self):
        client = _CheckedClient(head_object=self.HEAD)
        edit = metadata_edit({"content_language": "en"})
        self.assertEqual(
            _model(client).edit_object_metadata("k", edit), "unchanged")
        self.assertEqual(client.of("copy_object"), [])

    def test_what_a_rewrite_would_lose_is_refused(self):
        edit = metadata_edit({"cache_control": "x"})
        for extra in ({"MissingMeta": 1}, {"ExpiresString": "never"}):
            client = _CheckedClient(head_object=dict(self.HEAD, **extra))
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                _model(client).edit_object_metadata("k", edit)
            self.assertEqual(client.of("copy_object"), [])

    def test_archived_objects_are_counted_and_skipped(self):
        client = _CheckedClient(
            head_object=lambda kw: dict(
                self.HEAD, StorageClass="GLACIER" if kw["Key"] == "z"
                else "STANDARD"))
        worker = Worker(_model(client, parallel_files=1), [
            ("d/", True, metadata_edit({"cache_control": "x"})),
            ("z", False, metadata_edit({"cache_control": "x"}))])
        worker.prelisted = {0: [("d/", 0, "STANDARD"), ("d/a", 1, "STANDARD"),
                                ("d/b", 1, "DEEP_ARCHIVE")]}
        seen = _run(worker, "set_metadata")
        self.assertEqual(seen.errors, [])
        self.assertEqual(seen.done, [0, 1])
        self.assertEqual([c["Key"] for c in client.of("copy_object")], ["d/a"])
        # The class in the listing settled d/b without a request.
        self.assertEqual([c["Key"] for c in client.of("head_object")],
                         ["d/a", "z"])
        self.assertEqual(client.of("list_objects_v2"), [])
        self.assertTrue(any("2 archived object(s) were skipped" in line
                            for line in seen.log))

    def test_one_failure_does_not_stop_the_rest(self):
        def copy(kwargs):
            if kwargs["Key"] == "a":
                raise _error("AccessDenied")
            return {}
        client = _CheckedClient(head_object=self.HEAD, copy_object=copy)
        edit = metadata_edit({"cache_control": "x"})
        seen = _run(Worker(_model(client), [("a", False, edit),
                                            ("b", False, edit)]),
                    "set_metadata")
        self.assertEqual(seen.done, [1])
        self.assertIn("1 object(s) failed", seen.errors[0])
        self.assertIn("a: ", seen.errors[0])

    def test_read_only_profiles_are_refused(self):
        client = _CheckedClient(head_object=self.HEAD)
        model = _model(client, read_only=True)
        for call in (lambda: model.edit_object_metadata("k", {}),
                     lambda: model.set_object_canned_acl("k", "private"),
                     lambda: model.bulk_legal_hold("k", True),
                     lambda: model.bulk_retention("k", "GOVERNANCE", _at(1)),
                     lambda: model.purge_versions([("k", "v")])):
            with self.assertRaises(Exception):
                call()
        self.assertEqual(client.calls, [])


class BulkProtectionTests(unittest.TestCase):

    LATER = "2099-01-01T00:00:00+00:00"

    def test_canned_acl_holds_and_retention_are_sent_per_object(self):
        client = _CheckedClient()
        model = _model(client)
        _run(Worker(model, [("a", False, "public-read")]), "set_acl")
        _run(Worker(model, [("a", False, True)]), "set_legal_hold")
        _run(Worker(model, [("a", False, "GOVERNANCE", self.LATER, True)]),
             "set_retention")
        self.assertEqual(client.of("put_object_acl")[0]["ACL"], "public-read")
        self.assertEqual(client.of("put_object_legal_hold")[0]["LegalHold"],
                         {"Status": "ON"})
        sent, = client.of("put_object_retention")
        self.assertTrue(sent["BypassGovernanceRetention"])
        self.assertEqual(sent["Retention"]["RetainUntilDate"].year, 2099)

    def test_the_bypass_is_not_sent_unasked(self):
        client = _CheckedClient()
        _run(Worker(_model(client),
                    [("a", False, "GOVERNANCE", self.LATER, False)]),
             "set_retention")
        self.assertNotIn("BypassGovernanceRetention",
                         client.of("put_object_retention")[0])

    def test_a_refusal_that_meets_every_object_ends_the_job(self):
        for method, call, code, row in (
                ("set_acl", "put_object_acl",
                 "AccessControlListNotSupported", ("private",)),
                ("set_acl", "put_object_acl", "NotImplemented", ("private",)),
                ("set_legal_hold", "put_object_legal_hold", "NotImplemented",
                 (True,)),
                ("set_retention", "put_object_retention",
                 "ObjectLockConfigurationNotFoundError",
                 ("GOVERNANCE", self.LATER, False))):
            with self.subTest(method=method, code=code):
                client = _CheckedClient(**{call: _error(code)})
                seen = _run(Worker(_model(client, parallel_files=1),
                                   [("a", False, *row), ("b", False, *row)]),
                            method)
                self.assertEqual(len(client.of(call)), 1)
                self.assertEqual(seen.done, [])
                self.assertEqual(len(seen.errors), 1)
                self.assertNotIn("An error occurred", seen.errors[0])

    def test_a_bucket_without_object_lock_is_recognised(self):
        for message in ("Bucket is missing Object Lock Configuration",
                        "Bucket is missing ObjectLockConfiguration"):
            client = _CheckedClient(
                put_object_legal_hold=_error("InvalidRequest", message))
            with self.subTest(message=message), \
                    self.assertRaisesRegex(BulkUnsupported, "not enabled"):
                _model(client).bulk_legal_hold("a", True)

    def test_a_longer_lock_is_explained(self):
        client = _CheckedClient(
            put_object_retention=_error("AccessDenied", "Access Denied", 403),
            get_object_retention={"Retention": {
                "Mode": "GOVERNANCE", "RetainUntilDate":
                datetime(2100, 1, 1, tzinfo=timezone.utc)}})
        with self.assertRaisesRegex(ValueError, "governance bypass"):
            _model(client).bulk_retention("a", "GOVERNANCE", self.LATER)


class PurgeVersionsTests(unittest.TestCase):

    def test_every_deletion_names_its_version_in_batches(self):
        client = _CheckedClient()
        rows = [(f"k{i}", f"v{i}", False, 1) for i in range(1500)]
        done = []
        self.assertEqual(
            _model(client).purge_versions(rows, done_cb=done.append), [])
        batches = client.of("delete_objects")
        self.assertEqual([len(b["Delete"]["Objects"]) for b in batches],
                         [1000, 500])
        self.assertTrue(all(o["VersionId"] for b in batches
                            for o in b["Delete"]["Objects"]))
        self.assertEqual(sorted(done), list(range(1500)))

    def test_a_row_without_a_version_stops_everything(self):
        client = _CheckedClient()
        with self.assertRaises(ValueError):
            _model(client).purge_versions([("a", "v1"), ("b", "")])
        self.assertEqual(client.calls, [])

    def test_refused_entries_are_reported_by_name(self):
        client = _CheckedClient(delete_objects={"Errors": [
            {"Key": "b", "VersionId": "2", "Code": "AccessDenied",
             "Message": "locked"}]})
        seen = _run(Worker(_model(client), [("a", "1", False, 0),
                                            ("b", "2", False, 0)]),
                    "purge_versions")
        self.assertEqual(seen.done, [0])
        self.assertIn("b (2): AccessDenied: locked", seen.errors[0])

    def test_a_replaced_null_version_is_left_alone(self):
        stamp = int(_at(1).timestamp())

        def head(kwargs):
            self.assertEqual(kwargs["VersionId"], "null")
            if kwargs["Key"] == "marker":
                raise _error("405", status=405)
            return {"LastModified": _at(2 if kwargs["Key"] == "new" else 1)}

        client = _CheckedClient(head_object=head)
        failures = _model(client).purge_versions([
            ("same", "null", False, stamp), ("new", "null", False, stamp),
            ("marker", "null", True, stamp), ("undone", "null", True, stamp)])
        sent = [o["Key"] for b in client.of("delete_objects")
                for o in b["Delete"]["Objects"]]
        self.assertEqual(sent, ["same", "marker"])
        self.assertEqual([f[0] for f in failures], ["new", "undone"])

    def test_no_multi_delete_falls_back_to_single_versioned_deletes(self):
        client = _CheckedClient(delete_objects=_error("NotImplemented"))
        self.assertEqual(_model(client).purge_versions(
            [("a", "1", False, 0), ("b", "2", False, 0)]), [])
        self.assertEqual(sorted((c["Key"], c["VersionId"]) for c in
                                client.of("delete_object")),
                         [("a", "1"), ("b", "2")])

    def test_undelete_removes_markers_and_restore_copies(self):
        client = _CheckedClient(head_object={"ContentLength": 1})
        seen = _run(Worker(_model(client), [
            ("a", "unmark", "m1"), ("b", "restore", "v1")]),
            "restore_versions")
        self.assertEqual(sorted(seen.done), [0, 1])
        self.assertEqual(
            client.of("delete_objects")[0]["Delete"]["Objects"],
            [{"Key": "a", "VersionId": "m1"}])
        self.assertEqual(client.of("copy_object")[0]["CopySource"],
                         {"Bucket": "bkt", "Key": "b", "VersionId": "v1"})


class VersionListingTests(unittest.TestCase):

    def test_one_level_a_page_at_a_time(self):
        def page(kwargs):
            if "KeyMarker" not in kwargs:
                return {"IsTruncated": True, "NextKeyMarker": "p/a",
                        "NextVersionIdMarker": "1",
                        "CommonPrefixes": [{"Prefix": "p/sub/"}],
                        "Versions": [{"Key": "p/a", "VersionId": "1",
                                      "Size": 3, "IsLatest": False,
                                      "LastModified": _at(1)}]}
            self.assertEqual((kwargs["KeyMarker"], kwargs["VersionIdMarker"]),
                             ("p/a", "1"))
            return {"DeleteMarkers": [{"Key": "p/b", "VersionId": "2",
                                       "IsLatest": True,
                                       "LastModified": _at(2)}]}

        client = _CheckedClient(list_object_versions=page)
        model = _model(client)
        first = model.list_versions_page("p/")
        self.assertEqual(client.calls[0][1]["Delimiter"], "/")
        self.assertEqual(first["folders"], ["p/sub/"])
        second = model.list_versions_page("p/", marker=first["next"])
        self.assertIsNone(second["next"])
        self.assertTrue(second["rows"][0]["is_delete_marker"])
        model.list_versions_page("p/", recursive=True)
        self.assertNotIn("Delimiter", client.calls[-1][1])

    def test_a_backend_without_versions_is_readable(self):
        client = _CheckedClient(list_object_versions=_error("NotImplemented"))
        with self.assertRaisesRegex(BulkUnsupported, "does not list object"):
            _model(client).list_versions_page("")

    def test_the_restore_plan(self):
        loaded = [_row("a", "m2", 5, latest=True, marker=True),
                  _row("a", "m1", 4, marker=True), _row("a", "v1", 3),
                  _row("b", "v2", 2, latest=True), _row("b", "v1", 1),
                  _row("c", "m", 1, latest=True, marker=True)]
        job, problems = plan_restore(
            [loaded[0], loaded[4], loaded[5]], loaded)
        self.assertEqual(job, [("a", "unmark", "m2"), ("a", "unmark", "m1"),
                               ("b", "restore", "v1")])
        self.assertEqual(len(problems), 1)
        self.assertIn("no version is left", problems[0])
        # Its older versions may be on the page not loaded yet.
        self.assertEqual(plan_restore([loaded[5]], loaded, "c")[0],
                         [("c", "unmark", "m")])
        self.assertEqual(plan_restore([loaded[3], loaded[4]], loaded)[0], [])

    def test_summary_names_and_order(self):
        rows = [_row("a", "v1", 1), _row("a", "v2", 2, latest=True),
                _row("b", "m", 1, latest=True, marker=True)]
        self.assertEqual([r["version_id"] for r in sort_versions(rows)],
                         ["v2", "v1", "m"])
        total = purge_summary(rows)
        self.assertEqual((total["count"], total["versions"], total["markers"],
                          total["current"], total["bytes"], total["keys"]),
                         (3, 2, 1, 1, 20, 2))
        self.assertEqual(version_file_name(_row("x/report.pdf", "abc-123", 1)),
                         "report.20260101-120000-abc123.pdf")
        text = purge_text(rows, "")
        self.assertIn("3 item(s) of 2 object(s)", text)
        self.assertIn("no versioning", text)


class QueueContractTests(unittest.TestCase):

    def _entry(self, method, job):
        return types.SimpleNamespace(
            entry_id=1, method=method, job=job, status="paused", label="x",
            done_items=set(), need_refresh=False, source_bucket="bkt",
            bucket="bkt", if_none_match=False, origin={}, sse_c_md5="")

    def test_edits_survive_a_restart_and_a_purge_does_not(self):
        edit = metadata_edit({"cache_control": None}, {"a": "1"})
        for method, job in (
                ("set_metadata", [("d/", True, edit)]),
                ("set_acl", [("d/", True, "private")]),
                ("set_legal_hold", [("d/", True, False)]),
                ("set_retention",
                 [("d/", True, "GOVERNANCE", "2099-01-01", False)])):
            with self.subTest(method=method):
                records, skipped = serialize_pending(
                    [self._entry(method, job)])
                self.assertEqual(skipped, [])
                back = parse_pending(json.dumps(records))
                self.assertEqual(restore_rows(back[0]["job"]), job)
        records, skipped = serialize_pending(
            [self._entry("purge_versions", [("a", "null", False, 0)])])
        self.assertEqual((records, skipped), ([], ["x"]))

    def test_footprints_are_known(self):
        for method, row in (
                ("set_metadata", ("d/", True, {})),
                ("set_acl", ("d/", True, "private")),
                ("set_legal_hold", ("d/", True, True)),
                ("set_retention", ("d/", True, "GOVERNANCE", "x", False)),
                ("purge_versions", ("d/", "v", False, 0))):
            with self.subTest(method=method):
                self.assertEqual(job_footprint(method, [row], "bkt").remote,
                                 (("bkt", "d/", "w"),))
        download = job_footprint(
            "download_versions", [("k", "v", "/tmp/x", 1)], "bkt")
        self.assertEqual(download.remote, (("bkt", "k", "r"),))
        self.assertEqual(download.local[0][1], "w")

    def test_every_new_job_goes_through_the_one_failure_path(self):
        for name in ("set_metadata", "set_acl", "set_legal_hold",
                     "set_retention", "purge_versions", "download_versions"):
            self.assertTrue(hasattr(getattr(Worker, name), "__wrapped__"))

    def test_no_mixin_shadows_another(self):
        for cls, base in ((main_window.MainWindow, "QMainWindow"),
                          (Model, "object")):
            seen, clashes = {}, []
            for part in cls.__mro__:
                if part.__name__ == base:
                    break
                for name, value in vars(part).items():
                    if name.startswith("__") or not callable(value):
                        continue
                    if name in seen:
                        clashes.append((name, seen[name], part.__name__))
                    seen[name] = part.__name__
            self.assertEqual(clashes, [])


class BatchOfferTests(unittest.TestCase):

    def test_the_offer_says_time_not_money(self):
        text = offer_text("logs/")
        for part in ("saves time, not money", "$0.25 per job",
                     "$1.00 per million", "per-request charges", "50,000"):
            self.assertIn(part, text)
        self.assertAlmostEqual(job_fee(2_000_000), 2.25)

    def test_only_equivalent_jobs_are_offered(self):
        self.assertEqual(tags_preset({"a": "1"}, [], True),
                         ({"operation": "tag", "tags": "a=1"}, ""))
        preset, warning = tags_preset({"a": "1"}, [], False)
        self.assertEqual(preset["operation"], "tag")
        self.assertIn("REPLACES", warning)
        self.assertEqual(tags_preset({}, [], True)[0],
                         {"operation": "delete_tags"})
        self.assertIsNone(tags_preset({}, ["a"], False)[0])
        self.assertIsNone(tags_preset({"a": "1"}, ["b"], False)[0])
        self.assertIsNone(tags_preset({"a": "x,y"}, [], True)[0])
        self.assertIsNone(restore_preset(7, "Expedited"))
        self.assertEqual(restore_preset(7, "Bulk")["tier"], "BULK")
        self.assertIsNone(storage_class_preset("REDUCED_REDUNDANCY"))

    def test_a_prefix_the_form_would_trim_is_not_offered(self):
        self.assertTrue(prefix_is_expressible("logs/2026/"))
        for prefix in ("", " logs/", "/logs/"):
            self.assertFalse(prefix_is_expressible(prefix))

    def test_counting_stops_early(self):
        model = _model(_CheckedClient())
        served = []

        def scan(_prefix, **_kw):
            for i in range(1000):
                served.append(i)
                yield f"d/{i}", 1, "STANDARD", "", None

        with patch.object(model, "scan_prefix", scan):
            rows, complete = model.scan_up_to("d/", limit=10)
            self.assertFalse(complete)
            self.assertEqual(len(served), 11)
            rows, complete = model.scan_up_to("d/", limit=1000)
        self.assertTrue(complete)
        self.assertEqual(len(rows), 1000)


class BulkDialogTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.app = _ensure_qapp()

    def test_metadata_form_to_edit(self):
        dlg = BulkMetadataDialog(None, "3 object(s)", archived=2)
        dlg.accept()
        self.assertEqual(dlg.result(), 0)
        self.assertIn("Nothing to change", dlg.problem.text())
        dlg.values["cache_control"].setText("max-age=5")
        dlg.actions["cache_control"].setCurrentIndex(1)
        dlg.actions["content_type"].setCurrentIndex(2)
        dlg.add_row("team", "a")
        dlg.remove_keys.setText("old, older")
        dlg.accept()
        self.assertEqual(dlg.result(), QDialog.DialogCode.Accepted)
        self.assertEqual(dlg.edit(), {
            "headers": {"cache_control": "max-age=5", "content_type": None},
            "set": {"team": "a"}, "remove": ["old", "older"], "clear": False})

    def test_a_public_acl_needs_a_tick(self):
        dlg = BulkAclDialog(None, "3 object(s)")
        self.assertEqual(dlg.acl(), "private")
        self.assertTrue(dlg.ok.isEnabled())
        dlg.choice.setCurrentIndex(dlg.choice.findData("public-read"))
        self.assertFalse(dlg.ok.isEnabled())
        dlg.understood.setChecked(True)
        self.assertTrue(dlg.ok.isEnabled())

    def test_a_hold_is_never_preselected(self):
        dlg = BulkLegalHoldDialog(None, "3 object(s)")
        self.assertFalse(dlg.ok.isEnabled())
        dlg.release.setChecked(True)
        self.assertTrue(dlg.ok.isEnabled())
        self.assertFalse(dlg.on())

    def test_retention_dates_must_be_ahead(self):
        dlg = BulkRetentionDialog(None, "3 object(s)")
        self.assertTrue(dlg.ok.isEnabled())
        dlg.until.setDateTime(dlg.until.dateTime().addDays(-60))
        self.assertFalse(dlg.ok.isEnabled())

    def test_typed_confirmation(self):
        dlg = TypedConfirmDialog(None, "t", "body", "DELETE", "Go")
        for text in ("", "delete", "DELET"):
            dlg.entry.setText(text)
            self.assertFalse(dlg.ok.isEnabled())
            dlg.accept()
            self.assertEqual(dlg.result(), 0)
        dlg.entry.setText("DELETE")
        dlg.accept()
        self.assertEqual(dlg.result(), QDialog.DialogCode.Accepted)

    def test_filter_form(self):
        dlg = TransferFilterDialog(None, "t")
        dlg.accept()
        self.assertIn("at least one", dlg.problem.text())
        dlg.rules.setPlainText("*.jpg")
        dlg.accept()
        self.assertIn("Line 1", dlg.problem.text())
        dlg.rules.setPlainText("- *\n+ *.jpg")
        dlg.max_size.setText("1 MB")
        dlg.newer.setText("7d")
        dlg.accept()
        self.assertEqual(dlg.result(), QDialog.DialogCode.Accepted)
        self.assertEqual(dlg.filter(), TransferFilter(
            rules=(("exclude", "*"), ("include", "*.jpg")),
            max_size=1048576, newer_than=604800))

    def test_the_batch_form_is_filled_in(self):
        dlg = BatchJobDialog(None, make_model(bucket="bkt"))
        dlg.prefill({"operation": "restore", "prefix": "d/", "days": 9,
                     "tier": "STANDARD"})
        spec = dlg.spec()
        self.assertEqual((spec.operation, spec.prefix, spec.restore_days,
                          spec.restore_tier),
                         ("restore", "d/", 9, "STANDARD"))
        self.assertTrue(spec.confirm)
        dlg.prefill({"operation": "tag", "prefix": "e/", "tags": "a=1"})
        self.assertEqual(dlg.spec().tags, (("a", "1"),))
        dlg.prefill({"operation": "storage_class", "prefix": "e/",
                     "storage_class": "GLACIER_IR"})
        self.assertEqual(dlg.spec().target_storage_class, "GLACIER_IR")


def _inline(_self, _title, fn):
    """_run_with_progress, but on this thread and with no dialog."""
    try:
        return fn(None), None
    except Exception as exc:
        return None, exc


class _WindowCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.app = _ensure_qapp()

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        settings = QSettings(os.path.join(self.tmp, "s.ini"),
                             QSettings.Format.IniFormat)
        for patcher in (
                patch.object(main_window, "DataModel", _StubModel),
                patch.object(main_window.MainWindow, "_run_with_progress",
                             _inline)):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.win = make_main_window(PROJECT_ROOT, settings, bucket="bkt")
        self.addCleanup(self._close)
        _pump(self.app, self.win.listing_settled)
        self.queued = []

        def assign(method, job, **kwargs):
            entry = types.SimpleNamespace(
                method=method, job=job, label=method, on_finished=None,
                kwargs=kwargs)
            self.queued.append(entry)
            return entry
        self.win.assign_thread_operation = assign

    def _close(self):
        self.win.close()
        _pump(self.app, lambda: True)

    def _show(self, *items):
        """Put rows in the listing and select them all."""
        self.win.modelToListView(list(items))
        self.win._listing_location = (self.win.data_model.bucket,
                                      self.win.data_model.current_folder)
        sm = self.win.listview.selectionModel()
        proxy = self.win.listview.model()
        for row in range(proxy.rowCount()):
            index = proxy.index(row, 0)
            if index.data() in {i.name for i in items}:
                sm.select(index, QItemSelectionModel.SelectionFlag.Select
                          | QItemSelectionModel.SelectionFlag.Rows)

    def _scan(self, *rows):
        return patch.object(
            _StubModel, "scan_prefix",
            lambda _s, prefix, **_kw: iter(
                [r for r in rows if r[0].startswith(prefix)]))


class BulkWindowTests(_WindowCase):

    ITEMS = [("d", "d/", True), ("a", "a", False)]
    ROWS = [("d/x", 5, "STANDARD", "", None), ("d/y", 6, "GLACIER", "", None)]

    def test_the_count_made_for_the_dialog_is_the_listing_the_job_uses(self):
        shown = {}

        def run(dlg):
            shown["text"] = dlg._lay.itemAt(0).widget().text()
            dlg.actions["cache_control"].setCurrentIndex(2)
            dlg.accept()
            return dlg.result()

        with self._scan(*self.ROWS), \
                patch.object(BulkMetadataDialog, "exec", run):
            self.win.bulk_metadata(self.ITEMS)
        self.assertIn("3 object(s)", shown["text"])
        entry, = self.queued
        self.assertEqual(entry.method, "set_metadata")
        self.assertEqual(entry.job[0][:2], ("d/", True))
        self.assertEqual(entry.kwargs["prelisted"],
                         {0: [("d/x", 5, "STANDARD"), ("d/y", 6, "GLACIER")]})

    def _retention(self, mode, typed):
        def run(dlg):
            dlg.mode.setCurrentText(mode)
            return QDialog.DialogCode.Accepted

        def confirm(dlg):
            self.confirm_text = dlg.text.text()
            dlg.entry.setText(typed)
            dlg.accept()
            return dlg.result()

        with self._scan(*self.ROWS), \
                patch.object(BulkRetentionDialog, "exec", run), \
                patch.object(TypedConfirmDialog, "exec", confirm):
            return self.win.bulk_retention(self.ITEMS)

    def test_compliance_has_to_be_typed(self):
        self.assertIsNone(self._retention("COMPLIANCE", "yes"))
        self.assertEqual(self.queued, [])
        self.assertIn("3 object(s)", self.confirm_text)
        self.assertIsNotNone(self._retention("COMPLIANCE", "COMPLIANCE"))
        self.assertEqual(self.queued[0].job[0][2], "COMPLIANCE")

    def test_read_only_profiles_queue_nothing(self):
        self.win.data_model.read_only = True
        for run in (self.win.bulk_metadata, self.win.bulk_acl,
                    self.win.bulk_legal_hold, self.win.bulk_retention,
                    self.win.upload_folder_filtered):
            self.assertIsNone(run(self.ITEMS))
        self.assertEqual(self.queued, [])

    def _offer(self, answer, limit=1, preset=None):
        opened = []

        def batch(preset):
            opened.append(preset)
            return types.SimpleNamespace(job_id="j" if answer else "")

        self.win.open_batch_job = batch
        with self._scan(*self.ROWS), \
                patch("ui.window.bulk_edit.BATCH_OFFER_THRESHOLD", limit), \
                patch.object(type(self.win), "_ask_batch",
                             lambda _s, _p, _w: answer):
            result = self.win.offer_batch(
                self.ITEMS, preset or {"operation": "delete_tags"})
        return result, opened

    def test_a_large_folder_can_go_to_a_batch_job(self):
        result, opened = self._offer(True)
        self.assertEqual(opened, [{"operation": "delete_tags",
                                   "prefix": "d/"}])
        self.assertEqual(result, ([("a", "a", False)], {}))

    def test_declining_keeps_the_ordinary_job_and_cancel_stops(self):
        self.assertEqual(self._offer(False), ((self.ITEMS, {}), []))
        self.assertEqual(self._offer(None), (None, []))

    def test_a_small_folder_is_not_asked_about_and_not_listed_twice(self):
        (items, prelisted), opened = self._offer(True, limit=10)
        self.assertEqual((items, opened), (self.ITEMS, []))
        self.assertEqual(len(prelisted[0]), 2)

    def test_elsewhere_than_aws_nothing_is_counted(self):
        self.win.data_model.endpoint_url = "http://minio:9000"
        self.win.data_model.profile_endpoint_url = "http://minio:9000"
        with patch.object(_StubModel, "scan_prefix",
                          side_effect=AssertionError("listed")):
            self.assertEqual(
                self.win.offer_batch(self.ITEMS, {"operation": "delete_tags"}),
                (self.ITEMS, {}))
        self.assertGreater(BATCH_OFFER_THRESHOLD, 1000)


class FilteredTransferTests(_WindowCase):

    def _with(self, wanted, folder):
        return (patch.object(self.win, "_ask_filter", lambda _t: wanted),
                patch.object(main_window.QFileDialog, "getExistingDirectory",
                             staticmethod(lambda *_a, **_k: folder)),
                patch.object(QMessageBox, "question", staticmethod(
                    lambda *_a, **_k: QMessageBox.StandardButton.Yes)))

    def test_upload_queues_only_what_passes(self):
        root = os.path.join(self.tmp, "src")
        for rel in ("a.jpg", "b.txt", "sub/c.jpg", "sub/skip/d.jpg"):
            path = os.path.join(root, rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w") as handle:
                handle.write("x")
        asked = []
        self.win._destination_conflicts = \
            lambda keys, *_a: asked.extend(keys) or set()
        wanted = TransferFilter(rules=(
            ("exclude", "*"), ("include", "*.jpg"), ("exclude", "sub/skip/")))
        one, two, three = self._with(wanted, root)
        with one, two, three:
            self.win.upload_folder_filtered()
        entry, = self.queued
        self.assertEqual(sorted(k for k, _l in entry.job),
                         ["src/a.jpg", "src/sub/c.jpg"])
        self.assertTrue(all(local for _k, local in entry.job))
        self.assertEqual(sorted(asked), ["src/a.jpg", "src/sub/c.jpg"])

    def test_download_queues_explicit_rows_and_checks_only_those(self):
        recent = datetime.now(timezone.utc) - timedelta(hours=1)
        old = recent - timedelta(days=30)
        self._show(Item("dir", FSObjectType.FOLDER, "", 0),
                   Item("new.log", FSObjectType.FILE, recent, 7),
                   Item("old.log", FSObjectType.FILE, old, 7))
        target = os.path.join(self.tmp, "out")
        os.makedirs(target)
        with open(os.path.join(target, "old.log"), "w"):
            pass        # exists, but is not going to be written
        asked = []
        self.win._resolve_overwrites = \
            lambda job, taken, **_k: asked.append(taken) or job
        one, two, three = self._with(TransferFilter(newer_than=86400), target)
        with one, two, three, self._scan(
                ("dir/", 0, "", "", recent), ("dir/n", 3, "", "", recent),
                ("dir/o", 3, "", "", old)):
            self.win.download_filtered()
        entry, = self.queued
        self.assertEqual(sorted(entry.job), [
            ("dir/n", os.path.join(target, "dir", "n"), 3, target),
            ("new.log", os.path.join(target, "new.log"), 7, target)])
        self.assertEqual(asked, [set()])


class VersionBrowserTests(_WindowCase):

    ROWS = [_row("p/a", "m1", 3, latest=True, marker=True),
            _row("p/a", "v1", 1), _row("p/b", "v2", 2, latest=True)]

    def _open(self, page=None):
        page = page or {"rows": list(self.ROWS), "folders": ["p/sub/"],
                        "next": None}
        patcher = patch.object(
            _StubModel, "list_versions_page",
            lambda _s, *_a, **_k: page, create=True)
        status = patch.object(_StubModel, "get_bucket_versioning_status",
                              lambda _s: "Enabled")
        for p in (patcher, status):
            p.start()
            self.addCleanup(p.stop)
        dlg = self.win.open_version_browser("p/")
        self._settle(dlg)
        return dlg

    def _settle(self, dlg):
        _pump(self.app, lambda: not dlg.busy())
        self.assertFalse(dlg.busy(), "the versions listing never arrived")

    def _select(self, dlg, *versions):
        dlg.tree.clearSelection()
        for i in range(dlg.tree.topLevelItemCount()):
            item = dlg.tree.topLevelItem(i)
            if item.text(5) in versions:
                item.setSelected(True)

    def test_it_is_a_window_of_its_own_and_leaves_the_listing_alone(self):
        before = self.win.listview.model().rowCount()
        dlg = self._open()
        self.assertFalse(dlg.isModal())
        self.assertTrue(dlg.isWindow())
        self.assertEqual(self.win.listview.model().rowCount(), before)
        self.assertEqual(dlg.tree.topLevelItemCount(), 4)

    def test_folders_are_not_part_of_an_action(self):
        dlg = self._open()
        dlg.tree.selectAll()
        self.assertEqual(len(dlg.selected_rows()), 3)

    def test_the_deleted_view(self):
        dlg = self._open()
        dlg.show_rows.setCurrentIndex(dlg.show_rows.findData(SHOW_DELETED))
        dlg.tree.selectAll()
        self.assertEqual([r["version_id"] for r in dlg.selected_rows()],
                         ["m1"])

    def test_purging_needs_the_word_and_names_exact_versions(self):
        dlg = self._open()
        self._select(dlg, "v1", "v2")

        def confirm(box, word):
            box.entry.setText(word)
            box.accept()
            return box.result()

        with patch.object(TypedConfirmDialog, "exec",
                          lambda box: confirm(box, "ok")):
            dlg.purge.click()
        self.assertEqual(self.queued, [])
        with patch.object(TypedConfirmDialog, "exec",
                          lambda box: confirm(box, "DELETE")):
            dlg.purge.click()
        entry, = self.queued
        self.assertEqual(entry.method, "purge_versions")
        self.assertEqual(sorted(row[:2] for row in entry.job),
                         [("p/a", "v1"), ("p/b", "v2")])
        self.assertEqual(entry.kwargs["bucket"], "bkt")
        self.assertEqual(entry.job, purge_job(dlg.selected_rows()))

    def test_restore_and_a_changed_connection(self):
        dlg = self._open()
        self._select(dlg, "m1")
        with patch.object(QMessageBox, "question", staticmethod(
                lambda *_a, **_k: QMessageBox.StandardButton.Yes)):
            dlg.restore.click()
        self.assertEqual(self.queued[0].job, [("p/a", "unmark", "m1")])
        dlg.origin = dict(dlg.origin, profile="another")
        with patch.object(QMessageBox, "information") as told:
            dlg.purge.click()
        self.assertTrue(told.called)
        self.assertEqual(len(self.queued), 1)

    def test_read_only_keeps_reading(self):
        self.win.data_model.read_only = True
        dlg = self._open()
        self._select(dlg, "v1")
        self.assertFalse(dlg.purge.isEnabled())
        self.assertFalse(dlg.restore.isEnabled())
        self.assertTrue(dlg.download.isEnabled())

    def test_several_versions_get_names_of_their_own(self):
        dlg = self._open()
        self._select(dlg, "v1", "v2")
        with patch.object(main_window.QFileDialog, "getExistingDirectory",
                          staticmethod(lambda *_a, **_k: self.tmp)):
            dlg.download.click()
        entry, = self.queued
        self.assertEqual(entry.method, "download_versions")
        self.assertEqual(sorted(os.path.basename(r[2]) for r in entry.job),
                         ["a.20260101-120000-v1", "b.20260102-120000-v2"])

    def test_a_listing_error_is_shown_not_raised(self):
        with patch.object(_StubModel, "list_versions_page", create=True,
                          side_effect=BulkUnsupported("no versions here")):
            dlg = self.win.open_version_browser("p/")
            self._settle(dlg)
        self.assertIn("no versions here", dlg.info.text())

    def test_closing_the_window_closes_it(self):
        dlg = self._open()
        self.win.close_version_browsers()
        self.assertTrue(dlg.closed)
        self.assertEqual(self.win._version_browsers, [])

    def test_history_will_not_replay_a_purge(self):
        refused = []
        self.win._refuse_history_rerun = refused.append
        self.win.rerun_history_entry(
            {"method": "purge_versions", "job": [["a", "null", False, 0]]})
        self.assertEqual(len(refused), 1)
        self.assertEqual(self.queued, [])


if __name__ == "__main__":
    unittest.main()
