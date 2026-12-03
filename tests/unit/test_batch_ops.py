"""S3 Batch Operations: the pure job builder, the s3control calls, the dialogs."""

import datetime
import json
import os
import unittest
from dataclasses import replace
from unittest.mock import patch

import botocore.session
from botocore.validate import validate_parameters

from PyQt6.QtCore import QSettings
from PyQt6.QtWidgets import QDialog, QInputDialog, QMessageBox

import main_window
from core import batch_ops
from core.batch_ops import JobSpec
from model import ReadOnlyError
from tests.support import _StubModel, _ensure_qapp, make_main_window, make_model
from ui.dialogs import batch as dialogs
from ui.dialogs.batch import BatchJobDialog, BatchJobsDialog
from ui.window import batch as window_batch

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
ROLE = "arn:aws:iam::123456789012:role/s3-batch"


def _spec(**kw):
    base = dict(operation="tag", source_bucket="src-bucket",
                region="us-east-1", role_arn=ROLE, tags=(("team", "infra"),),
                report_bucket="report-bucket")
    base.update(kw)
    return JobSpec(**base)


def _create_job_shape():
    model = botocore.session.get_session().get_service_model("s3control")
    return model.operation_model("CreateJob").input_shape


def _generator_supported():
    return "ManifestGenerator" in _create_job_shape().members


def _inline(_parent, _title, fn, *a, **kw):
    try:
        return fn(None), None
    except Exception as exc:
        return None, exc


class NamesTests(unittest.TestCase):
    def test_partitions(self):
        self.assertEqual(batch_ops.partition_for("eu-west-1"), "aws")
        self.assertEqual(batch_ops.partition_for("cn-north-1"), "aws-cn")
        self.assertEqual(batch_ops.partition_for("us-gov-west-1"), "aws-us-gov")
        self.assertEqual(batch_ops.partition_for(None), "aws")

    def test_arns(self):
        self.assertEqual(batch_ops.bucket_arn("b", "cn-north-1"),
                         "arn:aws-cn:s3:::b")
        self.assertEqual(batch_ops.object_arn("b", "a/k.csv", "us-east-1"),
                         "arn:aws:s3:::b/a/k.csv")


class ParseTagsTests(unittest.TestCase):
    def test_pairs_commas_and_newlines(self):
        self.assertEqual(batch_ops.parse_tags(" team = infra,\nproject=duck, "),
                         (("team", "infra"), ("project", "duck")))

    def test_key_without_value(self):
        self.assertEqual(batch_ops.parse_tags("archived"), (("archived", ""),))

    def test_value_may_contain_equals(self):
        self.assertEqual(batch_ops.parse_tags("q=a=b"), (("q", "a=b"),))

    def test_empty(self):
        self.assertEqual(batch_ops.parse_tags(""), ())
        self.assertEqual(batch_ops.parse_tags(None), ())

    def test_errors(self):
        for text in ("=v", "a=1,a=2", "k" * 129 + "=v", "k=" + "v" * 257,
                     ",".join(f"k{i}=v" for i in range(11))):
            with self.subTest(text=text[:20]):
                with self.assertRaises(ValueError):
                    batch_ops.parse_tags(text)


class ValidateTests(unittest.TestCase):
    def test_good_specs(self):
        good = [
            _spec(),
            _spec(operation="delete_tags", tags=()),
            _spec(operation="restore", storage_class_filter=("GLACIER",)),
            _spec(operation="storage_class", target_storage_class="STANDARD_IA"),
            _spec(operation="copy", dest_bucket="other-bucket"),
            _spec(operation="copy", dest_bucket="src-bucket", dest_prefix="c/"),
            _spec(manifest_kind="csv", manifest_bucket="m-bucket",
                  manifest_key="m.csv", manifest_etag="abc"),
            _spec(manifest_kind="inventory", manifest_bucket="m-bucket",
                  manifest_key="inv/manifest.json", manifest_etag="abc"),
        ]
        for spec in good:
            with self.subTest(op=spec.operation, kind=spec.manifest_kind):
                self.assertEqual(batch_ops.validate(spec), [])

    def _one(self, needle, **kw):
        problems = batch_ops.validate(_spec(**kw))
        self.assertTrue(any(needle in p for p in problems), problems)

    def test_each_bad_field_reported(self):
        self._one("Unknown operation", operation="explode")
        self._one("Open the bucket", source_bucket="")
        self._one("region", region="")
        self._one("role ARN", role_arn="my-role")
        self._one("Unknown object list", manifest_kind="ftp")
        self._one("Unknown storage class filter",
                  storage_class_filter=("SHINY",))
        self._one("bucket and key of the manifest", manifest_kind="csv")
        self._one("ETag", manifest_kind="csv", manifest_bucket="m-bucket",
                  manifest_key="m.csv")
        self._one("at least one tag", tags=())
        self._one("Bulk or Standard", operation="restore",
                  restore_tier="EXPEDITED")
        self._one("1 to 36 500 days", operation="restore", restore_days=0)
        self._one("Choose the storage class", operation="storage_class")
        self._one("cannot write", operation="storage_class",
                  target_storage_class="OUTPOSTS")
        self._one("destination bucket", operation="copy", dest_bucket="")
        self._one("onto itself", operation="copy", dest_bucket="src-bucket")
        self._one("completion report", report_bucket="")
        self._one("report prefix", report_prefix="p" * 600)
        self._one("Priority", priority=-1)
        self._one("description", description="d" * 300)

    def test_old_sdk_refuses_generated_list_only(self):
        self.assertTrue(batch_ops.validate(_spec(), generator_supported=False))
        csv = _spec(manifest_kind="csv", manifest_bucket="m-bucket",
                    manifest_key="m.csv", manifest_etag="e")
        self.assertEqual(batch_ops.validate(csv, generator_supported=False), [])


class BuildTests(unittest.TestCase):
    def _all_specs(self):
        ops = [
            _spec(),
            _spec(operation="delete_tags", tags=()),
            _spec(operation="restore", restore_tier="STANDARD", restore_days=3),
            _spec(operation="storage_class", target_storage_class="GLACIER_IR"),
            _spec(operation="copy", dest_bucket="dst-bucket", dest_prefix="/c/",
                  target_storage_class="STANDARD_IA"),
        ]
        sources = [
            dict(manifest_kind="generate", prefix="/logs/",
                 storage_class_filter=("GLACIER", "DEEP_ARCHIVE")),
            dict(manifest_kind="generate"),
            dict(manifest_kind="csv", manifest_bucket="m-bucket",
                 manifest_key="list.csv", manifest_etag='"etag1"'),
            dict(manifest_kind="inventory", manifest_bucket="m-bucket",
                 manifest_key="inv/manifest.json", manifest_etag="etag2"),
        ]
        for op in ops:
            for src in sources:
                yield replace(op, **src)

    def test_every_request_matches_the_sdk_shape(self):
        shape = _create_job_shape()
        generator = _generator_supported()
        for spec in self._all_specs():
            if spec.manifest_kind == "generate" and not generator:
                continue
            with self.subTest(op=spec.operation, kind=spec.manifest_kind):
                self.assertEqual(batch_ops.validate(spec), [])
                params = batch_ops.build_create_job(spec, "123456789012", "t" * 80)
                validate_parameters(params, shape)
                self.assertEqual(len(params["ClientRequestToken"]), 64)

    def test_operation_payloads(self):
        self.assertEqual(batch_ops.build_operation(_spec()),
                         {"S3PutObjectTagging": {
                             "TagSet": [{"Key": "team", "Value": "infra"}]}})
        restore = batch_ops.build_operation(
            _spec(operation="restore", restore_days=3))
        self.assertEqual(restore["S3InitiateRestoreObject"],
                         {"ExpirationInDays": 3, "GlacierJobTier": "BULK"})
        same = batch_ops.build_operation(
            _spec(operation="storage_class", target_storage_class="ONEZONE_IA"))
        self.assertEqual(same["S3PutObjectCopy"]["TargetResource"],
                         "arn:aws:s3:::src-bucket")
        self.assertEqual(same["S3PutObjectCopy"]["StorageClass"], "ONEZONE_IA")
        self.assertEqual(same["S3PutObjectCopy"]["MetadataDirective"], "COPY")
        copy = batch_ops.build_operation(
            _spec(operation="copy", dest_bucket="dst-bucket", dest_prefix="/c/"))
        self.assertEqual(copy["S3PutObjectCopy"]["TargetResource"],
                         "arn:aws:s3:::dst-bucket")
        self.assertEqual(copy["S3PutObjectCopy"]["TargetKeyPrefix"], "c/")
        self.assertNotIn("StorageClass", copy["S3PutObjectCopy"])
        with self.assertRaises(ValueError):
            batch_ops.build_operation(_spec(operation="explode"))

    def test_manifests(self):
        gen = batch_ops.build_manifest(_spec(prefix="/logs/",
                                             storage_class_filter=("GLACIER",)))
        g = gen["ManifestGenerator"]["S3JobManifestGenerator"]
        self.assertEqual(g["SourceBucket"], "arn:aws:s3:::src-bucket")
        self.assertFalse(g["EnableManifestOutput"])
        self.assertEqual(g["Filter"], {
            "KeyNameConstraint": {"MatchAnyPrefix": ["logs/"]},
            "MatchAnyStorageClass": ["GLACIER"]})
        self.assertNotIn("Filter", batch_ops.build_manifest(_spec())[
            "ManifestGenerator"]["S3JobManifestGenerator"])
        csv = batch_ops.build_manifest(_spec(
            manifest_kind="csv", manifest_bucket="m", manifest_key="a.csv",
            manifest_etag='"e1"'))["Manifest"]
        self.assertEqual(csv["Spec"]["Fields"], ["Bucket", "Key"])
        self.assertEqual(csv["Location"], {"ObjectArn": "arn:aws:s3:::m/a.csv",
                                           "ETag": "e1"})
        inv = batch_ops.build_manifest(_spec(
            manifest_kind="inventory", manifest_bucket="m",
            manifest_key="x/manifest.json", manifest_etag="e"))["Manifest"]
        self.assertEqual(inv["Spec"], {"Format": "S3InventoryReport_CSV_20161130"})

    def test_report(self):
        r = batch_ops.build_report(_spec(report_prefix="/reports/"))
        self.assertEqual(r["Prefix"], "reports")
        self.assertEqual(r["ReportScope"], "FailedTasksOnly")
        r = batch_ops.build_report(_spec(report_prefix="", failed_only=False))
        self.assertNotIn("Prefix", r)
        self.assertEqual(r["ReportScope"], "AllTasks")

    def test_description(self):
        self.assertEqual(batch_ops.describe(_spec(description=" mine ")), "mine")
        self.assertEqual(batch_ops.describe(_spec(prefix="logs/")),
                         "S3 Duck: " + batch_ops.OPERATION_LABELS["tag"]
                         + " — src-bucket/logs/")
        self.assertLessEqual(len(batch_ops.describe(
            _spec(source_bucket="b" * 300))), batch_ops.MAX_DESCRIPTION)

    def test_confirmation_flag(self):
        self.assertTrue(batch_ops.build_create_job(_spec(), "1", "t")[
            "ConfirmationRequired"])
        self.assertFalse(batch_ops.build_create_job(_spec(confirm=False), "1",
                                                    "t")["ConfirmationRequired"])


class PolicyTests(unittest.TestCase):
    def _statements(self, spec):
        trust, perms = batch_ops.job_policies(spec)
        self.assertEqual(json.loads(trust)["Statement"][0]["Principal"],
                         {"Service": "batchoperations.s3.amazonaws.com"})
        return {s["Sid"]: s for s in json.loads(perms)["Statement"]}

    def test_tag_generated(self):
        s = self._statements(_spec(report_prefix="r/"))
        self.assertIn("s3:PutObjectTagging", s["TagObjects"]["Action"])
        self.assertEqual(s["TagObjects"]["Resource"], "arn:aws:s3:::src-bucket/*")
        self.assertEqual(s["BuildObjectList"]["Resource"],
                         "arn:aws:s3:::src-bucket")
        self.assertEqual(s["WriteReport"]["Resource"],
                         "arn:aws:s3:::report-bucket/r/*")

    def test_copy_csv(self):
        s = self._statements(_spec(
            operation="copy", dest_bucket="dst-bucket", manifest_kind="csv",
            manifest_bucket="m", manifest_key="list.csv", manifest_etag="e",
            report_prefix=""))
        self.assertEqual(s["WriteCopies"]["Resource"], "arn:aws:s3:::dst-bucket/*")
        self.assertEqual(s["ReadSourceObjects"]["Resource"],
                         ["arn:aws:s3:::src-bucket", "arn:aws:s3:::src-bucket/*"])
        self.assertEqual(s["ReadManifest"]["Resource"], "arn:aws:s3:::m/list.csv")
        self.assertEqual(s["WriteReport"]["Resource"],
                         "arn:aws:s3:::report-bucket/*")
        self.assertNotIn("BuildObjectList", s)

    def test_restore_inventory_and_untag(self):
        s = self._statements(_spec(operation="restore", manifest_kind="inventory",
                                   manifest_bucket="inv-bucket"))
        self.assertEqual(s["RestoreObjects"]["Action"], ["s3:RestoreObject"])
        self.assertEqual(s["ReadInventory"]["Resource"],
                         "arn:aws:s3:::inv-bucket/*")
        s = self._statements(_spec(operation="delete_tags"))
        self.assertIn("s3:DeleteObjectTagging", s["UntagObjects"]["Action"])


def _job(**kw):
    job = {"JobId": "j1", "Description": "d", "Operation": "S3PutObjectTagging",
           "Status": "Active", "Priority": 10,
           "CreationTime": datetime.datetime(2026, 12, 1, 9, 30),
           "ProgressSummary": {"TotalNumberOfTasks": 1000,
                               "NumberOfTasksSucceeded": 400,
                               "NumberOfTasksFailed": 2}}
    job.update(kw)
    return job


class SummaryTests(unittest.TestCase):
    def test_running(self):
        s = batch_ops.summarize_job(_job())
        self.assertEqual(s["operation"], "Replace tags")
        self.assertEqual(s["created"], "2026-12-01 09:30")
        self.assertEqual(s["progress_text"], "402 / 1,000 (2 failed)")
        self.assertTrue(s["can_cancel"])
        self.assertFalse(s["can_confirm"])
        self.assertFalse(s["finished"])

    def test_awaiting_confirmation(self):
        s = batch_ops.summarize_job(_job(
            Status="Suspended", SuspendedCause="AwaitingConfirmation",
            ProgressSummary={}))
        self.assertTrue(s["awaiting_confirmation"])
        self.assertTrue(s["can_confirm"])
        self.assertEqual(s["status_text"], "Awaiting confirmation")
        self.assertEqual(s["progress_text"], "—")

    def test_finished_and_other_operations(self):
        s = batch_ops.summarize_job(_job(Status="Complete",
                                         Operation={"LambdaInvoke": {}}))
        self.assertTrue(s["finished"])
        self.assertFalse(s["can_cancel"])
        self.assertEqual(s["operation"], "Invoke Lambda")
        self.assertEqual(batch_ops.operation_label("Mystery"), "Mystery")
        self.assertEqual(batch_ops.operation_label(None), "?")

    def test_details(self):
        text = batch_ops.describe_job_details(_job(
            Status="Failed", StatusUpdateReason="nope",
            FailureReasons=[{"FailureCode": "403", "FailureReason": "denied"}],
            Report={"Enabled": True, "Bucket": "arn:aws:s3:::rep",
                    "Prefix": "p"}))
        self.assertIn("Job j1", text)
        self.assertIn("Status reason: nope", text)
        self.assertIn("Failure: 403 denied", text)
        self.assertIn("rep", text)


class _FakeControl:
    def __init__(self, pages=()):
        self.calls = []
        self.pages = list(pages)

    def __getattr__(self, name):
        def call(**kw):
            self.calls.append((name, kw))
            if name == "get_caller_identity":
                return {"Account": "123456789012"}
            if name == "create_job":
                return {"JobId": "job-1"}
            if name == "list_jobs":
                return self.pages.pop(0)
            if name == "describe_job":
                return {"Job": {"JobId": kw["JobId"]}}
            if name == "update_job_status":
                return {"Status": kw["RequestedJobStatus"]}
            if name == "update_job_priority":
                return {"Priority": kw["Priority"]}
            raise AssertionError(name)
        return call


class BatchModelTests(unittest.TestCase):
    def _model(self, pages=(), **kw):
        model = make_model(bucket="src-bucket", **kw)
        self.fakes = {"sts": _FakeControl(), "s3control": _FakeControl(pages)}
        self.services = []

        def client(service):
            self.services.append(service)
            return self.fakes[service]

        model._control_client = client
        return model

    def test_non_aws_refused(self):
        model = self._model(endpoint_url="http://127.0.0.1:9000")
        self.assertIn("AWS service", model.batch_unavailable_reason())
        with self.assertRaises(ValueError):
            model.create_batch_job(_spec())
        with self.assertRaises(ValueError):
            model.list_batch_jobs()
        self.assertEqual(self.services, [])

    def test_aws_available(self):
        self.assertEqual(self._model().batch_unavailable_reason(), "")
        self.assertEqual(self._model().batch_region(), "us-east-1")

    def test_account_id_asked_once(self):
        model = self._model()
        self.assertEqual(model.batch_account_id(), "123456789012")
        self.assertEqual(model.batch_account_id(), "123456789012")
        self.assertEqual(len(self.fakes["sts"].calls), 1)

    def test_create(self):
        model = self._model()
        spec = _spec(manifest_kind="csv", manifest_bucket="m",
                     manifest_key="a.csv", manifest_etag="e")
        self.assertEqual(model.create_batch_job(spec, token="tok"), "job-1")
        (name, params), = self.fakes["s3control"].calls
        self.assertEqual(name, "create_job")
        self.assertEqual(params["AccountId"], "123456789012")
        self.assertEqual(params["ClientRequestToken"], "tok")
        self.assertIn("Manifest", params)

    def test_create_makes_a_token(self):
        model = self._model()
        model.create_batch_job(_spec(manifest_kind="csv", manifest_bucket="m",
                                     manifest_key="a.csv", manifest_etag="e"))
        token = self.fakes["s3control"].calls[0][1]["ClientRequestToken"]
        self.assertEqual(len(token), 32)

    def test_invalid_spec_not_sent(self):
        model = self._model()
        with self.assertRaises(ValueError) as ctx:
            model.create_batch_job(_spec(role_arn="nope", tags=()))
        self.assertIn("role ARN", str(ctx.exception))
        self.assertIn("tag", str(ctx.exception))
        self.assertEqual(self.fakes["s3control"].calls, [])

    def test_read_only_refuses_every_change(self):
        model = self._model(read_only=True)
        for fn in (lambda: model.create_batch_job(_spec()),
                   lambda: model.confirm_batch_job("j"),
                   lambda: model.cancel_batch_job("j"),
                   lambda: model.set_batch_job_priority("j", 3)):
            with self.assertRaises(ReadOnlyError):
                fn()
        self.assertEqual(self.fakes["s3control"].calls, [])

    def test_list_paginates_and_sorts(self):
        older = _job(JobId="old", CreationTime=datetime.datetime(2026, 1, 1))
        newer = _job(JobId="new", CreationTime=datetime.datetime(2026, 6, 1))
        model = self._model(pages=[{"Jobs": [older], "NextToken": "n"},
                                   {"Jobs": [newer]}])
        jobs = model.list_batch_jobs(statuses=["Active"])
        self.assertEqual([j["id"] for j in jobs], ["new", "old"])
        calls = self.fakes["s3control"].calls
        self.assertEqual(len(calls), 2)
        self.assertNotIn("NextToken", calls[0][1])
        self.assertEqual(calls[1][1]["NextToken"], "n")
        self.assertEqual(calls[0][1]["JobStatuses"], ["Active"])

    def test_list_stops_at_limit(self):
        page = {"Jobs": [_job(JobId=str(i)) for i in range(3)], "NextToken": "n"}
        model = self._model(pages=[page, dict(page)])
        self.assertEqual(len(model.list_batch_jobs(limit=2)), 2)
        self.assertEqual(len(self.fakes["s3control"].calls), 1)

    def test_steering_calls(self):
        model = self._model()
        self.assertEqual(model.describe_batch_job("j")["JobId"], "j")
        self.assertEqual(model.confirm_batch_job("j"), "Ready")
        self.assertEqual(model.cancel_batch_job("j"), "Cancelled")
        self.assertEqual(model.set_batch_job_priority("j", "7"), 7)
        calls = self.fakes["s3control"].calls
        self.assertNotIn("StatusUpdateReason", calls[1][1])
        self.assertEqual(calls[2][1]["StatusUpdateReason"],
                         "Cancelled from S3 Duck")
        self.assertEqual(calls[3][1]["Priority"], 7)

    def test_generator_support_matches_the_sdk(self):
        self.assertEqual(make_model().batch_generator_supported(),
                         _generator_supported())


class ControlClientTests(unittest.TestCase):
    def test_region_keys_and_no_s3_endpoint(self):
        model = make_model(endpoint_url="https://s3.eu-west-1.amazonaws.com",
                           region_name="eu-west-1")
        captured = {}
        with patch.object(model.session, "client",
                          side_effect=lambda s, **kw: captured.update(kw, _s=s)):
            model._control_client("s3control")
        self.assertEqual(captured["_s"], "s3control")
        self.assertEqual(captured["region_name"], "eu-west-1")
        self.assertEqual(captured["aws_access_key_id"], "AK")
        self.assertNotIn("endpoint_url", captured)

    def test_proxies_and_tls(self):
        model = make_model(no_ssl_check=True)
        captured = {}
        with patch.object(model, "proxy_settings",
                          return_value={"https": "http://proxy:3128"}), \
                patch.object(model.session, "client",
                             side_effect=lambda s, **kw: captured.update(kw)):
            model._control_client("sts")
        self.assertIs(captured["verify"], False)
        self.assertEqual(captured["config"].proxies,
                         {"https": "http://proxy:3128"})


class _DialogModel:
    bucket = "src-bucket"
    read_only = False

    def __init__(self, generator=True):
        self.generator = generator
        self.created = []
        self.calls = []
        self.jobs = []

    def batch_generator_supported(self):
        return self.generator

    def batch_region(self):
        return "us-east-1"

    def clone_for_worker(self):
        return self

    def find_latest_inventory(self, config):
        self.calls.append(("find", config["id"]))
        return "inv/2026-12-01/manifest.json"

    def object_etag(self, bucket, key):
        self.calls.append(("etag", bucket, key))
        return "etag-x"

    def create_batch_job(self, spec):
        self.created.append(spec)
        return "job-9"

    def list_batch_jobs(self):
        return self.jobs

    def describe_batch_job(self, job_id):
        return _job(JobId=job_id)

    def confirm_batch_job(self, job_id):
        self.calls.append(("confirm", job_id))
        return "Ready"

    def cancel_batch_job(self, job_id):
        self.calls.append(("cancel", job_id))
        return "Cancelled"

    def set_batch_job_priority(self, job_id, value):
        self.calls.append(("priority", job_id, value))
        return value


class BatchJobDialogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, model=None, **kw):
        self.model = model or _DialogModel()
        dlg = BatchJobDialog(None, self.model, role_arn=ROLE, **kw)
        self.addCleanup(dlg.deleteLater)
        return dlg

    def _choose(self, dlg, op):
        dlg.operation.setCurrentIndex(dlg.operation.findData(op))

    def test_defaults(self):
        dlg = self._dialog(prefix="logs/")
        self.assertEqual(dlg.manifest_kind(), "generate")
        self.assertFalse(dlg.source_inventory.isEnabled())
        spec = dlg.spec()
        self.assertEqual((spec.source_bucket, spec.report_bucket, spec.prefix),
                         ("src-bucket", "src-bucket", "logs/"))
        self.assertTrue(spec.confirm)
        self.assertEqual(spec.role_arn, ROLE)

    def test_old_sdk_starts_on_csv(self):
        dlg = self._dialog(_DialogModel(generator=False))
        self.assertFalse(dlg.source_generate.isEnabled())
        self.assertEqual(dlg.manifest_kind(), "csv")
        self.assertFalse(dlg.prefix.isEnabled())

    def test_form_maps_to_spec(self):
        dlg = self._dialog()
        self._choose(dlg, "copy")
        dlg.dest_bucket.setText(" dst-bucket ")
        dlg.dest_prefix.setText("copies/")
        dlg.copy_class.setCurrentIndex(dlg.copy_class.findData("STANDARD_IA"))
        dlg.class_filter.setCurrentIndex(dlg.class_filter.findData("STANDARD"))
        dlg.failed_only.setChecked(False)
        dlg.priority.setValue(42)
        spec = dlg.spec()
        self.assertEqual(spec.operation, "copy")
        self.assertEqual(spec.dest_bucket, "dst-bucket")
        self.assertEqual(spec.target_storage_class, "STANDARD_IA")
        self.assertEqual(spec.storage_class_filter, ("STANDARD",))
        self.assertFalse(spec.failed_only)
        self.assertEqual(spec.priority, 42)
        self.assertEqual(dlg.form_problems(), [])

    def test_restore_filters_archived_objects(self):
        dlg = self._dialog()
        self._choose(dlg, "restore")
        self.assertEqual(dlg.spec().storage_class_filter,
                         batch_ops.ARCHIVED_CLASSES)

    def test_bad_tags_are_a_problem(self):
        dlg = self._dialog()
        dlg.tags.setText("a=1, a=2")
        self.assertTrue(any("twice" in p for p in dlg.form_problems()))
        self.assertFalse(dlg.create())
        self.assertIn("twice", dlg.problems.text())
        self.assertEqual(self.model.created, [])

    def test_create_generated_list(self):
        dlg = self._dialog()
        dlg.tags.setText("team=infra")
        with patch.object(dialogs, "run_with_progress", _inline):
            self.assertTrue(dlg.create())
        self.assertEqual(dlg.job_id, "job-9")
        self.assertEqual(self.model.created[0].tags, (("team", "infra"),))
        self.assertEqual(self.model.calls, [])

    def test_create_csv_reads_the_etag(self):
        dlg = self._dialog()
        self._choose(dlg, "delete_tags")
        dlg.source_csv.setChecked(True)
        dlg.manifest_bucket.setText("m-bucket")
        dlg.manifest_key.setText("list.csv")
        with patch.object(dialogs, "run_with_progress", _inline):
            self.assertTrue(dlg.create())
        self.assertEqual(self.model.calls, [("etag", "m-bucket", "list.csv")])
        self.assertEqual(self.model.created[0].manifest_etag, "etag-x")

    def test_create_inventory_finds_latest_report(self):
        config = {"id": "weekly", "destination_bucket": "inv-bucket"}
        dlg = self._dialog(inventory_configs=[config])
        self._choose(dlg, "delete_tags")
        dlg.source_inventory.setChecked(True)
        with patch.object(dialogs, "run_with_progress", _inline):
            self.assertTrue(dlg.create())
        spec = self.model.created[0]
        self.assertEqual((spec.manifest_bucket, spec.manifest_key,
                          spec.manifest_etag),
                         ("inv-bucket", "inv/2026-12-01/manifest.json",
                          "etag-x"))

    def test_server_error_stays_in_the_dialog(self):
        dlg = self._dialog()
        dlg.tags.setText("team=infra")
        self.model.create_batch_job = lambda spec: (_ for _ in ()).throw(
            RuntimeError("AccessDenied"))
        with patch.object(dialogs, "run_with_progress", _inline):
            self.assertFalse(dlg.create())
        self.assertIn("AccessDenied", dlg.problems.text())
        self.assertEqual(dlg.job_id, "")

    def test_policy_dialog(self):
        dlg = self._dialog()
        with patch.object(dialogs.PolicyDialog, "exec", lambda self: 0):
            shown = dlg.show_policy()
        self.assertIsInstance(shown, dialogs.PolicyDialog)


class BatchJobsDialogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, jobs, read_only=False, highlight=""):
        self.model = _DialogModel()
        self.model.jobs = [batch_ops.summarize_job(j) for j in jobs]
        dlg = BatchJobsDialog(None, self.model, read_only=read_only,
                              highlight=highlight)
        self.addCleanup(dlg.deleteLater)
        return dlg

    def _waiting(self):
        return _job(JobId="w", Status="Suspended",
                    SuspendedCause="AwaitingConfirmation")

    def test_rows_and_highlight(self):
        dlg = self._dialog([_job(JobId="a"), self._waiting()], highlight="w")
        with patch.object(dialogs, "run_with_progress", _inline):
            self.assertTrue(dlg.refresh())
        self.assertEqual(dlg.table.rowCount(), 2)
        self.assertEqual(dlg.selected()["id"], "w")
        self.assertEqual(dlg.table.item(1, 3).text(), "Awaiting confirmation")
        self.assertIn("1 waiting", dlg.status.text())
        self.assertTrue(dlg.run_button.isEnabled())
        self.assertTrue(dlg.cancel_button.isEnabled())

    def test_finished_job_buttons(self):
        dlg = self._dialog([])
        dlg.set_jobs([batch_ops.summarize_job(_job(Status="Complete"))])
        dlg.table.selectRow(0)
        self.assertTrue(dlg.details_button.isEnabled())
        self.assertFalse(dlg.run_button.isEnabled())
        self.assertFalse(dlg.cancel_button.isEnabled())
        self.assertFalse(dlg.priority_button.isEnabled())

    def test_read_only_only_watches(self):
        dlg = self._dialog([], read_only=True)
        dlg.set_jobs([batch_ops.summarize_job(self._waiting())])
        dlg.table.selectRow(0)
        self.assertTrue(dlg.details_button.isEnabled())
        self.assertFalse(dlg.run_button.isEnabled())
        self.assertFalse(dlg.cancel_button.isEnabled())
        self.assertFalse(dlg.priority_button.isEnabled())
        self.assertFalse(dlg.confirm_selected())
        self.assertIn("Read-only", dlg.status.text())

    def test_confirm_asks_then_runs(self):
        dlg = self._dialog([self._waiting()], highlight="w")
        with patch.object(dialogs, "run_with_progress", _inline):
            dlg.refresh()
            with patch.object(QMessageBox, "question",
                              return_value=QMessageBox.StandardButton.No):
                self.assertFalse(dlg.confirm_selected())
            self.assertEqual(self.model.calls, [])
            with patch.object(QMessageBox, "question",
                              return_value=QMessageBox.StandardButton.Yes):
                self.assertTrue(dlg.confirm_selected())
                self.assertTrue(dlg.cancel_selected())
        self.assertEqual(self.model.calls, [("confirm", "w"), ("cancel", "w")])

    def test_priority(self):
        dlg = self._dialog([_job(JobId="a")], highlight="a")
        with patch.object(dialogs, "run_with_progress", _inline):
            dlg.refresh()
            with patch.object(QInputDialog, "getInt", return_value=(50, True)):
                self.assertTrue(dlg.change_priority())
        self.assertEqual(self.model.calls, [("priority", "a", 50)])

    def test_details(self):
        dlg = self._dialog([_job(JobId="a")], highlight="a")
        with patch.object(dialogs, "run_with_progress", _inline):
            dlg.refresh()
            with patch.object(dialogs.QMessageBox, "exec", lambda self: 0):
                box = dlg.show_details()
        self.assertIn("Job a", box.text())

    def test_errors_are_shown_not_raised(self):
        dlg = self._dialog([])

        def boom():
            raise RuntimeError("Throttled")
        self.model.list_batch_jobs = boom
        shown = []
        with patch.object(dialogs, "run_with_progress", _inline), \
                patch.object(dialogs.QMessageBox, "exec",
                             lambda box: shown.append(box.text())):
            self.assertFalse(dlg.refresh())
        self.assertEqual(shown, ["Throttled"])


class BatchWindowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _window(self, read_only=False):
        settings = QSettings("s3duck-tests-batch", "s3duck-tests-batch")
        settings.clear()
        self.addCleanup(settings.clear)
        with patch.object(main_window, "DataModel", _StubModel):
            win = make_main_window(PROJECT_ROOT, settings, read_only=read_only)
        self.addCleanup(win.close)
        return win

    def test_menu_entries(self):
        win = self._window()
        self.assertEqual(win.actBatchJob.text(), "Batch operations…")
        self.assertEqual(win.actBatchJobs.text(), "Batch jobs…")

    def test_refuses_without_a_bucket(self):
        win = self._window()
        win.data_model.bucket = ""
        with patch.object(window_batch.QMessageBox, "information") as info:
            self.assertIsNone(win.open_batch_job())
            self.assertIsNone(win.open_batch_jobs())
        self.assertEqual(info.call_count, 2)
        self.assertIn("Open the bucket", info.call_args[0][2])

    def test_refuses_off_aws(self):
        win = self._window()
        win.data_model.bucket = "bkt"
        win.in_bucket_list_mode = lambda: False
        win.data_model.batch_unavailable_reason = lambda: "not AWS"
        with patch.object(window_batch.QMessageBox, "information") as info:
            self.assertIsNone(win.open_batch_job())
        self.assertEqual(info.call_args[0][2], "not AWS")

    def test_read_only_refuses_creation(self):
        win = self._window(read_only=True)
        win.data_model.bucket = "bkt"
        win.in_bucket_list_mode = lambda: False
        win.data_model.batch_unavailable_reason = lambda: ""
        with patch.object(window_batch.QMessageBox, "information") as info:
            self.assertIsNone(win.open_batch_job())
        self.assertIn("read-only", info.call_args[0][2])

    def test_created_job_saves_role_and_opens_monitor(self):
        win = self._window()
        win.data_model.bucket = "bkt"
        win.in_bucket_list_mode = lambda: False
        win.data_model.batch_unavailable_reason = lambda: ""
        win.data_model.clone_for_worker = lambda: win.data_model
        win.data_model.list_inventory_configurations = lambda: []

        class _Done:
            job_id = "job-7"

            def __init__(self, *_a, **kw):
                self.kw = kw
                self.role = type("R", (), {"text": lambda s: ROLE})()

            def exec(self):
                return QDialog.DialogCode.Accepted

            def summary(self):
                return "tagging"

        opened = []
        win.open_batch_jobs = lambda highlight="": opened.append(highlight)
        with patch.object(window_batch, "run_with_progress", _inline), \
                patch.object(window_batch, "BatchJobDialog", _Done):
            dlg = win.open_batch_job()
        self.assertEqual(opened, ["job-7"])
        self.assertEqual(dlg.kw["inventory_configs"], [])
        self.assertEqual(win.store.get_str(win._batch_role_key(), ""), ROLE)


if __name__ == "__main__":
    unittest.main()
