"""S3 Batch Operations: the job request, its checks, and the policy it needs.

A Batch Operations job runs an operation over a list of objects inside AWS:
tagging, restoring or copying millions of objects without listing them from
here or moving a byte through this machine. Everything that can be decided
without a network is decided here, so the dialog and the S3 layer only pass
values through:

* :class:`JobSpec` is what the user asked for, by name rather than by the
  nested dictionaries CreateJob takes;
* :func:`validate` says what is wrong with it, in sentences;
* :func:`build_create_job` turns it into CreateJob's keyword arguments;
* :func:`job_policies` writes the IAM trust and permissions policies the job's
  role needs -- the step people most often get wrong, and one this app can
  get right because it knows every bucket the job touches;
* :func:`summarize_job` reads ListJobs / DescribeJob rows back.

No Qt and no boto3 here (CorePurityTests).
"""

import json
import re
from dataclasses import dataclass


# What the dialog offers, in the order it offers them.
OPERATIONS = ("tag", "delete_tags", "restore", "storage_class", "copy")
OPERATION_LABELS = {
    "tag": "Replace tags",
    "delete_tags": "Delete all tags",
    "restore": "Restore from Glacier",
    "storage_class": "Change storage class",
    "copy": "Copy to a bucket",
}
# Where the list of objects comes from.
MANIFEST_KINDS = ("generate", "inventory", "csv")

# The classes a Batch copy can write (CreateJob's own enum).
COPY_STORAGE_CLASSES = ("STANDARD", "STANDARD_IA", "ONEZONE_IA",
                        "INTELLIGENT_TIERING", "GLACIER_IR", "GLACIER",
                        "DEEP_ARCHIVE")
# Restores through Batch Operations take these two tiers only.
RESTORE_TIERS = ("BULK", "STANDARD")
ARCHIVED_CLASSES = ("GLACIER", "DEEP_ARCHIVE")

DEFAULT_REPORT_PREFIX = "s3duck-batch-reports"
DEFAULT_PRIORITY = 10
# A Batch copy is a single CopyObject per object, which S3 refuses above
# 5 GiB; the job reports those as failed tasks rather than refusing up front.
COPY_SIZE_LIMIT = 5 * 1024 ** 3

MAX_TAGS = 10          # S3's per-object limit
MAX_TAG_KEY = 128
MAX_TAG_VALUE = 256
MAX_DESCRIPTION = 256
MAX_REPORT_PREFIX = 512
MAX_PRIORITY = 2147483647

_ROLE_ARN = re.compile(
    r"^arn:(aws|aws-cn|aws-us-gov):iam::\d{12}:role/[\w+=,.@/-]{1,512}$")
_BUCKET = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")

# Statuses a job can still be steered from.
_CANCELLABLE = {"New", "Preparing", "Ready", "Active", "Paused", "Pausing",
                "Suspended"}
_FINISHED = {"Complete", "Cancelled", "Failed"}


@dataclass
class JobSpec:
    """One job, as the user described it."""
    operation: str
    source_bucket: str
    region: str
    role_arn: str = ""
    manifest_kind: str = "generate"
    # generate: every object under this prefix, optionally of these classes.
    prefix: str = ""
    storage_class_filter: tuple = ()
    # inventory / csv: the manifest object, and its ETag (CreateJob pins it).
    manifest_bucket: str = ""
    manifest_key: str = ""
    manifest_etag: str = ""
    # tag
    tags: tuple = ()                 # ((key, value), ...)
    # restore
    restore_days: int = 7
    restore_tier: str = "BULK"
    # storage_class / copy
    target_storage_class: str = ""
    dest_bucket: str = ""
    dest_prefix: str = ""
    # report
    report_bucket: str = ""
    report_prefix: str = DEFAULT_REPORT_PREFIX
    failed_only: bool = True
    priority: int = DEFAULT_PRIORITY
    description: str = ""
    confirm: bool = True


def partition_for(region) -> str:
    """The ARN partition a region belongs to."""
    region = str(region or "")
    if region.startswith("cn-"):
        return "aws-cn"
    if region.startswith("us-gov-"):
        return "aws-us-gov"
    return "aws"


def bucket_arn(bucket, region) -> str:
    return f"arn:{partition_for(region)}:s3:::{bucket}"


def object_arn(bucket, key, region) -> str:
    return f"arn:{partition_for(region)}:s3:::{bucket}/{key}"


def parse_tags(text) -> tuple:
    """
    ``"team=infra, project=duck"`` as ``(("team", "infra"), ...)``.

    Raises ValueError with a sentence naming the problem. A key with no
    value is allowed (``archived``), as S3 allows an empty value.
    """
    pairs = []
    seen = set()
    for chunk in re.split(r"[,\n]", str(text or "")):
        chunk = chunk.strip()
        if not chunk:
            continue
        key, _, value = chunk.partition("=")
        key, value = key.strip(), value.strip()
        if not key:
            raise ValueError(f"'{chunk}' has no tag key.")
        if len(key) > MAX_TAG_KEY:
            raise ValueError(f"Tag key '{key[:20]}…' is longer than "
                             f"{MAX_TAG_KEY} characters.")
        if len(value) > MAX_TAG_VALUE:
            raise ValueError(f"The value of '{key}' is longer than "
                             f"{MAX_TAG_VALUE} characters.")
        if key in seen:
            raise ValueError(f"Tag '{key}' is given twice.")
        seen.add(key)
        pairs.append((key, value))
    if len(pairs) > MAX_TAGS:
        raise ValueError(f"S3 allows at most {MAX_TAGS} tags per object; "
                         f"{len(pairs)} were given.")
    return tuple(pairs)


def _norm_prefix(prefix) -> str:
    return str(prefix or "").lstrip("/")


def validate(spec: JobSpec, *, generator_supported=True) -> list:
    """Everything wrong with *spec*, as sentences; empty when it can be sent."""
    problems = []
    if spec.operation not in OPERATIONS:
        problems.append(f"Unknown operation '{spec.operation}'.")
    if not spec.source_bucket:
        problems.append("Open the bucket the job should run on.")
    if not spec.region:
        problems.append("The bucket's region is not known yet; open the "
                        "bucket first.")
    if not _ROLE_ARN.match(str(spec.role_arn or "").strip()):
        problems.append(
            "The IAM role must be a role ARN, such as "
            "arn:aws:iam::123456789012:role/s3-batch-operations. S3 assumes "
            "it to do the work; \"IAM policy for this job…\" shows what it "
            "needs.")

    if spec.manifest_kind not in MANIFEST_KINDS:
        problems.append(f"Unknown object list '{spec.manifest_kind}'.")
    elif spec.manifest_kind == "generate":
        if not generator_supported:
            problems.append(
                "The installed boto3 is too old to let S3 build the object "
                "list; use an inventory report or a CSV manifest instead.")
        unknown = [c for c in spec.storage_class_filter
                   if c not in COPY_STORAGE_CLASSES]
        if unknown:
            problems.append(f"Unknown storage class filter: {', '.join(unknown)}.")
    else:
        if not spec.manifest_bucket or not spec.manifest_key:
            problems.append("Name the bucket and key of the manifest.")
        elif not spec.manifest_etag:
            problems.append("The manifest's ETag could not be read; check that "
                            "it exists.")

    if spec.operation == "tag" and not spec.tags:
        problems.append("Give at least one tag (key=value).")
    if spec.operation == "restore":
        if spec.restore_tier not in RESTORE_TIERS:
            problems.append("Batch restores use the Bulk or Standard tier.")
        if not (1 <= int(spec.restore_days or 0) <= 36500):
            problems.append("Keep the restored copy for 1 to 36 500 days.")
    if spec.operation in ("storage_class", "copy"):
        if spec.target_storage_class and \
                spec.target_storage_class not in COPY_STORAGE_CLASSES:
            problems.append(f"S3 Batch cannot write the "
                            f"{spec.target_storage_class} class.")
    if spec.operation == "storage_class" and not spec.target_storage_class:
        problems.append("Choose the storage class to change to.")
    if spec.operation == "copy":
        if not _BUCKET.match(str(spec.dest_bucket or "")):
            problems.append("Name the destination bucket.")
        elif (spec.dest_bucket == spec.source_bucket
              and not _norm_prefix(spec.dest_prefix)
              and not spec.target_storage_class):
            problems.append(
                "Copying a bucket onto itself with no key prefix and no new "
                "storage class would rewrite every object unchanged; use "
                "\"Change storage class\", or give a key prefix.")

    if not _BUCKET.match(str(spec.report_bucket or "")):
        problems.append("Name the bucket the completion report goes to.")
    if len(_norm_prefix(spec.report_prefix)) > MAX_REPORT_PREFIX:
        problems.append("The report prefix is too long.")
    if not (0 <= int(spec.priority) <= MAX_PRIORITY):
        problems.append("Priority must be 0 or more.")
    if len(describe(spec)) > MAX_DESCRIPTION:
        problems.append(f"The description is longer than {MAX_DESCRIPTION} "
                        "characters.")
    return problems


def describe(spec: JobSpec) -> str:
    """The job's description: the user's, or one that says what it does."""
    if str(spec.description or "").strip():
        return str(spec.description).strip()
    scope = f"{spec.source_bucket}/{_norm_prefix(spec.prefix)}" \
        if spec.manifest_kind == "generate" else spec.source_bucket
    label = OPERATION_LABELS.get(spec.operation, spec.operation)
    return f"S3 Duck: {label} — {scope}"[:MAX_DESCRIPTION]


def build_operation(spec: JobSpec) -> dict:
    op = spec.operation
    if op == "tag":
        return {"S3PutObjectTagging": {
            "TagSet": [{"Key": k, "Value": v} for k, v in spec.tags]}}
    if op == "delete_tags":
        return {"S3DeleteObjectTagging": {}}
    if op == "restore":
        return {"S3InitiateRestoreObject": {
            "ExpirationInDays": int(spec.restore_days),
            "GlacierJobTier": spec.restore_tier}}
    if op in ("storage_class", "copy"):
        target = spec.source_bucket if op == "storage_class" else spec.dest_bucket
        copy = {
            "TargetResource": bucket_arn(target, spec.region),
            # Keep the object's own headers and user metadata; only the
            # class (and, for a copy, the place) changes.
            "MetadataDirective": "COPY",
        }
        if spec.target_storage_class:
            copy["StorageClass"] = spec.target_storage_class
        if op == "copy" and _norm_prefix(spec.dest_prefix):
            copy["TargetKeyPrefix"] = _norm_prefix(spec.dest_prefix)
        return {"S3PutObjectCopy": copy}
    raise ValueError(f"Unknown operation '{op}'")


def build_manifest(spec: JobSpec) -> dict:
    """``{"Manifest": …}`` or ``{"ManifestGenerator": …}``."""
    if spec.manifest_kind == "generate":
        filt = {}
        prefix = _norm_prefix(spec.prefix)
        if prefix:
            filt["KeyNameConstraint"] = {"MatchAnyPrefix": [prefix]}
        if spec.storage_class_filter:
            filt["MatchAnyStorageClass"] = list(spec.storage_class_filter)
        generator = {
            "SourceBucket": bucket_arn(spec.source_bucket, spec.region),
            # The list S3 builds is not kept: the report already names every
            # object that failed, and a second artefact is one more thing to
            # find a home and a policy for.
            "EnableManifestOutput": False,
        }
        if filt:
            generator["Filter"] = filt
        return {"ManifestGenerator": {"S3JobManifestGenerator": generator}}
    if spec.manifest_kind == "inventory":
        spec_ = {"Format": "S3InventoryReport_CSV_20161130"}
    else:
        spec_ = {"Format": "S3BatchOperations_CSV_20180820",
                 "Fields": ["Bucket", "Key"]}
    return {"Manifest": {
        "Spec": spec_,
        "Location": {
            "ObjectArn": object_arn(spec.manifest_bucket, spec.manifest_key,
                                    spec.region),
            "ETag": str(spec.manifest_etag).strip('"'),
        },
    }}


def build_report(spec: JobSpec) -> dict:
    report = {
        "Bucket": bucket_arn(spec.report_bucket, spec.region),
        "Format": "Report_CSV_20180820",
        "Enabled": True,
        "ReportScope": "FailedTasksOnly" if spec.failed_only else "AllTasks",
    }
    prefix = _norm_prefix(spec.report_prefix).rstrip("/")
    if prefix:
        report["Prefix"] = prefix
    return report


def build_create_job(spec: JobSpec, account_id, token) -> dict:
    """CreateJob's keyword arguments for *spec*."""
    params = {
        "AccountId": str(account_id),
        "ConfirmationRequired": bool(spec.confirm),
        "Operation": build_operation(spec),
        "Report": build_report(spec),
        "ClientRequestToken": str(token)[:64],
        "Priority": int(spec.priority),
        "RoleArn": str(spec.role_arn).strip(),
        "Description": describe(spec),
    }
    params.update(build_manifest(spec))
    return params


TRUST_POLICY = {
    "Version": "2012-10-17",
    "Statement": [{
        "Effect": "Allow",
        "Principal": {"Service": "batchoperations.s3.amazonaws.com"},
        "Action": "sts:AssumeRole",
    }],
}


def job_policies(spec: JobSpec) -> tuple:
    """
    ``(trust_json, permissions_json)`` for the role *spec* runs as.

    Scoped to exactly the buckets the job touches: the source objects, the
    manifest (or, when S3 builds the list, the source bucket's listing), the
    destination of a copy, and the report location.
    """
    region = spec.region
    src = bucket_arn(spec.source_bucket, region)
    statements = []

    def allow(sid, actions, resources):
        statements.append({"Sid": sid, "Effect": "Allow",
                           "Action": sorted(set(actions)),
                           "Resource": resources if len(resources) > 1
                           else resources[0]})

    op = spec.operation
    if op == "tag":
        allow("TagObjects", ["s3:PutObjectTagging", "s3:PutObjectVersionTagging"],
              [f"{src}/*"])
    elif op == "delete_tags":
        allow("UntagObjects", ["s3:DeleteObjectTagging",
                               "s3:DeleteObjectVersionTagging"], [f"{src}/*"])
    elif op == "restore":
        allow("RestoreObjects", ["s3:RestoreObject"], [f"{src}/*"])
    elif op in ("storage_class", "copy"):
        target = src if op == "storage_class" else bucket_arn(spec.dest_bucket,
                                                              region)
        allow("ReadSourceObjects",
              ["s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectAcl",
               "s3:GetObjectTagging", "s3:GetObjectVersionTagging",
               "s3:ListBucket"], [src, f"{src}/*"])
        allow("WriteCopies", ["s3:PutObject", "s3:PutObjectAcl",
                              "s3:PutObjectTagging"], [f"{target}/*"])

    if spec.manifest_kind == "generate":
        allow("BuildObjectList", ["s3:ListBucket", "s3:ListBucketVersions"],
              [src])
    elif spec.manifest_kind == "inventory":
        # The manifest names data files beside it, under the same bucket.
        allow("ReadInventory", ["s3:GetObject", "s3:GetObjectVersion"],
              [f"{bucket_arn(spec.manifest_bucket, region)}/*"])
    else:
        allow("ReadManifest", ["s3:GetObject", "s3:GetObjectVersion"],
              [object_arn(spec.manifest_bucket, spec.manifest_key, region)])

    report = bucket_arn(spec.report_bucket, region)
    prefix = _norm_prefix(spec.report_prefix).rstrip("/")
    allow("WriteReport", ["s3:PutObject"],
          [f"{report}/{prefix}/*" if prefix else f"{report}/*"])
    allow("ReportBucketLocation", ["s3:GetBucketLocation"], [report])

    permissions = {"Version": "2012-10-17", "Statement": statements}
    return (json.dumps(TRUST_POLICY, indent=2),
            json.dumps(permissions, indent=2))


def operation_label(operation) -> str:
    """A ListJobs/DescribeJob operation, in the dialog's words."""
    if isinstance(operation, dict):
        names = list(operation)
        name = names[0] if names else ""
    else:
        name = str(operation or "")
    return {
        "S3PutObjectTagging": "Replace tags",
        "S3DeleteObjectTagging": "Delete all tags",
        "S3InitiateRestoreObject": "Restore from Glacier",
        "S3PutObjectCopy": "Copy",
        "S3PutObjectAcl": "Set ACL",
        "S3PutObjectRetention": "Object Lock retention",
        "S3PutObjectLegalHold": "Legal hold",
        "S3ReplicateObject": "Replicate",
        "LambdaInvoke": "Invoke Lambda",
        "S3ComputeObjectChecksum": "Compute checksum",
        "S3UpdateObjectEncryption": "Update encryption",
    }.get(name, name or "?")


def awaiting_confirmation(job) -> bool:
    return (str(job.get("Status")) == "Suspended"
            and "confirm" in str(job.get("SuspendedCause") or "").lower())


def can_confirm(job) -> bool:
    return awaiting_confirmation(job)


def can_cancel(job) -> bool:
    return str(job.get("Status")) in _CANCELLABLE


def is_finished(job) -> bool:
    return str(job.get("Status")) in _FINISHED


def summarize_job(job) -> dict:
    """One ListJobs or DescribeJob row as plain values for a table."""
    progress = job.get("ProgressSummary") or {}
    total = int(progress.get("TotalNumberOfTasks") or 0)
    ok = int(progress.get("NumberOfTasksSucceeded") or 0)
    failed = int(progress.get("NumberOfTasksFailed") or 0)
    created = job.get("CreationTime")
    status = str(job.get("Status") or "")
    shown = status
    if awaiting_confirmation(job):
        shown = "Awaiting confirmation"
    return {
        "id": str(job.get("JobId") or ""),
        "description": str(job.get("Description") or ""),
        "operation": operation_label(job.get("Operation")),
        "status": status,
        "status_text": shown,
        "priority": int(job.get("Priority") or 0),
        "total": total,
        "succeeded": ok,
        "failed": failed,
        "progress_text": (f"{ok + failed:,} / {total:,}" if total else "—")
                         + (f" ({failed:,} failed)" if failed else ""),
        "created": created.strftime("%Y-%m-%d %H:%M")
                   if hasattr(created, "strftime") else str(created or ""),
        "awaiting_confirmation": awaiting_confirmation(job),
        "can_confirm": can_confirm(job),
        "can_cancel": can_cancel(job),
        "finished": is_finished(job),
    }


def describe_job_details(job) -> str:
    """A DescribeJob answer as readable lines for the details pane."""
    s = summarize_job(job)
    lines = [
        f"Job {s['id']}",
        f"{s['operation']} — {s['status_text']}",
        f"Description: {s['description'] or '—'}",
        f"Priority: {s['priority']}",
        f"Created: {s['created'] or '—'}",
        f"Tasks: {s['progress_text']}",
    ]
    if job.get("StatusUpdateReason"):
        lines.append(f"Status reason: {job['StatusUpdateReason']}")
    if job.get("SuspendedCause"):
        lines.append(f"Suspended: {job['SuspendedCause']}")
    for reason in job.get("FailureReasons") or []:
        lines.append(f"Failure: {reason.get('FailureCode', '')} "
                     f"{reason.get('FailureReason', '')}".strip())
    report = job.get("Report") or {}
    if report.get("Enabled"):
        where = str(report.get("Bucket") or "").split(":::")[-1]
        prefix = report.get("Prefix") or ""
        lines.append(f"Report: s3://{where}/{prefix + '/' if prefix else ''}"
                     f"job-{s['id']}/ ({report.get('ReportScope', '')})")
    if job.get("RoleArn"):
        lines.append(f"Role: {job['RoleArn']}")
    return "\n".join(lines)
