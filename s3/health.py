"""Reading everything a bucket health check looks at."""

import botocore.exceptions

from core.acl import parse_acl
from core.bucket_health import Unread, judge_bucket, stale_uploads
from core.errors import TransferCancelled
from s3.common import run_parallel

_UNSUPPORTED = {"NotImplemented", "XNotImplemented", "MethodNotAllowed",
                "UnsupportedOperation"}
_ABSENT = {
    "NoSuchPublicAccessBlockConfiguration", "NoSuchBucketPolicy",
    "NoSuchBucketPolicyError", "OwnershipControlsNotFoundError",
    "ServerSideEncryptionConfigurationNotFoundError",
    "NoSuchLifecycleConfiguration", "NoSuchLifecycleConfigurationError"}
_DENIED = {"AccessDenied", "AllAccessDisabled", "UnauthorizedAccess"}
# What each answer needs; the policy action is not always the call's name.
_PERMISSIONS = {
    "block": "s3:GetBucketPublicAccessBlock",
    "policy": "s3:GetBucketPolicy",
    "policy_status": "s3:GetBucketPolicyStatus",
    "acl": "s3:GetBucketAcl",
    "ownership": "s3:GetBucketOwnershipControls",
    "encryption": "s3:GetEncryptionConfiguration",
    "versioning": "s3:GetBucketVersioning",
    "lifecycle": "s3:GetLifecycleConfiguration",
    "uploads": "s3:ListBucketMultipartUploads",
}


class HealthMixin:
    """One pass over a bucket's settings, for a report."""

    HEALTH_WORKERS = 5
    # Abandoned uploads sized: one request each.
    HEALTH_SIZED_UPLOADS = 200

    def read_bucket_health(self, cancel_event=None) -> dict:
        """
        The facts judge_bucket judges. Reads only.

        The getters behind the settings dialog are not used where they turn
        a refusal into "nothing is set": here that would be reported as the
        state of the bucket.
        """
        self._require_bucket()
        client, name = self.client, self.bucket

        def _encryption():
            config = client.get_bucket_encryption(Bucket=name).get(
                "ServerSideEncryptionConfiguration") or {}
            for rule in config.get("Rules") or []:
                default = rule.get("ApplyServerSideEncryptionByDefault") or {}
                if default.get("SSEAlgorithm"):
                    return {"sse": str(default["SSEAlgorithm"]),
                            "kms_key": str(default.get("KMSMasterKeyID")
                                           or "")}
            return None

        def _ownership():
            controls = client.get_bucket_ownership_controls(
                Bucket=name).get("OwnershipControls") or {}
            return next((rule["ObjectOwnership"]
                         for rule in controls.get("Rules") or []
                         if rule.get("ObjectOwnership")), "")

        def _uploads():
            uploads = self.list_multipart_uploads(cancel_event=cancel_event)

            def _size(upload):
                try:
                    upload["size"] = self._multipart_upload_size(
                        client, name, upload["key"], upload["upload_id"])
                except botocore.exceptions.ClientError:
                    pass    # finished or aborted meanwhile, or not ours
            run_parallel(stale_uploads(uploads)[:self.HEALTH_SIZED_UPLOADS],
                         _size, self.UPLOAD_SIZING_WORKERS,
                         cancel_event=cancel_event)
            return uploads

        reads = {
            "block": lambda: client.get_public_access_block(
                Bucket=name)["PublicAccessBlockConfiguration"],
            "policy": lambda: client.get_bucket_policy(
                Bucket=name).get("Policy"),
            "policy_status": lambda: (client.get_bucket_policy_status(
                Bucket=name).get("PolicyStatus") or {}).get("IsPublic"),
            "acl": lambda: parse_acl(client.get_bucket_acl(Bucket=name)),
            "ownership": _ownership,
            "encryption": _encryption,
            "versioning": lambda: client.get_bucket_versioning(
                Bucket=name).get("Status") or "",
            "lifecycle": lambda: client.get_bucket_lifecycle_configuration(
                Bucket=name).get("Rules"),
            "uploads": _uploads,
        }
        facts = {}

        def _read(what):
            try:
                facts[what] = reads[what]()
            except TransferCancelled:
                raise
            except botocore.exceptions.ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                if code in _ABSENT:
                    facts[what] = None
                elif code in _UNSUPPORTED:
                    facts[what] = Unread("This server has no such setting.",
                                         unsupported=True)
                elif code in _DENIED:
                    facts[what] = Unread(
                        f"These credentials may not read it: {_PERMISSIONS[what]}"
                        " is missing.")
                else:
                    facts[what] = Unread(f"It could not be read: {exc}")

        run_parallel(list(reads), _read, self.HEALTH_WORKERS,
                     cancel_event=cancel_event)
        if cancel_event is not None and cancel_event.is_set():
            raise TransferCancelled("cancelled")
        return facts

    def check_bucket_health(self, cancel_event=None) -> list:
        return judge_bucket(self.read_bucket_health(cancel_event),
                            aws=self.is_aws_endpoint())
