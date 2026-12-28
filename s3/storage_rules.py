"""Object Ownership and Intelligent-Tiering archive configurations."""

import botocore.exceptions

from core.tiering import OWNERSHIP_MODES


class StorageRulesMixin:
    """Two bucket documents that decide who owns an object and how far it
    may cool."""

    def get_object_ownership(self) -> str:
        """
        The bucket's ObjectOwnership, or "" when none was ever set.

        A server without the call raises: "" would read as "nothing set yet"
        and offer to set it.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        try:
            resp = self.client.get_bucket_ownership_controls(
                Bucket=self.bucket)
        except botocore.exceptions.ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "OwnershipControlsNotFoundError":
                return ""
            raise
        for rule in (resp.get("OwnershipControls") or {}).get("Rules") or []:
            if rule.get("ObjectOwnership"):
                return str(rule["ObjectOwnership"])
        return ""

    def put_object_ownership(self, mode, log_fn=None):
        self._guard_write()
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        if mode not in OWNERSHIP_MODES:
            raise ValueError(f"unsupported object ownership: {mode}")
        try:
            self.client.put_bucket_ownership_controls(
                Bucket=self.bucket,
                OwnershipControls={"Rules": [{"ObjectOwnership": mode}]})
        except botocore.exceptions.ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code == "InvalidBucketAclWithObjectOwnership":
                raise ValueError(
                    "S3 refused: the bucket's own ACL still grants access to "
                    "someone other than its owner. Remove those grants "
                    "(Bucket ACL…), moving them to the bucket policy if they "
                    "are needed, and try again.") from exc
            raise
        if log_fn:
            log_fn(f"object ownership on {self.bucket}: {mode}")

    def _require_tiering(self):
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        # Asked before the request, not after: a server that ignores the
        # unknown query string answers a different question altogether (a
        # bucket listing for the read, a bucket creation for the write).
        if not self.is_aws_endpoint():
            raise ValueError(
                "S3 Intelligent-Tiering is an AWS storage class; this "
                "server does not have it.")

    def list_tiering_configurations(self) -> list:
        """Every Intelligent-Tiering configuration, as the service returns it."""
        self._require_tiering()
        out, token = [], None
        while True:
            params = {"Bucket": self.bucket}
            if token:
                params["ContinuationToken"] = token
            resp = self.client.list_bucket_intelligent_tiering_configurations(
                **params)
            out.extend(resp.get("IntelligentTieringConfigurationList") or [])
            token = resp.get("NextContinuationToken")
            if not resp.get("IsTruncated") or not token:
                return out

    def put_tiering_configuration(self, config, log_fn=None):
        """Create the configuration, or replace the one with the same Id."""
        self._guard_write()
        self._require_tiering()
        self.client.put_bucket_intelligent_tiering_configuration(
            Bucket=self.bucket, Id=config["Id"],
            IntelligentTieringConfiguration=dict(config))
        if log_fn:
            log_fn(f"wrote the tiering configuration {config['Id']} to "
                   f"{self.bucket}")

    def delete_tiering_configuration(self, config_id, log_fn=None):
        self._guard_write()
        self._require_tiering()
        self.client.delete_bucket_intelligent_tiering_configuration(
            Bucket=self.bucket, Id=str(config_id))
        if log_fn:
            log_fn(f"removed the tiering configuration {config_id} from "
                   f"{self.bucket}")
