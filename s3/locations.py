"""Access points and S3 Express directory buckets, as places to browse.

botocore routes both by itself, but only when nobody pinned an endpoint, and
every client here is built for one. The rules below are hooks on the client:
they cover the managed transfers, the paginators and the presigner, none of
which would be reached by checking the bucket at each call.
"""

import botocore.exceptions

from core.bucket_names import (
    ACCESS_POINT, ALIAS, DIRECTORY, EXPRESS_REGIONS,
    directory_control_endpoint, directory_endpoint, is_arn, is_aws_host,
    location_kind, location_problem, location_region, location_url,
    slashed_arn,
)
from urllib.parse import urlparse

# What AWS documents an access point (or its alias) as answering.
ACCESS_POINT_OPERATIONS = frozenset((
    "AbortMultipartUpload", "CompleteMultipartUpload", "CopyObject",
    "CreateMultipartUpload", "DeleteObject", "DeleteObjectTagging",
    "DeleteObjects", "GetBucketAcl", "GetBucketCors", "GetBucketLocation",
    "GetBucketNotificationConfiguration", "GetBucketPolicy", "GetObject",
    "GetObjectAcl", "GetObjectAttributes", "GetObjectLegalHold",
    "GetObjectRetention", "GetObjectTagging", "HeadBucket", "HeadObject",
    "ListMultipartUploads", "ListObjectVersions", "ListObjects",
    "ListObjectsV2", "ListParts", "PutObject", "PutObjectAcl",
    "PutObjectLegalHold", "PutObjectRetention", "PutObjectTagging",
    "RestoreObject", "SelectObjectContent", "UploadPart", "UploadPartCopy"))
DIRECTORY_OPERATIONS = frozenset((
    "AbortMultipartUpload", "CompleteMultipartUpload", "CopyObject",
    "CreateBucket", "CreateMultipartUpload", "CreateSession", "DeleteBucket",
    "DeleteBucketEncryption", "DeleteBucketLifecycle", "DeleteBucketPolicy",
    "DeleteObject", "DeleteObjects", "GetBucketEncryption",
    "GetBucketLifecycleConfiguration", "GetBucketPolicy", "GetObject",
    "GetObjectAttributes", "HeadBucket", "HeadObject", "ListMultipartUploads",
    "ListObjectsV2", "ListParts", "PutBucketEncryption",
    "PutBucketLifecycleConfiguration", "PutBucketPolicy", "PutObject",
    "RenameObject", "UploadPart", "UploadPartCopy"))

# Request members a directory bucket refuses, and what to call them.
_DIRECTORY_REFUSED = {
    "Tagging": "object tags", "ACL": "ACLs", "GrantRead": "ACLs",
    "GrantReadACP": "ACLs", "GrantWriteACP": "ACLs",
    "GrantFullControl": "ACLs", "ObjectLockMode": "Object Lock",
    "ObjectLockRetainUntilDate": "Object Lock",
    "ObjectLockLegalHoldStatus": "Object Lock",
    "WebsiteRedirectLocation": "website redirects",
}
_FILTER = "s3duck-listing-filter"


class LocationUnsupported(botocore.exceptions.ClientError):
    """
    Refused here, before a request: this kind of location has no such thing.

    Reads as the NotImplemented a server without the feature answers, which
    every optional read already treats as "nothing there".
    """

    def __init__(self, text, operation):
        super().__init__(
            {"Error": {"Code": "NotImplemented", "Message": text},
             "ResponseMetadata": {"HTTPStatusCode": 501}}, operation)
        self.text = text

    def __str__(self):
        return self.text


def _words(operation) -> str:
    """"GetBucketVersioning" as "get bucket versioning"."""
    return "".join(" " + c.lower() if c.isupper() else c
                   for c in operation).strip()


def _location_params(params, model, context, endpoint):
    """
    *params* as the location they name takes them; None to leave them.

    A copy is returned rather than the dict changed: a paginator passes the
    same one for every page.
    """
    if not isinstance(params, dict):
        return None
    source = params.get("CopySource")
    changed = None
    if isinstance(source, dict) and is_arn(source.get("Bucket")):
        changed = dict(params, CopySource=dict(
            source, Bucket=slashed_arn(source["Bucket"])))
    bucket = params.get("Bucket")
    kind = location_kind(bucket, endpoint) if bucket else ""
    if not kind:
        return changed
    name = model.name
    problem = location_problem(bucket, endpoint)
    if problem:
        raise LocationUnsupported(problem, name)
    allowed = (DIRECTORY_OPERATIONS if kind == DIRECTORY
               else ACCESS_POINT_OPERATIONS)
    if name not in allowed:
        what = ("A directory bucket (S3 Express One Zone)"
                if kind == DIRECTORY else "An access point")
        raise LocationUnsupported(
            f"{what} does not support this ({_words(name)}).", name)
    if kind != DIRECTORY:
        return changed
    params = changed or dict(params)
    for member, what in _DIRECTORY_REFUSED.items():
        if params.get(member):
            raise LocationUnsupported(
                f"A directory bucket (S3 Express One Zone) has no {what}.",
                name)
    # The only class there is, and the only payer. Neither changes what is
    # stored, so a profile's upload settings do not have to know.
    if params.get("StorageClass") != "EXPRESS_ONEZONE":
        params.pop("StorageClass", None)
    params.pop("RequestPayer", None)
    if name in ("ListObjectsV2", "ListMultipartUploads"):
        _whole_folder(params, context)
    return params


def _whole_folder(params, context):
    """
    Ask a directory bucket for the folder a listing falls in.

    Its prefixes must end in "/" and it has no StartAfter, both of which are
    filters on names it can be asked for: _keep_listed applies them.
    """
    prefix = params.get("Prefix") or ""
    after = params.pop("StartAfter", "") or ""
    folder = prefix[:prefix.rfind("/") + 1]
    if folder == prefix and not after:
        return
    params["Prefix"] = folder
    # A page of one would be one name of the folder, not of the prefix.
    params.pop("MaxKeys", None)
    if isinstance(context, dict):
        context[_FILTER] = (prefix, after)


def _keep_listed(parsed=None, context=None, **_kwargs):
    wanted = (context or {}).get(_FILTER) if isinstance(context, dict) else None
    if not wanted or not isinstance(parsed, dict):
        return
    prefix, after = wanted

    def kept(name):
        return str(name or "").startswith(prefix) and (
            not after or str(name) > after)

    for group, field in (("Contents", "Key"), ("Uploads", "Key"),
                         ("CommonPrefixes", "Prefix")):
        if parsed.get(group):
            parsed[group] = [row for row in parsed[group]
                             if kept(row.get(field))]
    if "KeyCount" in parsed:
        parsed["KeyCount"] = (len(parsed.get("Contents") or [])
                              + len(parsed.get("CommonPrefixes") or []))
    if "Prefix" in parsed:
        parsed["Prefix"] = prefix


def _own_host(builtins=None, params=None, context=None, **_kwargs):
    """Let botocore pick the host of an access point or directory bucket."""
    given = (context or {}).get("input_params") or params or {}
    bucket = given.get("Bucket")
    pinned = (builtins or {}).get("SDK::Endpoint")
    if not pinned or location_kind(bucket, pinned) not in (
            ACCESS_POINT, DIRECTORY):
        return
    host = (urlparse(str(pinned)).hostname or "").lower()
    if ".vpce." in host:
        # A VPC endpoint is a choice of route, and serves access points too.
        return
    builtins["SDK::Endpoint"] = None
    builtins["AWS::S3::UseArnRegion"] = True
    builtins["AWS::UseDualStack"] = ".dualstack." in host
    builtins["AWS::UseFIPS"] = "s3-fips." in host


def register_location_rules(client, endpoint):
    """Teach *client*, built for *endpoint*, about the names above."""
    events = client.meta.events

    def _params(params=None, model=None, context=None, **_kwargs):
        return _location_params(params, model, context, endpoint)

    # Last: requester-pays and SSE-C change the same dict in place.
    events.register_last("provide-client-params.s3", _params)
    events.register("before-endpoint-resolution.s3", _own_host)
    events.register("after-call.s3.ListObjectsV2", _keep_listed)
    events.register("after-call.s3.ListMultipartUploads", _keep_listed)
    return client


class LocationMixin:
    """Access points and S3 Express directory buckets, as places to browse."""

    def location_kind(self, bucket=None) -> str:
        """What *bucket* (the open one by default) is; "" for a bucket."""
        return location_kind(
            self.bucket if bucket is None else bucket,
            getattr(self, "profile_endpoint_url", "")
            or getattr(self, "endpoint_url", ""))

    def in_directory_bucket(self) -> bool:
        return self.location_kind() == DIRECTORY

    def refuse_location(self, bucket):
        """Raise when *bucket* is an address this profile cannot open."""
        problem = location_problem(
            bucket, self.profile_endpoint_url or self.endpoint_url)
        if problem:
            raise ValueError(problem)

    def _routed_binding(self, bucket):
        """
        ``(endpoint, region, use_path)`` when the name alone decides them.

        None for a bucket whose endpoint has to be found by asking.
        """
        kind = self.location_kind(bucket)
        if not kind:
            return None
        if kind == ALIAS:
            return None
        self.refuse_location(bucket)
        region = location_region(bucket)
        if kind == DIRECTORY:
            if not region:
                raise ValueError(
                    f"The Availability Zone in '{bucket}' is not known.")
            return directory_endpoint(bucket), region, False
        base = self.profile_endpoint_url or self.endpoint_url
        return (self.build_region_swapped_endpoint(base, region) or base,
                region, False)

    def _copy_client(self, dst_bucket):
        """
        The client a server-side copy into *dst_bucket* is sent with.

        The source's, except into a directory bucket: requests there are
        signed for another service, with keys of a session of its own.
        """
        if (dst_bucket == self.bucket
                or self.location_kind(dst_bucket) != DIRECTORY):
            return self.client
        endpoint, region, use_path = self._routed_binding(dst_bucket)
        return self._make_client(endpoint_url=endpoint, region=region,
                                 use_path=use_path)

    def location_base_url(self) -> str:
        """
        The root of the open access point or directory bucket, or "".

        None of them can be addressed as a path under the shared endpoint.
        """
        if self.location_kind() == ALIAS:
            return self.endpoint_url.rstrip("/").replace(
                "://", f"://{self.bucket}.", 1)
        return location_url(self.bucket) if self.location_kind() else ""

    def list_directory_buckets(self) -> list:
        """
        Names of the account's directory buckets in the profile's region.

        Empty when there is nowhere to ask, and when asking was refused: the
        permission is a separate one that few policies grant, and its absence
        must not cost the list of ordinary buckets.
        """
        region = self.profile_region or self.region_name or "us-east-1"
        endpoint = self.profile_endpoint_url or self.endpoint_url
        if region not in EXPRESS_REGIONS or not is_aws_host(endpoint):
            return []
        cache = getattr(self, "account_cache", None)
        slot = ("no-directory-buckets", endpoint, region,
                self.credential_identity)
        if cache is not None and cache.get(slot):
            return []
        names, token = [], ""
        try:
            client = self._make_client(
                endpoint_url=directory_control_endpoint(region),
                region=region, use_path=False)
            while True:
                page = client.list_directory_buckets(
                    **({"ContinuationToken": token} if token else {}))
                names += [str(row["Name"]) for row in page.get("Buckets") or []]
                token = page.get("ContinuationToken")
                if not token or not isinstance(token, str):
                    return names
        except Exception:
            if cache is not None:
                cache[slot] = True
            return names

