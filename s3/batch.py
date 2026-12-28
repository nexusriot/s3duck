"""S3 Batch Operations: creating jobs and steering them.

Batch Operations is an AWS control-plane API (``s3control``), not part of the
S3 protocol, so it is reached on its own endpoint -- not the profile's S3
endpoint -- with the profile's keys, proxy and CA bundle. Every job also
needs the account ID, which comes from STS.

The job is described and checked in core.batch_ops; this module only sends it.
"""

import uuid

import botocore.config
import botocore.session

from core.batch_ops import build_create_job, summarize_job, validate


class BatchOpsMixin:
    """Create, list and steer S3 Batch Operations jobs."""

    def batch_unavailable_reason(self) -> str:
        """Why this profile cannot use Batch Operations, or ""."""
        if not self.is_aws_endpoint():
            return ("S3 Batch Operations is an AWS service; this profile "
                    f"talks to {self.endpoint_url or 'a custom endpoint'}. "
                    "MinIO and other servers have no equivalent of this API.")
        if not self.batch_region():
            return "Open a bucket first, so the job's region is known."
        return ""

    def batch_region(self) -> str:
        """Jobs are regional and must run where the bucket is."""
        return str(self.region_name or self.profile_region or "")

    def batch_generator_supported(self) -> bool:
        """
        Whether the installed SDK can ask S3 to build the object list.

        ManifestGenerator is newer than the oldest boto3 this app supports;
        an SDK without it refuses the request client-side, which reads like
        a bug in this app rather than an old library.
        """
        try:
            model = botocore.session.get_session().get_service_model(
                "s3control")
            shape = model.operation_model("CreateJob").input_shape
            return "ManifestGenerator" in shape.members
        except Exception:
            return False

    def _control_cache(self) -> dict:
        """
        The dict shared by reference with every clone of this model.

        The jobs monitor clones the model for each button press, so anything
        remembered on the clone itself was forgotten with it: every Refresh
        asked STS who the keys belong to and built two clients (70-125 ms
        each) before its one real request.
        """
        cache = getattr(self, "account_cache", None)
        if cache is None:
            cache = self.account_cache = {}
        return cache

    def _control_identity(self) -> tuple:
        """What a cached answer depends on: the keys, and how they are sent."""
        return (self._credential_key(),
                self.proxy_url or "", bool(self.no_ssl_check),
                self.ca_bundle or "", self.timeout, self.read_timeout,
                self.retries)

    def _control_client(self, service):
        """
        A client for an AWS API beside S3, with this profile's settings.

        Built once per (service, region, credentials) and shared between
        clones: botocore clients are safe to call from several threads.
        """
        cache = self._control_cache()
        ident = ("client", service, self.batch_region(),
                 self._control_identity())
        client = cache.get(ident)
        if client is None:
            # Two threads racing here build one client each and the first
            # stored wins; nothing depends on which.
            client = cache.setdefault(ident, self._build_control_client(service))
        return client

    def _build_control_client(self, service):
        session, params = self._signing_session()
        params["region_name"] = self.batch_region()
        if self.no_ssl_check:
            params["verify"] = False
        elif self.ca_bundle:
            params["verify"] = self.ca_bundle
        config_args = {
            "connect_timeout": self.timeout,
            "read_timeout": self.read_timeout,
            "retries": {"max_attempts": self.retries, "mode": "standard"},
        }
        proxies = self.proxy_settings()
        if proxies:
            config_args["proxies"] = proxies
        params["config"] = botocore.config.Config(**config_args)
        return session.client(service, **params)

    def batch_account_id(self) -> str:
        """The account these keys belong to (asked once per credentials)."""
        cache = self._control_cache()
        # The account is a fact about the keys alone, not about the region or
        # the route the question took.
        ident = ("account", self._credential_key()[:2])
        cached = cache.get(ident)
        if cached:
            return cached
        identity = self._control_client("sts").get_caller_identity()
        cache[ident] = str(identity["Account"])
        return cache[ident]

    def object_etag(self, bucket, key) -> str:
        """A manifest's ETag, which CreateJob pins the job to."""
        head = self.client.head_object(Bucket=bucket, Key=key)
        return str(head.get("ETag") or "").strip('"')

    def create_batch_job(self, spec, token=None) -> str:
        """Send *spec* (a core.batch_ops.JobSpec) and return the new job ID."""
        self._guard_write()
        reason = self.batch_unavailable_reason()
        if reason:
            raise ValueError(reason)
        problems = validate(spec,
                            generator_supported=self.batch_generator_supported())
        if problems:
            raise ValueError("\n".join(problems))
        params = build_create_job(spec, self.batch_account_id(),
                                  token or uuid.uuid4().hex)
        resp = self._control_client("s3control").create_job(**params)
        return str(resp["JobId"])

    def list_batch_jobs(self, statuses=None, limit=200) -> list:
        """Recent jobs in this region, newest first, as summaries."""
        reason = self.batch_unavailable_reason()
        if reason:
            raise ValueError(reason)
        client = self._control_client("s3control")
        account = self.batch_account_id()
        jobs, token = [], None
        while len(jobs) < limit:
            params = {"AccountId": account, "MaxResults": 100}
            if statuses:
                params["JobStatuses"] = list(statuses)
            if token:
                params["NextToken"] = token
            resp = client.list_jobs(**params)
            jobs.extend(resp.get("Jobs") or [])
            token = resp.get("NextToken")
            if not token:
                break
        jobs.sort(key=lambda j: str(j.get("CreationTime") or ""), reverse=True)
        return [summarize_job(j) for j in jobs[:limit]]

    def describe_batch_job(self, job_id) -> dict:
        """DescribeJob's ``Job`` for one job, as the service returned it."""
        resp = self._control_client("s3control").describe_job(
            AccountId=self.batch_account_id(), JobId=str(job_id))
        return resp.get("Job") or {}

    def confirm_batch_job(self, job_id) -> str:
        """Let a job that is waiting for confirmation run."""
        return self._set_batch_job_status(job_id, "Ready")

    def cancel_batch_job(self, job_id) -> str:
        return self._set_batch_job_status(job_id, "Cancelled",
                                          "Cancelled from S3 Duck")

    def _set_batch_job_status(self, job_id, status, reason=""):
        self._guard_write()
        params = {"AccountId": self.batch_account_id(), "JobId": str(job_id),
                  "RequestedJobStatus": status}
        if reason:
            params["StatusUpdateReason"] = reason
        resp = self._control_client("s3control").update_job_status(**params)
        return str(resp.get("Status") or "")

    def set_batch_job_priority(self, job_id, priority) -> int:
        self._guard_write()
        resp = self._control_client("s3control").update_job_priority(
            AccountId=self.batch_account_id(), JobId=str(job_id),
            Priority=int(priority))
        return int(resp.get("Priority", priority))
