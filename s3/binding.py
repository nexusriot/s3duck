"""Getting a working client: addressing style, region, and re-binding.

A provider that answers path-style and not virtual-host, or that redirects
to the bucket's real region, is normal rather than exceptional, so binding a
bucket is a probe rather than a constructor argument.
"""

import boto3
import botocore.config
import botocore.exceptions
import os
import threading
import uuid
from boto3.s3.transfer import TransferConfig
from core.endpoints import aws_endpoint_region, strip_bucket_label
from urllib.parse import urlparse


def _response_headers(response) -> dict:
    """The HTTP headers botocore keeps on a parsed response (or error), or {}."""
    meta = (response or {}).get("ResponseMetadata") or {}
    return meta.get("HTTPHeaders") or {}


class BindingMixin:
    """Getting a working client: addressing style, region, and re-binding.

A provider that answers path-style and not virtual-host, or that redirects
to the bucket's real region, is normal rather than exceptional, so binding a
bucket is a probe rather than a constructor argument.
    """

    def _rebuild_transfer_configs(self):
        """Both TransferConfigs from the current concurrency and part sizes."""
        cfg = dict(
            multipart_threshold=self.multipart_threshold_bytes,
            multipart_chunksize=self.multipart_chunksize_bytes,
            io_chunksize=256 * 1024,
            max_concurrency=self.transfer_concurrency,
            use_threads=True,
        )
        self.transfer_cfg_download = TransferConfig(**cfg)
        self.transfer_cfg_upload = TransferConfig(**cfg)

    def clone_for_worker(self):
        """
        Build a lightweight copy of this model that owns its own boto3 session
        and client cache, so background workers can call list()/list_buckets()
        without racing the main thread on shared client/region/endpoint state.

        Connection state and current navigation state are snapshotted by value;
        the cached _client is intentionally not shared.
        """
        cls = type(self)
        m = cls.__new__(cls)
        m.session = boto3.session.Session()
        m._client = None
        m.current_folder = self.current_folder
        m.prev_folder = self.prev_folder
        m.endpoint_url = self.endpoint_url
        m.profile_endpoint_url = self.profile_endpoint_url
        m.profile_use_path = self.profile_use_path
        m.profile_region = self.profile_region
        m.region_name = self.region_name
        m.access_key = self.access_key
        m.secret_key = self.secret_key
        m.session_token = self.session_token
        m.read_only = self.read_only
        m.requester_pays = self.requester_pays
        m.sse_c_key = getattr(self, "sse_c_key", b"")
        m.public_base_url = self.public_base_url
        m.proxy_url = self.proxy_url
        m.ca_bundle = self.ca_bundle
        m.parallel_files = self.parallel_files
        m.rate_limiter = self.rate_limiter
        m.verify_downloads = self.verify_downloads
        m.checksum_algorithm = self.checksum_algorithm
        m.multipart_threshold_mb = self.multipart_threshold_mb
        m.multipart_chunksize_mb = self.multipart_chunksize_mb
        m.resume_chunk_size = self.resume_chunk_size
        m.upload_chunk_size = self.upload_chunk_size
        m.resumable_uploads = self.resumable_uploads
        m.upload_state_dir = self.upload_state_dir
        m.resume_threshold = self.resume_threshold
        m._rebind_lock = threading.RLock()
        m.bucket = self.bucket
        # Shared by reference on purpose: a binding a worker discovers is worth
        # keeping for the whole app.
        m.binding_cache = self.binding_cache
        m.last_listing_truncated = False
        m.upload_extra_args = dict(self.upload_extra_args)
        m.detect_content_type = self.detect_content_type
        m.content_type_overrides = dict(self.content_type_overrides)
        m.upload_rules = [dict(rule) for rule in self.upload_rules]
        m.no_ssl_check = self.no_ssl_check
        m.use_path = self.use_path
        m.timeout = self.timeout
        m.retries = self.retries
        m.read_timeout = self.read_timeout
        m.transfer_concurrency = self.transfer_concurrency
        m.transfer_cfg_download = self.transfer_cfg_download
        m.transfer_cfg_upload = self.transfer_cfg_upload
        return m

    def proxy_settings(self) -> dict:
        """
        The profile's proxy as botocore expects it, or {} when unset.

        One URL covers both schemes: a proxy configured for an S3 endpoint is
        the way out of the network, not a per-scheme choice.
        """
        url = str(self.proxy_url or "").strip()
        if not url:
            return {}
        if "://" not in url:
            url = "http://" + url
        return {"http": url, "https": url}

    def check_tls_settings(self) -> str:
        """
        A human-readable problem with the TLS settings, or "".

        A CA bundle that is not there produces an SSLError deep inside the
        first request, which reads like the server is broken.
        """
        if self.no_ssl_check and self.ca_bundle:
            return ("Certificate verification is switched off, so the CA "
                    "bundle is ignored.")
        if self.ca_bundle and not os.path.isfile(self.ca_bundle):
            return f"CA bundle not found: {self.ca_bundle}"
        return ""

    def _make_client(
        self,
        *,
        endpoint_url=None,
        region=None,
        use_path=None,
    ):
        """
        Build (but do NOT cache) an S3 client from overrides or current object state.
        """
        endpoint_url = endpoint_url if endpoint_url is not None else self.endpoint_url
        region = region if region is not None else self.region_name
        use_path = self.use_path if use_path is None else use_path

        params = {
            "endpoint_url": endpoint_url,
            "aws_access_key_id": self.access_key,
            "aws_secret_access_key": self.secret_key,
        }
        if self.session_token:
            params["aws_session_token"] = self.session_token
        if region:
            params.update({"region_name": region})

        s3_config = (
            {"addressing_style": "virtual"}
            if not use_path
            else {"addressing_style": "path"}
        )
        if self.no_ssl_check:
            params.update({"verify": False})
        elif self.ca_bundle:
            # A path, not a boolean: trusting one extra CA is not the same as
            # trusting anything that answers.
            params.update({"verify": self.ca_bundle})

        config_args = {
            "s3": s3_config,
            # Pinned, not left to the resolver. Against a custom endpoint
            # botocore presigns with SIGNATURE V2 unless told otherwise —
            # even though the client reports "s3v4" — and a SigV2 presigned
            # PUT is refused outright by MinIO (403 SignatureDoesNotMatch)
            # and by every AWS region launched after 2014. The upload-link
            # feature was therefore dead anywhere but a legacy region.
            "signature_version": "s3v4",
            "connect_timeout": self.timeout,
            "read_timeout": self.read_timeout,
            "retries": {"max_attempts": self.retries, "mode": "standard"},
        }
        proxies = self.proxy_settings()
        if proxies:
            config_args["proxies"] = proxies
        params.update({"config": botocore.config.Config(**config_args)})
        client = self.session.client("s3", **params)
        self._register_ranged_checksum_guard(client)
        if self.requester_pays:
            self._register_requester_pays(client)
        if getattr(self, "sse_c_key", b""):
            self._register_sse_c(client)
        return client

    def set_sse_c_key(self, key):
        """
        Use *key* (32 raw bytes) for every object read and write, or b"" to stop.

        Never stored: a key written to the settings file next to the
        credentials would protect the objects exactly as well as the
        credentials already do, which is the thing SSE-C exists to improve
        on. The client is rebuilt so the hooks match.
        """
        key = bytes(key or b"")
        if key and len(key) != 32:
            raise ValueError("An SSE-C key is 32 bytes (AES-256).")
        self.sse_c_key = key
        self._client = None

    def _register_sse_c(self, client):
        """
        Add the customer key to every call that reads or writes object data.

        The same hook as requester-pays and for the same reason: the managed
        transfer paths build their own requests. botocore computes the key's
        MD5 itself. Server-managed encryption is dropped from the same
        requests, because S3 refuses a write that asks for both.
        """
        key = self.sse_c_key

        def _add(params, **_kwargs):
            if not isinstance(params, dict):
                return
            params.pop("ServerSideEncryption", None)
            params.pop("SSEKMSKeyId", None)
            params.pop("BucketKeyEnabled", None)
            params.setdefault("SSECustomerAlgorithm", "AES256")
            params.setdefault("SSECustomerKey", key)

        def _add_copy(params, **kwargs):
            _add(params, **kwargs)
            if isinstance(params, dict):
                params.setdefault("CopySourceSSECustomerAlgorithm", "AES256")
                params.setdefault("CopySourceSSECustomerKey", key)

        def _accepted(operation, handler):
            # An older SDK's CompleteMultipartUpload has no SSE-C members,
            # and an unknown parameter is refused before anything is sent.
            try:
                members = set(client.meta.service_model.operation_model(
                    operation).input_shape.members)
            except Exception:
                return None

            def run(params, **kwargs):
                handler(params, **kwargs)
                if isinstance(params, dict):
                    for name in [n for n in params if n.startswith(
                            ("SSECustomer", "CopySourceSSECustomer"))]:
                        if name not in members:
                            params.pop(name)
            return run

        for operations, handler in ((self.SSE_C_OPERATIONS, _add),
                                    (self.SSE_C_COPY_OPERATIONS, _add_copy)):
            for operation in operations:
                hook = _accepted(operation, handler)
                if hook is not None:
                    client.meta.events.register(
                        f"provide-client-params.s3.{operation}", hook)
        return client

    def _register_ranged_checksum_guard(self, client):
        # before-call, because botocore resolves the checksum context just
        # before emitting it — the one point where the decision is made and
        # the request headers are both visible.
        client.meta.events.register(
            "before-call.s3.GetObject", self._skip_range_response_checksum)
        return client

    def _register_requester_pays(self, client):
        """
        Add ``RequestPayer=requester`` to every call that accepts it.

        Threading the argument through forty call sites would mean forgetting
        one, and the symptom of forgetting is a bare AccessDenied on a bucket
        that looked fine a moment ago. botocore's parameter hook covers the
        managed transfer paths too, which never see our keyword arguments at
        all.
        """
        def _add(params, **_kwargs):
            if isinstance(params, dict):
                params.setdefault("RequestPayer", "requester")

        for operation in self.REQUESTER_PAYS_OPERATIONS:
            client.meta.events.register(
                f"provide-client-params.s3.{operation}", _add)
        return client

    @property
    def client(self):
        if self._client is None:
            self._client = self._make_client()
        return self._client

    @staticmethod
    def _list_one_page(client_obj, bucket_name: str) -> dict:
        """List a single page of *bucket_name*, letting the failure out.

        The cheapest proof that a client can read a bucket. _can_list_bucket
        wants the yes/no; check_profile wants the reason, so the raising form
        is the one that is written down.

        Returns the page's HTTP response headers ({} when there are none):
        AWS names the bucket's region in them, which is what tells a binding
        that only works because botocore redirected it from one that is right.
        """
        paginator = client_obj.get_paginator("list_objects_v2")
        for page in paginator.paginate(
                Bucket=bucket_name,
                Prefix="",
                Delimiter="/",
                PaginationConfig={"MaxItems": 1},
        ):
            return _response_headers(page)
        return {}

    def _listing_headers(self, client_obj, bucket_name: str):
        """Headers of one listed page of *bucket_name*, or None if it cannot be listed."""
        try:
            return self._list_one_page(client_obj, bucket_name)
        except Exception:
            return None

    def _can_list_bucket(self, client_obj, bucket_name: str) -> bool:
        """True if this client can list a single page of *bucket_name*."""
        return self._listing_headers(client_obj, bucket_name) is not None

    def _try_bind_bucket(self, bucket_name: str):
        """
        Resolve a working (client, endpoint, region, use_path) for this bucket.

        A previously proven combination is tried first — the full probe below
        costs several round trips per bucket open, which is the single most
        expensive thing this app does on an off-region bucket. A stale entry is
        dropped and the probe re-runs.
        """
        cached = self.binding_cache.get(bucket_name)
        if cached:
            endpoint, region, use_path = cached
            client = self._make_client(
                endpoint_url=endpoint, region=region, use_path=use_path
            )
            headers = self._listing_headers(client, bucket_name)
            if headers is not None:
                # Settled here too, not just after a probe: entries persisted
                # before regions were checked hold the profile's region for an
                # off-region bucket, and they list fine for ever — botocore
                # redirects every fresh client — so without this they would
                # never heal. The header is on the listing just made, so a
                # correct entry costs nothing extra.
                result = self._settle_bucket_region(
                    bucket_name, (client, endpoint, region, use_path), headers)
                self.binding_cache[bucket_name] = tuple(result[1:])
                return result
            self.binding_cache.pop(bucket_name, None)

        result = self._probe_bucket_binding(bucket_name)
        self.binding_cache[bucket_name] = (result[1], result[2], result[3])
        return result

    def _bucket_region(self, client_obj, bucket_name: str, endpoint,
                       headers=None) -> str:
        """
        The region *bucket_name* lives in, or "" when the server will not say.

        The listing's own headers are tried first because they are free. A
        HeadBucket is spent only on an AWS endpoint, where the answer is
        documented to be there and where botocore's redirector is known to
        hide a mismatch. A MinIO with a region configured puts the header on
        every response anyway, and one without has nothing to report, so the
        HEAD would be a wasted round trip on every bucket open.
        """
        region = (headers or {}).get("x-amz-bucket-region") or ""
        if region:
            return region
        try:
            host = (urlparse(endpoint or "").hostname or "").lower()
        except Exception:
            host = ""
        if not host.endswith((".amazonaws.com", ".amazonaws.com.cn")):
            return ""
        try:
            resp = client_obj.head_bucket(Bucket=bucket_name)
        except botocore.exceptions.ClientError as exc:
            # A refused HEAD still carries the header on AWS.
            resp = exc.response
        except Exception:
            return ""
        return _response_headers(resp).get("x-amz-bucket-region") or ""

    def _settle_bucket_region(self, bucket_name: str, binding, headers=None):
        """
        *binding* re-pointed at the bucket's own region, when that is not
        where it points already.

        A working binding can still hold the wrong region. botocore's S3
        redirector quietly re-signs a request refused for its region
        (AuthorizationHeaderMalformed), so a probe signed for the profile's
        us-east-1 "succeeds" against a bucket in eu-west-1 and the profile's
        region is what gets bound. Every API call keeps working, because each
        new client redirects again, but a presigned URL is signed with the
        client's own region once, offline — no redirector stands between it
        and the browser it is pasted into, and AWS refuses it. The direct link
        fails the same way: a path-style URL on the global endpoint is a
        PermanentRedirect for any bucket outside us-east-1.

        So the region the server reports wins. On AWS the endpoint follows it
        (s3.amazonaws.com -> s3.eu-west-1.amazonaws.com), since a link on the
        global host is the broken one; the endpoint as it was is the fallback
        for a host whose name cannot be rewritten. Each candidate must list
        the bucket before it replaces a binding that is known to work.
        """
        client_obj, endpoint, region, use_path = binding
        real = self._bucket_region(client_obj, bucket_name, endpoint, headers)
        if not real:
            return binding
        # The region the client actually signs with: botocore fills in
        # us-east-1 when the profile leaves it empty.
        signing = (region or getattr(getattr(client_obj, "meta", None),
                                     "region_name", None) or "us-east-1")
        pinned = aws_endpoint_region(endpoint)
        if real == signing and pinned in ("", real):
            return binding

        candidates = []
        swapped = self.build_region_swapped_endpoint(endpoint, real)
        # The rewrite is best-effort: on a dualstack or VPC host it yields a
        # name that is not an endpoint of any region, and probing it only
        # costs a DNS failure (or a timeout).
        if swapped and aws_endpoint_region(swapped) == real:
            candidates.append(swapped)
        if endpoint not in candidates:
            candidates.append(endpoint)
        for candidate in candidates:
            client = self._make_client(
                endpoint_url=candidate, region=real, use_path=use_path)
            if self._can_list_bucket(client, bucket_name):
                return client, candidate, real, use_path
        return binding

    def _probe_bucket_binding(self, bucket_name: str):
        """
        Try different combinations (endpoint_url, path/virtual style) until
        ListObjectsV2 works on this bucket.

        Returns (client_ok, endpoint_url, region, use_path)

        Raises last seen error on total failure.
        """

        def can_list(c):
            """
            Try to list a single page to validate this client for this bucket.
            Returns (ok:bool, permanent_redirect_endpoint:str|None,
                     error:Exception|None, headers:dict)

            Logic:
            - If it lists fine: ok=True
            - If we get PermanentRedirect: ok=False + endpoint hint
            - Any other ClientError is treated as a real failure (ok=False + error)

            headers are the HTTP response headers either way: on success they
            say whether the region bound is the bucket's own, and on a
            redirect they say which region the hinted endpoint belongs to.
            """
            paginator = c.get_paginator("list_objects_v2")
            try:
                iterator = paginator.paginate(
                    Bucket=bucket_name,
                    Prefix="",
                    Delimiter="/",
                    PaginationConfig={"MaxItems": 1},
                )
                for page in iterator:
                    return True, None, None, _response_headers(page)
                return True, None, None, {}
            except botocore.exceptions.ClientError as exc:
                err_code = exc.response.get("Error", {}).get("Code", "")
                headers = _response_headers(exc.response)

                # Region/endpoint redirect from S3
                if err_code == "PermanentRedirect":
                    ep = exc.response.get("Error", {}).get("Endpoint")
                    return False, ep, exc, headers

                return False, None, exc, headers

            except Exception as exc:
                return False, None, exc, {}

        def settled(client, endpoint, region, use_path, headers):
            # Every strategy can be rescued by botocore's redirector, so each
            # one's success is checked for the region it really reached.
            return self._settle_bucket_region(
                bucket_name, (client, endpoint, region, use_path), headers)

        last_err = None

        # Strategy A: current endpoint + current style
        cA = self._make_client(
            endpoint_url=self.endpoint_url,
            region=self.region_name,
            use_path=self.use_path,
        )
        ok, ep_hint, err, headers = can_list(cA)
        if ok:
            return settled(cA, self.endpoint_url, self.region_name,
                           self.use_path, headers)
        last_err = err
        hint_region = headers.get("x-amz-bucket-region") or ""

        # Strategy B: current endpoint + flipped style
        cB = self._make_client(
            endpoint_url=self.endpoint_url,
            region=self.region_name,
            use_path=(not self.use_path),
        )
        ok, ep_hint2, err2, headers2 = can_list(cB)
        if ok:
            return settled(cB, self.endpoint_url, self.region_name,
                           not self.use_path, headers2)
        last_err = err2 or last_err
        hint_region2 = headers2.get("x-amz-bucket-region") or ""

        # Strategy C: endpoint hint(s) from PermanentRedirect, each with the
        # region the redirect named alongside it
        endpoint_candidates = []
        if ep_hint:
            endpoint_candidates.append((ep_hint, hint_region))
        if ep_hint2 and ep_hint2 not in [ep for ep, _r in endpoint_candidates]:
            endpoint_candidates.append((ep_hint2, hint_region2))

        for ep_raw, redirect_region in endpoint_candidates:
            # If it's bare hostname, prepend scheme
            if "://" not in ep_raw:
                endpoint_fixed = "https://" + ep_raw
            else:
                endpoint_fixed = ep_raw

            # If the hinted endpoint is virtual-host-bound to a DIFFERENT
            # bucket, error out explicitly. (Service-level hosts like
            # s3.<region>.amazonaws.com must still be tried below.)
            if self._redirect_conflicts_with_bucket(endpoint_fixed, bucket_name):
                leftmost = self._extract_leftmost_label(endpoint_fixed)
                raise RuntimeError(
                    f"Endpoint redirect '{endpoint_fixed}' appears bound to bucket '{leftmost}', "
                    f"which does not match requested bucket '{bucket_name}'. "
                    f"Please verify endpoint and addressing style."
                )

            # AWS hints with the bucket's own virtual host
            # (mybucket.s3.eu-west-1.amazonaws.com). Bound as an endpoint in
            # path style, that addressed https://mybucket.s3…/mybucket — the
            # bucket named twice, which is a request for a KEY called
            # "mybucket", not a listing. The bucket label comes off and
            # virtual-host addressing puts it back where it belongs.
            service_endpoint = strip_bucket_label(endpoint_fixed, bucket_name)
            if service_endpoint != endpoint_fixed:
                styles_to_try = [False, True]
            else:
                styles_to_try = [self.use_path, not self.use_path]

            # Signed for the region the redirect pointed at, not the one that
            # was just refused there.
            region = (redirect_region
                      or aws_endpoint_region(service_endpoint)
                      or self.region_name)

            for style in styles_to_try:
                cGuess = self._make_client(
                    endpoint_url=service_endpoint,
                    region=region,
                    use_path=style,
                )
                ok3, _ep_ignore, _err3, headers3 = can_list(cGuess)
                if ok3:
                    return settled(cGuess, service_endpoint, region, style,
                                   headers3)
                last_err = _err3 or last_err

        # nothing worked
        if last_err:
            raise last_err
        raise Exception("Cannot access bucket")

    @staticmethod
    def _is_region_error(exc: Exception) -> bool:
        """
        Return True if *exc* is a recoverable region/endpoint mismatch that
        can be fixed by re-probing the bucket for the right endpoint/region.
        """
        if not isinstance(exc, botocore.exceptions.ClientError):
            return False
        code = (exc.response.get("Error") or {}).get("Code", "")
        if code in ("AuthorizationHeaderMalformed", "PermanentRedirect"):
            return True
        msg = ((exc.response.get("Error") or {}).get("Message") or "").lower()
        return "expecting" in msg and "region" in msg

    def rebind_bucket(self, log_fn=None):
        """
        Re-probe the current bucket to find the correct endpoint/region combo
        and update self in-place.  Mirrors the retry logic in BucketEnterWorker
        so all operations (upload/download/delete/list) benefit from the same
        automatic region correction.

        log_fn: optional callable(str) — receives progress messages
                (e.g. Worker.progress.emit).
        Raises on total failure.
        """
        bucket = self.bucket
        if not bucket:
            return
        with self._rebind_lock:
            self._rebind_bucket_locked(bucket, log_fn)

    def _rebind_bucket_locked(self, bucket, log_fn=None):
        region_hint = endpoint_hint = None
        try:
            region_hint, endpoint_hint = self.get_bucket_hints(bucket)
        except Exception as hint_exc:
            if log_fn:
                log_fn(f"While probing hints for '{bucket}': {hint_exc}")

        if log_fn:
            if region_hint:
                log_fn(f"Hint: bucket '{bucket}' region may be '{region_hint}'")
            else:
                log_fn(f"Hint: bucket '{bucket}' region unknown (no header)")
            if endpoint_hint:
                log_fn(f"Hint: suggested endpoint for '{bucket}': {endpoint_hint}")

        if region_hint:
            base_endpoint = self.profile_endpoint_url or self.endpoint_url
            swapped = self.build_region_swapped_endpoint(base_endpoint, region_hint)
            candidate_endpoint = endpoint_hint or swapped
            if candidate_endpoint:
                old = (self.endpoint_url, self.region_name, self.use_path, self._client)
                try:
                    if log_fn:
                        log_fn(
                            f"Retry: temporarily switching endpoint to "
                            f"'{candidate_endpoint}' and region to "
                            f"'{region_hint}' for bucket '{bucket}'"
                        )
                    self.endpoint_url = candidate_endpoint
                    self.region_name = region_hint
                    self._client = None
                    # enter_bucket resets navigation; a rebind is not a
                    # navigation, so the caller keeps the folder it was in.
                    folder = getattr(self, "current_folder", "")
                    prev = getattr(self, "prev_folder", "")
                    self.enter_bucket(bucket)   # validates + commits new state
                    self.current_folder = folder
                    self.prev_folder = prev
                    return                      # ← success
                except Exception as rexc:
                    if log_fn:
                        log_fn(f"Retry failed for '{bucket}': {rexc}")
                    self.endpoint_url, self.region_name, self.use_path, self._client = old

        client_ok, new_ep, new_region, new_use_path = self._try_bind_bucket(bucket)
        self.endpoint_url = new_ep
        self.region_name = new_region
        self.use_path = new_use_path
        self._client = client_ok
        if log_fn:
            log_fn(f"Re-bound: endpoint={new_ep} region={new_region}")

    def enter_bucket(self, bucket_name: str):
        """
        Transactional bucket entry:
        - Probe working combo for this bucket.
        - If probe succeeds, commit new client + nav state.
        - If it fails, raise without touching current state.
        """
        client_ok, new_endpoint, new_region, new_use_path = self._try_bind_bucket(
            bucket_name
        )

        # Success -> commit new working config for THIS bucket
        self.bucket = bucket_name
        self.endpoint_url = new_endpoint
        self.region_name = new_region          # region_name may become bucket-specific
        self.use_path = new_use_path
        self._client = client_ok               # working client for this bucket

        # reset navigation inside bucket
        self.current_folder = ""
        self.prev_folder = ""

    def check_profile(self):
        """
        Profile check.
        - If bucket is empty: verify credentials by listing buckets.
        - If the profile is read-only: verify the bucket can be listed.
        - Otherwise: verify write/delete by creating a temp folder key.

        A read-only profile gets the read check and not the write one. The
        write probe goes through _guard_write, so asking a read-only profile
        to prove it can write reported every correctly-configured one as
        "Check failed: This profile is read-only" — the check contradicting
        the setting the user had just chosen.
        """
        if not self.bucket:
            try:
                self.list_buckets()
                return True, None
            except Exception as exc:
                return False, str(exc)

        if self.read_only:
            try:
                self._list_one_page(self.client, self.bucket)
                return True, None
            except botocore.exceptions.ClientError as exc:
                return False, exc.response["Error"]["Message"]
            except Exception as exc:
                return False, str(exc)

        created = removed = False
        reason = None
        key = str(uuid.uuid4())
        try:
            self.create_folder(key)
        except botocore.exceptions.ClientError as exc:
            reason = exc.response["Error"]["Message"]
        except Exception as exc:
            reason = str(exc)
        else:
            # Not having raised is the success: the old test was whether
            # PutObject's RESPONSE was truthy, which is a property of the
            # backend's reply rather than of the write. A service answering
            # a bare body would have failed a profile that works.
            created = True
            # Only once the probe key exists is there anything to clean up,
            # and the cleanup must not overwrite the reason the create gave:
            # a delete that fails for its own reason used to be the only
            # failure reported.
            try:
                self.delete(key)
            except botocore.exceptions.ClientError as exc:
                reason = exc.response["Error"]["Message"]
            except Exception as exc:
                reason = str(exc)
            else:
                removed = True
        return created and removed, reason

    def get_bucket_hints(self, bucket_name: str):
        """
        Best-effort hints when we fail to enter a bucket:
        - Try HEAD Bucket with both addressing styles to sniff:
          * x-amz-bucket-region from HTTP headers
          * Error.Endpoint (some S3-compatible backends include this)
        Returns: (region_hint:str|None, endpoint_hint:str|None)
        """
        region_hint = None
        endpoint_hint = None

        # try both addressing styles to maximize chances of getting headers back
        for style in [self.use_path, not self.use_path]:
            try:
                c = self._make_client(use_path=style)
                # This may succeed (rare) or throw ClientError (common on perms);
                # both paths can give us headers.
                try:
                    resp = c.head_bucket(Bucket=bucket_name)
                    # If it actually succeeds, the header still wins over the
                    # client's region: botocore may have redirected this HEAD
                    # to another region on the way, and the client's region
                    # is then exactly the wrong answer.
                    region_hint = region_hint or (
                        _response_headers(resp).get("x-amz-bucket-region")
                        or c.meta.region_name or self.region_name)
                    break
                except botocore.exceptions.ClientError as e:
                    resp = e.response or {}
                    headers = (resp.get("ResponseMetadata", {}) or {}).get(
                        "HTTPHeaders", {}) or {}
                    # Standard AWS header
                    region_hint = region_hint or headers.get(
                        "x-amz-bucket-region")
                    # Some implementations also stick hints here
                    err = resp.get("Error", {}) or {}
                    endpoint_hint = endpoint_hint or err.get("Endpoint")
                except Exception:
                    # ignore and try next style
                    pass
            except Exception:
                # ignore client construction issues and keep going
                pass

        return region_hint, endpoint_hint

    def is_aws_endpoint(self) -> bool:
        """
        Whether this profile talks to AWS itself.

        The bundled prices are AWS list prices, so quoting them at a MinIO or
        Ceph endpoint would be inventing a number.
        """
        try:
            host = (urlparse(self.endpoint_url).hostname or "").lower()
        except Exception:
            return False
        return host.endswith("amazonaws.com")
