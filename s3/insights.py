"""Answers about a bucket that cost less than walking it, and the one that
has to walk it: CloudWatch totals, the latest inventory report, and what a
lifecycle rule would hit.
"""

import botocore.exceptions

from core.bucket_metrics import (
    NAMESPACE, SIZE_METRIC, metric_queries, metric_window, summarize_metrics,
)
from core.errors import TransferCancelled
from core.endpoints import aws_endpoint_region
from core.inventory import parse_manifest
from core.lifecycle_preview import (
    ALL_CLASSES_MINIMUM, LifecyclePreview, rule_needs_current,
    rule_needs_uploads, rule_needs_versions,
)
from core.report_source import (
    LIVE_CHANGED, LIVE_MISSING, LIVE_OK, USAGE_FIELDS, age_text,
    iter_report_rows, report_time, usable_configurations,
)
from s3.common import run_parallel


class InsightsMixin:
    """Bucket totals and previews without, or before, a full listing."""

    # HEADs in flight while a stale selection is checked against the bucket.
    RECHECK_WORKERS = 12
    # Rows between two progress reports.
    INSIGHT_PROGRESS_EVERY = 1000

    def _bucket_home_region(self, bucket) -> str:
        """The region *bucket* lives in, asked without listing it."""
        fallback = (self.region_name or self.profile_region
                    or aws_endpoint_region(self.endpoint_url) or "us-east-1")
        if bucket == self.bucket:
            return str(fallback)
        known = self.binding_cache.get(bucket)
        if known and known[1]:
            return str(known[1])
        return str(self._bucket_region(self.client, bucket, self.endpoint_url)
                   or fallback)

    def bucket_metrics(self, bucket_name="", now=None) -> dict:
        """
        The bucket's size and object count from CloudWatch, with no listing.

        ``{"total", "count", "by_class", "overhead", "date"}``, or {} when
        CloudWatch has nothing yet (a bucket's first figures take a day or
        two). Raises ValueError away from AWS.
        """
        bucket = bucket_name or self.bucket
        if not bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        if not self.is_aws_endpoint():
            raise ValueError(
                "Bucket metrics come from Amazon CloudWatch, and this profile "
                "does not talk to AWS.")
        # The metrics live in the bucket's own region. A clone carries that
        # region into the control client along with the profile's proxy, CA
        # bundle and session token.
        probe = self.clone_for_worker()
        probe.region_name = self._bucket_home_region(bucket)
        client = probe._control_client("cloudwatch")
        types = None
        try:
            paginator = client.get_paginator("list_metrics")
            types = sorted({
                dim["Value"]
                for page in paginator.paginate(
                    Namespace=NAMESPACE, MetricName=SIZE_METRIC,
                    Dimensions=[{"Name": "BucketName", "Value": bucket}])
                for metric in page.get("Metrics") or []
                for dim in metric.get("Dimensions") or []
                if dim.get("Name") == "StorageType"})
            if not types:
                return {}
        except botocore.exceptions.ClientError:
            # cloudwatch:ListMetrics is its own permission; the storage types
            # known here answer for nearly every bucket.
            types = None
        start, end = metric_window(now)
        params = {"MetricDataQueries": metric_queries(bucket, types),
                  "StartTime": start, "EndTime": end}
        series = {}
        for page in client.get_paginator("get_metric_data").paginate(**params):
            for result in page.get("MetricDataResults") or []:
                series.setdefault(result.get("Label") or "", []).extend(
                    zip(result.get("Timestamps") or [],
                        result.get("Values") or []))
        return summarize_metrics(series)

    def bound_to_bucket(self, bucket_name=""):
        """This model, or a clone of it bound to another bucket."""
        if not bucket_name or bucket_name == self.bucket:
            return self
        other = self.clone_for_worker()
        (other._client, other.endpoint_url, other.region_name,
         other.use_path) = other._try_bind_bucket(bucket_name)
        other.bucket = bucket_name
        return other

    def latest_inventory_report(self, prefix="", fields=USAGE_FIELDS,
                                cancel_event=None) -> tuple:
        """
        ``(report, reason)``: the newest readable report covering *prefix*.

        ``report`` is None when there is none, and ``reason`` says why. It is
        ``{"config", "bucket", "key", "when", "schema", "files"}`` otherwise;
        its data files are not read here.
        """
        configs = self.list_inventory_configurations()
        if not configs:
            return None, "No inventory is configured on this bucket."
        usable, reasons = usable_configurations(configs, prefix, fields)
        found = []
        for config in usable:
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            try:
                key = self.find_latest_inventory(config)
            except Exception as exc:
                reasons.append(f"{config['id']}: {exc}")
                continue
            if key:
                found.append((report_time("", key), key, config))
            else:
                reasons.append(f"{config['id']} has delivered nothing yet")
        # An unknown date sorts last: it cannot be claimed to be the latest.
        found.sort(key=lambda f: (f[0] is not None, f[0] or 0), reverse=True)
        for _when, key, config in found:
            bucket = config["destination_bucket"]
            try:
                body = self.client.get_object(Bucket=bucket, Key=key)["Body"]
                manifest = parse_manifest(body.read().decode("utf-8"))
            except Exception as exc:
                reasons.append(f"{config['id']}: {exc}")
                continue
            # The manifest is the authority: a configuration can have been
            # edited since its last delivery.
            missing = [f for f in ("Key",) + tuple(fields)
                       if f not in manifest["schema"]]
            if manifest["format"].upper() != "CSV" or missing:
                reasons.append(
                    f"{config['id']}: its latest report cannot be used"
                    + (f" (no {', '.join(missing)})" if missing else ""))
                continue
            return {"config": config["id"], "bucket": bucket, "key": key,
                    "when": report_time(manifest["created"], key),
                    "schema": manifest["schema"],
                    "files": manifest["files"]}, ""
        return None, "No usable inventory report: " + "; ".join(reasons) + "."

    def inventory_scan(self, report, prefix="", cancel_event=None,
                       progress_cb=None, log_fn=None):
        """
        A report's current objects under *prefix*, as scan_prefix yields them.

        One data file is held at a time. The rows are never left for
        shared_prefix_scan: a tool that asked for the bucket as it is must
        not be answered from yesterday's report.
        """
        count = total = 0
        files = list(report["files"])
        for index, key in enumerate(files):
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            if log_fn:
                log_fn(f"inventory file {index + 1}/{len(files)}: {key}")
            body = self.client.get_object(
                Bucket=report["bucket"], Key=key)["Body"].read()
            for row in iter_report_rows(body, report["schema"], prefix,
                                        gzipped=key.endswith(".gz")):
                count += 1
                total += row[1]
                if count % self.INSIGHT_PROGRESS_EVERY == 0:
                    if cancel_event is not None and cancel_event.is_set():
                        raise TransferCancelled("cancelled")
                    if progress_cb is not None:
                        progress_cb(count, total)
                yield row
        if progress_cb is not None:
            progress_cb(count, total)

    @staticmethod
    def report_age(report) -> str:
        return age_text((report or {}).get("when"))

    def recheck_objects(self, expected, cancel_event=None) -> dict:
        """
        Look at objects live: ``{key: state}`` for ``{key: (size, etag)}``.

        A state is LIVE_OK only when the object is there with that size and
        ETag; anything else, a refused HEAD included, says why not.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        client = self.client
        states = {}

        def _check(key):
            size, etag = expected[key]
            try:
                head = client.head_object(Bucket=self.bucket, Key=key)
            except botocore.exceptions.ClientError as exc:
                code = str(exc.response.get("Error", {}).get("Code", ""))
                states[key] = (LIVE_MISSING if code in
                               ("404", "NoSuchKey", "NotFound")
                               else f"could not be checked ({code})")
                return
            except Exception as exc:
                states[key] = f"could not be checked ({exc})"
                return
            same = (int(head.get("ContentLength") or 0) == int(size or 0)
                    and self.normalize_etag(head.get("ETag"))
                    == self.normalize_etag(etag))
            states[key] = LIVE_OK if same else LIVE_CHANGED

        run_parallel(list(expected), _check, self.RECHECK_WORKERS,
                     cancel_event=cancel_event)
        return states

    def scan_version_groups(self, prefix="", cancel_event=None):
        """
        ``(key, [version, …])`` for every key under *prefix*, newest first.

        A page lists its versions and its delete markers apart, and a key's
        history can run over a page boundary, so a page's last key is held
        back until the next page has been read.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        held = {}

        def _ordered(rows):
            return sorted(rows, key=lambda r: (
                r["is_latest"], r["last_modified"].timestamp()
                if r["last_modified"] else 0), reverse=True)

        paginator = self.client.get_paginator("list_object_versions")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix or ""):
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            for marker, group in ((False, "Versions"), (True, "DeleteMarkers")):
                for row in page.get(group) or []:
                    held.setdefault(row.get("Key") or "", []).append({
                        "size": 0 if marker else int(row.get("Size") or 0),
                        "storage_class": row.get("StorageClass") or "STANDARD",
                        "last_modified": row.get("LastModified"),
                        "is_latest": bool(row.get("IsLatest")),
                        "is_delete_marker": marker,
                    })
            # UTF-8 order is the server's; Python's own differs past the BMP.
            last = max(held, key=lambda k: k.encode("utf-8", "surrogatepass"),
                       default=None)
            for key in [k for k in held if k != last]:
                yield key, _ordered(held.pop(key))
        for key, rows in held.items():
            yield key, _ordered(rows)

    def _transition_minimum(self) -> str:
        """The size rule that exempts small objects here, or "" if unknown."""
        try:
            stored = self._lifecycle_minimum_object_size()
        except Exception:
            return ""
        if stored:
            return stored
        return ALL_CLASSES_MINIMUM if self.is_aws_endpoint() else ""

    def preview_lifecycle_rule(self, rule, cancel_event=None, progress_cb=None,
                               now=None) -> LifecyclePreview:
        """
        Count what *rule* would hit. ``progress_cb(preview)`` is called about
        once a page, on this thread, with the totals so far.
        """
        preview = LifecyclePreview(rule, now=now)
        if rule.get("Transitions") or rule.get("NoncurrentVersionTransitions"):
            preview.minimum = self._transition_minimum()
        preview.versioning = self.get_bucket_versioning_status()
        rows = 0

        def _tick():
            nonlocal rows
            rows += 1
            if rows % self.INSIGHT_PROGRESS_EVERY == 0:
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                if progress_cb is not None:
                    progress_cb(preview)

        current_done = False
        if rule_needs_versions(rule):
            try:
                for key, versions in self.scan_version_groups(
                        preview.scope, cancel_event=cancel_event):
                    preview.add_versions(key, versions)
                    # Both kinds come from the one listing.
                    current_done = True
                    _tick()
                current_done = True
            except botocore.exceptions.ClientError as exc:
                if current_done:
                    # Half a listing is not an answer, and starting over with
                    # the other one would count its objects twice.
                    raise
                code = exc.response.get("Error", {}).get("Code", "")
                preview.unavailable.append(
                    "Old versions and delete markers could not be listed "
                    f"({code or exc}), so what the rule does to them is not "
                    "shown.")
        if not current_done and rule_needs_current(rule):
            for key, size, storage, _etag, modified in self.scan_prefix(
                    preview.scope, cancel_event=cancel_event):
                preview.add_current(key, size, storage, modified)
                _tick()
        if rule_needs_uploads(rule):
            try:
                for upload in self.list_multipart_uploads(
                        preview.scope, cancel_event=cancel_event):
                    preview.add_upload(upload["key"], upload["initiated"])
            except botocore.exceptions.ClientError as exc:
                code = exc.response.get("Error", {}).get("Code", "")
                preview.unavailable.append(
                    f"Incomplete uploads could not be listed ({code or exc}).")
        return preview
