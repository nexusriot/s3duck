"""Bucket totals from CloudWatch's daily storage metrics.

S3 publishes ``BucketSizeBytes`` (one series per storage type) and
``NumberOfObjects`` once a day. Reading them answers "how big is this bucket"
with no listing at all, at the price of the answer being up to two days old
and counting things a listing does not show.
"""

from datetime import datetime, timedelta, timezone

NAMESPACE = "AWS/S3"
SIZE_METRIC = "BucketSizeBytes"
COUNT_METRIC = "NumberOfObjects"
COUNT_TYPE = "AllStorageTypes"
DAY = 86400
# The metric lands a day or two late; further back than this is no longer
# "the latest" for any bucket that still reports.
LOOKBACK_DAYS = 5

# What each StorageType is billed as, in the names a listing uses.
STORAGE_TYPES = {
    "StandardStorage": "STANDARD",
    "ReducedRedundancyStorage": "REDUCED_REDUNDANCY",
    "StandardIAStorage": "STANDARD_IA",
    "OneZoneIAStorage": "ONEZONE_IA",
    "IntelligentTieringFAStorage": "INTELLIGENT_TIERING",
    "IntelligentTieringIAStorage": "INTELLIGENT_TIERING",
    "IntelligentTieringAAStorage": "INTELLIGENT_TIERING",
    "IntelligentTieringAIAStorage": "INTELLIGENT_TIERING",
    "IntelligentTieringDAAStorage": "INTELLIGENT_TIERING",
    "GlacierInstantRetrievalStorage": "GLACIER_IR",
    "GlacierStorage": "GLACIER",
    "GlacierStagingStorage": "GLACIER",
    "DeepArchiveStorage": "DEEP_ARCHIVE",
    "DeepArchiveStagingStorage": "DEEP_ARCHIVE",
}
# Bytes S3 charges for beyond the objects' own: the 128 KB minimum of the
# infrequent classes and the index kept for each archived object.
OVERHEAD_TYPES = (
    "StandardIASizeOverhead", "StandardIAObjectOverhead",
    "OneZoneIASizeOverhead", "GlacierIRSizeOverhead",
    "GlacierInstantRetrievalSizeOverhead", "IntAAObjectOverhead",
    "IntAAS3ObjectOverhead", "IntDAAObjectOverhead", "IntDAAS3ObjectOverhead",
    "GlacierObjectOverhead", "GlacierS3ObjectOverhead",
    "DeepArchiveObjectOverhead", "DeepArchiveS3ObjectOverhead",
)

WHAT_IT_COUNTS = (
    "Whole bucket, from CloudWatch's daily metric: noncurrent versions, "
    "delete markers and the parts of incomplete uploads are counted too, so "
    "it can be higher than a scan.")


def metric_queries(bucket, storage_types=None) -> list:
    """GetMetricData queries for every size series plus the object count."""
    types = list(storage_types or
                 list(STORAGE_TYPES) + list(OVERHEAD_TYPES))
    pairs = [(SIZE_METRIC, name) for name in types]
    pairs.append((COUNT_METRIC, COUNT_TYPE))
    return [{
        "Id": f"m{index}",
        # The label is what ties a result back to its series.
        "Label": name,
        "MetricStat": {
            "Metric": {
                "Namespace": NAMESPACE, "MetricName": metric,
                "Dimensions": [
                    {"Name": "BucketName", "Value": bucket},
                    {"Name": "StorageType", "Value": name}]},
            "Period": DAY, "Stat": "Average"},
        "ReturnData": True,
    } for index, (metric, name) in enumerate(pairs)]


def metric_window(now=None) -> tuple:
    now = now or datetime.now(timezone.utc)
    return now - timedelta(days=LOOKBACK_DAYS), now


def summarize_metrics(series) -> dict:
    """
    Totals from ``{storage_type: [(timestamp, value)]}``, or {} without data.

    Every figure is taken from the one newest day that has a size: a class
    that was emptied stops reporting, and adding its last value to today's
    would count bytes that are gone.
    """
    series = dict(series or {})
    counts = {stamp: value for stamp, value in series.pop(COUNT_TYPE, []) or []}
    stamps = {stamp for points in series.values() for stamp, _v in points or []}
    if not stamps:
        return {}
    latest = max(stamps)
    by_class, overhead, total = {}, 0, 0
    for name, points in series.items():
        for stamp, value in points or []:
            if stamp != latest:
                continue
            size = int(value or 0)
            if name in OVERHEAD_TYPES or name.endswith("Overhead"):
                overhead += size
            elif size:
                label = STORAGE_TYPES.get(name, name)
                by_class[label] = by_class.get(label, 0) + size
                total += size
    count = counts.get(latest)
    return {"total": total, "count": None if count is None else int(count),
            "by_class": by_class, "overhead": overhead, "date": latest}
