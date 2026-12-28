"""Counting the requests a job or a session sends, and what they cost.

S3 bills by the request as well as by the byte, and the two prices differ
by a factor of ten: a LIST, PUT, COPY or POST is charged at about ten times
a GET or HEAD. A job that looks instant can be the expensive one, and
nothing in a transfer client's usual progress bar says so. The meter makes
it visible: every request that leaves through a model's client is counted
by operation, and the counts are turned into the two billing tiers and an
estimate.

The prices are AWS us-east-1 list prices for S3 Standard. They are an
estimate and are labelled as one wherever they surface; against another
service they mean nothing, and the caller is expected not to show them.
"""

import threading

# USD per 1,000 requests, S3 Standard, us-east-1.
PRICE_PER_1000_TIER1 = 0.005     # PUT, COPY, POST, LIST
PRICE_PER_1000_TIER2 = 0.0004    # GET, SELECT and everything else

# What the bill calls each class of request.
LIST, WRITE, READ, DELETE = "LIST", "PUT/COPY/POST", "GET/HEAD", "DELETE"

_LIST_OPERATIONS = frozenset({
    "ListObjects", "ListObjectsV2", "ListObjectVersions", "ListBuckets",
    "ListMultipartUploads", "ListParts",
})
_FREE_OPERATIONS = frozenset({
    # Deletes and cancels are not charged for.
    "DeleteObject", "DeleteObjects", "AbortMultipartUpload", "DeleteBucket",
})


def classify(operation: str) -> str:
    """The billing class of one API operation name (``"PutObject"``)."""
    name = str(operation or "")
    if name in _LIST_OPERATIONS:
        return LIST
    if name in _FREE_OPERATIONS or name.startswith("Delete"):
        return DELETE
    if name.startswith(("Put", "Copy", "Create", "Complete", "Upload",
                        "Restore", "Select", "Write")):
        return WRITE
    return READ


class RequestMeter:
    """
    A thread-safe count of requests by operation.

    One meter is shared by a model and every clone of it, so it sees the
    whole session; ``snapshot`` and ``since`` carve one job's share out of
    it without the job needing a meter of its own.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._counts = {}

    def record(self, operation: str, n: int = 1):
        with self._lock:
            self._counts[operation] = self._counts.get(operation, 0) + int(n)

    def snapshot(self) -> dict:
        """``{operation: count}`` as of now."""
        with self._lock:
            return dict(self._counts)

    def since(self, earlier: dict) -> dict:
        """What has been counted since *earlier* (a snapshot)."""
        now = self.snapshot()
        out = {}
        for operation, count in now.items():
            delta = count - int((earlier or {}).get(operation, 0))
            if delta > 0:
                out[operation] = delta
        return out

    def reset(self):
        with self._lock:
            self._counts.clear()

    def attach(self, client):
        """
        Count every request *client* sends.

        Registered by id, so attaching the same meter to a client twice --
        the client is shared between clones -- still counts once.
        """
        def _count(model=None, context=None, **_kwargs):
            if (context or {}).get("is_presign_request"):
                # Signing a link is arithmetic done here: nothing is sent.
                return
            name = getattr(model, "name", "") or ""
            if name:
                self.record(name)

        # The first event of every call. "before-call" would do on the
        # wire, but a handler there that answers (a test's stubber) stops
        # the ones after it, and the count would depend on who else listens.
        client.meta.events.register(
            "provide-client-params.s3", _count,
            unique_id=f"s3duck-meter-{id(self)}")
        return client


def by_class(counts: dict) -> dict:
    """``{LIST: n, WRITE: n, READ: n, DELETE: n}`` for an operation count."""
    out = {LIST: 0, WRITE: 0, READ: 0, DELETE: 0}
    for operation, count in (counts or {}).items():
        out[classify(operation)] += int(count)
    return out


def estimate_request_cost(counts: dict) -> float:
    """USD for *counts* at the bundled list prices."""
    classes = by_class(counts)
    tier1 = classes[LIST] + classes[WRITE]
    tier2 = classes[READ]
    return (tier1 * PRICE_PER_1000_TIER1 + tier2 * PRICE_PER_1000_TIER2) / 1000.0


def format_counts(counts: dict, priced: bool = False) -> str:
    """
    One line for a queue row, a history entry or the status bar:
    ``"12 LIST, 240 PUT/COPY/POST, 3 GET/HEAD (~$0.0013)"``.

    Empty when nothing was sent. The estimate is only appended when
    *priced*: the caller knows whether the endpoint is AWS.
    """
    classes = by_class(counts)
    parts = [f"{classes[name]:,} {name}"
             for name in (LIST, WRITE, READ, DELETE) if classes[name]]
    if not parts:
        return ""
    text = ", ".join(parts)
    if priced:
        cost = estimate_request_cost(counts)
        text += f" (~${cost:.4f})" if cost < 1 else f" (~${cost:,.2f})"
    return text


def merge_counts(first: dict, second: dict) -> dict:
    """The two operation counts added together."""
    out = dict(first or {})
    for operation, count in (second or {}).items():
        out[operation] = out.get(operation, 0) + int(count)
    return out


def predict_plan_requests(actions, threshold: int, part_size: int) -> dict:
    """
    What a reviewed sync plan will send, for the preview.

    *actions* are build_sync_plan's; a file of *threshold* bytes or more
    goes in *part_size* pieces.
    """
    part_size = max(1, int(part_size or 1))
    counts = {}
    for kind, direction in (("upload", "upload"), ("download", "download"),
                            ("copy", "copy"), ("delete_remote", "delete")):
        sizes = [int(a.get("size") or 0) for a in actions or ()
                 if a.get("action") == kind]
        if not sizes:
            continue
        large = [size for size in sizes if size >= max(1, int(threshold or 1))]
        counts = merge_counts(counts, predict_transfer_requests(
            len(sizes), len(large),
            sum((size + part_size - 1) // part_size for size in large),
            direction=direction))
    return counts


def predict_transfer_requests(files: int, multipart_files: int = 0,
                              parts: int = 0, listings: int = 0,
                              direction: str = "upload") -> dict:
    """
    The requests a planned transfer will send, for the plan preview.

    A rough count from what the plan already knows: one request per small
    file, and create + parts + complete for each multipart one. Good enough
    to tell 40 requests from 40,000 before pressing Start.
    """
    files = max(0, int(files))
    multipart_files = max(0, min(int(multipart_files), files))
    small = files - multipart_files
    counts = {}
    if listings:
        counts["ListObjectsV2"] = int(listings)
    if direction == "upload":
        if small:
            counts["PutObject"] = small
        if multipart_files:
            counts["CreateMultipartUpload"] = multipart_files
            counts["UploadPart"] = max(int(parts), multipart_files)
            counts["CompleteMultipartUpload"] = multipart_files
    elif direction == "download":
        if small:
            counts["GetObject"] = small
        if multipart_files:
            counts["HeadObject"] = multipart_files
            counts["GetObject"] = counts.get("GetObject", 0) + max(
                int(parts), multipart_files)
    elif direction == "copy":
        counts["HeadObject"] = files
        counts["CopyObject"] = files
    elif direction == "delete":
        counts["DeleteObjects"] = (files + 999) // 1000
    return counts
