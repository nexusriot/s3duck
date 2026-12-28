"""Bounded, in-memory listings for one window's navigation session."""

from collections import OrderedDict


# What one listed entry is taken to cost. An Item is a Python object with its
# own attributes, a name, a timestamp, an ETag and a storage class: about
# 340 bytes each, strings included, when 20,000 of them were measured with
# tracemalloc. Rounded up, with the strings counted again on top -- an
# estimate that errs high, not an audit: the bound only has to keep a
# session's listings from growing without limit.
ITEM_BASE_BYTES = 400
DEFAULT_MAX_BYTES = 128 * 1024 * 1024


def estimate_item_bytes(item) -> int:
    """Roughly what one listing entry holds in memory."""
    size = ITEM_BASE_BYTES
    for field in ("name", "etag", "storage_class"):
        value = getattr(item, field, None)
        if isinstance(value, str):
            size += len(value)
    return size


def keys_overlap(a, b) -> bool:
    """Whether one key prefix lies at, above or below the other."""
    return a.startswith(b) or b.startswith(a)


class ListingCache:
    """
    Folder listings by key, least recently used first out, bounded by an
    estimate of the bytes they hold -- not by a count of entries. A count
    refused to keep exactly the folders that cost the most requests to list
    again.

    The list of buckets is kept beside them, in its own slot: it is one
    small answer per connection, and nothing that happens inside a bucket
    changes it.
    """

    def __init__(self, max_folders=32, max_bytes=DEFAULT_MAX_BYTES,
                 item_bytes=estimate_item_bytes):
        self.max_folders = max_folders
        self.max_bytes = max_bytes
        self._item_bytes = item_bytes
        self._entries = OrderedDict()
        self._sizes = {}
        self._bytes = 0
        self._buckets = {}

    def __len__(self):
        return len(self._entries)

    @property
    def total_bytes(self) -> int:
        return self._bytes

    def clear(self, bucket_list=False):
        """Forget every folder; the bucket list too only when asked."""
        self._entries.clear()
        self._sizes.clear()
        self._bytes = 0
        if bucket_list:
            self._buckets.clear()

    def get(self, key):
        payload = self._entries.get(key)
        if payload is not None:
            self._entries.move_to_end(key)
        return payload

    def _drop(self, key):
        if self._entries.pop(key, None) is not None:
            self._bytes -= self._sizes.pop(key, 0)

    def discard(self, key):
        """Forget one listing (the place is about to be listed again)."""
        self._drop(key)

    def put(self, key, payload):
        self._drop(key)
        items = tuple(payload.get("items") or ())
        size = sum(self._item_bytes(item) for item in items)
        if size > self.max_bytes:
            # Larger than the whole budget on its own: keeping it would mean
            # keeping nothing else, and then evicting it anyway.
            return
        # Connection promotions belong to the live worker, not a cached view.
        self._entries[key] = dict(
            mode="bucket_items", bucket=payload["bucket"],
            prefix=payload["prefix"], items=items,
            truncated=bool(payload.get("truncated")),
            marker=payload.get("marker") or "",
            flat=bool(payload.get("flat")), cached=True)
        self._sizes[key] = size
        self._bytes += size
        while (len(self._entries) > self.max_folders
               or self._bytes > self.max_bytes):
            oldest = next(iter(self._entries))
            self._drop(oldest)

    def invalidate(self, bucket, prefix="") -> int:
        """
        Forget the listings a change at *prefix* in *bucket* can show up in.

        *prefix* is a key or a folder prefix. A listing is affected when its
        own prefix is an ancestor of it (the key, or the folder leading to
        it, is one of its rows; a flat listing holds the key itself) or lies
        beneath it (a folder that was deleted, moved or copied over takes
        its whole subtree along). Listings of other buckets and of sibling
        folders are kept. Returns how many were dropped.
        """
        bucket = bucket or ""
        prefix = prefix or ""
        doomed = [
            key for key, payload in self._entries.items()
            if payload["bucket"] == bucket
            and keys_overlap(payload["prefix"] or "", prefix)
        ]
        for key in doomed:
            self._drop(key)
        return len(doomed)

    def get_buckets(self, key):
        """The bucket list cached for a connection, or None."""
        buckets = self._buckets.get(key)
        return list(buckets) if buckets is not None else None

    def put_buckets(self, key, buckets):
        # One connection per window: a switched profile's list is not
        # coming back, so only the latest is kept.
        self._buckets = {key: tuple(buckets or ())}

    def drop_buckets(self):
        self._buckets.clear()
