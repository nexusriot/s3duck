"""Reading what is in a bucket or under a prefix.
"""

import botocore.exceptions
import threading
from core.bucket_names import DIRECTORY
from core.entries import FSObjectType, Item
from core.errors import TransferCancelled
from core.naming import as_epoch
from core.search import content_type_matches, parse_tag_filter, tags_match
from s3.binding import _response_headers
from s3.common import run_parallel


def expecting_region(exc) -> str:
    """
    The region a backend named in an ``AuthorizationHeaderMalformed``, or "".

    The message is the only place the answer appears -- there is no header
    and no structured field for it -- so the quoted name is read out of it:
    "... the region 'us-east-1' is wrong; expecting 'eu-north-1'".
    """
    if not isinstance(exc, botocore.exceptions.ClientError):
        return ""
    error = exc.response.get("Error", {}) or {}
    if error.get("Code", "") != "AuthorizationHeaderMalformed":
        return ""
    message = error.get("Message", "") or str(exc)
    marker = "expecting '"
    start = message.find(marker)
    if start == -1:
        return ""
    rest = message[start + len(marker):]
    end = rest.find("'")
    return rest[:end].strip() if end != -1 else ""


def _outermost_prefixes(prefixes) -> list:
    """*prefixes* without those another one in the set already contains.

    "" (the bucket root) contains everything, so it alone survives when
    present.
    """
    kept = []
    for prefix in sorted(set(prefixes), key=len):
        if not any(prefix.startswith(outer) for outer in kept):
            kept.append(prefix)
    return kept


def _common_folder(prefixes):
    """The deepest folder ("a/b/") that holds every prefix, or None.

    None when they share nothing but the bucket root: a listing of the
    root reads the whole bucket, which no budget makes a good bet.
    """
    parts = [p.split("/")[:-1] for p in prefixes]
    common = []
    for level in zip(*parts):
        if len(set(level)) != 1:
            break
        common.append(level[0])
    return "/".join(common) + "/" if common else None


# Begins a "Load more" marker that is a continuation token rather than a key;
# no key can start with it, NUL having no spelling in a listing.
TOKEN_MARKER = "\0token\0"


class ListingMixin:
    """Reading what is in a bucket or under a prefix.
    """

    def list_buckets(self):
        """
        Return all buckets visible to the credentials.

        Adaptive region logic for ListBuckets:
        - Some backends demand a specific signing region and tell us via
          AuthorizationHeaderMalformed "... expecting '<region>'".
        - We'll chase that hint before giving up.

        IMPORTANT: always use the *profile/root* endpoint for ListBuckets so we
        don't accidentally call a bucket-scoped host after leaving a bucket.
        """
        # build initial region candidates, dedupe while preserving order
        initial_candidates = ["us-east-1", self.profile_region, self.region_name]
        # The region that answered last time goes first. Without it every
        # call re-walked the candidates from us-east-1, being refused on the
        # way each time on a backend that wants another.
        cache = getattr(self, "account_cache", None)
        slot = ("list-buckets-region", self.profile_endpoint_url)
        if cache is not None and cache.get(slot):
            initial_candidates.insert(0, cache[slot])
        queue = []
        for r in initial_candidates:
            if r and r not in queue:
                queue.append(r)

        tried = set()
        last_err = None
        buckets_resp = None

        ATTEMPT_LIMIT = 10
        attempts = 0

        while queue and attempts < ATTEMPT_LIMIT:
            attempts += 1
            candidate_region = queue.pop(0)
            if candidate_region in tried:
                continue
            tried.add(candidate_region)

            try:
                # Pin to the saved root endpoint
                tmp_client = self._make_client(
                    region=candidate_region,
                    endpoint_url=self.profile_endpoint_url
                )
                buckets_resp = tmp_client.list_buckets()
                last_err = None
                if cache is not None:
                    cache[slot] = candidate_region
                break  # success
            except botocore.exceptions.ClientError as exc:
                last_err = exc
                hinted = expecting_region(exc)
                if hinted and hinted not in tried and hinted not in queue:
                    queue.append(hinted)
            except Exception as exc:
                last_err = exc

        if buckets_resp is None:
            raise last_err if last_err else Exception("Cannot list buckets")

        items = []
        for b in buckets_resp.get("Buckets", []):
            items.append(Item(b["Name"], FSObjectType.BUCKET, "", 0))
        for name in self.list_directory_buckets():
            items.append(Item(name, FSObjectType.BUCKET, "", 0))
        return items

    def _list_bucket_once(self, client_obj, bucket_name, prefix,
                          page_cb=None, max_items=0, start_after="",
                          flat=False):
        """
        Try to list 'prefix' in 'bucket_name' using client_obj once.

        Returns tuple: (ok, items, expecting_region, fatal_exc, truncated)

        ok=True  -> listing succeeded
        items    -> list[Item] if ok
        expecting_region -> str or None; if not None, server hinted "use this region instead"
        fatal_exc -> Exception or None if this attempt should be considered a hard failure
        truncated -> True when max_items stopped the walk early

        ``page_cb(count)`` is called after every page so a caller can show
        progress: a prefix with a hundred thousand direct children used to
        take a long, completely silent minute. An exception it raises stops
        the walk before the next page is asked for and comes back as the
        fatal one -- which is how a listing nobody is waiting for any more
        is cancelled.

        ``start_after`` resumes a capped listing: only keys strictly after it
        come back. ``flat`` drops the delimiter, so every key under the
        prefix is one row named by its path relative to it.

        A capped walk leaves the key to resume after in
        ``self._listing_marker`` ("" when the listing is complete).
        """
        paginator = client_obj.get_paginator("list_objects_v2")
        items = []
        truncated = False
        limit = int(max_items or 0)
        base = prefix or ""
        # The last key of the pages kept whole; S3 returns keys in order, so
        # it is also the largest.
        marker = ""
        self._listing_marker = ""
        request = dict(Bucket=bucket_name, Prefix=base)
        if not flat:
            request["Delimiter"] = "/"
        # A directory bucket is not listed in key order, so there is no key to
        # resume after: the marker is the service's own token, and a capped
        # listing ends with the page that reaches the cap.
        unordered = self.location_kind(bucket_name) == DIRECTORY
        if unordered and start_after.startswith(TOKEN_MARKER):
            request["ContinuationToken"] = start_after[len(TOKEN_MARKER):]
            start_after = ""
        elif start_after:
            request["StartAfter"] = start_after
        # One try around BOTH building the iterator and walking it. paginate()
        # sends nothing -- it returns a lazy PageIterator -- so every failure,
        # the region hint included, arrives on the first `for page in pages`.
        # Reading the hint next to paginate() meant it was never read at all:
        # the mismatch surfaced one line further down, where it was classified
        # as fatal, and `list()`'s retry in the hinted region never ran.
        first_page = True
        try:
            pages = paginator.paginate(**request)
            for page in pages:
                if first_page:
                    first_page = False
                    self.last_listing_headers = _response_headers(page)
                folders = [fld2["Prefix"] for fld2 in page.get("CommonPrefixes", [])]
                objects = [obj for obj in page.get("Contents", [])]
                # (key, Item) for this page, so a cap can cut it in key
                # order and name the key to resume after.
                entries = []

                for folder in folders:
                    if start_after and folder == start_after:
                        # Resuming after a folder: every key inside it sorts
                        # after the marker, so the folder is reported again.
                        continue
                    s = folder.split("/")
                    if len(s) > 1:
                        folder_name = s[-2]
                    else:
                        folder_name = folder.rstrip("/")
                    entries.append(
                        (folder, Item(folder_name, FSObjectType.FOLDER, "", 0)))

                for obj in objects:
                    key = obj["Key"]
                    if key == base:
                        continue
                    if flat:
                        # A folder placeholder is not something a flat view
                        # can show as a file; its contents are listed anyway.
                        if key.endswith("/"):
                            continue
                        filename = key[len(base):]
                    else:
                        filename = key.split("/")[-1]
                    entries.append((
                        key,
                        Item(
                            filename,
                            FSObjectType.FILE,
                            obj["LastModified"],
                            obj["Size"],
                            storage_class=obj.get("StorageClass") or "STANDARD",
                            etag=(obj.get("ETag") or "").replace('"', ""),
                        ),
                    ))

                if unordered:
                    items.extend(item for _key, item in entries)
                elif limit and len(items) + len(entries) > limit:
                    # Folders and files arrive as two lists, so the page is
                    # put in key order before it is cut: what is kept must be
                    # exactly the keys up to the marker, or resuming after it
                    # would skip some and repeat none.
                    entries.sort(key=lambda entry: entry[0])
                    kept = entries[:max(0, limit - len(items))]
                    if kept:
                        marker = kept[-1][0]
                    items.extend(item for _key, item in kept)
                    # One past the cap, so the check below still sees it.
                    items.append(entries[len(kept)][1])
                else:
                    if entries:
                        marker = max(marker, max(key for key, _i in entries))
                    items.extend(item for _key, item in entries)

                if page_cb is not None:
                    page_cb(min(len(items), limit) if limit and not unordered
                            else len(items))
                if unordered:
                    token = page.get("NextContinuationToken")
                    if limit and len(items) >= limit and token:
                        truncated = True
                        self._listing_marker = TOKEN_MARKER + token
                        break
                    continue
                # Strictly past the limit, not merely at it: a prefix holding
                # exactly *limit* entries is complete, and reporting it as
                # truncated told the user to raise a cap that was not
                # hiding anything. Costs at most one more page at the
                # boundary, which is what it takes to know the difference.
                if limit and len(items) > limit:
                    # Stop rather than build a model the view cannot render;
                    # the caller says so instead of pretending this is all.
                    del items[limit:]
                    truncated = True
                    self._listing_marker = marker
                    break
        except botocore.exceptions.ClientError as exc:
            # A named region is a retry, not a failure: the caller tries it
            # and promotes it when it works. Anything else -- AccessDenied,
            # NoSuchKey, a backend that is simply unhappy -- is fatal, and
            # the original boto3 message is what gets surfaced.
            hinted = expecting_region(exc)
            if hinted:
                return False, [], hinted, None, False
            return False, [], None, exc, False
        except Exception as exc:
            # unknown non-ClientError; treat as fatal
            return False, [], None, exc, False

        return True, items, None, None, truncated

    def list(self, fld, page_cb=None, max_items=0, start_after="",
             flat=False):
        """
        List objects/prefixes in the currently selected bucket under prefix 'fld'.

        ``start_after`` continues a capped listing from the key in
        ``last_listing_marker``; ``flat`` lists every key under the prefix
        instead of one level.

        Adaptive region logic like list_buckets(), but bucket-scoped:
        - First try with the current active client/region.
        - If we get "AuthorizationHeaderMalformed ... expecting '<region>'",
          we retry with that region.
        - If that retry succeeds, we *promote* that region/client to become
          our active client for this bucket so the rest of the UI keeps working.
        """
        prefix = fld or ""
        self.last_listing_truncated = False
        self.last_listing_marker = ""
        extra = dict(start_after=start_after or "", flat=bool(flat))

        # 1. Try with the current live client
        ok, items, hinted_region, fatal_exc, cut = self._list_bucket_once(
            self.client, self.bucket, prefix, page_cb=page_cb,
            max_items=max_items, **extra
        )
        if ok:
            self.last_listing_truncated = cut
            self.last_listing_marker = self._listing_marker if cut else ""
            return items
        if fatal_exc:
            # true fatal -> raise original error with details
            raise fatal_exc

        # 2. If server told us a better region, try that region
        if hinted_region:
            tmp_client = self._make_client(region=hinted_region)
            (ok2, items2, _hint2,
             fatal_exc2, cut2) = self._list_bucket_once(
                tmp_client, self.bucket, prefix, page_cb=page_cb,
                max_items=max_items, **extra
            )
            if ok2:
                # success in new region -> adopt it permanently for this bucket
                self.region_name = hinted_region
                self._client = tmp_client
                self.last_listing_truncated = cut2
                self.last_listing_marker = self._listing_marker if cut2 else ""
                return items2
            if fatal_exc2:
                raise fatal_exc2

        # 3. Nothing worked
        raise Exception(
            f"Cannot list bucket '{self.bucket}' at prefix '{prefix}' with available regions."
        )

    def get_keys_with_class(self, prefix, log_fn=None):
        """
        Return [(Key, Size, StorageClass), ...] for ALL objects under
        'prefix', paginated. Includes 'folder placeholder' keys (ending with
        '/'). Automatically retries once after rebinding on region/endpoint
        errors.

        The class comes free with ListObjectsV2 -- it is in the same element
        as the key and the size -- which is the only reason a recursive copy
        can preserve it without a HEAD per object. S3 omits the field for a
        STANDARD object rather than naming it, so an absent one is read as
        STANDARD, exactly as HeadObject's silence is.
        """
        def _walk(under, delimiter=None):
            """Rows and sub-prefixes of one listing, paged to the end."""
            paginator = self.client.get_paginator("list_objects_v2")
            request = dict(Bucket=self.bucket, Prefix=under)
            if delimiter:
                request["Delimiter"] = delimiter
            rows, folders = [], []
            for page in paginator.paginate(**request):
                for obj in page.get("Contents", []) or []:
                    rows.append((obj.get("Key"), obj.get("Size"),
                                 obj.get("StorageClass") or "STANDARD"))
                for entry in page.get("CommonPrefixes", []) or []:
                    if entry.get("Prefix"):
                        folders.append(entry["Prefix"])
            return rows, folders

        def _fetch():
            if not getattr(self, "parallel_walk", False):
                return _walk(prefix)[0]
            # One level with a delimiter, then every folder found there on
            # its own connection. A listing is paged strictly in sequence,
            # so a wide tree read as one listing waits a round trip per
            # thousand keys however many connections are idle. This costs a
            # few more LISTs -- at least one per folder, where the single
            # walk shared pages between them -- which is why it is opt-in.
            rows, folders = _walk(prefix, delimiter="/")
            if folders:
                found = {}

                def _one(folder):
                    found[folder] = _walk(folder)[0]

                run_parallel(folders, _one, self.PARALLEL_WALK_WORKERS)
                for folder in folders:
                    rows.extend(found[folder])
                # The order one listing would have returned.
                rows.sort(key=lambda row: row[0] or "")
            return rows

        try:
            return _fetch()
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error listing '{prefix}': {exc}")
            self.rebind_bucket(log_fn=log_fn)
            return _fetch()

    def get_keys(self, prefix, log_fn=None):
        """
        Return [(Key, Size), ...] for ALL objects under 'prefix', paginated.

        The narrow view of get_keys_with_class, kept because most callers --
        measuring, deleting, downloading -- have no use for a storage class,
        and widening the tuple they unpack would touch every one of them to
        buy nothing.
        """
        return [(key, size)
                for key, size, _storage_class
                in self.get_keys_with_class(prefix, log_fn=log_fn)]

    def get_keys_for_bucket(self, bucket_name: str, prefix: str = ""):
        """
        Return [(Key, Size, StorageClass), ...] for objects under 'prefix' in
        *bucket_name*.

        Unlike get_keys(), this does NOT require (and does not modify) the
        current navigation state (self.bucket / current_folder).

        It uses the same adaptive endpoint/region logic as open-bucket, and
        it also retries with region/endpoint hints like the UI does when entering a bucket.
        """
        if not bucket_name:
            return []

        def _list_with_client(client_obj):
            result = []
            paginator = client_obj.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=bucket_name, Prefix=prefix or "")
            for page in pages:
                for obj in page.get("Contents", []) or []:
                    key = obj.get("Key")
                    if not key:
                        continue
                    size = int(obj.get("Size") or 0)
                    result.append(
                        (key, size, obj.get("StorageClass") or "STANDARD"))
            return result

        # First attempt: existing logic
        try:
            client_obj, _endpoint, _region, _use_path = self._try_bind_bucket(bucket_name)
            return _list_with_client(client_obj)
        except Exception as first_exc:
            # Retry using the same “hints” approach as entering buckets in UI
            try:
                region_hint, endpoint_hint = self.get_bucket_hints(bucket_name)
            except Exception:
                region_hint, endpoint_hint = None, None

            # If we got nothing useful, keep original error
            if not region_hint and not endpoint_hint:
                raise first_exc

            base_endpoint = self.profile_endpoint_url or self.endpoint_url

            candidate_endpoint = endpoint_hint
            if not candidate_endpoint and region_hint:
                try:
                    candidate_endpoint = self.build_region_swapped_endpoint(base_endpoint, region_hint)
                except Exception:
                    candidate_endpoint = None

            # If we still have no endpoint, we can still try with region-only (some setups ignore endpoint)
            old_endpoint = self.endpoint_url
            old_region = self.region_name
            old_use_path = self.use_path
            old_client = self._client

            try:
                if candidate_endpoint:
                    self.endpoint_url = candidate_endpoint
                if region_hint:
                    self.region_name = region_hint
                self._client = None  # force rebuild with seeded values

                client_obj, _endpoint, _region, _use_path = self._try_bind_bucket(bucket_name)
                return _list_with_client(client_obj)
            except Exception as retry_exc:
                # Preserve the most useful message
                raise retry_exc
            finally:
                self.endpoint_url = old_endpoint
                self.region_name = old_region
                self.use_path = old_use_path
                self._client = old_client

    def scan_prefix(self, prefix: str = "", bucket_name: str = None,
                    cancel_event=None, log_fn=None):
        """
        Walk every object under *prefix*, yielding
        ``(key, size, storage_class, etag, last_modified)`` as the pages
        arrive.

        Everything a recursive tool asks of a listing is in the one element
        ListObjectsV2 already returns, so Usage, the size explorer and the
        duplicate finder can all be fed from this single walk instead of each
        making its own. Folder placeholders are yielded too; the caller that
        has no use for them skips keys ending in "/".

        A bucket this model is already bound to is listed with the client it
        has: the probe that binding costs was paid when the bucket was
        opened. Only a bucket named from outside (Usage on a row of the
        bucket list) is bound here, with the same hints an open would use.
        A generator holds nothing back, so a region error is retried only
        while no row has been handed out.
        """
        bucket = bucket_name or self.bucket
        if not bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        bound = bucket == self.bucket

        def _hinted_client(first_exc):
            try:
                region_hint, endpoint_hint = self.get_bucket_hints(bucket)
            except Exception:
                region_hint, endpoint_hint = None, None
            if not region_hint and not endpoint_hint:
                raise first_exc
            candidate = endpoint_hint
            if not candidate and region_hint:
                try:
                    candidate = self.build_region_swapped_endpoint(
                        self.profile_endpoint_url or self.endpoint_url,
                        region_hint)
                except Exception:
                    candidate = None
            saved = (self.endpoint_url, self.region_name, self.use_path,
                     self._client)
            try:
                if candidate:
                    self.endpoint_url = candidate
                if region_hint:
                    self.region_name = region_hint
                self._client = None  # force rebuild with seeded values
                return self._try_bind_bucket(bucket)[0]
            finally:
                (self.endpoint_url, self.region_name, self.use_path,
                 self._client) = saved

        handed_out = False
        retried = False
        client = None
        while True:
            try:
                if client is None:
                    client = (self.client if bound
                              else self._try_bind_bucket(bucket)[0])
                paginator = client.get_paginator("list_objects_v2")
                for page in paginator.paginate(
                        Bucket=bucket, Prefix=prefix or ""):
                    if cancel_event is not None and cancel_event.is_set():
                        raise TransferCancelled("cancelled")
                    for obj in page.get("Contents", []) or []:
                        key = obj.get("Key") or ""
                        if not key:
                            continue
                        handed_out = True
                        yield (
                            key,
                            int(obj.get("Size") or 0),
                            obj.get("StorageClass") or "STANDARD",
                            self.normalize_etag(obj.get("ETag")),
                            obj.get("LastModified"),
                        )
                return
            except TransferCancelled:
                raise
            except Exception as exc:
                if handed_out or retried:
                    raise
                retried = True
                if bound:
                    if not self._is_region_error(exc):
                        raise
                    if log_fn:
                        log_fn(f"Region error scanning '{prefix}': {exc}")
                    self.rebind_bucket(log_fn=log_fn)
                    client = self.client
                else:
                    client = _hinted_client(exc)

    def prefix_has_anything(self, prefix: str) -> bool:
        """
        Whether a single object exists under *prefix*, asked as cheaply as
        the protocol allows.

        MaxKeys=1 and no pagination: the question is existence, and reading
        a whole folder to answer it is what made the overwrite check the
        most expensive operation in the app.
        """
        if not prefix or not self.bucket:
            return False
        resp = self.client.list_objects_v2(
            Bucket=self.bucket, Prefix=prefix, MaxKeys=1)
        return int(resp.get("KeyCount") or 0) > 0 or bool(resp.get("Contents"))

    def existing_keys(self, keys) -> set:
        """
        Return the subset of *keys* that already exist.

        Files are settled by object_sizes, a listing for many of them rather
        than a request each. A folder exists when anything at all is under
        it, sub-folder placeholders included; see _existing_folders.
        """
        wanted = {k for k in keys if k}
        if not wanted or not self.bucket:
            return set()
        folders = {k for k in wanted if k.endswith("/")}
        return (self._existing_folders(folders)
                | set(self.object_sizes(wanted - folders)))

    def _existing_folders(self, folders) -> set:
        """
        Which of *folders* hold anything.

        Three or more with one parent are looked for among the parent's own
        sub-folders, a page of which is one request. What that page does not
        settle is asked about folder by folder, a few at a time.
        """
        found, unknown = set(), set(folders)
        siblings = {}
        for folder in folders:
            siblings.setdefault(
                folder[:folder.rstrip("/").rfind("/") + 1], set()).add(folder)
        for parent, group in siblings.items():
            if len(group) < self.SHARED_LISTING_MIN:
                continue
            page = self.client.list_objects_v2(
                Bucket=self.bucket, Prefix=parent, Delimiter="/")
            hits = group & {row.get("Prefix")
                            for row in page.get("CommonPrefixes") or []}
            found |= hits
            unknown -= hits
            if not page.get("IsTruncated"):
                # A "a//" is listed here as "a/", so its absence says nothing.
                # Nor does that of "a/" beside a file "a": MinIO shows one.
                # Under a file named as the parent it lists nothing at all.
                files = {row.get("Key") for row in page.get("Contents") or []}
                bare = not (files - {parent} or page.get("CommonPrefixes"))
                if bare and parent and (
                        self._object_size(parent[:-1]) is not None):
                    continue
                unknown -= {f for f in group if not f.endswith("//")
                            and f[:-1] not in files}

        def _probe(folder):
            if self.prefix_has_anything(folder):
                found.add(folder)

        run_parallel(sorted(unknown), _probe, self.EXISTENCE_PROBE_LIMIT)
        return found

    def object_sizes(self, keys) -> dict:
        """
        ``{key: size}`` for those of *keys* that name an existing object.

        One recursive listing per distinct parent prefix rather than a
        request per key.
        """
        files = {k for k in keys if k}
        if not files or not self.bucket:
            return {}
        found = {}
        prefixes = set()
        for key in files:
            prefixes.add(key.rsplit("/", 1)[0] + "/" if "/" in key else "")
        # The listings are recursive, so one of "a/" already holds every key
        # under "a/b/": listing both read the subtree twice. Only prefixes
        # with no ancestor in the set are listed.
        outer = _outermost_prefixes(prefixes)
        shared = (_common_folder(outer)
                  if len(outer) >= self.SHARED_LISTING_MIN else None)
        if shared is not None:
            # Sibling folders (a tree's leaf directories) each cost a
            # listing of their own. One listing of the parent answers for
            # all of them when it is small -- the usual case -- and is
            # abandoned at half the requests the separate ones would cost
            # when it is not, so the merge can never be the expensive side.
            budget = max(1, len(outer) // 2)
            targets = {k for k in files if k.startswith(shared)}
            done, hits = self._scan_pages(shared, targets, budget)
            found.update(hits)
            if done:
                return found
            files = files - set(hits)

        def _under(prefix):
            targets = {k for k in files if k.startswith(prefix)}
            if targets:
                found.update(self._existing_under(prefix, targets))

        run_parallel(outer, _under, self.EXISTENCE_PROBE_LIMIT)
        return found

    def _scan_pages(self, prefix, targets, max_pages):
        """
        List *prefix* for at most *max_pages* pages, looking for *targets*.

        ``(complete, {key: size})``: *complete* is False when the budget ran
        out before the listing did, in which case only what the pages read so
        far held is there.
        """
        found = {}
        token = None
        for _page in range(max_pages):
            params = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                params["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**params)
            for obj in resp.get("Contents") or []:
                if obj.get("Key") in targets:
                    found[obj["Key"]] = int(obj.get("Size") or 0)
            token = resp.get("NextContinuationToken")
            if not resp.get("IsTruncated") or not token:
                return True, found
        return False, found

    # Past this many still-unanswered keys, reading on is cheaper than
    # asking about each one. Also how many are asked about at a time.
    EXISTENCE_PROBE_LIMIT = 8
    # From this many on, one listing of what the targets share is tried
    # before each is asked about.
    SHARED_LISTING_MIN = 3

    def _object_size(self, key):
        """The size of this exact key, None when there is no such object.

        A listing of Prefix=key sorts the key itself before anything that
        merely extends it ("a.txt" before "a.txt.bak"), so MaxKeys=1 is
        enough. A listing rather than a HEAD, so the answer needs the same
        permission the rest of the overwrite check already does.
        """
        if self.in_directory_bucket():
            return self._head_size(key)
        resp = self.client.list_objects_v2(
            Bucket=self.bucket, Prefix=key, MaxKeys=1)
        for obj in resp.get("Contents") or []:
            if obj.get("Key") == key:
                return int(obj.get("Size") or 0)
        return None

    def _head_size(self, key):
        """
        The size of one object, None when there is none by that name.

        For a directory bucket, whose listings are in no order: the exact key
        may be anywhere among the names that merely begin with it.
        """
        try:
            head = self.client.head_object(Bucket=self.bucket, Key=key)
        except botocore.exceptions.ClientError as exc:
            if str((exc.response.get("Error") or {}).get("Code")) in (
                    "404", "NoSuchKey", "NotFound"):
                return None
            raise
        return int(head.get("ContentLength") or 0)

    def _existing_under(self, prefix, targets) -> dict:
        """
        ``{key: size}`` for those of *targets* (keys under *prefix*) that
        exist.

        Reading the whole subtree to settle a handful of keys is what made
        one upload into a big folder cost a page per thousand objects it
        did not care about: the first page answers for a small folder, and
        when the folder turns out to be large the few keys still unknown are
        asked about by name rather than paging on through the rest.
        """
        found = {}

        def _probe(key):
            size = self._object_size(key)
            if size is not None:
                found[key] = size

        if len(targets) == 1:
            _probe(*targets)
            return found
        pending = set(targets)
        token = None
        while pending:
            params = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                params["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**params)
            for obj in resp.get("Contents") or []:
                key = obj.get("Key")
                if key in pending:
                    pending.discard(key)
                    found[key] = int(obj.get("Size") or 0)
            if not resp.get("IsTruncated"):
                return found
            token = resp.get("NextContinuationToken")
            if not token:
                return found
            if len(pending) <= self.EXISTENCE_PROBE_LIMIT:
                run_parallel(sorted(pending), _probe,
                             self.EXISTENCE_PROBE_LIMIT)
                return found
        return found

    def get_size(self, key):
        # A bare file key is also a *prefix* of sibling keys that merely share
        # the name (e.g. "a.txt" vs "a.txt.bak"), so match it exactly.
        if key and not str(key).endswith("/"):
            try:
                return self._object_size(key) or 0
            except Exception as exc:
                if not self._is_region_error(exc):
                    raise
                self.rebind_bucket()
                return self._object_size(key) or 0
        total = 0
        for k, s in self.get_keys(key):
            if not k.endswith("/"):
                total += int(s or 0)
        return total

    def search_keys(self, prefix: str, query: str, cancel_event=None,
                    max_results: int = 1000, log_fn=None, **filters) -> list:
        """
        Recursively list objects under 'prefix' and return
        [(key, size, last_modified), ...] matching 'query' and any extra
        filters (see build_search_matcher). S3 only filters by prefix, so
        matching happens client-side over the full listing. Stops early at
        max_results (0/None means unlimited).
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        filters = dict(filters)
        wanted_tags = parse_tag_filter(filters.pop("tags", "") or "")
        wanted_type = str(filters.pop("content_type", "") or "").strip()
        matches = self.build_search_matcher(query, **filters)
        # Tags and Content-Type are not in a listing: each candidate costs a
        # request, so they only ever narrow what the cheap filters already
        # found, and the walk stops at a fixed number of such requests.
        self.last_search_probe_limited = False
        probes = {"n": 0}
        probe_lock = threading.Lock()
        probing = bool(wanted_tags or wanted_type)

        def _spend_probe():
            with probe_lock:
                if probes["n"] >= self.MAX_SEARCH_PROBES:
                    return False
                probes["n"] += 1
                return True

        def _metadata_ok(key):
            if not probing:
                return True
            if wanted_type:
                if not _spend_probe():
                    return None
                head = self.client.head_object(Bucket=self.bucket, Key=key)
                if not content_type_matches(head.get("ContentType"), wanted_type):
                    return False
            if wanted_tags:
                if not _spend_probe():
                    return None
                if not tags_match(self.get_object_tags(key), wanted_tags):
                    return False
            return True

        def _verdicts(candidates):
            """``_metadata_ok`` for each candidate, in the order given.

            Side by side: each is a round trip, and two thousand of them one
            after another was minutes of a search that had already found its
            candidates.
            """
            if not probing or len(candidates) <= 1:
                return [_metadata_ok(c[0]) for c in candidates]
            out = [None] * len(candidates)

            def _one(pair):
                index, candidate = pair
                out[index] = _metadata_ok(candidate[0])

            run_parallel(list(enumerate(candidates)), _one,
                         self.SEARCH_PROBE_WORKERS, cancel_event=cancel_event)
            return out

        def _fetch():
            res = []
            paginator = self.client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix or ""):
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                candidates = []
                for obj in page.get("Contents", []) or []:
                    key = obj.get("Key") or ""
                    if not key or key.endswith("/"):
                        continue
                    size = int(obj.get("Size") or 0)
                    modified = obj.get("LastModified")
                    if matches(key, size, modified):
                        candidates.append((key, size, modified))
                # In groups, so a search that needs ten results does not
                # probe a whole page of a thousand candidates to find them.
                step = self.SEARCH_PROBE_WORKERS * 2 if probing else 1000
                for start in range(0, len(candidates), step):
                    group = candidates[start:start + step]
                    for candidate, verdict in zip(group, _verdicts(group)):
                        if verdict is None:
                            self.last_search_probe_limited = True
                            return res
                        if not verdict:
                            continue
                        res.append(candidate)
                        if max_results and len(res) >= int(max_results):
                            return res
            return res

        try:
            return _fetch()
        except TransferCancelled:
            raise
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error searching '{prefix}': {exc}")
            self.rebind_bucket(log_fn=log_fn)
            return _fetch()

    def list_prefix_versions(self, prefix="", cancel_event=None) -> list:
        """
        Every version and delete marker under *prefix*, as flat dicts with
        ``key`` added to list_object_versions' fields.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        out = []
        paginator = self.client.get_paginator("list_object_versions")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix or ""):
            if cancel_event is not None and cancel_event.is_set():
                raise TransferCancelled("cancelled")
            for marker, group in ((False, "Versions"), (True, "DeleteMarkers")):
                for v in page.get(group) or []:
                    out.append({
                        "key": v.get("Key") or "",
                        "version_id": v.get("VersionId") or "null",
                        "last_modified": v.get("LastModified"),
                        "size": 0 if marker else int(v.get("Size") or 0),
                        "is_latest": bool(v.get("IsLatest")),
                        "is_delete_marker": marker,
                    })
        return out

    def list_tree(self, prefix: str = "", cancel_event=None, log_fn=None,
                  with_etag=False) -> dict:
        """
        Map every object under 'prefix' to ``{relative_path: (size, mtime)}``
        for sync comparison. Folder placeholders are skipped; mtime is epoch
        seconds.

        ``with_etag`` appends the normalised ETag, ``(size, mtime, etag)``:
        the pane comparison settles same-size pairs on content, and the
        listing already carries it. Off by default because the sync planners
        unpack exactly two values.
        """
        if not self.bucket:
            raise ValueError("Bucket is empty; select a bucket first")
        base = prefix or ""

        def _fetch():
            out = {}
            paginator = self.client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.bucket, Prefix=base):
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                for obj in page.get("Contents", []) or []:
                    key = obj.get("Key") or ""
                    if not key or key.endswith("/"):
                        continue
                    rel = key[len(base):] if key.startswith(base) else key
                    if not rel:
                        continue
                    out[rel] = (
                        int(obj.get("Size") or 0),
                        as_epoch(obj.get("LastModified")),
                    )
                    if with_etag:
                        out[rel] += (self.normalize_etag(obj.get("ETag")),)
            return out

        try:
            return _fetch()
        except TransferCancelled:
            raise
        except Exception as exc:
            if not self._is_region_error(exc):
                raise
            if log_fn:
                log_fn(f"Region error listing tree '{base}': {exc}")
            self.rebind_bucket(log_fn=log_fn)
            return _fetch()
