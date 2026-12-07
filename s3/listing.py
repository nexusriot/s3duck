"""Reading what is in a bucket or under a prefix.
"""

import botocore.exceptions
from core.entries import FSObjectType, Item
from core.errors import TransferCancelled
from core.naming import as_epoch
from core.search import content_type_matches, parse_tag_filter, tags_match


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
        return items

    def _list_bucket_once(self, client_obj, bucket_name, prefix,
                          page_cb=None, max_items=0):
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
        take a long, completely silent minute.
        """
        paginator = client_obj.get_paginator("list_objects_v2")
        items = []
        truncated = False
        limit = int(max_items or 0)
        # One try around BOTH building the iterator and walking it. paginate()
        # sends nothing -- it returns a lazy PageIterator -- so every failure,
        # the region hint included, arrives on the first `for page in pages`.
        # Reading the hint next to paginate() meant it was never read at all:
        # the mismatch surfaced one line further down, where it was classified
        # as fatal, and `list()`'s retry in the hinted region never ran.
        try:
            pages = paginator.paginate(
                Bucket=bucket_name,
                Prefix=prefix or "",
                Delimiter="/",
            )
            for page in pages:
                folders = [fld2["Prefix"] for fld2 in page.get("CommonPrefixes", [])]
                objects = [obj for obj in page.get("Contents", [])]

                for folder in folders:
                    s = folder.split("/")
                    if len(s) > 1:
                        folder_name = s[-2]
                    else:
                        folder_name = folder.rstrip("/")
                    items.append(Item(folder_name, FSObjectType.FOLDER, "", 0))

                for obj in objects:
                    key = obj["Key"]
                    if key == (prefix or ""):
                        continue
                    filename = key.split("/")[-1]
                    items.append(
                        Item(
                            filename,
                            FSObjectType.FILE,
                            obj["LastModified"],
                            obj["Size"],
                            storage_class=obj.get("StorageClass") or "STANDARD",
                            etag=(obj.get("ETag") or "").replace('"', ""),
                        )
                    )

                if page_cb is not None:
                    page_cb(len(items))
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

    def list(self, fld, page_cb=None, max_items=0):
        """
        List objects/prefixes in the currently selected bucket under prefix 'fld'.

        Adaptive region logic like list_buckets(), but bucket-scoped:
        - First try with the current active client/region.
        - If we get "AuthorizationHeaderMalformed ... expecting '<region>'",
          we retry with that region.
        - If that retry succeeds, we *promote* that region/client to become
          our active client for this bucket so the rest of the UI keeps working.
        """
        prefix = fld or ""
        self.last_listing_truncated = False

        # 1. Try with the current live client
        ok, items, hinted_region, fatal_exc, cut = self._list_bucket_once(
            self.client, self.bucket, prefix, page_cb=page_cb,
            max_items=max_items
        )
        if ok:
            self.last_listing_truncated = cut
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
                max_items=max_items
            )
            if ok2:
                # success in new region -> adopt it permanently for this bucket
                self.region_name = hinted_region
                self._client = tmp_client
                self.last_listing_truncated = cut2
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
        def _fetch():
            paginator = self.client.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=self.bucket, Prefix=prefix)
            result = []
            for page in pages:
                for obj in page.get("Contents", []) or []:
                    result.append((obj.get("Key"), obj.get("Size"),
                                   obj.get("StorageClass") or "STANDARD"))
            return result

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

        File targets are settled with one recursive listing per distinct
        parent prefix rather than a HEAD per key. Folder targets are settled
        with a one-key probe of the folder itself, which fixes two things
        the shared listing got wrong: a top-level folder like "photos/" has
        no parent, so its "parent prefix" was the bucket root and the check
        listed EVERY object in the bucket to decide one question; and a
        folder holding nothing but sub-folder placeholders was reported as
        free, because the old scan only counted non-placeholder keys.
        """
        wanted = {k for k in keys if k}
        if not wanted or not self.bucket:
            return set()

        folders = {k for k in wanted if k.endswith("/")}
        files = wanted - folders

        found = {folder for folder in folders
                 if self.prefix_has_anything(folder)}

        prefixes = set()
        for key in files:
            prefixes.add(key.rsplit("/", 1)[0] + "/" if "/" in key else "")
        # The listings are recursive, so one of "a/" already holds every key
        # under "a/b/": listing both read the subtree twice. Only prefixes
        # with no ancestor in the set are listed.
        outer = _outermost_prefixes(prefixes)
        shared = _common_folder(outer) if len(outer) >= 3 else None
        if shared is not None:
            # Sibling folders (a tree's leaf directories) each cost a
            # listing of their own. One listing of the parent answers for
            # all of them when it is small -- the usual case -- and is
            # abandoned at half the requests the separate ones would cost
            # when it is not, so the merge can never be the expensive side.
            budget = max(1, len(outer) // 2)
            targets = {k for k in files if k.startswith(shared)}
            done, hits = self._scan_pages(shared, targets, budget)
            if done:
                return found | hits
            found |= hits
            files = files - hits
        for prefix in outer:
            targets = {k for k in files if k.startswith(prefix)}
            if targets:
                found |= self._existing_under(prefix, targets)
        return found

    def _scan_pages(self, prefix, targets, max_pages):
        """
        List *prefix* for at most *max_pages* pages, looking for *targets*.

        ``(complete, found)``: *complete* is False when the budget ran out
        before the listing did, in which case *found* is only what the pages
        read so far held.
        """
        found = set()
        token = None
        for _page in range(max_pages):
            params = {"Bucket": self.bucket, "Prefix": prefix}
            if token:
                params["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**params)
            for obj in resp.get("Contents") or []:
                if obj.get("Key") in targets:
                    found.add(obj["Key"])
            token = resp.get("NextContinuationToken")
            if not resp.get("IsTruncated") or not token:
                return True, found
        return False, found

    # Past this many still-unanswered keys, reading on is cheaper than
    # asking about each one.
    EXISTENCE_PROBE_LIMIT = 8

    def _object_exists(self, key) -> bool:
        """One request, a few bytes: does this exact key exist.

        A listing of Prefix=key sorts the key itself before anything that
        merely extends it ("a.txt" before "a.txt.bak"), so MaxKeys=1 is
        enough. A listing rather than a HEAD, so the answer needs the same
        permission the rest of the overwrite check already does.
        """
        resp = self.client.list_objects_v2(
            Bucket=self.bucket, Prefix=key, MaxKeys=1)
        return any(obj.get("Key") == key
                   for obj in resp.get("Contents") or [])

    def _existing_under(self, prefix, targets) -> set:
        """
        Which of *targets* (keys under *prefix*) exist.

        Reading the whole subtree to settle a handful of keys is what made
        one upload into a big folder cost a page per thousand objects it
        did not care about: the first page answers for a small folder, and
        when the folder turns out to be large the few keys still unknown are
        asked about one by one rather than paging on through the rest.
        """
        if len(targets) == 1:
            (only,) = targets
            return {only} if self._object_exists(only) else set()
        found = set()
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
                    found.add(key)
            if not resp.get("IsTruncated"):
                return found
            token = resp.get("NextContinuationToken")
            if not token:
                return found
            if len(pending) <= self.EXISTENCE_PROBE_LIMIT:
                for key in sorted(pending):
                    if self._object_exists(key):
                        found.add(key)
                return found
        return found

    def get_size(self, key):
        # A bare file key is also a *prefix* of sibling keys that merely share
        # the name (e.g. "a.txt" vs "a.txt.bak"), so match it exactly.
        if key and not str(key).endswith("/"):
            for k, s in self.get_keys(key):
                if k == key:
                    return int(s or 0)
            return 0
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

        def _metadata_ok(key):
            if not wanted_tags and not wanted_type:
                return True
            if probes["n"] >= self.MAX_SEARCH_PROBES:
                self.last_search_probe_limited = True
                return None
            if wanted_type:
                probes["n"] += 1
                head = self.client.head_object(Bucket=self.bucket, Key=key)
                if not content_type_matches(head.get("ContentType"), wanted_type):
                    return False
            if wanted_tags:
                probes["n"] += 1
                if not tags_match(self.get_object_tags(key), wanted_tags):
                    return False
            return True

        def _fetch():
            res = []
            paginator = self.client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix or ""):
                if cancel_event is not None and cancel_event.is_set():
                    raise TransferCancelled("cancelled")
                for obj in page.get("Contents", []) or []:
                    key = obj.get("Key") or ""
                    if not key or key.endswith("/"):
                        continue
                    size = int(obj.get("Size") or 0)
                    modified = obj.get("LastModified")
                    if not matches(key, size, modified):
                        continue
                    verdict = _metadata_ok(key)
                    if verdict is None:
                        return res
                    if not verdict:
                        continue
                    res.append((key, size, modified))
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
