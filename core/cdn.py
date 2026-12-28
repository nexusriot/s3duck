"""Which CloudFront paths a change to a bucket makes stale.

CloudFront bills invalidations by the path, beyond the first 1000 a month,
and a wildcard counts as one. So the paths of a job are worked out exactly
and then folded into wildcards until few are left: clearing a little too much
of a cache costs a few origin requests, sending 5000 paths costs money.
"""

import re
from urllib.parse import quote

# Paths sent for one batch of changes at most.
MAX_PATHS = 10

# What CloudFront wants left alone in a path. Everything else -- non-ASCII,
# spaces and the characters RFC 1738 calls unsafe -- is percent-encoded, and
# a literal "*" too, because unencoded it is a wildcard.
_SAFE = "/-_.~!$&'()+,;=:@"

_DISTRIBUTION = re.compile(r"[A-Z0-9]{5,32}")

# Jobs that change what a URL answers with. Tags, retention, a storage class
# or an ACL do not change the bytes or the headers a CDN has cached.
_ROW_KEY_METHODS = ("set_metadata", "set_content_type", "undelete",
                    "restore_versions", "purge_versions")


def parse_path_map(text) -> list:
    """
    ``[(bucket, key prefix, url prefix), ...]`` from ``prefix = /path, ...``.

    A left side written ``s3://bucket/prefix/`` applies to that bucket only;
    a bare prefix (or nothing, for every key) applies to any. Longest prefix
    first, so the first match is the right one.
    """
    rows = []
    for part in re.split(r"[,\n]", str(text or "")):
        if not part.strip():
            continue
        left, equals, right = part.partition("=")
        left, right = left.strip(), right.strip()
        if not equals or not right.startswith("/"):
            raise ValueError(
                f"'{part.strip()}' is not 'key prefix = /path'")
        bucket = ""
        if left.lower().startswith("s3://"):
            bucket, _, left = left[len("s3://"):].partition("/")
            if not bucket:
                raise ValueError(f"'{part.strip()}' names no bucket")
        rows.append((bucket, left.lstrip("/"), right))
    rows.sort(key=lambda row: (len(row[1]), len(row[0])), reverse=True)
    return rows


def cdn_settings_problem(distribution, path_map) -> str:
    """Why a profile's CDN fields cannot be used, or ""."""
    distribution = str(distribution or "").strip()
    if distribution and not _DISTRIBUTION.fullmatch(distribution):
        return ("The CloudFront distribution is its ID, such as "
                "E1ABCDEF2GHIJK, not its domain name")
    try:
        rows = parse_path_map(path_map)
    except ValueError as exc:
        return f"CloudFront path map: {exc}"
    if rows and not distribution:
        return "A CloudFront path map needs a distribution ID"
    return ""


def encode_path(path, *, wildcard=False) -> str:
    """A URL path the way CloudFront wants it named in an invalidation."""
    text = "/" + quote(str(path or "").lstrip("/"), safe=_SAFE)
    return text + "*" if wildcard else text


def changed_keys(method, job, bucket, *, cross_profile=False) -> list:
    """
    ``[(bucket, key, is_prefix), ...]`` whose content a job may have changed.

    *cross_profile* asks for what it wrote through its other connection; the
    bucket of those rows is "", for the caller to fill in.
    """
    out = []

    def add(where, key, is_folder=False):
        key = str(key or "")
        folder = bool(is_folder) or key.endswith("/")
        if key or is_folder:
            out.append((where, key, folder))

    for row in job or ():
        row = tuple(row) if isinstance(row, (tuple, list)) else (row,)
        if cross_profile:
            if method in ("copy_to_profile", "move_to_profile"):
                add("", row[1], row[2])
            elif method == "sync_to_profile":
                add("", row[2])
        elif method in ("upload", "delete"):
            add(bucket, row[0])
        elif method in ("copy", "move"):
            if method == "move":
                add(bucket, row[0], row[2])
            add(row[3] or bucket, row[1], row[2])
        elif method == "move_to_profile":
            add(bucket, row[0], row[2])
        elif method == "sync":
            if row[0] in ("upload", "delete_remote"):
                add(bucket, row[3])
        elif method in _ROW_KEY_METHODS:
            add(bucket, row[0], len(row) > 1 and row[1] is True)
        elif method in ("delete_buckets", "empty_buckets"):
            out.append((str(row[0]), "", True))
    return out


def _mapped(rows, bucket, key, is_prefix):
    """The ``(path, is_prefix)`` pairs *key* is served at."""
    if not rows:
        return [("/" + key, is_prefix)]
    for where, prefix, path in rows:
        if where and where != bucket:
            continue
        if key.startswith(prefix):
            return [(path + key[len(prefix):], is_prefix)]
    if not is_prefix:
        return []
    # A folder that holds mapped prefixes: each of them changed.
    return [(path, True) for where, prefix, path in rows
            if (not where or where == bucket) and prefix.startswith(key)]


def _parent(path) -> str:
    """The folder a path is in: "/a/b" and "/a/b/" are both in "/a/"."""
    return path.rstrip("/").rpartition("/")[0] + "/"


def _drop_covered(paths) -> set:
    """*paths* without those a wildcard among them already clears."""
    wild = sorted((p for p, prefix in paths if prefix), key=len)
    kept = []
    for prefix in wild:
        if not any(prefix.startswith(other) for other in kept):
            kept.append(prefix)
    roots = tuple(kept)
    return ({(p, True) for p in kept}
            | {(p, False) for p, prefix in paths
               if not prefix and not (roots and p.startswith(roots))})


def _fold(paths, limit) -> set:
    """
    Replace siblings by their folder until *limit* paths are left.

    From the deepest folder up, and folders holding several changes first, so
    what gets cleared needlessly stays as small as possible.
    """
    paths = _drop_covered(paths)
    while len(paths) > max(1, limit):
        groups = {}
        for path, prefix in paths:
            if path != "/":
                groups.setdefault(_parent(path), []).append((path, prefix))
        if not groups:
            break
        crowded = [folder for folder, members in groups.items()
                   if len(members) > 1]
        folder = max(crowded or groups,
                     key=lambda f: (f.count("/"), len(groups[f]), f))
        paths = _drop_covered(paths | {(folder, True)})
    return paths


def invalidation_paths(changes, path_map="", limit=MAX_PATHS) -> list:
    """
    The encoded paths that clear *changes*, at most *limit* of them.

    *changes* are ``changed_keys`` rows. A key no mapping covers is not
    served by the distribution, and a map that covers nothing gives [].
    """
    rows = (path_map if isinstance(path_map, list)
            else parse_path_map(path_map))
    paths = set()
    for bucket, key, is_prefix in changes or ():
        for path, prefix in _mapped(rows, bucket, key, is_prefix):
            paths.add((path, prefix))
            if not prefix and path == "/index.html":
                # Usually the default root object, cached under "/" as well.
                paths.add(("/", False))
    return sorted(encode_path(path, wildcard=prefix)
                  for path, prefix in _fold(paths, limit))


def parse_paths(text) -> list:
    """
    Invalidation paths typed by a person, one per line.

    Taken as already encoded where they are: only what cannot appear in a
    path at all is encoded, and a ``*`` is the wildcard it was typed as.
    """
    out = []
    for line in str(text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        if "*" in line[:-1]:
            raise ValueError(
                f"{line}: a wildcard can only be the last character")
        out.append("/" + quote(line.lstrip("/"), safe=_SAFE + "%*"))
    return list(dict.fromkeys(out))
