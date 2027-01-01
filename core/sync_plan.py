"""Comparing two trees and deciding what has to move.

Two planners over the same ``{rel: (size, mtime)}`` trees: build_sync_plan is
directional (local sync either way, the watch folder, and sync to another
profile), build_compare_plan is direction-free (the pane comparison).
"""

import fnmatch
import os
import posixpath
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from core.errors import TransferCancelled
from core.integrity import (
    etag_is_md5, etag_is_opaque, file_matches_etag, normalize_etag,
)
from core.parts import upload_part_size


# Filesystem and S3 timestamps disagree by up to a couple of seconds
# (second resolution remotely, 2s granularity on some local filesystems), so
# only a larger difference counts as "newer".
SYNC_MTIME_TOLERANCE_SEC = 2.0


# Hashing a local file is the only way to put it against a remote ETag, and a
# pane comparison should not sit reading one enormous file for minutes. A
# file over this is reported "unverified" rather than guessed at either way.
COMPARE_HASH_LIMIT = 512 * 1024 * 1024
# A quote only quotes at the START of a pattern. Inside a bare one it is a
# character of the name: "John's/" used to be cut at the apostrophe into
# "John" and "s/", which excluded two unrelated names and, with delete on,
# removed the folder the user had excluded.
_EXCLUDE_TOKEN = re.compile(r'"([^"]*)"|\'([^\']*)\'|([^,\s]+)')


def split_exclude_text(text) -> list:
    """
    Patterns typed into one box: separated by commas or whitespace, with a
    quoted pattern kept whole -- ``"My Documents/"`` is one folder, where the
    bare split made it "My" and "Documents/" and, with delete on, removed
    the folder the user had excluded.
    """
    return [next(group for group in match.groups() if group is not None)
            for match in _EXCLUDE_TOKEN.finditer(str(text or ""))
            if any(match.groups())]


def build_exclude_matcher(patterns):
    """
    Compile sync exclude patterns into ``match(rel_path) -> bool``.

    A pattern matches if it globs the whole relative path or just the file
    name, so `*.tmp` works at any depth. A pattern ending in `/` (or naming a
    directory) excludes everything beneath it, which is what `node_modules/`
    is expected to do.

    A single string is split here rather than being iterated character by
    character — passing the raw text from an input box is the obvious mistake,
    and its symptom is the lone "*" excluding absolutely everything.
    """
    if isinstance(patterns, str):
        patterns = split_exclude_text(patterns)
    cleaned = [p.strip() for p in (patterns or []) if p and p.strip()]
    if not cleaned:
        return lambda _rel: False

    # A directory pattern used to be compared as a literal prefix and a
    # glob only against the whole path or the file name. "*.egg-info/",
    # ".*/", "/build/" and "cache*" below the root therefore excluded
    # nothing -- and with delete on, a file the user had excluded was
    # deleted as an extra. Every pattern is now globbed against each
    # directory on the way down as well: its name, and its path from the
    # root.
    dir_patterns = []
    globs = []
    for pattern in cleaned:
        is_dir = pattern.endswith("/")
        while pattern.startswith("./"):
            pattern = pattern[2:]
        # "**/x" is the gitignore/rsync way to say "x at any depth". Left
        # to fnmatch it needs a literal "/" before x, so it matched every
        # nested x and missed the one at the root -- which was then
        # transferred, or deleted as an extra, though excluded.
        anywhere = False
        while pattern.startswith("**/"):
            pattern = pattern[3:]
            anywhere = True
        pattern = pattern.strip("/")
        if not pattern:
            continue
        target = dir_patterns if is_dir else globs
        target.append(pattern)
        if anywhere and "/" in pattern:
            # A bare name already matches at any depth; a path does not.
            target.append("*/" + pattern)

    def _fm(text, pattern):
        # A literal match first: "[old]/" or "Photos [2024]" names a folder,
        # but as a glob its brackets are a character class matching "o",
        # "l" or "d" -- and the folder itself was deleted as an extra.
        if text == pattern:
            return True
        if "[" in pattern and "*" not in pattern and "?" not in pattern:
            return False    # brackets with no wildcard: a name, not a class
        return fnmatch.fnmatch(text, pattern)

    def _match(rel):
        rel = (rel or "").strip("/")
        if not rel:
            return False
        parts = rel.split("/")
        folders = parts[:-1]
        folder_paths = ["/".join(parts[:end])
                        for end in range(1, len(parts))]
        for pattern in dir_patterns:
            if _fm(rel, pattern):
                return True
            if any(_fm(path, pattern) for path in folder_paths):
                return True
            if "/" not in pattern and any(
                    _fm(folder, pattern) for folder in folders):
                return True
        name = parts[-1]
        for pattern in globs:
            if _fm(rel, pattern) or _fm(name, pattern):
                return True
            # a directory matching the pattern also excludes its contents
            if any(_fm(folder, pattern) for folder in folders):
                return True
            if "/" in pattern and any(
                    _fm(path, pattern) for path in folder_paths):
                return True
        return False

    return _match
def local_form(rel) -> str:
    """
    The relative local path a remote rel is written to.

    Mirrors safe_local_path: backslashes are separators, a leading slash is
    dropped, and empty or "." components collapse, so the key "p//x" is the
    local file "x". Comparing the raw rels instead made a download sync with
    delete fetch such a file and then delete it as an extra in the same run.
    """
    text = str(rel or "").replace("\\", "/").lstrip("/")
    return posixpath.normpath(text) if text else ""


class LocalTree(dict):
    """
    A scan of a local folder, and the symlinked folders it did not enter.

    Without ``linked`` a folder behind a link looks like one that is gone,
    and a sync with delete on removed its copy from the bucket. The planners
    read it themselves, so no caller can forget to.
    """

    def __init__(self, entries=(), linked=()):
        super().__init__(entries)
        self.linked = sorted(linked)


def leave_linked_alone(excluded, tree):
    """``excluded(rel)`` that also covers what *tree* could not see."""
    linked = set(getattr(tree, "linked", ()))
    if not linked:
        return excluded

    def _match(rel):
        # Each folder above it, and the path itself: an object may be stored
        # under the link's own name.
        parts = str(rel or "").strip("/").split("/")
        return excluded(rel) or any(
            "/".join(parts[:end]) in linked
            for end in range(1, len(parts) + 1))

    return _match


def links_to_report(tree, exclude=None) -> list:
    """The symlinked folders of *tree* the user has not excluded anyway."""
    excluded = exclude if callable(exclude) else build_exclude_matcher(exclude)
    return [rel for rel in getattr(tree, "linked", ()) if not excluded(rel)]


def describe_links(linked) -> str:
    more = f" and {len(linked) - 5} more" if len(linked) > 5 else ""
    return (f"{len(linked)} symlinked folder(s) not synced, and left alone "
            f"in the bucket: {', '.join(linked[:5])}{more}")


def build_sync_plan(local_entries, remote_entries, *, direction,
                    delete_extra=False, tolerance=SYNC_MTIME_TOLERANCE_SEC,
                    exclude=None, content_check=None, checksum=False):
    """
    Compare two ``{rel_path: (size, mtime_epoch)}`` maps and return the list of
    actions needed to make the destination match the source.

    direction "upload" treats local as the source, "download" treats remote as
    the source. Each action is a dict with keys: action
    (upload/download/delete_remote/delete_local/skip), rel, size, reason.

    *content_check* is ``(rel, local_entry, remote_entry) -> True | False |
    None`` (see make_content_check), asked only about pairs of the same
    size. Without *checksum* it is a second opinion on "source is newer":
    a file whose copy on the other side is older but holds the same bytes
    is not sent again. That is every file after a sync in the other
    direction -- an upload leaves each object newer than the file it came
    from, so the next download sync used to fetch them all back.

    With *checksum* the content decides instead of the times: the same
    bytes are up to date whatever the clocks say, different bytes are
    transferred even when the destination looks newer, and a pair that
    cannot be compared (a multipart ETag of unknown part size, an
    encrypted object) is transferred rather than assumed equal.
    """
    if direction not in ("upload", "download"):
        raise ValueError("direction must be 'upload' or 'download'")

    is_excluded = exclude if callable(exclude) else build_exclude_matcher(exclude)

    if direction == "upload":
        source, dest = local_entries, remote_entries
        transfer, delete_action = "upload", "delete_remote"
        is_excluded = leave_linked_alone(is_excluded, local_entries)
    else:
        source, dest = remote_entries, local_entries
        transfer, delete_action = "download", "delete_local"

    # Where each source rel lands at the destination. Only a download
    # rewrites rels; an upload's key is the local rel verbatim.
    if direction == "download":
        # macOS and Windows volumes fold case by default: "Readme" and
        # "README" are one local file there. Compared verbatim, a mirror
        # downloaded "Readme" and deleted "README" -- the same file -- in
        # one run. The local side is matched case-blind on those systems.
        if sys.platform in ("darwin", "win32"):
            def fold(path):
                return path.casefold()
        else:
            def fold(path):
                return path
        landing = {rel: fold(local_form(rel)) for rel in source}
        dest_by_fold = {}
        for rel in sorted(dest):
            dest_by_fold.setdefault(fold(rel), rel)
    else:
        def fold(path):
            return path
        landing = {rel: rel for rel in source}
        dest_by_fold = {rel: rel for rel in dest}
    claimed = set(landing.values())

    # "a/b" and "a//b" are two keys and one local file. Planned as two
    # downloads, each run fetched both onto the same path, the later one
    # won, and -- their sizes differing -- the next run did it again. One
    # key owns the path: the one spelled like it, else the first.
    owner = {}
    for rel in sorted(source, key=lambda r: (landing[r] != fold(r), r)):
        if not is_excluded(rel):
            owner.setdefault(landing[rel], rel)

    actions = []
    for rel in sorted(source):
        if is_excluded(rel):
            continue
        # An entry may carry more (an ETag third); only these two are read.
        src_size, src_mtime = source[rel][:2]
        target = landing[rel]
        if owner.get(target, rel) != rel:
            actions.append({
                "action": "skip", "rel": rel, "size": src_size,
                "reason": f"same local file as '{owner[target]}'"})
            continue
        if target not in dest_by_fold:
            actions.append({"action": transfer, "rel": rel,
                            "size": src_size, "reason": "missing at destination"})
            continue
        dst_size, dst_mtime = dest[dest_by_fold[target]][:2]
        newer = float(src_mtime) - float(dst_mtime) > tolerance
        same = None
        if (content_check is not None and int(src_size) == int(dst_size)
                and (checksum or newer)):
            if direction == "upload":
                same = content_check(rel, source[rel], dest[dest_by_fold[target]])
            else:
                same = content_check(rel, dest[dest_by_fold[target]], source[rel])
        if int(src_size) != int(dst_size):
            actions.append({"action": transfer, "rel": rel,
                            "size": src_size, "reason": "size differs"})
        elif same is True:
            actions.append({"action": "skip", "rel": rel, "size": src_size,
                            "reason": "up to date (same content)"})
        elif checksum and content_check is not None:
            actions.append({
                "action": transfer, "rel": rel, "size": src_size,
                "reason": ("content differs" if same is False
                           else "content could not be compared")})
        elif newer:
            actions.append({"action": transfer, "rel": rel,
                            "size": src_size, "reason": "source is newer"})
        else:
            actions.append({"action": "skip", "rel": rel,
                            "size": src_size, "reason": "up to date"})

    for rel in sorted(dest):
        if fold(rel) in claimed or is_excluded(rel):
            continue
        size = dest[rel][0]
        if delete_extra:
            actions.append({"action": delete_action, "rel": rel,
                            "size": size, "reason": "not at source"})
        else:
            actions.append({"action": "skip", "rel": rel, "size": size,
                            "reason": "extra at destination (kept)"})
    return actions
def listed_etag(entry) -> str:
    """The ETag a tree entry carries as its third element; "" for none."""
    return normalize_etag(entry[2]) if len(entry) > 2 else ""
def compare_listed_etags(first, second):
    """
    What two listed ETags say about content: True (the same bytes), False
    (different bytes) or None (they cannot tell).

    Equal ETags of any form mean the same bytes -- a multipart one pins every
    part's MD5, so two that match are the same content split the same way.
    Unequal ones prove a difference only when both are plain MD5s: one file
    uploaded twice at different part sizes gets two different multipart
    ETags. A listing cannot see encryption, though, and under SSE-KMS or
    SSE-C a 32-hex ETag is no digest of the bytes, so False here is still a
    claim for whoever holds a client to confirm (see build_compare_plan).
    """
    first, second = normalize_etag(first), normalize_etag(second)
    if not first or not second:
        return None
    if first == second:
        return True
    if etag_is_md5(first) and etag_is_md5(second):
        return False
    return None
def build_compare_plan(left, right, *, tolerance=SYNC_MTIME_TOLERANCE_SEC,
                       exclude=None, content_check=None,
                       check_workers=1) -> list:
    """
    Diff two ``{rel_path: (size, mtime[, etag])}`` maps without picking a
    direction.

    Returns ``[{rel, status, left_size, right_size}]`` where status is
    "only_left", "only_right", "differs", "unverified" or "same". Direction-
    free on purpose: the same comparison drives a copy either way, and
    calling one side "the source" before the user has said so is how a
    compare turns into a sync nobody asked for.

    Timestamps say little about a pair here. S3's LastModified is when the
    object was written and a download does not set the local mtime, so a
    folder compared with the prefix it was just copied to -- or a prefix
    with its server-side copy -- disagrees in time on every file, and judging
    by size and mtime called all of them "differs". A same-size pair is
    settled on content wherever that is possible instead: by the ETags when
    both entries carry one (a remote listing does), else by
    ``content_check(rel, here, there)``, the caller's True/False/None --
    hashing a local file against the remote ETag, or confirming with a HEAD
    that a False from compare_listed_etags is not an encrypted object's
    opaque ETag. Only when nothing can tell does time decide: "same" within
    *tolerance* (the size-and-mtime rule build_sync_plan still uses), and
    otherwise "unverified" -- same size, different time, content unknown --
    rather than a "differs" nothing has shown.

    The content checks are made after the rows are laid out, *check_workers*
    at a time; ``content_check`` must then be safe to call from several
    threads at once (make_content_check's is).
    """
    is_excluded = exclude if callable(exclude) else build_exclude_matcher(exclude)
    rows = []
    pending = []
    for rel in sorted(set(left or {}) | set(right or {})):
        if is_excluded(rel):
            continue
        here = (left or {}).get(rel)
        there = (right or {}).get(rel)
        if here is None:
            rows.append({"rel": rel, "status": "only_right",
                         "left_size": None, "right_size": int(there[0])})
            continue
        if there is None:
            rows.append({"rel": rel, "status": "only_left",
                         "left_size": int(here[0]), "right_size": None})
            continue
        if int(here[0]) != int(there[0]):
            status = "differs"
        else:
            status, verdict, close = _same_size_status(here, there, tolerance)
            if status is None and content_check is None:
                status = _verdict_status(verdict, close)
            elif status is None:
                # Settled below, once every pair that needs asking is known.
                pending.append((len(rows), rel, here, there, close))
        rows.append({
            "rel": rel,
            "status": status,
            "left_size": int(here[0]),
            "right_size": int(there[0]),
        })
    verdicts = _run_content_checks(content_check, pending, check_workers)
    for (index, _rel, _here, _there, close), verdict in zip(pending, verdicts):
        rows[index]["status"] = _verdict_status(verdict, close)
    return rows
def _same_size_status(here, there, tolerance) -> tuple:
    """
    What the listings alone say about two entries of equal size, as
    ``(status, verdict, close)``. *status* is None when only a content check
    could add anything; *verdict* is then what the ETags said (False or
    None) and *close* whether the timestamps agree.
    """
    if int(here[0]) == 0:
        return "same", True, True   # every empty file holds the same bytes
    close = abs(float(here[1]) - float(there[1])) <= tolerance
    verdict = compare_listed_etags(listed_etag(here), listed_etag(there))
    if verdict is True or (verdict is None and close):
        # Equal ETags; or nothing cheap to compare and the clocks agree: the
        # old rule, which spares hashing a local file that has not been
        # touched since.
        return "same", verdict, close
    return None, verdict, close
def _verdict_status(verdict, close) -> str:
    """The status a same-size pair ends with, given the last word on it."""
    if verdict is True:
        return "same"
    if verdict is False:
        return "differs"
    return "same" if close else "unverified"
def _run_content_checks(content_check, pending, workers) -> list:
    """
    ``content_check`` for every pending pair, in order, up to *workers* at a
    time.

    Each check is a HEAD or two, or a local file hashed, and none depends on
    another; in a row they are what a compare of two large prefixes spends
    its time on. The first failure (a cancel is one) is raised once the
    calls already running have finished, and nothing still queued starts.
    """
    if not pending:
        return []
    if workers is None or int(workers) <= 1 or len(pending) == 1:
        return [content_check(rel, here, there)
                for _index, rel, here, there, _close in pending]
    with ThreadPoolExecutor(max_workers=int(workers)) as pool:
        futures = [pool.submit(content_check, rel, here, there)
                   for _index, rel, here, there, _close in pending]
        try:
            return [future.result() for future in futures]
        except BaseException:
            for future in futures:
                future.cancel()
            raise
def make_content_check(left, right, models, *, part_sizes=(), cancel=None,
                       any_size=False, memo=None):
    """
    build_compare_plan's ``content_check`` for two pane sides, each
    ``("local", path)`` or ``("remote", bucket, prefix)``.

    Local against remote hashes the file against the listed ETag; remote
    against remote has nothing to add to what the listing already said.
    Either way a "they differ" resting on a plain-looking ETag is confirmed
    with a HEAD of each remote object first: a listing cannot see
    encryption, and under SSE-KMS or SSE-C that ETag is no digest of the
    bytes, so every intact copy of such an object would otherwise be
    reported changed.

    *models* holds a model bound to each remote side's bucket (None for a
    local side). *part_sizes* are the multipart chunk sizes uploads may have
    used -- a multipart ETag can only be rebuilt at the right one. *cancel*
    stops the check between files. *any_size* hashes local files over
    COMPARE_HASH_LIMIT too. *memo* is a dict that remembers what a local
    file was found to be until it or the object changes, for a caller that
    asks again and again.
    """
    sides = (left, right)
    remote = [index for index in (0, 1) if sides[index][0] == "remote"]

    def _check(rel, here, there):
        if cancel is not None and cancel.is_set():
            raise TransferCancelled("cancelled")
        entries = (here, there)
        if len(remote) == 2:
            verdict = compare_listed_etags(listed_etag(here),
                                           listed_etag(there))
        elif len(remote) == 1:
            theirs = remote[0]
            local_root = sides[1 - theirs][1]
            verdict = _local_verdict(
                os.path.join(local_root,
                             rel.lstrip("/").replace("/", os.sep)),
                entries[theirs], part_sizes, any_size, memo)
        else:
            return None
        if verdict is False and not all(
                _etag_is_digest(models[index], (sides[index][2] or "") + rel)
                for index in remote):
            return None
        return verdict

    return _check
def sync_part_sizes(model) -> tuple:
    """
    The multipart chunk sizes an object may have been uploaded with: this
    model's own and the 8 MiB default the AWS CLI and boto3 share.
    """
    configured = int(getattr(model, "multipart_chunksize_bytes", 0) or 0)
    default = int(getattr(model, "DEFAULT_MULTIPART_CHUNKSIZE_MB", 8))
    return tuple(dict.fromkeys(
        size for size in (configured, default * 1024 * 1024) if size))
def make_sync_check(local_dir, model, prefix, *, cancel=None, memo=None):
    """
    build_sync_plan's ``content_check`` for a folder against a prefix.

    No size limit: reading a large local file costs far less than sending
    it again, which is what "cannot tell" means to a sync.
    """
    return make_content_check(
        ("local", local_dir), ("remote", model.bucket, prefix or ""),
        [None, model], part_sizes=sync_part_sizes(model), cancel=cancel,
        any_size=True, memo=memo)
def _local_verdict(path, entry, part_sizes, any_size=False, memo=None):
    """
    Whether the local file at *path* holds the bytes of the remote *entry*
    ``(size, mtime, etag)``; None when that cannot be told cheaply.

    Each chunk size is raised to fit S3's 10 000 parts the way uploads raise
    it, so the guess is the part size the upload really used.
    """
    size = int(entry[0])
    etag = listed_etag(entry)
    if not etag or (size > COMPARE_HASH_LIMIT and not any_size):
        return None
    guesses = [upload_part_size(size, chunk) for chunk in part_sizes if chunk]
    try:
        if memo is None:
            return file_matches_etag(path, etag, guesses)
        stat = os.stat(path)
        known = (stat.st_size, stat.st_mtime_ns, etag, tuple(guesses))
        if path in memo and memo[path][0] == known:
            return memo[path][1]
        verdict = file_matches_etag(path, etag, guesses)
        memo[path] = (known, verdict)
        return verdict
    except OSError:
        return None
def _etag_is_digest(model, key) -> bool:
    """Whether a HEAD shows *key*'s ETag is a digest of its bytes."""
    try:
        head = model.client.head_object(Bucket=model.bucket, Key=key)
    except Exception:
        # SSE-C refuses a HEAD without its key, and its ETag is opaque
        # anyway; any other failure leaves the question open too, and an
        # open question is not a "differs".
        return False
    return not etag_is_opaque(head)
def summarize_compare_plan(rows) -> dict:
    """Count a compare plan by status."""
    counts = {"only_left": 0, "only_right": 0, "differs": 0,
              "unverified": 0, "same": 0}
    for row in rows or []:
        status = row.get("status", "same")
        counts[status] = counts.get(status, 0) + 1
    return counts
def summarize_sync_plan(actions) -> dict:
    """Count actions by kind and total the bytes that would move."""
    counts = {}
    total_bytes = 0
    for entry in actions or []:
        kind = entry.get("action", "skip")
        counts[kind] = counts.get(kind, 0) + 1
        if kind in ("upload", "download"):
            total_bytes += int(entry.get("size") or 0)
    counts["bytes"] = total_bytes
    return counts


# A download watch may delete local files on its own only up to this many,
# or this share of the folder, per pass -- whichever is larger.
LOCAL_DELETE_FLOOR = 5
LOCAL_DELETE_RATIO = 0.1


def local_delete_guard(actions, local_count, floor=LOCAL_DELETE_FLOOR,
                       ratio=LOCAL_DELETE_RATIO, action="delete_local"):
    """
    ``(allowed, deletes)``: may an unattended pass delete what it plans to?

    A download mirror deletes local files whose objects are gone. One
    mistaken prefix, an emptied bucket or a listing that came back short
    would otherwise turn the next tick into deleting the whole folder, with
    nobody at the keyboard. A pass over the threshold is refused and the
    watch stops, so the user reviews it in Sync instead.
    """
    deletes = sum(1 for a in actions or [] if a.get("action") == action)
    limit = max(int(floor), int(int(local_count or 0) * float(ratio)))
    return deletes <= limit, deletes
