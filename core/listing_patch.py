"""What a finished job did to the folder on screen, when that is knowable.

A job that ran to the end names every key it removed and every key it
wrote. For the rows of one folder that is often the whole story: a deleted
file is a row that goes, a folder moved in is a row that appears. Then the
listing can be corrected where it stands and the LIST that used to follow
every job is not sent at all.

It is not always the whole story, and this module says so by returning
``None``:

* a written *file* gets its LastModified and ETag from the server, and
  neither is known here -- a row made up for it would show the wrong time
  and feed an empty ETag to everything that reads the listing;
* a moved folder loses the keys that were copied, not one that somebody
  else wrote into it meanwhile;
* a key removed from deeper down may or may not have emptied the folder
  row that leads to it;
* uploads, syncs, restores and anything reaching another profile decide
  what they write as they run.

``None`` always means "list it again"; guessing is never the fallback.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class ListingPatch:
    # Rows to drop, as (name, is_folder).
    remove: tuple = ()
    # Flat view only: drop every row whose name starts with one of these.
    remove_under: tuple = ()
    # Folder rows that now exist (added unless already shown).
    add_folders: tuple = ()

    @property
    def empty(self) -> bool:
        return not (self.remove or self.remove_under or self.add_folders)


class _Unknown(Exception):
    pass


def plan_listing_patch(method, job, job_bucket, shown_bucket, shown_prefix,
                       *, flat=False, cross_profile=False):
    """
    The change a successfully finished job made to the listing of
    ``shown_prefix`` in ``shown_bucket``, or ``None`` when it cannot be
    known from the job's rows alone.

    *job_bucket* is the bucket the job's bare keys belong to. An empty patch
    is an answer too: the job touched nothing this listing shows, so there
    is nothing to fetch.
    """
    if cross_profile or job_bucket is None or not shown_bucket:
        return None
    shown_prefix = shown_prefix or ""
    removed, removed_under, added = [], [], []

    def gone(bucket, key, is_folder, moved=False):
        key = str(key or "")
        if bucket != shown_bucket:
            return
        folder = key.endswith("/")
        if not key or (is_folder and not folder):
            # A folder row without its "/" is walked as a bare prefix and
            # can take sibling names with it.
            raise _Unknown()
        if key.startswith(shown_prefix) and key != shown_prefix:
            rel = key[len(shown_prefix):]
            if folder and moved:
                # Only the keys that were copied are deleted: one written
                # there meanwhile stays, and the folder with it.
                raise _Unknown()
            if flat:
                (removed_under if folder else removed).append(
                    rel if folder else (rel, False))
                return
            name = rel[:-1] if folder else rel
            if not name or "/" in name:
                # Beneath a sub-folder: its row stays only if something
                # else is still in there.
                raise _Unknown()
            removed.append((name, folder))
        elif folder and shown_prefix.startswith(key):
            # The folder on screen is inside what was removed.
            raise _Unknown()

    def written(bucket, key, is_folder):
        key = str(key or "")
        if bucket != shown_bucket:
            return
        folder = key.endswith("/")
        if not key or (is_folder and not folder):
            raise _Unknown()
        if key.startswith(shown_prefix) and key != shown_prefix:
            rel = key[len(shown_prefix):]
            if flat or (not folder and "/" not in rel):
                # A file row: its time and ETag are the server's to give.
                raise _Unknown()
            added.append(rel.split("/", 1)[0])
        elif folder and shown_prefix.startswith(key):
            # Written over, or merged into, the folder on screen.
            raise _Unknown()

    try:
        if method == "delete":
            for row in job or ():
                key = row[0] if isinstance(row, (tuple, list)) else row
                gone(job_bucket, key, str(key or "").endswith("/"))
        elif method in ("copy", "move"):
            for row in job or ():
                src_key, dst_key, is_folder, dst_bucket = tuple(row)[:4]
                if method == "move":
                    gone(job_bucket, src_key, bool(is_folder), moved=True)
                written(dst_bucket or job_bucket, dst_key, bool(is_folder))
        else:
            return None
    except (_Unknown, TypeError, ValueError, IndexError):
        return None

    # A name both removed and written (a folder moved onto its own name)
    # ends up present.
    add = tuple(dict.fromkeys(added))
    remove = tuple(dict.fromkeys(
        row for row in removed if not (row[1] and row[0] in add)))
    return ListingPatch(remove=remove,
                        remove_under=tuple(dict.fromkeys(removed_under)),
                        add_folders=add)
