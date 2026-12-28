"""Turning a user gesture into a list of transfer rows.

A drag-and-drop or a paste becomes ``(key, local_path)`` or
``(src_key, dst_key, is_folder, dst_bucket, storage_class)`` tuples here,
before any worker sees it.
"""

import os
import pathlib

from core.local_files import is_transfer_scratch
from core.naming import _dest_inside_source


# What a folder upload writes for the directories themselves.
FOLDER_MARKERS_ALL = "all"       # a zero-byte "dir/" object per directory
FOLDER_MARKERS_EMPTY = "empty"   # only for a directory with nothing in it


def _build_upload_job_for_path(path: str, dest_prefix: str,
                               markers: str = FOLDER_MARKERS_ALL) -> list:
    """
    Build upload job entries [(key, local_path_or_None), ...] for one local
    file or directory tree, rooted under dest_prefix. Directories contribute
    a placeholder entry (local None) per directory level plus one entry per
    file. os.walk stays inside 'path'; a glob on path + "**/**" also matched
    sibling dirs sharing the name prefix.

    With *markers* ``FOLDER_MARKERS_EMPTY`` a directory gets its placeholder
    only when the walk finds nothing under it to upload: a folder that holds
    an object exists in S3 without one, so a tree of D directories is D
    fewer PUTs and D fewer zero-byte objects. The default keeps every
    marker, which some tools rely on to show a folder at all.
    """
    if not path:
        return []
    path = os.path.normpath(path)
    base_path, _tail = os.path.split(path)
    dest_prefix = dest_prefix or ""
    job = []
    if os.path.isdir(path):
        for dirpath, dirnames, filenames in os.walk(path):
            dir_key = pathlib.Path(
                os.path.join(dest_prefix, os.path.relpath(dirpath, base_path))
            ).as_posix()
            marker_at = len(job)
            job.append((dir_key, None))
            for filename in filenames:
                full = os.path.join(dirpath, filename)
                # A half-finished download's scratch files, and a symlink
                # whose target is gone: neither can be uploaded, and the
                # dangling link used to abort the whole folder mid-way.
                if is_transfer_scratch(filename) or not os.path.exists(full):
                    continue
                key = pathlib.Path(
                    os.path.join(dest_prefix, os.path.relpath(full, base_path))
                ).as_posix()
                job.append((key, full))
            # A link to a directory is listed but not walked, so nothing
            # below it can stand in for this one.
            walked = any(not os.path.islink(os.path.join(dirpath, name))
                         for name in dirnames)
            if (markers == FOLDER_MARKERS_EMPTY
                    and (len(job) > marker_at + 1 or walked)):
                # Something will be uploaded under this directory, or one of
                # its subdirectories will speak for it.
                del job[marker_at]
    else:
        key = pathlib.Path(
            os.path.join(dest_prefix, os.path.relpath(path, base_path))
        ).as_posix()
        job.append((key, path))
    return job
def build_paste_job(clip, dst_bucket, dst_prefix):
    """
    Turn a clipboard payload into copy/move job entries.

    clip is {"mode", "bucket", "items": [(name, key, is_folder)], "classes":
    {key: storage_class}}. Returns ``(job, skipped)`` where job rows are
    ``(src_key, dst_key, is_folder, dst_bucket_or_None, storage_class)`` —
    dst_bucket is None when the paste stays inside the source bucket,
    matching what the copy/move workers expect.

    "classes" is what the listing the selection was made in already knew, so
    the paste keeps each object in its own tier without a HEAD per key. It
    is optional: a payload built somewhere that has no listing behind it
    (the other pane) leaves the class empty, and the copy asks the source.
    """
    job = []
    skipped = []
    if not clip:
        return job, skipped
    src_bucket = clip.get("bucket") or ""
    cross_bucket = bool(dst_bucket) and dst_bucket != src_bucket
    prefix = dst_prefix or ""
    classes = clip.get("classes") or {}

    for name, src_key, is_folder in clip.get("items") or []:
        dst_key = prefix + name + ("/" if is_folder else "")
        if not cross_bucket and _dest_inside_source(src_key, dst_key, is_folder):
            skipped.append(name)
            continue
        job.append((src_key, dst_key, is_folder,
                    dst_bucket if cross_bucket else None,
                    classes.get(src_key, "")))
    return job, skipped
