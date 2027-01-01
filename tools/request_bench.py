"""Count the S3 requests and wall time each user-facing operation costs.

Drives the app's own code paths -- Model, the transfer Worker and the CLI --
against a real server and prints, per scenario, how many API calls of each
kind went out. The point is the before/after comparison: an operation that
quietly doubles its listings, or deletes a folder one key at a time, looks
fine in a functional test and costs real money and latency against S3.

    S3DUCK_TEST_ENDPOINT=http://host:9000 \\
    S3DUCK_TEST_ACCESS_KEY=... S3DUCK_TEST_SECRET_KEY=... \\
        python tools/request_bench.py [--json out.json] [--only name,...]

Every request made through any botocore client in this process is counted,
including those s3transfer makes on its own threads.
"""

import _bootstrap    # noqa: F401  (project root on sys.path)
import argparse
import collections
import json
import os
import shutil
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3.session
import botocore.client
from PyQt6.QtCore import QCoreApplication

import s3duck_cli
from core.point_in_time import plan_point_in_time, restore_job
from core.transfer_jobs import _build_upload_job_for_path
from tests.e2e.harness import make_model, purge_bucket, unique_bucket
from workers.transfer import Worker

_lock = threading.Lock()
_counts = collections.Counter()
_identical = collections.Counter()
_original = botocore.client.BaseClient._make_api_call


def _counting(self, operation_name, api_params):
    with _lock:
        _counts[operation_name] += 1
        _identical[operation_name, repr(sorted(
            (k, v) for k, v in api_params.items() if k != "Body"))] += 1
    return _original(self, operation_name, api_params)


botocore.client.BaseClient._make_api_call = _counting

# Client constructions, counted the same way: each one is tens of
# milliseconds of CPU and then a cold connection pool, and no request count
# shows it.
_clients_built = [0]
_original_client = boto3.session.Session.client


def _counting_client(self, *args, **kwargs):
    with _lock:
        _clients_built[0] += 1
    return _original_client(self, *args, **kwargs)


boto3.session.Session.client = _counting_client


class Measure:
    def __enter__(self):
        with _lock:
            _counts.clear()
            _identical.clear()
            _clients_built[0] = 0
        self.t0 = time.monotonic()
        return self

    def __exit__(self, *exc):
        self.seconds = time.monotonic() - self.t0
        with _lock:
            self.counts = dict(_counts)
            # The same question asked twice within one operation.
            self.repeats = [f"{n}x {op} {params}" for (op, params), n
                            in _identical.items() if n > 1]
            self.clients = _clients_built[0]
        return False


def _write_tree(root, files):
    for rel, size in files.items():
        path = os.path.join(root, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(os.urandom(size) if size else b"")


def _worker(model, method, job, **kw):
    worker = Worker(model, job, **kw)
    errors = []
    worker.error.connect(errors.append)
    getattr(worker, method)()
    if errors:
        raise RuntimeError(f"{method} failed: {errors}")
    return worker


SCENARIOS = []


def scenario(fn):
    SCENARIOS.append(fn)
    return fn


class Bench:
    def __init__(self):
        self.tmp = tempfile.mkdtemp(prefix="s3duck-bench-")
        self.bucket = unique_bucket("bench")
        setup = make_model()
        setup.client.create_bucket(Bucket=self.bucket)
        self.setup_client = setup.client
        # A fixture of 120 small files in 6 folders, 2 levels deep, + 1 big.
        self.small = {f"tree/d{d}/s{s}/f{i}.bin": 2048
                      for d in range(3) for s in range(2) for i in range(20)}
        _write_tree(os.path.join(self.tmp, "src"), self.small)
        self.big = os.path.join(self.tmp, "big.bin")
        with open(self.big, "wb") as handle:
            handle.write(os.urandom(40 * 1024 * 1024))
        self.results = []

    def model(self):
        m = make_model(bucket=self.bucket)
        m.enter_bucket(self.bucket)
        return m

    def seed(self, prefix, n, size=1024):
        body = os.urandom(size)
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda i: self.setup_client.put_object(
                Bucket=self.bucket, Key=f"{prefix}o{i:05d}", Body=body),
                range(n)))

    def run(self, only=None):
        for fn in SCENARIOS:
            if only and fn.__name__ not in only:
                continue
            try:
                result = fn(self)
                if result is None:
                    continue
                name, m, note = result
                self.results.append({"name": name, "seconds": round(m.seconds, 2),
                                     "requests": sum(m.counts.values()),
                                     "clients": m.clients,
                                     "ops": m.counts, "repeats": m.repeats,
                                     "note": note})
            except Exception as exc:  # report and continue
                self.results.append({"name": fn.__name__, "error": repr(exc)})
        return self.results

    def close(self):
        purge_bucket(self.setup_client, self.bucket)
        shutil.rmtree(self.tmp, ignore_errors=True)


@scenario
def bind(b):
    with Measure() as m:
        b.model()
    return "enter_bucket (bind)", m, ""


@scenario
def list_buckets(b):
    model = b.model()
    with Measure() as m:
        model.list_buckets()
    return "list_buckets", m, ""


@scenario
def list_folder_2500(b):
    b.seed("big-folder/", 2500, size=10)
    model = b.model()
    with Measure() as m:
        items = model.list("big-folder/")
    assert len(items) >= 2500, len(items)
    return "list folder of 2500", m, f"{len(items)} items"


@scenario
def overwrite_check_one_file_in_big_folder(b):
    model = b.model()
    with Measure() as m:
        found = model.existing_keys(["big-folder/o00007"])
    assert found == {"big-folder/o00007"}, found
    return "overwrite check: 1 file, folder of 2500", m, ""


@scenario
def overwrite_check_three_in_big_folder(b):
    model = b.model()
    with Measure() as m:
        found = model.existing_keys(
            ["big-folder/o00007", "big-folder/o02499", "big-folder/nope"])
    assert len(found) == 2, found
    return "overwrite check: 3 files, folder of 2500", m, ""


@scenario
def upload_tree(b):
    model = b.model()
    src = os.path.join(b.tmp, "src")
    job = [(rel.replace(os.sep, "/"), os.path.join(src, rel)) for rel in b.small]
    keys = [k for k, _ in job]
    with Measure() as m:
        found = model.existing_keys(keys)
        _worker(model, "upload", job)
    assert not found
    return "overwrite check + upload 120 files (6 dirs)", m, ""


@scenario
def upload_tree_again_check(b):
    model = b.model()
    keys = [rel for rel in b.small]
    with Measure() as m:
        found = model.existing_keys(keys)
    assert len(found) == len(keys), len(found)
    return "overwrite check only, 120 files existing", m, ""


@scenario
def upload_skip_existing(b):
    model = b.model()
    src = os.path.join(b.tmp, "src")
    job = [(rel, os.path.join(src, rel)) for rel in list(b.small)[:20]]
    with Measure() as m:
        _worker(model, "upload", job, if_none_match=True)
    return "upload 20 existing w/ IfNoneMatch (skip)", m, ""


@scenario
def upload_big(b):
    model = b.model()
    with Measure() as m:
        _worker(model, "upload", [("big/big.bin", b.big)])
    return "upload 40 MiB file", m, ""


@scenario
def upload_big_conditional(b):
    model = b.model()
    with Measure() as m:
        _worker(model, "upload", [("big/big-cond.bin", b.big)],
                if_none_match=True)
    return "upload 40 MiB file, IfNoneMatch", m, ""


@scenario
def download_big(b):
    model = b.model()
    out = os.path.join(b.tmp, "dl-big")
    os.makedirs(out, exist_ok=True)
    with Measure() as m:
        _worker(model, "download",
                [("big/big.bin", os.path.join(out, "big.bin"),
                  40 * 1024 * 1024, out)])
    assert os.path.getsize(os.path.join(out, "big.bin")) == 40 * 1024 * 1024
    return "download 40 MiB file", m, ""


@scenario
def download_tree(b):
    model = b.model()
    out = os.path.join(b.tmp, "dl")
    os.makedirs(out, exist_ok=True)
    with Measure() as m:
        _worker(model, "download", [("tree/", None, 0, out)])
    n = sum(len(f) for _, _, f in os.walk(out))
    assert n == 120, n
    return "download folder of 120", m, ""


@scenario
def download_small_files(b):
    model = b.model()
    out = os.path.join(b.tmp, "dl-small")
    os.makedirs(out, exist_ok=True)
    keys = list(b.small)[:20]
    job = [(k, os.path.join(out, os.path.basename(k)), 2048, out) for k in keys]
    with Measure() as m:
        _worker(model, "download", job)
    return "download 20 selected files", m, ""


@scenario
def folder_size(b):
    model = b.model()
    with Measure() as m:
        size = model.get_size("tree/")
    return "folder size (tree/)", m, f"{size} bytes"


@scenario
def search(b):
    model = b.model()
    with Measure() as m:
        hits = model.search_keys("", "f1")
    return "recursive search", m, f"{len(hits)} hits"


@scenario
def copy_tree(b):
    model = b.model()
    with Measure() as m:
        _worker(model, "copy", [("tree/", "tree-copy/", True, None, None)])
    return "copy folder of 120", m, ""


@scenario
def move_tree(b):
    model = b.model()
    with Measure() as m:
        _worker(model, "move", [("tree-copy/", "tree-moved/", True, None, None)])
    return "move (rename) folder of 120", m, ""


@scenario
def move_files(b):
    model = b.model()
    keys = sorted(k for k in b.small)[:20]
    job = [("tree-moved/" + k[len("tree/"):],
            "moved-files/" + os.path.basename(k), False, None, None)
           for k in keys]
    with Measure() as m:
        _worker(model, "move", job)
    return "move 20 selected files", m, ""


@scenario
def delete_files(b):
    model = b.model()
    keys = [f"moved-files/{os.path.basename(k)}"
            for k in sorted(b.small)[:20]]
    with Measure() as m:
        _worker(model, "delete", keys)
    return "delete 20 selected files", m, ""


@scenario
def delete_tree(b):
    model = b.model()
    with Measure() as m:
        _worker(model, "delete", ["tree-moved/"])
    return "delete folder of 100", m, ""


@scenario
def gui_sync_download(b):
    model = b.model()
    out = os.path.join(b.tmp, "gui-sync")
    keys = sorted(b.small)[40:60]
    job = [("download", k, os.path.join(out, k), k, 2048) for k in keys]
    with Measure() as m:
        _worker(model, "sync", job)
    return "GUI sync: download 20 files", m, ""


@scenario
def verify_download_tree(b):
    model = b.model()
    model.verify_downloads = True
    out = os.path.join(b.tmp, "dl-verify")
    os.makedirs(out, exist_ok=True)
    with Measure() as m:
        _worker(model, "download", [("tree/", None, 0, out)])
    return "download folder of 120, verify on", m, ""


@scenario
def sync_noop(b):
    src = os.path.join(b.tmp, "src", "tree")
    argv = _cli_args() + ["sync", src, f"s3://{b.bucket}/tree/"]
    with Measure() as m:
        rc = s3duck_cli.main(argv, out=open(os.devnull, "w"))
    assert rc == 0, rc
    return "cli sync, nothing changed (120)", m, ""


@scenario
def sync_changes(b):
    src = os.path.join(b.tmp, "src", "tree")
    # 10 changed, 10 removed locally (deleted remotely with --delete)
    names = sorted(b.small)
    for rel in names[:10]:
        with open(os.path.join(b.tmp, "src", rel), "wb") as handle:
            handle.write(os.urandom(3000))
    for rel in names[10:20]:
        os.remove(os.path.join(b.tmp, "src", rel))
    argv = _cli_args() + ["sync", "--delete", "--force", src,
                          f"s3://{b.bucket}/tree/"]
    with Measure() as m:
        rc = s3duck_cli.main(argv, out=open(os.devnull, "w"))
    assert rc == 0, rc
    return "cli sync --delete, 10 changed + 10 gone", m, ""


@scenario
def cli_ls(b):
    argv = _cli_args() + ["ls", "-r", f"s3://{b.bucket}/tree/"]
    with Measure() as m:
        rc = s3duck_cli.main(argv, out=open(os.devnull, "w"))
    assert rc == 0
    return "cli ls -r", m, ""


@scenario
def cli_cp_down(b):
    out = os.path.join(b.tmp, "cli-dl")
    argv = _cli_args() + ["cp", "-r", f"s3://{b.bucket}/tree/", out]
    with Measure() as m:
        rc = s3duck_cli.main(argv, out=open(os.devnull, "w"))
    assert rc == 0
    return "cli cp -r download (100)", m, ""


@scenario
def cli_cp_up_file(b):
    src = os.path.join(b.tmp, "src", sorted(b.small)[30])
    argv = _cli_args() + ["cp", src, f"s3://{b.bucket}/cli/one.bin"]
    with Measure() as m:
        rc = s3duck_cli.main(argv, out=open(os.devnull, "w"))
    assert rc == 0
    return "cli cp single upload", m, ""


@scenario
def undelete_folder(b):
    # Versioning is a bucket property: use a bucket of its own.
    name = unique_bucket("benchv")
    b.setup_client.create_bucket(Bucket=name)
    try:
        b.setup_client.put_bucket_versioning(
            Bucket=name, VersioningConfiguration={"Status": "Enabled"})
        body = os.urandom(64)
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda i: b.setup_client.put_object(
                Bucket=name, Key=f"gone/f{i:04d}", Body=body), range(300)))
        model = make_model(bucket=name)
        model.enter_bucket(name)
        model.delete("gone/")
        with Measure() as m:
            n = model.undelete("gone/")
        assert n == 300, n
        return "undo delete of folder of 300 (versioned)", m, f"{n} restored"
    finally:
        purge_bucket(b.setup_client, name)


@scenario
def point_in_time_rollback(b):
    """Roll a folder back past 300 files added since: 300 delete markers."""
    name = unique_bucket("benchp")
    b.setup_client.create_bucket(Bucket=name)
    try:
        b.setup_client.put_bucket_versioning(
            Bucket=name, VersioningConfiguration={"Status": "Enabled"})
        b.setup_client.put_object(Bucket=name, Key="pit/keep", Body=b"k")
        time.sleep(1.1)
        moment = datetime.now(timezone.utc)
        time.sleep(1.1)
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda i: b.setup_client.put_object(
                Bucket=name, Key=f"pit/new{i:04d}", Body=b"n"), range(300)))
        model = make_model(bucket=name)
        model.enter_bucket(name)
        job = restore_job(plan_point_in_time(
            model.list_prefix_versions("pit/"), moment))
        assert len(job) == 300, len(job)
        with Measure() as m:
            _worker(model, "restore_versions", job)
        return "point-in-time rollback, 300 added since", m, ""
    finally:
        purge_bucket(b.setup_client, name)


# What the worker-only scenarios above cannot see.
# Serial loops (latency, not requests), the dialogs' own traffic, and the
# listings the window makes around a job before the worker starts.


@scenario
def open_bucket_cached_binding(b):
    """A bucket opened a second time: the binding is known, the clone warm."""
    model = b.model()
    with Measure() as m:
        clone = model.clone_for_worker()
        clone.enter_bucket(b.bucket)
        clone.list("")
    return "open bucket, cached binding (bind + list)", m, ""


@scenario
def move_200_files(b):
    b.seed("mv-src/", 200, size=256)
    model = b.model()
    job = [(f"mv-src/o{i:05d}", f"mv-dst/o{i:05d}", False, None, None)
           for i in range(200)]
    with Measure() as m:
        _worker(model, "move", job)
    return "move 200 selected files", m, ""


@scenario
def storage_class_mixed_folder(b):
    """Half the folder is already in the target class."""
    body = os.urandom(64)
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda i: b.setup_client.put_object(
            Bucket=b.bucket, Key=f"classes/o{i:04d}", Body=body,
            StorageClass="STANDARD" if i % 2 else "REDUCED_REDUNDANCY"),
            range(100)))
    model = b.model()
    worker = Worker(model, [("classes/", True, "STANDARD")])
    worker.error.connect(lambda _msg: None)
    with Measure() as m:
        worker.set_storage_class()
    return "storage class -> STANDARD, 100 objects, 50 there", m, ""


@scenario
def glacier_restore_folder(b):
    """A folder of STANDARD objects: nothing in it can be restored."""
    model = b.model()
    worker = Worker(model, [("classes/", True, 7, "Standard")])
    worker.error.connect(lambda _msg: None)
    with Measure() as m:
        worker.restore()
    return "Glacier restore on a folder of 100 (none archived)", m, ""


@scenario
def tag_200_objects(b):
    model = b.model()
    job = [("mv-dst/", True, {"team": "bench"}, [], False)]
    with Measure() as m:
        _worker(model, "set_tags", job)
    return "tag 200 objects (folder)", m, ""


@scenario
def versions_of_key_with_siblings(b):
    """Versions of "app" while 1,500 siblings start with the same name."""
    name = unique_bucket("benchs")
    b.setup_client.create_bucket(Bucket=name)
    try:
        b.setup_client.put_bucket_versioning(
            Bucket=name, VersioningConfiguration={"Status": "Enabled"})
        for _ in range(3):
            b.setup_client.put_object(Bucket=name, Key="logs/app", Body=b"v")
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda i: b.setup_client.put_object(
                Bucket=name, Key=f"logs/app.{i:05d}", Body=b"s"),
                range(1500)))
        model = make_model(bucket=name)
        model.enter_bucket(name)
        with Measure() as m:
            versions = model.list_object_versions("logs/app")
        assert len(versions) == 3, len(versions)
        return "versions of a key with 1500 siblings", m, ""
    finally:
        purge_bucket(b.setup_client, name)


_SETTINGS_READERS = (
    "get_bucket_versioning_status", "get_bucket_lifecycle", "get_bucket_cors",
    "get_bucket_policy", "get_bucket_policy_status", "get_bucket_encryption",
    "get_bucket_tags", "get_bucket_website", "get_bucket_notifications",
    "get_bucket_acceleration", "get_object_lock_configuration",
    "get_public_access_block", "get_bucket_logging",
)


def _read_settings(model, names, workers):
    def _one(name):
        try:
            getattr(model, name)()
        except Exception:
            pass    # a backend without the document is part of the picture
    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(_one, names))


@scenario
def bucket_settings_open(b):
    """Every document the settings dialog reads, the way it reads them."""
    model = b.model()
    with Measure() as m:
        _read_settings(model, _SETTINGS_READERS, 6)
    return "bucket settings: open (13 documents, 6 at once)", m, ""


@scenario
def bucket_settings_save(b):
    """Save one document, then re-read that one alone."""
    model = b.model()
    with Measure() as m:
        model.put_bucket_tags({"bench": "1"})
        model.get_bucket_tags()
    return "bucket settings: save tags + re-read tags", m, ""


@scenario
def incomplete_uploads_scan(b):
    for i in range(20):
        upload = b.setup_client.create_multipart_upload(
            Bucket=b.bucket, Key=f"partial/u{i:02d}")
        b.setup_client.upload_part(
            Bucket=b.bucket, Key=f"partial/u{i:02d}", PartNumber=1,
            UploadId=upload["UploadId"], Body=os.urandom(1024))
    model = b.model()
    with Measure() as m:
        found = model.list_multipart_uploads(with_sizes=True)
    return "incomplete uploads scan (20 pending)", m, f"{len(found)} found"


@scenario
def gui_folder_download(b):
    """The window's pre-flight listing, handed to the worker."""
    model = b.model()
    out = os.path.join(b.tmp, "dl-gui")
    os.makedirs(out, exist_ok=True)
    with Measure() as m:
        listed = list(model.get_keys("tree/"))         # the pre-flight
        worker = Worker(model, [("tree/", None, 0, out)])
        worker.prelisted = {0: listed}
        errors = []
        worker.error.connect(errors.append)
        worker.download()
        assert not errors, errors
    return "GUI folder download of 120 (pre-flight + worker)", m, ""


@scenario
def zip_50_files(b):
    model = b.model()
    # The first twenty were removed by the sync --delete scenario above.
    keys = sorted(b.small)[60:110]
    target = os.path.join(b.tmp, "bench.zip")
    job = [(target, "tree/", key, False, 2048) for key in keys]
    with Measure() as m:
        _worker(model, "zip_download", job)
    return "zip of 50 selected files", m, ""


@scenario
def empty_versioned_bucket(b):
    name = unique_bucket("benche")
    b.setup_client.create_bucket(Bucket=name)
    try:
        b.setup_client.put_bucket_versioning(
            Bucket=name, VersioningConfiguration={"Status": "Enabled"})
        body = os.urandom(32)
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda i: b.setup_client.put_object(
                Bucket=name, Key=f"e/f{i:05d}", Body=body), range(1500)))
        model = make_model(bucket=name)
        model.enter_bucket(name)
        with Measure() as m:
            model.empty_bucket(name)
        left = b.setup_client.list_object_versions(Bucket=name)
        assert not left.get("Versions") and not left.get("DeleteMarkers")
        return "empty a versioned bucket of 1500", m, ""
    finally:
        purge_bucket(b.setup_client, name)


@scenario
def upload_tree_50_dirs(b):
    root = os.path.join(b.tmp, "wide")
    _write_tree(root, {f"d{d:02d}/f{i}.bin": 512
                       for d in range(50) for i in range(2)})
    model = b.model()
    job = _build_upload_job_for_path(root, "wide-up/")
    with Measure() as m:
        _worker(model, "upload", job)
    return "upload a tree of 50 directories (100 files)", m, ""


@scenario
def delete_big_folder(b):
    model = b.model()
    with Measure() as m:
        _worker(model, "delete", ["big-folder/"])
    return "delete folder of 2500", m, ""


def _cli(b, *words, ok=(0,)):
    """One command line, measured; *words* may name keys with "s3:key"."""
    argv = _cli_args() + [
        f"s3://{b.bucket}/{w[3:]}" if w.startswith("s3:") else w
        for w in words]
    with open(os.devnull, "w") as sink, Measure() as m:
        rc = s3duck_cli.main(argv, out=sink)
    assert rc in ok, rc
    return m


@scenario
def cli_rm_one_among_siblings(b):
    """Delete "app" while 1,500 other keys start with the same name."""
    b.seed("rm1/app", 1500, size=16)
    b.setup_client.put_object(Bucket=b.bucket, Key="rm1/app", Body=b"x")
    return "cli rm of one key with 1500 siblings", _cli(
        b, "rm", "-f", "s3:rm1/app"), ""


@scenario
def cli_rm_20_keys(b):
    b.seed("rm20/", 20)
    return "cli rm of 20 named keys", _cli(
        b, "rm", "-f", *(f"s3:rm20/o{i:05d}" for i in range(20))), ""


@scenario
def cli_stat_20_keys(b):
    b.seed("stat/", 20)
    return "cli stat of 20 keys", _cli(
        b, "stat", *(f"s3:stat/o{i:05d}" for i in range(20))), ""


@scenario
def cli_restore_20_keys(b):
    b.seed("stat/", 20)
    return "cli restore --dry-run of 20 keys", _cli(
        b, "restore", "--dry-run",
        *(f"s3:stat/o{i:05d}" for i in range(20))), ""


@scenario
def cli_verify_tree(b):
    root = os.path.join(b.tmp, "verify")
    _write_tree(root, {f"d{i % 4}/f{i}.bin": 2048 for i in range(120)})
    _cli(b, "cp", "-r", root + "/", "s3:verify/")
    return "cli verify of 120 files", _cli(
        b, "verify", root, "s3:verify/"), ""


@scenario
def undelete_20_keys(b):
    """Undo of 20 selected files, one of them with 1,500 siblings."""
    name = unique_bucket("benchu")
    b.setup_client.create_bucket(Bucket=name)
    try:
        b.setup_client.put_bucket_versioning(
            Bucket=name, VersioningConfiguration={"Status": "Enabled"})
        keys = [f"u/f{i:02d}" for i in range(19)] + ["u/app"]
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda k: b.setup_client.put_object(
                Bucket=name, Key=k, Body=b"x"),
                keys + [f"u/app.{i:05d}" for i in range(1500)]))
        model = make_model(bucket=name)
        model.enter_bucket(name)
        model.delete_keys(keys)
        with Measure() as m:
            _worker(model, "undelete", [(key, None) for key in keys])
        assert len(model.existing_keys(keys)) == 20
        return "undo delete of 20 files", m, ""
    finally:
        purge_bucket(b.setup_client, name)


@scenario
def move_20_files_to_profile(b):
    b.seed("mp/", 20)
    model = b.model()
    job = [(f"mp/o{i:05d}", f"mp-dst/o{i:05d}", False) for i in range(20)]
    with Measure() as m:
        _worker(model, "move_to_profile", job, dest_model=b.model())
    return "move 20 files to another profile", m, ""


@scenario
def download_20_versions(b):
    b.seed("ver/", 20)
    out = os.path.join(b.tmp, "versions")
    os.makedirs(out, exist_ok=True)
    job = [(f"ver/o{i:05d}", "null", os.path.join(out, str(i)), 1024)
           for i in range(20)]
    model = b.model()
    with Measure() as m:
        _worker(model, "download_versions", job)
    return "download 20 old versions", m, ""


@scenario
def tag_40_objects_again(b):
    """The tags are already there: nothing is left to write."""
    b.seed("retag/", 40)
    model = b.model()
    job = [("retag/", True, {"team": "bench"}, [], False)]
    _worker(model, "set_tags", job)
    with Measure() as m:
        _worker(model, "set_tags", job)
    return "tag 40 objects that have the tag", m, ""


@scenario
def overwrite_check_10_folders(b):
    b.seed("ow/d0/", 1)
    model = b.model()
    with Measure() as m:
        model.existing_keys([f"ow/d{i}/" for i in range(10)])
    return "overwrite check for 10 folders", m, ""


@scenario
def delete_10_folders(b):
    for d in range(10):
        b.seed(f"df/d{d}/", 5)
    model = b.model()
    with Measure() as m:
        _worker(model, "delete", [f"df/d{d}/" for d in range(10)])
    return "delete 10 selected folders", m, ""


@scenario
def empty_bucket_with_20_uploads(b):
    name = unique_bucket("benchm")
    b.setup_client.create_bucket(Bucket=name)
    try:
        for i in range(20):
            b.setup_client.create_multipart_upload(Bucket=name, Key=f"m{i}")
        model = make_model(bucket=name)
        model.enter_bucket(name)
        with Measure() as m:
            model.empty_bucket(name)
        return "empty a bucket with 20 open uploads", m, ""
    finally:
        purge_bucket(b.setup_client, name)


def _cli_args():
    os.environ["AWS_ACCESS_KEY_ID"] = os.environ.get(
        "S3DUCK_TEST_ACCESS_KEY", "minioadmin")
    os.environ["AWS_SECRET_ACCESS_KEY"] = os.environ.get(
        "S3DUCK_TEST_SECRET_KEY", "minioadmin")
    return ["-q", "--endpoint", os.environ["S3DUCK_TEST_ENDPOINT"],
            "--path-style"]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--json")
    parser.add_argument("--only")
    args = parser.parse_args()
    _app = QCoreApplication.instance() or QCoreApplication([])  # noqa: F841
    bench = Bench()
    try:
        results = bench.run(set(args.only.split(",")) if args.only else None)
    finally:
        bench.close()
    width = max(len(r["name"]) for r in results)
    for r in results:
        if "error" in r:
            print(f"{r['name']:<{width}}  ERROR {r['error']}")
            continue
        ops = ", ".join(f"{k}={v}" for k, v in sorted(r["ops"].items()))
        print(f"{r['name']:<{width}}  {r['requests']:>5} req  "
              f"{r['seconds']:>7.2f}s  {r['clients']:>2} cli  "
              f"{ops}  {r['note']}")
        for line in r["repeats"]:
            print(f"    REPEATED {line[:200]}")
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(results, handle, indent=1)


if __name__ == "__main__":
    main()
