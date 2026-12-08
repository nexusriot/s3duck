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

import botocore.client
from PyQt6.QtCore import QCoreApplication

import s3duck_cli
from core.point_in_time import plan_point_in_time, restore_job
from tests.e2e.harness import make_model, purge_bucket, unique_bucket
from workers.transfer import Worker

_lock = threading.Lock()
_counts = collections.Counter()
_original = botocore.client.BaseClient._make_api_call


def _counting(self, operation_name, api_params):
    with _lock:
        _counts[operation_name] += 1
    return _original(self, operation_name, api_params)


botocore.client.BaseClient._make_api_call = _counting


class Measure:
    def __enter__(self):
        with _lock:
            _counts.clear()
        self.t0 = time.monotonic()
        return self

    def __exit__(self, *exc):
        self.seconds = time.monotonic() - self.t0
        with _lock:
            self.counts = dict(_counts)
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
                                     "ops": m.counts, "note": note})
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


@scenario
def delete_big_folder(b):
    model = b.model()
    with Measure() as m:
        _worker(model, "delete", ["big-folder/"])
    return "delete folder of 2500", m, ""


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
              f"{r['seconds']:>7.2f}s  {ops}  {r['note']}")
    if args.json:
        with open(args.json, "w") as handle:
            json.dump(results, handle, indent=1)


if __name__ == "__main__":
    main()
