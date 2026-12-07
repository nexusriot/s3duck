"""Corner cases against a real server; prints PASS/FAIL per probe.

    S3DUCK_TEST_ENDPOINT=... S3DUCK_TEST_ACCESS_KEY=... \\
    S3DUCK_TEST_SECRET_KEY=... python tools/corner_probe.py
"""
import _bootstrap    # noqa: F401
import os
import shutil
import tempfile
import traceback
from concurrent.futures import ThreadPoolExecutor

from PyQt6.QtCore import QCoreApplication

from tests.e2e.harness import make_model, purge_bucket, unique_bucket
from workers.transfer import Worker

PROBES = []


def probe(fn):
    PROBES.append(fn)
    return fn


def worker(model, method, job, **kw):
    w = Worker(model, job, **kw)
    errs = []
    w.error.connect(errs.append)
    getattr(w, method)()
    if errs:
        raise RuntimeError(errs)
    return w


class Env:
    def __init__(self):
        self.bucket = unique_bucket("corner")
        self.tmp = tempfile.mkdtemp(prefix="corner-")
        boot = make_model()
        boot.client.create_bucket(Bucket=self.bucket)
        self.c = boot.client

    def model(self):
        m = make_model(bucket=self.bucket)
        m.enter_bucket(self.bucket)
        return m

    def keys(self, prefix=""):
        out = []
        for page in self.c.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix):
            out += [o["Key"] for o in page.get("Contents", [])]
        return sorted(out)


WEIRD = ["sp ace.txt", "plus+sign.txt", "pct%20x.txt", "uni-üñí-日本語.txt",
         "emoji-🦆.txt", "q?mark.txt", "hash#.txt", "amp&eq=.txt",
         "trail.", "dots..in..name", "back\\slash.txt", 
         "tab\tname.txt", "x" * 200 + ".txt"]


@probe
def weird_names_roundtrip(e):
    m = e.model()
    src = os.path.join(e.tmp, "w")
    os.makedirs(src)
    job = []
    for n in WEIRD:
        safe = n.replace("/", "_").replace("\\", "_")
        p = os.path.join(src, safe)
        open(p, "wb").write(n.encode())
        job.append((f"weird/{n}", p))
    worker(m, "upload", job)
    got = e.keys("weird/")
    assert sorted(f"weird/{n}" for n in WEIRD) == got, (got,)
    out = os.path.join(e.tmp, "wd"); os.makedirs(out)
    worker(m, "download", [("weird/", None, 0, out)])
    n = sum(len(f) for _, _, f in os.walk(out))
    assert n == len(WEIRD), (n, len(WEIRD))
    # copy + move + delete
    worker(m, "copy", [("weird/", "weird2/", True, None, None)])
    assert len(e.keys("weird2/")) == len(WEIRD)
    worker(m, "move", [("weird2/", "weird3/", True, None, None)])
    assert e.keys("weird2/") == [] and len(e.keys("weird3/")) == len(WEIRD)
    worker(m, "delete", ["weird3/"])
    assert e.keys("weird3/") == []


@probe
def empty_file_and_folder_marker(e):
    m = e.model()
    p = os.path.join(e.tmp, "empty"); open(p, "wb").close()
    worker(m, "upload", [("em/empty.bin", p)])
    assert e.c.head_object(Bucket=e.bucket, Key="em/empty.bin")["ContentLength"] == 0
    e.c.put_object(Bucket=e.bucket, Key="em/marker/", Body=b"")
    out = os.path.join(e.tmp, "em"); os.makedirs(out)
    worker(m, "download", [("em/", None, 0, out)])
    assert os.path.exists(os.path.join(out, "em", "empty.bin")), os.listdir(out)


@probe
def multipart_boundaries(e):
    m = e.model()
    mb = 1024 * 1024
    for size in (8 * mb - 1, 8 * mb, 8 * mb + 1, 16 * mb):
        p = os.path.join(e.tmp, f"mp{size}")
        data = os.urandom(size)
        open(p, "wb").write(data)
        worker(m, "upload", [(f"mp/{size}", p)])
        got = e.c.get_object(Bucket=e.bucket, Key=f"mp/{size}")["Body"].read()
        assert got == data, size
    out = os.path.join(e.tmp, "mpd"); os.makedirs(out)
    worker(m, "download", [("mp/", None, 0, out)])
    for size in (8 * mb, 16 * mb):
        assert os.path.getsize(os.path.join(out, "mp", str(size))) == size


@probe
def delete_over_1000(e):
    m = e.model()
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda i: e.c.put_object(
            Bucket=e.bucket, Key=f"many/k{i:05d}", Body=b"1"), range(2100)))
    keys = [f"many/k{i:05d}" for i in range(0, 2100, 2)]
    worker(m, "delete", keys)
    assert len(e.keys("many/")) == 1050
    worker(m, "delete", ["many/"])
    assert e.keys("many/") == []


@probe
def folder_name_prefix_collision(e):
    # "a" folder vs "ab" folder vs "a.txt": prefix ops must not leak.
    m = e.model()
    for k in ("a/1", "ab/2", "a.txt", "a-b/3"):
        e.c.put_object(Bucket=e.bucket, Key="col/" + k, Body=b"z")
    worker(m, "copy", [("col/a/", "col-copy/", True, None, None)])
    assert e.keys("col-copy/") == ["col-copy/1"], e.keys("col-copy/")
    worker(m, "delete", ["col/a/"])
    assert e.keys("col/") == ["col/a-b/3", "col/a.txt", "col/ab/2"]


@probe
def move_onto_itself_refused(e):
    m = e.model()
    e.c.put_object(Bucket=e.bucket, Key="self/f", Body=b"q")
    try:
        worker(m, "move", [("self/", "self/inner/", True, None, None)])
    except Exception:
        pass
    assert e.keys("self/") == ["self/f"], e.keys("self/")


@probe
def download_path_traversal(e):
    m = e.model()
    for k in ("trav/%2e%2e/pct.txt", "trav/-..-.txt"):
        e.c.put_object(Bucket=e.bucket, Key=k, Body=b"bad")
    out = os.path.join(e.tmp, "tv", "dest"); os.makedirs(out)
    try:
        worker(m, "download", [("trav/", None, 0, out)])
    except Exception:
        pass
    assert not os.path.exists(os.path.join(e.tmp, "evil.txt"))
    assert not os.path.exists(os.path.join(e.tmp, "tv", "evil.txt"))


@probe
def versioned_bucket_delete_and_listing(e):
    e.c.put_bucket_versioning(Bucket=e.bucket,
                              VersioningConfiguration={"Status": "Enabled"})
    m = e.model()
    for i in range(3):
        e.c.put_object(Bucket=e.bucket, Key="ver/f", Body=str(i).encode())
    worker(m, "delete", ["ver/f"])
    assert e.keys("ver/") == []
    vs = e.c.list_object_versions(Bucket=e.bucket, Prefix="ver/")
    assert len(vs.get("Versions", [])) == 3 and vs.get("DeleteMarkers")
    e.c.put_bucket_versioning(Bucket=e.bucket,
                              VersioningConfiguration={"Status": "Suspended"})


@probe
def unicode_normalisation_distinct(e):
    m = e.model()
    nfc, nfd = "café.txt", "café.txt"
    for k in (nfc, nfd):
        e.c.put_object(Bucket=e.bucket, Key="nf/" + k, Body=k.encode())
    out = os.path.join(e.tmp, "nf"); os.makedirs(out)
    worker(m, "download", [("nf/", None, 0, out)])
    assert len(e.keys("nf/")) == 2


@probe
def existing_check_big_folder(e):
    m = e.model()
    with ThreadPoolExecutor(16) as pool:
        list(pool.map(lambda i: e.c.put_object(
            Bucket=e.bucket, Key=f"big/o{i:05d}", Body=b"1"), range(1500)))
    assert m.existing_keys(["big/o00500"]) == {"big/o00500"}
    assert m.existing_keys(["big/o00500x"]) == set()
    assert m.existing_keys(["big/o01499", "big/o00001", "big/nope"]) == {
        "big/o01499", "big/o00001"}


def main():
    QCoreApplication.instance() or QCoreApplication([])
    e = Env()
    bad = 0
    try:
        for fn in PROBES:
            try:
                fn(e)
                print("PASS", fn.__name__)
            except Exception:
                bad += 1
                print("FAIL", fn.__name__)
                traceback.print_exc()
    finally:
        purge_bucket(e.c, e.bucket)
        shutil.rmtree(e.tmp, ignore_errors=True)
    raise SystemExit(1 if bad else 0)


if __name__ == "__main__":
    main()
