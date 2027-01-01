"""What a location held each time its usage was counted, and what grew.

One file of JSON lines per location, a line added per count, so the window
and ``s3duck-cli du --save`` can both add to it. Folders are those directly
under the location; for one further down, count that folder.
"""

import hashlib
import json
import math
import os
from dataclasses import dataclass, field

SCAN, REPORT = "scan", "report"
# The key for files that are in no folder: "" cannot be a folder's name.
DIRECT = ""
# Folders named in one snapshot; the smaller ones past this are one sum.
MAX_FOLDERS = 500
# Snapshots read back. Hourly that is three months, daily over five years.
MAX_SNAPSHOTS = 2000
DAY = 86400
_UNITS = ("B", "KB", "MB", "GB", "TB", "PB")


def history_dir() -> str:
    """Where histories are kept; "" when S3DUCK_USAGE_DIR is set to nothing,
    which turns them off."""
    override = os.environ.get("S3DUCK_USAGE_DIR")
    if override is not None:
        return override
    return os.path.join(os.path.expanduser("~"), ".config", "s3duck", "usage")


def _endpoint(text) -> str:
    return str(text or "").rstrip("/")


def history_file(directory, endpoint, bucket, prefix) -> str:
    ident = "\n".join((_endpoint(endpoint), bucket, prefix or ""))
    return os.path.join(
        directory, hashlib.sha256(ident.encode()).hexdigest()[:32] + ".jsonl")


@dataclass
class Snapshot:
    at: float
    source: str
    total: int
    count: int
    folders: dict = field(default_factory=dict)    # {name: (bytes, objects)}
    rest: tuple = (0, 0, 0)                        # bytes, objects, folders

    def size_of(self, folder):
        """Bytes in *folder*; None when it may be among the unnamed rest."""
        if folder in self.folders:
            return self.folders[folder][0]
        return None if self.rest[2] else 0


def make_snapshot(at, source, total, count, folders) -> Snapshot:
    ranked = sorted(folders.items(), key=lambda item: (-item[1][0], item[0]))
    small = [sizes for _name, sizes in ranked[MAX_FOLDERS:]]
    return Snapshot(
        float(at), source, int(total), int(count),
        {name: tuple(sizes) for name, sizes in ranked[:MAX_FOLDERS]},
        (sum(s[0] for s in small), sum(s[1] for s in small), len(small)))


def save_snapshot(directory, endpoint, bucket, prefix, snapshot):
    """Add *snapshot*. One write at the end of the file, so two processes
    counting the same place do not lose each other's line."""
    os.makedirs(directory, mode=0o700, exist_ok=True)
    line = json.dumps({
        "endpoint": _endpoint(endpoint), "bucket": bucket,
        "prefix": prefix or "", "at": snapshot.at, "source": snapshot.source,
        "total": snapshot.total, "count": snapshot.count,
        "folders": snapshot.folders, "rest": snapshot.rest})
    handle = os.open(history_file(directory, endpoint, bucket, prefix),
                     os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        # The line break comes first: a line a crash cut short then costs
        # itself and not the next one too.
        os.write(handle, f"\n{line}\n".encode())
    finally:
        os.close(handle)


def _read_snapshot(line):
    """The Snapshot on *line*, or None for one that cannot be read."""
    try:
        row = json.loads(line)
        snapshot = Snapshot(
            float(row["at"]), str(row["source"]), int(row["total"]),
            int(row["count"]),
            {str(name): (int(sizes[0]), int(sizes[1]))
             for name, sizes in row["folders"].items()},
            tuple(int(value) for value in row["rest"]))
    except (ValueError, TypeError, KeyError, IndexError, AttributeError,
            OverflowError):
        return None
    return snapshot if len(snapshot.rest) == 3 and \
        math.isfinite(snapshot.at) else None


def load_history(directory, endpoint, bucket, prefix) -> list:
    """Snapshots, oldest first. The same report read twice is one."""
    try:
        with open(history_file(directory, endpoint, bucket, prefix),
                  encoding="utf-8", errors="replace") as handle:
            found = [_read_snapshot(line) for line in handle if line.strip()]
    except OSError:
        return []
    unique = {(snap.at, snap.source): snap for snap in found if snap}
    return sorted(unique.values(), key=lambda snap: snap.at)[-MAX_SNAPSHOTS:]


def delete_history(directory, endpoint, bucket, prefix):
    try:
        os.remove(history_file(directory, endpoint, bucket, prefix))
    except FileNotFoundError:
        pass


def saved_locations(directory, endpoint) -> list:
    """``[(bucket, prefix), ...]`` with a history at *endpoint*."""
    out = set()
    try:
        names = os.listdir(directory) if directory else []
    except OSError:
        return []
    for name in names:
        if not name.endswith(".jsonl"):
            continue
        try:
            with open(os.path.join(directory, name),
                      encoding="utf-8", errors="replace") as handle:
                row = json.loads(next(
                    (line for line in handle if line.strip()), "{}"))
            if _endpoint(row["endpoint"]) == _endpoint(endpoint):
                out.add((str(row["bucket"]), str(row["prefix"])))
        except (OSError, ValueError, TypeError, KeyError):
            continue
    return sorted(out)


def nearest_location(locations, bucket, prefix):
    """The saved location that says most about *prefix*: itself, else the
    closest folder above it; None when there is none."""
    above = [place for place in locations
             if place[0] == bucket and prefix.startswith(place[1])]
    return max(above, key=lambda place: len(place[1]), default=None)


def default_baseline(snapshots, days=30) -> int:
    """The index to compare the newest with: the last one at least *days*
    older, else the oldest there is."""
    newest = snapshots[-1].at
    older = [index for index, snap in enumerate(snapshots)
             if newest - snap.at >= days * DAY]
    return older[-1] if older else 0


@dataclass
class Change:
    """One folder between two snapshots. None is "not known": it was too
    small to be named in that one."""
    folder: str
    before: int | None
    after: int | None
    objects_before: int | None
    objects_after: int | None

    @property
    def growth(self):
        return None if None in (self.before, self.after) \
            else self.after - self.before

    @property
    def percent(self):
        return None if self.growth is None or not self.before \
            else 100.0 * self.growth / self.before

    @property
    def objects(self):
        return None if None in (self.objects_before, self.objects_after) \
            else self.objects_after - self.objects_before


def compare_snapshots(old, new) -> list:
    """A Change per folder, the most grown first and the unknown last."""
    def sizes(snap, name):
        missing = (None, None) if snap.rest[2] else (0, 0)
        return snap.folders.get(name, missing)

    rows = []
    for name in set(old.folders) | set(new.folders):
        before, after = sizes(old, name), sizes(new, name)
        rows.append(Change(name, before[0], after[0], before[1], after[1]))
    return sorted(rows, key=lambda row: (
        row.growth is None, -(row.growth or 0), row.folder))


def size_ticks(largest, wanted=4) -> list:
    """``[(bytes, label), ...]`` from 0 to at least *largest*, in round
    numbers of one unit."""
    largest = max(1, largest)
    power = min(len(_UNITS) - 1, int(math.log(largest, 1024)))
    unit = 1024 ** power
    rough = largest / unit / wanted
    scale = 10 ** math.floor(math.log10(rough))
    step = next(size * scale for size in (1, 2, 5, 10)
                if size * scale >= rough * 0.999)
    if power == 0:
        step = max(1, math.ceil(step))
    count = math.ceil(largest / unit / step - 1e-9)
    return [(index * step * unit, f"{index * step:g} {_UNITS[power]}")
            for index in range(count + 1)]
