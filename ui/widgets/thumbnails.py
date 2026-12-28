"""The listing as a grid of thumbnails, and the loader that fills it.

The grid is a second view on the same proxy model and the same selection
model as the list, so every action that reads "the selection" -- the
context menu, Delete, Copy, F5 -- works unchanged in either view.
"""

import collections
import hashlib
import os
import threading
import time
from PyQt6.QtCore import (
    QBuffer, QByteArray, QIODevice, QObject, QSize, QStandardPaths, Qt,
    pyqtSignal,
)
from PyQt6.QtGui import QImage, QImageReader
from PyQt6.QtWidgets import QAbstractItemView, QListView

THUMB_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".webp"}
THUMB_SIZE = 128
# Bigger originals are not fetched: a thumbnail is a whole GET, and a 40 MB
# photo per tile would turn browsing a folder into downloading it.
THUMB_MAX_BYTES = 8 * 1024 * 1024
# The most one pass over the visible tiles will queue. The view only asks for
# what is on screen, so this is a backstop for a view that reports every row
# as visible (one that has not been laid out yet), not the working limit.
THUMBS_PER_LISTING = 300
# Fetches at once. A thumbnail is a whole GET of up to THUMB_MAX_BYTES, so
# this is also the most memory and bandwidth the grid takes at a time.
THUMB_WORKERS = 4
# Scaled tiles are a few kilobytes each, so this holds tens of thousands.
THUMB_DISK_LIMIT_BYTES = 64 * 1024 * 1024
# Set to a directory to keep the disk cache there; set to "" to have none
# (the test suite does, so a tile cached by one test cannot answer another).
THUMB_CACHE_DIR_ENV = "S3DUCK_THUMB_CACHE_DIR"


def wants_thumbnail(name, size) -> bool:
    return (os.path.splitext(str(name or ""))[1].lower() in THUMB_EXTS
            and 0 < int(size or 0) <= THUMB_MAX_BYTES)


# Formats that are documents rather than pixels. Qt picks a decoder from the
# bytes, not the name, so an SVG uploaded as "photo.png" went to the SVG
# renderer -- and a two-kilobyte one of nested <use> elements takes minutes to
# draw, on the UI thread, for anyone who merely opens the folder.
_NON_RASTER_FORMATS = frozenset({"svg", "svgz", "pdf"})


def decode_raster(data) -> QImage:
    """*data* as an image, or a null QImage when it is not a raster one."""
    payload = QByteArray(bytes(data or b""))
    buffer = QBuffer(payload)
    if not buffer.open(QIODevice.OpenModeFlag.ReadOnly):
        return QImage()
    reader = QImageReader(buffer)
    kind = bytes(reader.format()).decode("ascii", "replace").lower()
    if not kind or kind in _NON_RASTER_FORMATS:
        return QImage()
    image = reader.read()
    buffer.close()
    return image


def thumbnail_image(data, side=THUMB_SIZE):
    """*data* decoded and scaled to fit a square, or None if undecodable."""
    image = decode_raster(data)
    if image.isNull():
        return None
    return image.scaled(side, side, Qt.AspectRatioMode.KeepAspectRatio,
                        Qt.TransformationMode.SmoothTransformation)


class ThumbnailCache:
    """Least-recently-used images keyed by (bucket, key, etag)."""

    def __init__(self, limit=600):
        self._items = collections.OrderedDict()
        self._limit = int(limit)

    def get(self, ident):
        image = self._items.get(ident)
        if image is not None:
            self._items.move_to_end(ident)
        return image

    def put(self, ident, image):
        self._items[ident] = image
        self._items.move_to_end(ident)
        while len(self._items) > self._limit:
            self._items.popitem(last=False)

    def __len__(self):
        return len(self._items)


def default_thumbnail_cache_dir() -> str:
    """Where tiles are kept between sessions, or "" for nowhere."""
    override = os.environ.get(THUMB_CACHE_DIR_ENV)
    if override is not None:
        return override
    base = QStandardPaths.writableLocation(
        QStandardPaths.StandardLocation.GenericCacheLocation)
    return os.path.join(base, "s3duck", "thumbnails") if base else ""


class ThumbnailDiskCache:
    """
    Scaled tiles on disk, keyed by (endpoint, bucket, key, ETag).

    Without it every session downloaded each picture again in full to draw
    128 pixels of it. The ETag is part of the name, so an overwritten object
    simply misses; the stale tile ages out with the rest.

    Bounded by size, least recently used first: a hit touches the file, and
    eviction removes the oldest until the cache is back under its limit.
    Every failure is swallowed -- a cache that cannot be read or written
    means a fetch, never an error in the listing. Safe to call from the
    loader's threads.
    """

    SUFFIX = ".png"

    def __init__(self, root=None, limit_bytes=THUMB_DISK_LIMIT_BYTES):
        self.root = default_thumbnail_cache_dir() if root is None else str(root)
        self.limit_bytes = int(limit_bytes)
        self._lock = threading.Lock()
        self._total = None      # bytes on disk; None until first measured

    def enabled(self) -> bool:
        return bool(self.root) and self.limit_bytes > 0

    def path_for(self, ident) -> str:
        """The file for *ident*, or "" when it cannot be cached."""
        if not self.enabled() or not ident or len(ident) != 4:
            return ""
        endpoint, bucket, key, etag = (str(part or "") for part in ident)
        if not etag:
            # Nothing would tell a later, different object under this key
            # apart from the one the tile was drawn from.
            return ""
        digest = hashlib.sha256(
            "\0".join((endpoint, bucket, key, etag)).encode("utf-8", "replace")
        ).hexdigest()
        return os.path.join(self.root, digest + self.SUFFIX)

    def get(self, ident):
        """The cached tile as a QImage, or None."""
        path = self.path_for(ident)
        if not path:
            return None
        try:
            with open(path, "rb") as handle:
                data = handle.read()
        except OSError:
            return None
        image = decode_raster(data)
        if image.isNull():
            return None
        try:
            os.utime(path, None)    # the "recently used" in LRU
        except OSError:
            pass
        return image

    def put(self, ident, image):
        path = self.path_for(ident)
        if not path or image is None or image.isNull():
            return False
        payload = QByteArray()
        buffer = QBuffer(payload)
        if not buffer.open(QIODevice.OpenModeFlag.WriteOnly):
            return False
        saved = image.save(buffer, "PNG")
        buffer.close()
        data = bytes(payload)
        if not saved or not data or len(data) > self.limit_bytes:
            return False
        # Written beside and renamed in, so a reader (another window, or a
        # second loader thread) never sees half a file.
        scratch = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
        try:
            os.makedirs(self.root, exist_ok=True)
            with self._lock:
                try:
                    replaced = os.path.getsize(path)
                except OSError:
                    replaced = 0
                with open(scratch, "wb") as handle:
                    handle.write(data)
                os.replace(scratch, path)
                if self._total is None:
                    self._total = self._measure()
                else:
                    self._total += len(data) - replaced
                if self._total > self.limit_bytes:
                    self._evict()
        except OSError:
            try:
                os.remove(scratch)
            except OSError:
                pass
            return False
        return True

    def _entries(self) -> list:
        """(mtime, size, path) for every tile; leftovers of a crash too."""
        out = []
        try:
            with os.scandir(self.root) as found:
                for entry in found:
                    if not entry.name.endswith((self.SUFFIX, ".tmp")):
                        continue    # not ours: never delete what we did not write
                    try:
                        stat = entry.stat()
                    except OSError:
                        continue
                    out.append((stat.st_mtime, stat.st_size, entry.path))
        except OSError:
            pass
        return out

    def _measure(self) -> int:
        return sum(size for _mtime, size, _path in self._entries())

    def _evict(self):
        # Down to nine tenths, so a full cache does not rescan the directory
        # on every tile that follows.
        target = self.limit_bytes * 9 // 10
        entries = sorted(self._entries())
        total = sum(size for _mtime, size, _path in entries)
        for _mtime, size, path in entries:
            if total <= target:
                break
            try:
                os.remove(path)
            except OSError:
                continue
            total -= size
        self._total = total

    def size_bytes(self) -> int:
        with self._lock:
            return self._measure()


class ThumbnailLoader(QObject):
    """
    Fetches thumbnails on a few background threads, in the order asked.

    Every request carries the listing generation it was made for; moving to
    another folder bumps it, which drops the queue and makes any result
    still in flight arrive marked stale rather than painted onto the wrong
    tile.
    """

    loaded = pyqtSignal(int, str, object)   # generation, key, QImage or None

    def __init__(self, parent=None, workers=THUMB_WORKERS, disk_cache=None):
        super().__init__(parent)
        self._workers = max(1, int(workers))
        # None is "no disk cache": a tile is then fetched every session.
        self.disk_cache = disk_cache
        # key -> (generation, model, key, disk_ident), oldest first. Keyed so
        # a tile asked for twice is fetched once, and so the ones that
        # scrolled away can be taken back out before a thread reaches them.
        self._pending = collections.OrderedDict()
        self._cond = threading.Condition()
        self._stop = threading.Event()
        self._threads = []
        self.generation = 0

    def new_generation(self):
        with self._cond:
            self.generation += 1
            self._pending.clear()
        return self.generation

    def request(self, model, key, disk_ident=None):
        """
        Queue *key*. *disk_ident* is its (endpoint, bucket, key, etag), which
        lets the tile come from, and go to, the disk cache.
        """
        with self._cond:
            self._pending[key] = (self.generation, model, key, disk_ident)
            self._threads = [t for t in self._threads if t.is_alive()]
            if self._stop.is_set():
                # Shut down and asked again: the old pool keeps its own stop
                # flag, so a thread still stuck in a request ends when it
                # returns instead of joining the new pool.
                self._stop = threading.Event()
                self._threads = []
            # One thread per waiting tile, up to the limit: a folder with a
            # single picture does not need four.
            if len(self._threads) < min(self._workers, len(self._pending)):
                thread = threading.Thread(
                    target=self._run, args=(self._stop,),
                    name="s3duck-thumbnails", daemon=True)
                self._threads.append(thread)
                thread.start()
            self._cond.notify()

    def retain(self, keys) -> list:
        """
        Drop every queued request whose key is not in *keys*; returns them.

        Tiles that scrolled out of view before a thread got to them are not
        worth a GET. One already being fetched is left to finish.
        """
        keys = set(keys)
        with self._cond:
            dropped = [key for key in self._pending if key not in keys]
            for key in dropped:
                del self._pending[key]
        return dropped

    def pending_keys(self) -> list:
        with self._cond:
            return list(self._pending)

    def _run(self, stop):
        while not stop.is_set():
            with self._cond:
                if not self._pending:
                    self._cond.wait(0.25)
                    continue
                _key, (generation, model, key, disk_ident) = \
                    self._pending.popitem(last=False)
                if generation != self.generation:
                    continue
            image = self._load(model, key, disk_ident)
            if stop.is_set():
                return
            try:
                self.loaded.emit(generation, key, image)
            except RuntimeError:
                return  # the loader's QObject is gone: the window closed

    def _load(self, model, key, disk_ident):
        disk = self.disk_cache
        if disk is not None and disk_ident is not None:
            try:
                image = disk.get(disk_ident)
            except Exception:
                image = None
            if image is not None:
                return image
        try:
            body = model.get_object_preview(key, THUMB_MAX_BYTES)
            image = None if body.get("truncated") else \
                thumbnail_image(body.get("data") or b"")
        except Exception:
            return None
        if image is not None and disk is not None and disk_ident is not None:
            try:
                disk.put(disk_ident, image)
            except Exception:
                pass
        return image

    def shutdown(self, timeout=3.0):
        self._stop.set()
        with self._cond:
            threads, self._threads = self._threads, []
            self._pending.clear()
            self._cond.notify_all()
        deadline = time.monotonic() + timeout
        for thread in threads:
            thread.join(max(0.0, deadline - time.monotonic()))


class ThumbnailGrid(QListView):
    """Icon-mode view over the listing's model and selection."""

    # The set of tiles on screen may have changed: scrolled or resized.
    view_moved = pyqtSignal()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setViewMode(QListView.ViewMode.IconMode)
        self.setResizeMode(QListView.ResizeMode.Adjust)
        self.setMovement(QListView.Movement.Static)
        self.setUniformItemSizes(True)
        self.setWordWrap(True)
        self.setIconSize(QSize(THUMB_SIZE, THUMB_SIZE))
        self.setGridSize(QSize(THUMB_SIZE + 32, THUMB_SIZE + 44))
        self.setSelectionMode(QAbstractItemView.SelectionMode.ExtendedSelection)
        self.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)

    def scrollContentsBy(self, dx, dy):
        super().scrollContentsBy(dx, dy)
        self.view_moved.emit()

    def resizeEvent(self, event):
        super().resizeEvent(event)
        self.view_moved.emit()

    def visible_rows(self) -> list:
        """
        Rows of the view's model that are on screen, plus one row of tiles
        either side so a small scroll lands on pictures already asked for.

        Tiles are laid out in row order, left to right and then down, so
        the first visible one is found by bisection rather than by asking
        for the rectangle of every row of a 20,000-object listing.
        """
        model = self.model()
        count = model.rowCount(self.rootIndex()) if model is not None else 0
        if count <= 0:
            return []
        if not self.isVisible():
            # Not on a screen, so not laid out: the viewport is whatever
            # size an unshown widget defaults to and says nothing about
            # what will be seen. Every row then, as before; the caller's
            # cap bounds it.
            return list(range(count))
        view = self.viewport().rect()
        margin = self.gridSize().height()
        top, bottom = view.top() - margin, view.bottom() + margin
        low, high = 0, count
        while low < high:
            mid = (low + high) // 2
            if self.visualRect(model.index(mid, 0)).bottom() < top:
                low = mid + 1
            else:
                high = mid
        rows = []
        for row in range(low, count):
            if self.visualRect(model.index(row, 0)).top() > bottom:
                break
            rows.append(row)
        return rows
