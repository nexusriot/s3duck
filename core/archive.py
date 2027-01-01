"""Reading a ZIP archive a piece at a time, wherever its bytes are.

The table of contents is at the end of a ZIP and every file in it is packed
on its own, so listing one or taking one file out needs a few byte ranges,
not the archive. ``zipfile`` does the format; RangeFile is the "file" it
reads, and decides how much to ask for at once.
"""

import bisect
import io
import lzma
import stat
import struct
import threading
import zipfile
import zlib
from dataclasses import dataclass, field

from core.errors import TransferCancelled

# Opened as archives. Office documents are ZIPs too, but not to whoever
# double-clicks one.
ZIP_SUFFIXES = (
    ".zip", ".jar", ".war", ".ear", ".apk", ".aab", ".ipa", ".whl", ".nupkg",
    ".vsix", ".xpi", ".cbz", ".kmz")

KB, MB = 1024, 1024 * 1024
# Read first: the end record and, for most archives, all of the contents.
TAIL = 128 * KB
# Most that is asked for in one request.
WINDOW = 8 * MB
# The largest table of contents read: over a million files, about 1 GB once
# parsed.
MAX_CONTENTS = 128 * MB
# Files this close together are fetched as one range.
GAP = 64 * KB
# Folders deeper than this are not made into a tree; see ZipArchive.
MAX_DEPTH = 64
COPY_BLOCK = 256 * KB

_METHODS = {
    zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED, zipfile.ZIP_BZIP2,
    zipfile.ZIP_LZMA, getattr(zipfile, "ZIP_ZSTANDARD", zipfile.ZIP_STORED)}
_METHOD_NAMES = {9: "Deflate64", 93: "Zstandard", 95: "XZ", 98: "PPMd",
                 99: "AES encryption"}


class ArchiveError(Exception):
    """The archive, or one file in it, cannot be read."""


# What zipfile and the decompressors raise for bytes that are not as they
# should be. RuntimeError is a decompressor this Python was built without.
BAD_DATA = (zipfile.BadZipFile, NotImplementedError, RuntimeError, EOFError,
            struct.error, zlib.error, lzma.LZMAError, ValueError,
            OverflowError)


def is_zip_name(key) -> bool:
    return str(key or "").lower().endswith(ZIP_SUFFIXES)


class RangeFile(io.RawIOBase):
    """A seekable file over ``fetch(start, end, cancel_event) -> bytes``
    (*end* not included)."""

    def __init__(self, fetch, size):
        super().__init__()
        self._fetch = fetch
        self.size = int(size)
        self.cancel_event = None
        self._at = 0
        self._from, self._held = 0, b""
        self.expect(self.size)

    def expect(self, stop, step=TAIL):
        """Reads are about to run up to *stop*: fetch *step* at a time, and
        nothing past it that was not asked for."""
        self._stop = stop
        self._step = min(step, WINDOW)

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self._at

    def seek(self, offset, whence=io.SEEK_SET):
        at = offset + {io.SEEK_SET: 0, io.SEEK_CUR: self._at,
                       io.SEEK_END: self.size}[whence]
        if at < 0:
            raise ValueError("seek to before the start")
        self._at = at
        return at

    def read(self, count=-1):
        left = max(0, self.size - self._at)
        if count is not None and count >= 0:
            left = min(left, count)
        if left > MAX_CONTENTS:
            raise ArchiveError(
                "The archive's table of contents is too large to read here")
        parts = []
        while left:
            skip = self._at - self._from
            if not 0 <= skip < len(self._held):
                end = min(self._at + WINDOW, max(
                    self._at + left, min(self._at + self._step, self._stop)))
                self._held = self._fetch(self._at, end, self.cancel_event)
                self._from, skip = self._at, 0
                if not self._held:
                    raise EOFError("the archive ended early")
            part = self._held[skip:skip + left]
            parts.append(part)
            left -= len(part)
            self._at += len(part)
        return b"".join(parts)


@dataclass
class Entry:
    """One file, or a folder that was stored as such."""
    path: str
    is_dir: bool
    size: int
    packed: int
    modified: tuple
    info: zipfile.ZipInfo = field(repr=False, compare=False)
    problem: str = ""       # why it cannot be extracted


@dataclass
class Node:
    """One row of a folder: a file, or a folder and the sum of its files."""
    name: str
    path: str
    entry: Entry | None = None
    size: int = 0
    packed: int = 0
    files: int = 0

    @property
    def is_dir(self):
        return self.entry is None


def _problem(info) -> str:
    if info.flag_bits & 0x1:
        return "encrypted"
    if info.compress_type not in _METHODS:
        name = _METHOD_NAMES.get(info.compress_type,
                                 f"method {info.compress_type}")
        return f"packed with {name}, which cannot be read here"
    if info.create_system == 3 and stat.S_ISLNK(info.external_attr >> 16):
        return "a symbolic link"
    return ""


def _entry(info) -> Entry:
    name = info.filename.replace("\\", "/")
    path = "/".join(part for part in name.split("/") if part not in ("", "."))
    return Entry(path, name.endswith("/"), info.file_size,
                 info.compress_size, info.date_time, info, _problem(info))


class ZipArchive:
    """
    The contents of one archive, and the files in it.

    One operation at a time: they share the position and the bytes held.
    Each takes the event that cancels it.
    """

    def __init__(self, source: RangeFile, cancel_event=None):
        self._lock = threading.Lock()
        self._source = source
        source.cancel_event = cancel_event
        source.expect(source.size)
        try:
            # The tail first, so that looking for the end record backwards
            # in small steps costs one request.
            source.seek(max(0, source.size - TAIL))
            source.read(1)
            self._zip = zipfile.ZipFile(source)
        except BAD_DATA as exc:
            raise ArchiveError(
                "This is not a ZIP archive, or its table of contents is "
                f"damaged ({exc})") from exc
        found = {}
        for info in self._zip.infolist():
            entry = _entry(info)
            if entry.path:
                found[entry.path, entry.is_dir] = entry   # the last one wins
        self.entries = list(found.values())
        self.comment = self._zip.comment.decode("utf-8", "replace")
        self._offsets = sorted(
            info.header_offset for info in self._zip.infolist())
        self._index()

    def _index(self):
        """``{folder: {(name, is_dir): Node}}``, sums included."""
        self._folders = {"": {}}
        for entry in self.entries:
            parts = entry.path.split("/")
            if len(parts) > MAX_DEPTH:
                # A name can hold 30,000 folders, and a file of such names
                # would fill the memory. Listed by its whole path instead.
                parts = [entry.path]
            last = len(parts) if entry.is_dir else len(parts) - 1
            where = ""
            for name in parts[:last]:
                path = f"{where}/{name}" if where else name
                node = self._folders[where].setdefault(
                    (name, True), Node(name, path))
                self._folders.setdefault(path, {})
                if not entry.is_dir:
                    node.size += entry.size
                    node.packed += entry.packed
                    node.files += 1
                where = path
            if not entry.is_dir:
                self._folders[where][parts[-1], False] = Node(
                    parts[-1], entry.path, entry, entry.size, entry.packed, 1)

    def children(self, folder="") -> list:
        """The Nodes directly in *folder*, folders first."""
        return sorted(self._folders.get(folder, {}).values(),
                      key=lambda node: (not node.is_dir, node.name.casefold(),
                                        node.name))

    def find(self, text, folder="") -> list:
        """Nodes of the files in *folder* and below with *text* in their path
        from there."""
        text = text.casefold()
        skip = len(folder) + 1 if folder else 0
        return [Node(entry.path[skip:], entry.path, entry, entry.size,
                     entry.packed, 1)
                for entry in self.under(folder)
                if not entry.is_dir and text in entry.path[skip:].casefold()]

    def under(self, folder="") -> list:
        """The entries below *folder*, and its own if it has one."""
        if not folder:
            return list(self.entries)
        return [entry for entry in self.entries
                if entry.path.startswith(folder + "/")
                or (entry.is_dir and entry.path == folder)]

    def _end_of(self, entry) -> int:
        """Where the next file starts: this one ends by there."""
        after = bisect.bisect_right(self._offsets, entry.info.header_offset)
        return (self._offsets[after] if after < len(self._offsets)
                else self._zip.start_dir)

    def _blocks(self, entry, stop, step, cancel_event, size=COPY_BLOCK):
        """*entry*'s bytes, checked against its checksum at the end."""
        self._source.cancel_event = cancel_event
        self._source.expect(stop, step)
        if entry.problem:
            raise ArchiveError(f"'{entry.path}' is {entry.problem}")
        try:
            with self._zip.open(entry.info) as stream:
                while True:
                    if cancel_event is not None and cancel_event.is_set():
                        raise TransferCancelled("cancelled")
                    block = stream.read(size)
                    if not block:
                        return
                    yield block
        except BAD_DATA as exc:
            raise ArchiveError(
                f"'{entry.path}' is damaged in the archive ({exc})") from exc

    def read_start(self, entry, limit, cancel_event=None) -> bytes:
        """The first *limit* bytes of *entry*."""
        out = bytearray()
        with self._lock:
            # Packed bytes are rarely more than what they unpack to.
            for block in self._blocks(entry, self._end_of(entry),
                                      limit + KB, cancel_event,
                                      min(limit, COPY_BLOCK)):
                out += block
                if len(out) >= limit:
                    break
        return bytes(out[:limit])

    def copy(self, entry, write, cancel_event=None, stop=None):
        """Hand *entry* to *write* block by block. *stop* is how far the
        reads will go on after it, when more files follow."""
        with self._lock:
            for block in self._blocks(entry, stop or self._end_of(entry),
                                      WINDOW, cancel_event):
                write(block)

    def reading_order(self, entries) -> list:
        """``[(entry, stop), ...]`` as they lie in the archive, *stop* being
        the end of the run of neighbours each belongs to: a thousand small
        files then take a few requests and not a thousand."""
        ordered = sorted(entries, key=lambda entry: entry.info.header_offset)
        out, stop, following = [], 0, None
        for entry in reversed(ordered):
            end = self._end_of(entry)
            if following is None or following - end > GAP:
                stop = end
            following = entry.info.header_offset
            out.append((entry, stop))
        return out[::-1]
