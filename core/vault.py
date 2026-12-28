"""rclone's crypt format: encrypted names and authenticated, encrypted bodies.

An encrypted vault is a prefix whose objects an ``rclone crypt`` remote
pointed at the same place can read, and the other way round. Nothing about it
is stored beside the data: the password, the optional second password and the
options below are all there is, so a wrong one of them cannot be told from
damage without trying it (see core.vault_check).

PyNaCl supplies the body cipher (XSalsa20-Poly1305) and is optional; names
need only ``cryptography``.
"""

import base64
import binascii
import os
import re
import unicodedata
from datetime import datetime
from typing import NamedTuple

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.kdf.scrypt import Scrypt

try:
    from nacl import bindings as _nacl
    from nacl.exceptions import CryptoError as _NaclCryptoError
except ImportError:
    _nacl = None
    _NaclCryptoError = ValueError

MAGIC = b"RCLONE\x00\x00"
NONCE_SIZE = 24
HEADER_SIZE = len(MAGIC) + NONCE_SIZE
BLOCK_DATA_SIZE = 64 * 1024
BLOCK_TAG_SIZE = 16
BLOCK_SIZE = BLOCK_DATA_SIZE + BLOCK_TAG_SIZE

# What rclone uses when no second password is given.
DEFAULT_SALT = bytes.fromhex("a80df43a8fbd0308a7cab83e581f86b1")

NAMES_STANDARD = "standard"
NAMES_OFF = "off"
NAME_MODES = (NAMES_STANDARD, NAMES_OFF)
NAME_ENCODINGS = ("base32", "base64")
PLAIN_NAME_SUFFIX = ".bin"

AES_BLOCK = 16
# EME is defined for at most this many AES blocks.
MAX_NAME_BLOCKS = 128

INSTALL_HINT = ("Encrypted vaults need the PyNaCl library. Install the "
                "python3-nacl package, or run: pip install PyNaCl")


class VaultError(Exception):
    """Anything that stops a vault from being read or written."""


class VaultUnavailable(VaultError):
    """PyNaCl is not installed."""


class VaultOptionError(VaultError):
    """An option this implementation does not have."""


class VaultNameError(VaultError):
    """A stored name this vault did not produce."""


class VaultDataError(VaultError):
    """A body that is not vault data, or does not authenticate."""


class VaultTruncated(VaultDataError):
    """A body that ends before it should."""


def vault_available() -> bool:
    return _nacl is not None


def require_vault():
    if _nacl is None:
        raise VaultUnavailable(INSTALL_HINT)


class VaultOptions(NamedTuple):
    """The non-secret half of a vault: safe to remember."""

    names: str = NAMES_STANDARD
    encrypt_dirs: bool = True
    encoding: str = "base32"

    def checked(self):
        if self.names not in NAME_MODES:
            raise VaultOptionError(
                f"File name encryption '{self.names}' is not supported; "
                f"use {' or '.join(NAME_MODES)}.")
        if self.encoding not in NAME_ENCODINGS:
            raise VaultOptionError(
                f"File name encoding '{self.encoding}' is not supported; "
                f"use {' or '.join(NAME_ENCODINGS)}.")
        return self


def normalize_password(text) -> str:
    """The form ``rclone config`` stores a typed password in (NFKC)."""
    return unicodedata.normalize("NFKC", str(text or ""))


# Sizes

def encrypted_size(size) -> int:
    size = int(size)
    if size < 0:
        raise ValueError("a size cannot be negative")
    blocks = (size + BLOCK_DATA_SIZE - 1) // BLOCK_DATA_SIZE
    return HEADER_SIZE + size + blocks * BLOCK_TAG_SIZE


def decrypted_size(size) -> int:
    """The plaintext size of a stored body, or VaultDataError if impossible."""
    size = int(size)
    if size < HEADER_SIZE:
        raise VaultDataError("too short to be vault data")
    blocks, rest = divmod(size - HEADER_SIZE, BLOCK_SIZE)
    if 0 < rest <= BLOCK_TAG_SIZE:
        raise VaultTruncated("its last block is cut short")
    return blocks * BLOCK_DATA_SIZE + (rest - BLOCK_TAG_SIZE if rest else 0)


# Names

_MASK_128 = (1 << 128) - 1


def _double(value) -> int:
    """Multiply by two in GF(2^128), little-endian as EME has it."""
    carry = value >> 127
    return ((value << 1) & _MASK_128) ^ (0x87 if carry else 0)


class _Eme:
    """EME wide-block encryption over AES, as github.com/rfjakob/eme has it."""

    def __init__(self, key):
        # ECB is only the way to reach the raw block cipher: EME is what
        # keeps equal blocks from showing.
        self._aes = Cipher(algorithms.AES(key), modes.ECB())
        value = int.from_bytes(self._ecb(bytes(AES_BLOCK), True), "little")
        self._table = []
        for _ in range(MAX_NAME_BLOCKS):
            value = _double(value)
            self._table.append(value)

    def _ecb(self, data, encrypt) -> bytes:
        context = self._aes.encryptor() if encrypt else self._aes.decryptor()
        return context.update(data) + context.finalize()

    @staticmethod
    def _split(data) -> list:
        return [int.from_bytes(data[at:at + AES_BLOCK], "little")
                for at in range(0, len(data), AES_BLOCK)]

    @staticmethod
    def _join(blocks) -> bytes:
        return b"".join(b.to_bytes(AES_BLOCK, "little") for b in blocks)

    def transform(self, tweak, data, encrypt) -> bytes:
        tweak = int.from_bytes(tweak, "little")
        blocks = self._split(self._ecb(self._join(
            [b ^ mask for b, mask in zip(self._split(data), self._table)]),
            encrypt))
        mixed = tweak
        for block in blocks:
            mixed ^= block
        sealed = int.from_bytes(self._ecb(
            mixed.to_bytes(AES_BLOCK, "little"), encrypt), "little")
        mask = mixed ^ sealed
        first = sealed ^ tweak
        for index in range(1, len(blocks)):
            mask = _double(mask)
            blocks[index] ^= mask
            first ^= blocks[index]
        blocks[0] = first
        out = self._split(self._ecb(self._join(blocks), encrypt))
        return self._join([b ^ m for b, m in zip(out, self._table)])


_BASE64_NAME = re.compile(r"[A-Za-z0-9_-]+")
_VERSION = re.compile(r"-v(\d{4}-\d{2}-\d{2}-\d{6})-\d{3}$")


def _encode_name(raw, encoding) -> str:
    if encoding == "base64":
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    return base64.b32hexencode(raw).decode("ascii").rstrip("=").lower()


def _decode_name(text, encoding) -> bytes:
    try:
        if encoding == "base64":
            # b64decode drops what it does not know instead of refusing it.
            if not _BASE64_NAME.fullmatch(text):
                raise ValueError(text)
            return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))
        if "=" in text:
            raise ValueError(text)
        return base64.b32hexdecode(
            text.upper() + "=" * (-len(text) % 8))
    except (ValueError, binascii.Error) as exc:
        raise VaultNameError("not an encrypted name") from exc


def _split_version(name) -> tuple:
    """
    ``(name without its version, version)``.

    rclone's --b2-versions and --s3-versions put "-v2006-01-02-150405-000"
    before the extension, and crypt leaves that readable. A file that merely
    looks that way gets the same treatment there, so it must here.
    """
    dot = name.rfind(".")
    base, ext = (name[:dot], name[dot:]) if dot >= 0 else (name, "")
    match = _VERSION.search(base)
    if not match:
        return name, ""
    try:
        datetime.strptime(match.group(1), "%Y-%m-%d-%H%M%S")
    except ValueError:
        return name, ""
    return base[:match.start()] + ext, match.group(0)


def _add_version(name, version) -> str:
    if not version:
        return name
    dot = name.rfind(".")
    if dot < 0:
        return name + version
    return name[:dot] + version + name[dot:]


class VaultCipher:
    """The keys of one vault, and everything they turn into something else.

    Holds derived keys only. The passwords are not kept, and the repr says
    nothing, so neither can reach a log by accident.
    """

    def __init__(self, password, password2="", options=VaultOptions()):
        require_vault()
        if not password:
            raise VaultError("A vault needs a password.")
        self.options = options.checked()
        salt = password2.encode("utf-8") if password2 else DEFAULT_SALT
        keys = Scrypt(salt=salt, length=80, n=16384, r=8, p=1).derive(
            password.encode("utf-8"))
        self._data_key = keys[:32]
        self._name_tweak = keys[64:80]
        self._eme = _Eme(keys[32:64])

    def __repr__(self):
        return f"<VaultCipher {self.options}>"

    def __reduce__(self):
        raise TypeError("vault keys are not to be stored")

    def with_options(self, options):
        """The same keys read with other options."""
        other = object.__new__(type(self))
        other.__dict__.update(self.__dict__)
        other.options = options.checked()
        return other

    def _seal_segment(self, name) -> str:
        if not name:
            return ""
        try:
            raw = name.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise VaultNameError(
                "the name is not valid Unicode, so it cannot be "
                "encrypted") from exc
        pad = AES_BLOCK - len(raw) % AES_BLOCK
        raw += bytes([pad]) * pad
        if len(raw) > MAX_NAME_BLOCKS * AES_BLOCK:
            raise VaultNameError("the name is too long to be encrypted")
        return _encode_name(self._eme.transform(self._name_tweak, raw, True),
                            self.options.encoding)

    def _open_segment(self, text) -> str:
        if not text:
            return ""
        raw = _decode_name(text, self.options.encoding)
        if (not raw or len(raw) % AES_BLOCK
                or len(raw) > MAX_NAME_BLOCKS * AES_BLOCK):
            raise VaultNameError("not an encrypted name")
        plain = self._eme.transform(self._name_tweak, raw, False)
        pad = plain[-1]
        if not 1 <= pad <= AES_BLOCK or plain[-pad:] != bytes([pad]) * pad:
            raise VaultNameError("the name does not decrypt with this password")
        try:
            name = plain[:-pad].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise VaultNameError(
                "the name does not decrypt with this password") from exc
        # Never produced by encrypting one segment; accepting it would let a
        # name smuggle in a path.
        if "/" in name or "\0" in name:
            raise VaultNameError("the decrypted name is not a file name")
        return name

    @property
    def seals_dirs(self) -> bool:
        return self.options.names == NAMES_STANDARD and self.options.encrypt_dirs

    def encrypt_file_name(self, name) -> str:
        """One plaintext file name (no slashes) as it is stored."""
        if self.options.names == NAMES_OFF:
            return name + PLAIN_NAME_SUFFIX
        bare, version = _split_version(name)
        return _add_version(self._seal_segment(bare), version)

    def decrypt_file_name(self, name) -> str:
        if self.options.names == NAMES_OFF:
            plain = name[:-len(PLAIN_NAME_SUFFIX)]
            if not name.endswith(PLAIN_NAME_SUFFIX) or not plain:
                raise VaultNameError(
                    f"the name does not end in {PLAIN_NAME_SUFFIX}")
            return plain
        bare, version = _split_version(name)
        return _add_version(self._open_segment(bare), version)

    def encrypt_dir_name(self, name) -> str:
        return self._seal_segment(name) if self.seals_dirs else name

    def decrypt_dir_name(self, name) -> str:
        return self._open_segment(name) if self.seals_dirs else name

    def opens_as_dir(self, name) -> bool:
        """Whether *name* is a folder name encrypted with these keys."""
        try:
            return bool(name) and bool(self._open_segment(name))
        except VaultNameError:
            return False

    def encrypt_path(self, rel) -> str:
        """A file's path in the vault as stored; "dir/" stays a folder."""
        *dirs, name = str(rel).split("/")
        out = [self.encrypt_dir_name(part) for part in dirs]
        out.append(self.encrypt_file_name(name) if name else "")
        return "/".join(out)

    def decrypt_path(self, rel) -> str:
        *dirs, name = str(rel).split("/")
        out = [self.decrypt_dir_name(part) for part in dirs]
        out.append(self.decrypt_file_name(name) if name else "")
        return "/".join(out)

    def encrypting_reader(self, handle, size=None, unchanged=None):
        return EncryptingReader(self._data_key, handle, size, unchanged)

    def decryptor(self, size=None):
        return BodyDecryptor(self._data_key, size)


def _next_nonce(nonce) -> bytes:
    value = (int.from_bytes(nonce, "little") + 1) % (1 << (8 * NONCE_SIZE))
    return value.to_bytes(NONCE_SIZE, "little")


def _read_full(handle, size) -> bytes:
    """Exactly *size* bytes, or fewer only at the end."""
    data = handle.read(size)
    if not data or len(data) == size:
        return data or b""
    parts, got = [data], len(data)
    while got < size:
        data = handle.read(size - got)
        if not data:
            break
        parts.append(data)
        got += len(data)
    return b"".join(parts)


class EncryptingReader:
    """The encrypted form of a plaintext stream, produced as it is read.

    Holds one block. Every reader draws its own random nonce, so a retry has
    to start a new one rather than continue: the same nonce over a file that
    changed meanwhile would give away the difference between the two.

    *size* is what the plaintext is expected to measure, and *unchanged* is
    asked once it has all been read; a source that turns out otherwise fails
    the read instead of storing a mixture.
    """

    def __init__(self, key, handle, size=None, unchanged=None):
        require_vault()
        self._key = key
        self._handle = handle
        self._expected = None if size is None else int(size)
        self._unchanged = unchanged
        self._taken = 0
        self._nonce = os.urandom(NONCE_SIZE)
        self._buffer = bytearray(MAGIC + self._nonce)
        self._finished = False

    def _fill(self):
        block = _read_full(self._handle, BLOCK_DATA_SIZE)
        self._taken += len(block)
        if len(block) < BLOCK_DATA_SIZE:
            self._finished = True
        changed = self._expected is not None and (
            self._taken > self._expected
            or (self._finished and self._taken != self._expected))
        if self._finished and self._unchanged is not None:
            changed = changed or not self._unchanged()
        if changed:
            raise VaultDataError("the file changed while it was being read")
        if block:
            self._buffer += _nacl.crypto_secretbox(
                block, self._nonce, self._key)
            self._nonce = _next_nonce(self._nonce)

    def read(self, size=-1) -> bytes:
        everything = size is None or size < 0
        while not self._finished and (everything or len(self._buffer) < size):
            self._fill()
        cut = len(self._buffer) if everything else size
        out = bytes(self._buffer[:cut])
        del self._buffer[:cut]
        return out


class BodyDecryptor:
    """Turns a stored body back into plaintext, one whole block at a time.

    ``feed`` hands out only bytes that authenticated. The format has no end
    marker: a body cut exactly between two blocks still authenticates, which
    is why *size*, what the service says the object measures, is checked by
    ``finish``.
    """

    def __init__(self, key, size=None):
        require_vault()
        self._key = key
        self._expected = None if size is None else int(size)
        self._nonce = None
        self._buffer = bytearray()
        # Encrypted bytes taken so far: where an interrupted read resumes.
        self.fed = 0

    def expect(self, size):
        self._expected = int(size)

    def _open(self, block) -> bytes:
        try:
            out = _nacl.crypto_secretbox_open(block, self._nonce, self._key)
        except _NaclCryptoError as exc:
            raise VaultDataError(
                "a block does not authenticate: the data is damaged or cut "
                "short, or the password is wrong") from exc
        self._nonce = _next_nonce(self._nonce)
        return out

    def _take_header(self) -> bool:
        if self._nonce is not None:
            return True
        if bytes(self._buffer[:len(MAGIC)]) != MAGIC[:len(self._buffer)]:
            raise VaultDataError("this is not vault data")
        if len(self._buffer) < HEADER_SIZE:
            return False
        self._nonce = bytes(self._buffer[len(MAGIC):HEADER_SIZE])
        del self._buffer[:HEADER_SIZE]
        return True

    def feed(self, data) -> bytes:
        self.fed += len(data)
        self._buffer += data
        if not self._take_header():
            return b""
        out, at = [], 0
        while len(self._buffer) - at >= BLOCK_SIZE:
            out.append(self._open(bytes(self._buffer[at:at + BLOCK_SIZE])))
            at += BLOCK_SIZE
        del self._buffer[:at]
        return b"".join(out)

    def finish(self) -> bytes:
        """The last, short block; raises unless the body was all there."""
        if self._expected is not None and self.fed != self._expected:
            raise VaultTruncated(
                f"{self.fed} of {self._expected} bytes arrived")
        if self._nonce is None:
            raise VaultTruncated("the body ends inside its header")
        if not self._buffer:
            return b""
        if len(self._buffer) <= BLOCK_TAG_SIZE:
            raise VaultTruncated("the last block is cut short")
        rest = self._open(bytes(self._buffer))
        self._buffer.clear()
        return rest
