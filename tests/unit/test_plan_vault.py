"""The encrypted vault, against vectors and a store that speaks HTTP.

The vectors were written by rclone 1.60.1. The model tests run a real boto3
client over an in-memory bucket, so parameter names, multipart uploads and
ranged reads are the SDK's own. What needs PyNaCl is skipped without it.
"""

import base64
import io
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import types
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

import boto3
import botocore.awsrequest
from PyQt6.QtCore import QSettings
from PyQt6.QtWidgets import QDialog, QMessageBox

import core.vault as vault
from core.errors import ReadOnlyError, TransferCancelled
from core.vault import (
    BLOCK_DATA_SIZE, BLOCK_SIZE, HEADER_SIZE, NAMES_OFF, VaultCipher,
    VaultDataError, VaultNameError, VaultOptionError,
    VaultOptions, VaultTruncated, VaultUnavailable, decrypted_size,
    encrypted_size, normalize_password, vault_available,
)
from core.vault_check import (
    CONTENT_BAD, CONTENT_NONE, CONTENT_OK, DAMAGED, EMPTY, MISMATCH, OPEN,
    UNVERIFIED, judge, options_from_record, options_to_record,
)
from s3.vault import VAULT_CONTENT_TYPE, VaultEntry
from tests.support import (
    _ensure_qapp, _pump, _StubModel, make_main_window, make_model,
    patch_app_wide,
)
from ui.dialogs.history import OverwriteDialog
from ui.dialogs.vault import (
    VaultDialog, plan_download, plan_upload, unlock_vault,
)

needs_nacl = unittest.skipUnless(vault_available(), "PyNaCl is not installed")

PASSWORD = "correct horse"
FILES = {
    "empty": b"", "one": b"x", "hello.txt": b"hello vault",
    "папка/sub/naïve 日本.txt": b"nested",
    "a-v2020-01-02-030405-678.txt": b"v",
}
# (options, second password) -> stored path -> body, as rclone wrote them.
RCLONE_VECTORS = [
    (VaultOptions("standard", True, "base32"), "", {
        "369gqhdnuc357suo3fh6bmaqf8":
            "UkNMT05FAACf+lOE/4BWJkMRQV0XCFA0Cuf+DCmwtKQ=",
        "5j5ieunqvbhvp8o1qs4o8d0ric-v2020-01-02-030405-678":
            "UkNMT05FAAA6tpfmifZGiVjVqBdgPfnOVytElFYhFIVSgYgRREkPAgGCjRFf3OLX"
            "Hw==",
        "csqompq3f0md781c3ngsvbh2ko":
            "UkNMT05FAABpLl6vJzQjI9vymGTb5rDdo22xim1TaYRtebVNjIXghKBJFjIAxEE5"
            "D/B9BFxmmVmutWs=",
        "ji40dtd8a94uofk74oknhpp0f0":
            "UkNMT05FAAD81zT464vqDf7bNMYQtqKANJZSWsAlujEwW8W8kMbUiLiCERsSOFqp"
            "VQ==",
        "ln1ivp67o02r0jofs0bblvoths/264v5ogqlaopc7n65v5bu440fg/"
        "lpmbvki338fvlcv5ddoa3f2ganjcf1bed8ogavf6p3ahc2v91s20":
            "UkNMT05FAACwiifcvqAjVC4M8NgjdMisw3ZyaoZqWWvh12jr0Kav2mUMB0qnmKXK"
            "pbPmHg7W",
    }),
    (VaultOptions("standard", False, "base64"), "salt", {
        "Cu0ZeDPuKWiFI1MLSVGFBg":
            "UkNMT05FAABqy94GJBSInIR88KjagqMMS+N3J5f1Whc=",
        "ebvcTIFE1XKf_RC3T2VZRA":
            "UkNMT05FAACdXpDrqjJqL6Hpm+rcJ8GqJCxxphHu31z3o1ytz3Su0m9jNna8Qp1V"
            "4+2QbYisaQ091Kk=",
        "QG4YiF2hyw0OWN78o5JHZg-v2020-01-02-030405-678":
            "UkNMT05FAACMvy9BlRvLtoje9NEiGSXyEk7wC+O1bAEo5kl2XF0efwKo5kI+SgMC"
            "WQ==",
        "U0Jie8B5o9zbyJyjfqCm1Q":
            "UkNMT05FAAA2ZrBkJWtSyzxHMCmy+cJnIDbsVFY67b+P0lo7r3NUKK/ok1Ki9RIb"
            "uw==",
        "папка/sub/luL7v6ZtEyu78XTRTbg5LkCn78rB924HyqDvqkVJyZg":
            "UkNMT05FAACEeE4qOI+pFB209puRwkKvWAoZuiRXcPwXqSifiPgwnjM4+1na1Dks"
            "kyNzFhWS",
    }),
    (VaultOptions("off", True, "base32"), "salt", {
        "a-v2020-01-02-030405-678.txt.bin":
            "UkNMT05FAAD9iQRH8w4cPyov0ZjvYCwh9eZucfO6DqAe02Cv71XgLoc5K4janNzS"
            "KA==",
        "empty.bin": "UkNMT05FAACvxXCDWKZF4h5SufKV05vu844rin0uEtQ=",
        "hello.txt.bin":
            "UkNMT05FAADLggV5lVa/Tw8fgaVX+YNA5qKOv2By2ZAlmB5jNEqxuV78/aBicY0F"
            "o8Bu4zgweShZC5E=",
        "one.bin":
            "UkNMT05FAABV5j79v6zuswQUdUl+qH0pP6AvQuYaaHzPDZPaa7c1NbfjcRJsK+PF"
            "ZA==",
        "папка/sub/naïve 日本.txt.bin":
            "UkNMT05FAABAw9LdXlOGAhHfd/CUSA6bOYDn/XA0/pMPGEq4qaaUmJPNjeC7alHX"
            "7cOcQDZP",
    }),
]
SIZES = (0, 1, 65535, 65536, 65537, 200000)


def _pattern(size) -> bytes:
    return (bytes(range(251)) * (size // 251 + 1))[:size]


def _seal(cipher, data) -> bytes:
    return cipher.encrypting_reader(io.BytesIO(data), len(data)).read()


def _open(cipher, stored, step=7777, size=None) -> bytes:
    decryptor = cipher.decryptor(len(stored) if size is None else size)
    out = b"".join(decryptor.feed(stored[at:at + step])
                   for at in range(0, len(stored), step))
    return out + decryptor.finish()


class VaultSizeTests(unittest.TestCase):

    def test_sizes_go_both_ways(self):
        for size in (*SIZES, 10 * 1024 ** 3 + 5):
            with self.subTest(size=size):
                self.assertEqual(decrypted_size(encrypted_size(size)), size)
        self.assertEqual(encrypted_size(0), HEADER_SIZE)
        self.assertEqual(encrypted_size(BLOCK_DATA_SIZE),
                         HEADER_SIZE + BLOCK_SIZE)

    def test_impossible_sizes_are_refused(self):
        for size in (0, HEADER_SIZE - 1, HEADER_SIZE + 1, HEADER_SIZE + 16,
                     HEADER_SIZE + BLOCK_SIZE + 3):
            with self.subTest(size=size), self.assertRaises(VaultDataError):
                decrypted_size(size)


class VaultWithoutNaclTests(unittest.TestCase):
    """The library is optional, and its absence is said, not crashed on."""

    def test_the_refusal_names_what_to_install(self):
        with patch.object(vault, "_nacl", None):
            self.assertFalse(vault_available())
            with self.assertRaises(VaultUnavailable) as caught:
                VaultCipher("pw")
        self.assertIn("PyNaCl", str(caught.exception))
        self.assertIn("python3-nacl", str(caught.exception))


class VaultRecordTests(unittest.TestCase):

    def test_only_the_options_are_remembered(self):
        options = VaultOptions("standard", False, "base64")
        record = options_to_record("a/b/", options)
        self.assertEqual(set(record),
                         {"prefix", "names", "encrypt_dirs", "encoding"})
        self.assertEqual(options_from_record(record), ("a/b/", options))

    def test_an_unusable_record_is_the_defaults(self):
        for record in (None, [], {"names": "obfuscate", "encoding": "x"}):
            with self.subTest(record=record):
                self.assertEqual(options_from_record(record),
                                 ("", VaultOptions()))


@needs_nacl
class VaultFormatTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.cipher = VaultCipher(PASSWORD)

    def test_what_rclone_wrote_is_read(self):
        for options, password2, stored in RCLONE_VECTORS:
            cipher = VaultCipher(PASSWORD, password2, options)
            with self.subTest(options=options):
                self.assertEqual(
                    {cipher.decrypt_path(path):
                     _open(cipher, base64.b64decode(body))
                     for path, body in stored.items()}, FILES)

    def test_names_are_spelled_as_rclone_spells_them(self):
        for options, password2, stored in RCLONE_VECTORS:
            cipher = VaultCipher(PASSWORD, password2, options)
            with self.subTest(options=options):
                self.assertEqual({cipher.encrypt_path(name)
                                  for name in FILES}, set(stored))

    def test_every_size_survives_a_round_trip(self):
        for size in SIZES:
            with self.subTest(size=size):
                data = _pattern(size)
                stored = _seal(self.cipher, data)
                self.assertEqual(len(stored), encrypted_size(size))
                self.assertEqual(_open(self.cipher, stored), data)

    def test_reading_in_any_step_gives_the_same_stream(self):
        data = _pattern(200000)
        reader = self.cipher.encrypting_reader(io.BytesIO(data), len(data))
        stored = b"".join(iter(lambda: reader.read(50001), b""))
        self.assertEqual(_open(self.cipher, stored, step=1000), data)

    def test_two_encryptions_never_share_a_nonce(self):
        self.assertNotEqual(_seal(self.cipher, b"same")[8:32],
                            _seal(self.cipher, b"same")[8:32])

    def test_the_nonce_carries_into_the_next_byte(self):
        self.assertEqual(vault._next_nonce(b"\xff\xff" + bytes(22)),
                         b"\x00\x00\x01" + bytes(21))
        self.assertEqual(vault._next_nonce(b"\xff" * 24), bytes(24))

    def test_a_changed_bit_anywhere_is_refused(self):
        stored = _seal(self.cipher, _pattern(70000))
        for at in (0, 9, HEADER_SIZE, HEADER_SIZE + 500,
                   HEADER_SIZE + BLOCK_SIZE + 2, len(stored) - 1):
            with self.subTest(at=at), self.assertRaises(VaultDataError):
                broken = bytearray(stored)
                broken[at] ^= 1
                _open(self.cipher, bytes(broken))

    def test_blocks_cannot_change_places(self):
        stored = _seal(self.cipher, _pattern(2 * BLOCK_DATA_SIZE))
        first = stored[HEADER_SIZE:HEADER_SIZE + BLOCK_SIZE]
        second = stored[HEADER_SIZE + BLOCK_SIZE:]
        with self.assertRaises(VaultDataError):
            _open(self.cipher, stored[:HEADER_SIZE] + second + first)

    def test_truncation_is_refused(self):
        stored = _seal(self.cipher, _pattern(2 * BLOCK_DATA_SIZE))
        # The second cut falls exactly between two blocks, where every block
        # that did arrive authenticates: only the size gives it away.
        for cut in (10, HEADER_SIZE + BLOCK_SIZE, HEADER_SIZE + 5,
                    len(stored) - 1):
            with self.subTest(cut=cut), self.assertRaises(VaultDataError):
                _open(self.cipher, stored[:cut], size=len(stored))
        with self.assertRaises(VaultTruncated):
            _open(self.cipher, stored[:HEADER_SIZE + BLOCK_SIZE],
                  size=len(stored))

    def test_another_password_opens_nothing(self):
        stored = _seal(self.cipher, b"secret")
        for other in (VaultCipher("wrong"), VaultCipher(PASSWORD, "salt")):
            with self.assertRaises(VaultDataError):
                _open(other, stored)
            with self.assertRaises(VaultNameError):
                other.decrypt_path(self.cipher.encrypt_path("a name.txt"))

    def test_a_source_that_changes_while_read_is_refused(self):
        for size in (5, 100, 70000):
            with self.subTest(size=size), self.assertRaises(VaultDataError):
                self.cipher.encrypting_reader(
                    io.BytesIO(_pattern(50)), size).read()
        with self.assertRaises(VaultDataError):
            self.cipher.encrypting_reader(
                io.BytesIO(b"abc"), 3, unchanged=lambda: False).read()

    def test_unsupported_options_are_refused_by_name(self):
        for options in (VaultOptions("obfuscate"),
                        VaultOptions(encoding="base32768")):
            with self.subTest(options=options), self.assertRaises(
                    VaultOptionError) as caught:
                VaultCipher("pw", "", options)
            self.assertIn("not supported", str(caught.exception))

    def test_names_that_are_not_names(self):
        for stored in ("plain.txt", "zzzz", "UPPER=", "0" * 26,
                       self.cipher.encrypt_path("x") + "0"):
            with self.subTest(stored=stored), self.assertRaises(
                    VaultNameError):
                self.cipher.decrypt_file_name(stored)
        smuggled = self.cipher._seal_segment("../../etc/passwd")
        with self.assertRaises(VaultNameError):
            self.cipher.decrypt_file_name(smuggled)
        for name in ("x" * 2048, "bad\udcff"):
            with self.assertRaises(VaultNameError):
                self.cipher.encrypt_file_name(name)

    def test_the_longest_name_round_trips(self):
        name = "n" * 2047
        self.assertEqual(self.cipher.decrypt_file_name(
            self.cipher.encrypt_file_name(name)), name)

    def test_the_keys_do_not_show(self):
        text = repr(self.cipher) + str(vars(self.cipher)["options"])
        self.assertNotIn(PASSWORD, text)
        self.assertNotIn(self.cipher._data_key.hex(), text)
        self.assertNotIn(PASSWORD, str(vars(self.cipher)))
        with self.assertRaises(TypeError):
            self.cipher.__reduce__()


@needs_nacl
@unittest.skipUnless(shutil.which("rclone"), "rclone is not installed")
class RcloneInteropTests(unittest.TestCase):
    """Against the rclone that is installed, over a local folder."""

    NAMES = ("plain.txt", "файл – имя.txt", "日本語/папка/x.bin", "a/b/c/d",
             "x" * 139 + ".dat", ".hidden", "v-v2020-01-02-030405-678.txt",
             "v-v2020-01-02-030405-678.tar.gz", "sixteen-bytes-ab")

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="s3duck-vault-")
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)

    def _rclone(self, *args, env=None):
        done = subprocess.run(
            ["rclone", *args], capture_output=True, text=True, timeout=120,
            env=dict(os.environ, RCLONE_CONFIG=os.devnull, **(env or {})))
        self.assertEqual(done.returncode, 0, done.stderr)
        return done.stdout.strip()

    @staticmethod
    def _read_tree(root) -> dict:
        out = {}
        for folder, _dirs, names in os.walk(root):
            for name in names:
                path = os.path.join(folder, name)
                with open(path, "rb") as handle:
                    out[os.path.relpath(path, root)] = handle.read()
        return out

    @staticmethod
    def _write_tree(root, files):
        for name, data in files.items():
            path = os.path.join(root, name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as handle:
                handle.write(data)

    def test_both_ways(self):
        files = {f"size-{size}": _pattern(size) for size in SIZES}
        files.update({name: name.encode() for name in self.NAMES})
        plain = os.path.join(self.root, "plain")
        self._write_tree(plain, files)
        secret = self._rclone("obscure", "pässword 1")
        salt = self._rclone("obscure", "sält")
        cases = [(VaultOptions(names, dirs, encoding), password2)
                 for names, dirs, encoding in (
                     ("standard", True, "base32"),
                     ("standard", False, "base32"),
                     ("standard", True, "base64"),
                     ("standard", False, "base64"),
                     ("off", True, "base32"))
                 for password2 in ("", "sält")]
        for number, (options, password2) in enumerate(cases):
            with self.subTest(options=options, password2=bool(password2)):
                base = os.path.join(self.root, str(number))
                theirs, ours = base + "/theirs", base + "/ours"
                env = {
                    "RCLONE_CONFIG_V_TYPE": "crypt",
                    "RCLONE_CONFIG_V_REMOTE": theirs,
                    "RCLONE_CONFIG_V_PASSWORD": secret,
                    "RCLONE_CONFIG_V_FILENAME_ENCRYPTION": options.names,
                    "RCLONE_CONFIG_V_DIRECTORY_NAME_ENCRYPTION":
                        str(options.encrypt_dirs).lower(),
                    "RCLONE_CONFIG_V_FILENAME_ENCODING": options.encoding,
                }
                if password2:
                    env["RCLONE_CONFIG_V_PASSWORD2"] = salt
                cipher = VaultCipher("pässword 1", password2, options)
                self._rclone("copy", plain, "V:", env=env)
                self.assertEqual(
                    {cipher.decrypt_path(path): _open(cipher, body)
                     for path, body in self._read_tree(theirs).items()},
                    files)
                self._write_tree(ours, {
                    cipher.encrypt_path(name): _seal(cipher, data)
                    for name, data in files.items()})
                env["RCLONE_CONFIG_V_REMOTE"] = ours
                self._rclone("copy", "V:", base + "/back", env=env)
                self.assertEqual(self._read_tree(base + "/back"), files)


@needs_nacl
class VaultVerdictTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.right = VaultCipher(PASSWORD)
        cls.names = [cls.right.encrypt_path(n) for n in
                     ("a.txt", "docs/b.txt", "docs/deep/c.txt")]

    def _with(self, **changes):
        return self.right.with_options(VaultOptions()._replace(**changes))

    def test_nothing_there_is_a_new_vault(self):
        self.assertEqual(judge(self.right, [], CONTENT_NONE).state, EMPTY)

    def test_the_right_password(self):
        self.assertEqual(judge(self.right, self.names, CONTENT_OK).state, OPEN)
        # Names alone are proof enough: empty files have no body to try.
        self.assertEqual(judge(self.right, self.names, CONTENT_NONE).state,
                         OPEN)

    def test_strangers_are_counted_not_fatal(self):
        verdict = judge(self.right, [*self.names, "readme.md", "x/y.txt"],
                        CONTENT_OK)
        self.assertEqual((verdict.state, verdict.foreign), (OPEN, 2))

    def test_the_wrong_password_blocks(self):
        verdict = judge(VaultCipher("nope"), self.names, CONTENT_BAD)
        self.assertEqual(verdict.state, MISMATCH)
        self.assertFalse(verdict.writable or verdict.browsable)

    def test_wrong_options_are_named(self):
        for changes in ({"encoding": "base64"}, {"encrypt_dirs": False},
                        {"names": NAMES_OFF}):
            with self.subTest(changes=changes):
                verdict = judge(self._with(**changes), self.names, CONTENT_OK)
                self.assertEqual(verdict.state, MISMATCH)
                self.assertIn("password is right", verdict.message)
                self.assertIn("base32, folder names encrypted",
                              verdict.message)

    def test_plain_folder_names_under_the_encrypted_option(self):
        names = [self._with(encrypt_dirs=False).encrypt_path("docs/b.txt")]
        verdict = judge(self.right, names, CONTENT_OK)
        self.assertEqual(verdict.state, MISMATCH)
        self.assertIn("folder names not encrypted", verdict.message)

    def test_a_foreign_folder_is_not_a_contradiction(self):
        verdict = judge(self.right,
                        [self.right.encrypt_path("a.txt"), "docs/b.txt"],
                        CONTENT_OK)
        self.assertEqual(verdict.state, OPEN)

    def test_good_names_over_bad_content_block_writing_only(self):
        verdict = judge(self.right, self.names, CONTENT_BAD)
        self.assertEqual(verdict.state, DAMAGED)
        self.assertTrue(verdict.browsable)
        self.assertFalse(verdict.writable)

    def test_plain_names_prove_nothing(self):
        off = self._with(names=NAMES_OFF)
        self.assertEqual(judge(off, ["a.txt.bin"], CONTENT_NONE).state,
                         UNVERIFIED)
        self.assertEqual(judge(off, ["a.txt.bin"], CONTENT_BAD).state,
                         MISMATCH)
        self.assertEqual(judge(off, ["a.txt.bin"], CONTENT_OK).state, OPEN)


class _Raw(io.BytesIO):
    """An HTTP body; *limit* cuts the connection short after so many bytes."""

    def __init__(self, data, limit=None):
        super().__init__(data if limit is None else data[:limit])

    def stream(self, *_a, **_kw):
        yield self.read()

    def release_conn(self):
        pass


class _MemoryS3:
    """A bucket behind boto3's own HTTP layer, answering before the socket."""

    def __init__(self):
        self.objects = {}
        self.headers = {}
        self.requests = []
        self.uploads = {}
        self.cuts = []          # how much of each next GET body arrives
        self.lock = threading.RLock()

    def client(self):
        client = boto3.client(
            "s3", region_name="us-east-1", aws_access_key_id="AK",
            aws_secret_access_key="SK", endpoint_url="http://store.test",
            config=boto3.session.Config(
                s3={"addressing_style": "path"},
                retries={"max_attempts": 0}))
        client.meta.events.register("before-send.s3", self._answer)
        return client

    def ops(self, method) -> list:
        return [entry for entry in self.requests if entry[0] == method]

    @staticmethod
    def _body(request) -> bytes:
        body = request.body
        if hasattr(body, "read"):
            body = body.read()
        body = bytes(body or b"")
        if "chunked" in str(request.headers.get("Content-Encoding") or ""):
            out, at = b"", 0
            while True:
                end = body.index(b"\r\n", at)
                size = int(body[at:end], 16)
                if not size:
                    return out
                out += body[end + 2:end + 2 + size]
                at = end + 4 + size
        return body

    def _answer(self, request, **_kw):
        with self.lock:
            status, headers, raw = self._handle(request)
        return botocore.awsrequest.AWSResponse(
            request.url, status, headers, raw)

    def _handle(self, request):
        parts = urlsplit(request.url)
        query = {k: v[0] for k, v in parse_qs(
            parts.query, keep_blank_values=True).items()}
        key = unquote(parts.path).split("/", 2)[2:]
        key = key[0] if key else ""
        headers = {k: (v.decode() if isinstance(v, bytes) else str(v))
                   for k, v in request.headers.items()}
        self.requests.append((request.method, key, query, headers))
        if request.method == "GET" and key:
            return self._get(key, headers)
        if request.method == "GET":
            return 200, {}, _Raw(self._list(query))
        body = self._body(request)
        if request.method == "PUT":
            if "partNumber" in query:
                self.uploads[query["uploadId"]][1][
                    int(query["partNumber"])] = body
            else:
                self._put(key, body, headers)
            return 200, {"ETag": '"part"'}, _Raw(b"")
        if request.method == "POST" and "uploads" in query:
            upload = f"u{len(self.uploads)}"
            self.uploads[upload] = (headers, {})
            return 200, {}, _Raw(
                f"<R><UploadId>{upload}</UploadId></R>".encode())
        if request.method == "POST" and "uploadId" in query:
            sent, pieces = self.uploads.pop(query["uploadId"])
            self._put(key, b"".join(pieces[n] for n in sorted(pieces)), sent)
            return 200, {}, _Raw(b"<R><ETag>e</ETag></R>")
        if request.method == "POST" and "delete" in query:
            for gone in re.findall(rb"<Key>(.*?)</Key>", body):
                self.objects.pop(gone.decode(), None)
            return 200, {}, _Raw(b"<DeleteResult></DeleteResult>")
        if request.method == "DELETE":
            self.uploads.pop(query.get("uploadId"), None)
            if "uploadId" not in query:
                self.objects.pop(key, None)
            return 204, {}, _Raw(b"")
        raise AssertionError((request.method, request.url))

    def _put(self, key, body, headers):
        self.objects[key] = body
        self.headers[key] = {k.lower(): v for k, v in headers.items()}

    def _get(self, key, headers):
        if key not in self.objects:
            return 404, {}, _Raw(b"<Error><Code>NoSuchKey</Code></Error>")
        data, status = self.objects[key], 200
        out = {"ETag": '"tag"',
               "Last-Modified": "Wed, 01 Jan 2020 00:00:00 GMT"}
        wanted = headers.get("Range")
        if wanted:
            first, last = wanted.split("=")[1].split("-")
            end = min(int(last) + 1 if last else len(data), len(data))
            out["Content-Range"] = f"bytes {first}-{end - 1}/{len(data)}"
            data, status = data[int(first):end], 206
        out["Content-Length"] = str(len(data))
        return status, out, _Raw(data, self.cuts.pop(0) if self.cuts else None)

    def _list(self, query) -> bytes:
        prefix, split = query.get("prefix", ""), query.get("delimiter")
        rows, folders = [], []
        for key in sorted(self.objects):
            if not key.startswith(prefix):
                continue
            rest = key[len(prefix):]
            if split and split in rest:
                folder = prefix + rest.split(split)[0] + split
                if folder not in folders:
                    folders.append(folder)
                continue
            rows.append(
                f"<Contents><Key>{escape(key)}</Key>"
                f"<Size>{len(self.objects[key])}</Size><LastModified>"
                "2020-01-01T00:00:00Z</LastModified></Contents>")
        rows = rows[:int(query.get("max-keys", 1000))]
        return ("<ListBucketResult><IsTruncated>false</IsTruncated>"
                f"<KeyCount>{len(rows)}</KeyCount>" + "".join(rows)
                + "".join(f"<CommonPrefixes><Prefix>{escape(f)}</Prefix>"
                          "</CommonPrefixes>" for f in folders)
                + "</ListBucketResult>").encode()


class _VaultCase(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.cipher = VaultCipher(PASSWORD)

    def setUp(self):
        self.store = _MemoryS3()
        self.model = make_model(bucket="bkt",
                                endpoint_url="http://store.test")
        self.model._client = self.store.client()
        # Clones share the client as long as nothing asks for another.
        self.dir = tempfile.mkdtemp(prefix="s3duck-vault-")
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)

    def _file(self, name, data) -> str:
        path = os.path.join(self.dir, "src", name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(data)
        return path

    def _stored(self, name, data, cipher=None):
        cipher = cipher or self.cipher
        key = "v/" + cipher.encrypt_path(name)
        self.store.objects[key] = _seal(cipher, data)
        return key

    def _out(self, *parts) -> str:
        return os.path.join(self.dir, "out", *parts)

    def _leftovers(self) -> list:
        return [name for _d, _s, names in os.walk(self._out())
                for name in names if name.startswith(".vault-")]


@needs_nacl
class VaultTransferTests(_VaultCase):

    def _upload(self, name, data, **kw):
        path = self._file(name, data)
        key = self.model.vault_key(self.cipher, "v/", name)
        self.model.vault_upload_file(self.cipher, path, key, **kw)
        return key

    def test_a_small_upload_says_nothing_about_the_file(self):
        self.model.set_upload_options(storage_class="STANDARD_IA",
                                      sse="AES256")
        key = self._upload("holiday.jpg", b"pixels")
        self.assertEqual(_open(self.cipher, self.store.objects[key]),
                         b"pixels")
        sent = self.store.headers[key]
        self.assertEqual(sent["content-type"], VAULT_CONTENT_TYPE)
        self.assertEqual(sent["x-amz-storage-class"], "STANDARD_IA")
        self.assertEqual(sent["x-amz-server-side-encryption"], "AES256")
        self.assertNotIn("holiday", str(self.store.requests))

    def test_a_large_upload_goes_in_parts(self):
        self.model.set_multipart_sizes(chunksize_mb=5, threshold_mb=5)
        data = _pattern(12 * 1024 * 1024 + 77)
        seen = []
        key = self._upload("big.bin", data,
                           progress_cb=lambda *a: seen.append(a[1]))
        self.assertEqual(
            len([r for r in self.store.ops("PUT") if "partNumber" in r[2]]), 3)
        self.assertEqual(_open(self.cipher, self.store.objects[key],
                               step=1 << 20), data)
        self.assertEqual(seen[-1], encrypted_size(len(data)))

    def test_memory_is_bounded_at_a_large_part_size(self):
        self.model.set_multipart_sizes(chunksize_mb=512, threshold_mb=5000)
        config = self.model._vault_upload_config(10 ** 9)
        self.assertEqual(config.max_in_memory_upload_chunks, 1)
        self.assertLessEqual(config.multipart_threshold, 512 * 1024 * 1024)
        self.assertIsNot(config, self.model.transfer_cfg_upload)

    def test_a_cancelled_upload_leaves_nothing(self):
        self.model.set_multipart_sizes(chunksize_mb=5, threshold_mb=5)
        cancel = threading.Event()
        with self.assertRaises(TransferCancelled):
            self._upload("big.bin", _pattern(12 * 1024 * 1024),
                         cancel_event=cancel,
                         progress_cb=lambda *_a: cancel.set())
        self.assertEqual((self.store.objects, self.store.uploads), ({}, {}))

    def test_a_read_only_profile_writes_nothing(self):
        self.model.read_only = True
        with self.assertRaises(ReadOnlyError):
            self._upload("a", b"x")
        with self.assertRaises(ReadOnlyError):
            self.model.vault_make_folder(self.cipher, "v/", "new")
        self.assertEqual(self.store.requests, [])

    def test_uploads_and_downloads_pass_the_rate_limiter(self):
        charged = []
        self.model.rate_limiter = types.SimpleNamespace(
            consume=charged.append)
        key = self._upload("a", b"12345")
        self.assertEqual(sum(charged), encrypted_size(5))
        self.model.vault_download_file(self.cipher, key, self._out("a"))
        self.assertEqual(sum(charged), 2 * encrypted_size(5))

    def test_a_key_over_the_limit_is_refused_here(self):
        with self.assertRaises(VaultNameError):
            self.model.vault_key(self.cipher, "v/", "n" * 900)

    def test_every_size_comes_back(self):
        for size in SIZES:
            with self.subTest(size=size):
                key = self._stored(f"f{size}", _pattern(size))
                out = self._out(f"f{size}")
                self.model.vault_download_file(self.cipher, key, out)
                with open(out, "rb") as handle:
                    self.assertEqual(handle.read(), _pattern(size))
        self.assertEqual(self._leftovers(), [])

    def test_a_broken_connection_resumes_where_it_stopped(self):
        key = self._stored("f", _pattern(200000))
        self.store.cuts = [70000, 10, None]
        self.model.vault_download_file(self.cipher, key, self._out("f"))
        with open(self._out("f"), "rb") as handle:
            self.assertEqual(handle.read(), _pattern(200000))
        later = [r[3] for r in self.store.ops("GET")][1:]
        self.assertEqual([h.get("Range") for h in later],
                         ["bytes=70000-", "bytes=70010-"])
        self.assertEqual({h.get("If-Match") for h in later}, {'"tag"'})

    def test_damage_leaves_the_old_file_and_no_partial(self):
        key = self._stored("f", _pattern(200000))
        broken = bytearray(self.store.objects[key])
        broken[-1] ^= 1
        self.store.objects[key] = bytes(broken)
        os.makedirs(self._out())
        with open(self._out("f"), "wb") as handle:
            handle.write(b"old")
        with self.assertRaises(VaultDataError):
            self.model.vault_download_file(self.cipher, key, self._out("f"))
        with open(self._out("f"), "rb") as handle:
            self.assertEqual(handle.read(), b"old")
        self.assertEqual(self._leftovers(), [])

    def test_a_link_at_the_destination_is_not_followed(self):
        key = self._stored("f", b"x")
        os.makedirs(self._out())
        os.symlink("/etc", self._out("sub"))
        with self.assertRaises(ValueError):
            self.model.vault_download_file(
                self.cipher, key, self._out("sub", "f"),
                local_root=self._out())

    def test_one_bad_file_does_not_stop_the_others(self):
        good = self._stored("good", b"1")
        bad = self._stored("bad", b"2")
        self.store.objects[bad] = b"RCLONE\0\0" + bytes(60)
        seen = []
        outcome = self.model.vault_download_many(
            self.cipher, [(good, self._out("good"), "good", 1),
                          (bad, self._out("bad"), "bad", 1)], self._out(),
            progress_cb=lambda *a: seen.append(a))
        self.assertEqual(outcome.done, 1)
        self.assertEqual([name for name, _exc in outcome.failed], ["bad"])
        self.assertEqual(max(s[0] for s in seen), seen[0][1])


@needs_nacl
class VaultBrowseTests(_VaultCase):

    def test_a_listing_shows_what_it_cannot_decrypt(self):
        self._stored("b.txt", b"12345")
        self._stored("docs/c.txt", b"1")
        self.store.objects["v/readme.md"] = b"plain"
        self.store.objects["v/other/x"] = b"plain"
        self.store.objects["v/" + self.cipher.encrypt_path("short")] = b"RCL"
        self.store.objects["v/"] = b""
        rows = {(e.name, e.is_dir, bool(e.problem))
                for e in self.model.vault_list(self.cipher, "v/")}
        self.assertEqual(rows, {
            ("docs", True, False), ("other", True, True),
            ("b.txt", False, False), ("readme.md", False, True),
            ("short", False, True)})
        sizes = {e.name: e.size
                 for e in self.model.vault_list(self.cipher, "v/")}
        self.assertEqual(sizes["b.txt"], 5)

    def test_a_walk_counts_everything(self):
        self._stored("docs/a", b"1")
        self._stored("docs/deep/b", b"22")
        folder = "v/" + self.cipher.encrypt_path("docs/")
        self.store.objects[folder + "stranger"] = b"?"
        tree = self.model.vault_walk(self.cipher, folder)
        self.assertEqual({(rel, size) for rel, _k, size in tree.files},
                         {("a", 1), ("deep/b", 2)})
        self.assertEqual(len(tree.keys), 3)
        self.assertEqual([k for k, _why in tree.unreadable],
                         [folder + "stranger"])

    def _unlock(self, password=PASSWORD, password2="", options=VaultOptions()):
        return unlock_vault(self.model, "v/", password, password2, options)

    def test_unlocking(self):
        self.assertEqual(self._unlock().verdict.state, EMPTY)
        self._stored("a.txt", b"hello")
        self.assertEqual(self._unlock().verdict.state, OPEN)
        self.assertEqual(self._unlock("wrong").verdict.state, MISMATCH)
        self.assertEqual(self._unlock(password2="x").verdict.state, MISMATCH)

    def test_the_vault_next_door_is_not_evidence(self):
        self.store.objects["v2/file"] = b"x" * 100
        self.assertEqual(self._unlock().verdict.state, EMPTY)

    def test_an_accented_password_is_tried_both_ways(self):
        decomposed = "cafe\u0301"
        self.assertNotEqual(normalize_password(decomposed), decomposed)
        for stored_under in (decomposed, "caf\u00e9"):
            with self.subTest(stored_under=ascii(stored_under)):
                self.store.objects.clear()
                self._stored("a", b"x", VaultCipher(stored_under))
                self.assertEqual(self._unlock(decomposed).verdict.state, OPEN)

    def test_a_hostile_name_stays_inside_the_folder(self):
        """With name encryption off, whoever writes the bucket names files."""
        entries = [VaultEntry(name, "v/k", False, 1) for name in
                   ("../../escape", "/etc/passwd", "..", ".", "fine.txt")]
        plan = plan_download(self.model, self.cipher, entries, self._out())
        self.assertEqual([(i[1], i[2]) for i in plan.items],
                         [(self._out("fine.txt"), "fine.txt")])
        self.assertEqual({name for name, _why in plan.failed},
                         {"../../escape", "/etc/passwd", "..", "."})

    def test_two_objects_of_one_name_are_reported(self):
        entries = [VaultEntry("a", "v/1", False, 1),
                   VaultEntry("a", "v/2", False, 1)]
        plan = plan_download(self.model, self.cipher, entries, self._out())
        self.assertEqual([i[0] for i in plan.items], ["v/1"])
        self.assertEqual(plan.failed[0][0], "a")

    def test_the_trash_beside_a_root_vault_is_no_evidence(self):
        for name in ("a.txt", "b.txt"):
            self.store.objects[self.cipher.encrypt_path(name)] = _seal(
                self.cipher, b"x")
        self.store.objects[".trash/" + self.cipher.encrypt_path("c")] = _seal(
            self.cipher, b"x")
        self.assertEqual(len(self.model.vault_sample("")), 2)
        self.assertEqual(self.model.vault_probe(self.cipher, "").state, OPEN)

    def test_a_page_full_of_trash_is_not_an_empty_vault(self):
        calls = []

        def _list(**kw):
            calls.append(kw)
            if "StartAfter" in kw:
                return {"Contents": [{"Key": "real", "Size": 1}]}
            return {"Contents": [{"Key": ".trash/x", "Size": 1}],
                    "IsTruncated": True}

        self.model._client = types.SimpleNamespace(list_objects_v2=_list)
        self.assertEqual(self.model.vault_sample(""), [("real", 1)])
        self.assertEqual(calls[1]["StartAfter"], ".trash0")

    def test_a_name_that_is_not_utf8_fails_alone(self):
        plain = VaultCipher(PASSWORD).with_options(
            VaultOptions(names=NAMES_OFF))
        with self.assertRaises(VaultNameError):
            self.model.vault_key(plain, "v/", "bad\udcff.txt")

    def test_empty_folders_inside_a_tree_are_planned(self):
        self._file("d/ok.txt", b"1")
        root = os.path.join(self.dir, "src", "d")
        os.makedirs(os.path.join(root, "empty", "sub"))
        os.makedirs(os.path.join(root, "other"))
        plan = plan_upload(self.model, self.cipher, "v/", [root])
        self.assertEqual(plan.folders, ["d/empty/sub", "d/other"])

    def test_an_upload_plan(self):
        self._stored("album/one.jpg", b"old")
        self._file("album/one.jpg", b"1")
        self._file("album/sub/two.jpg", b"22")
        os.makedirs(os.path.join(self.dir, "src", "hollow"))
        plan = plan_upload(self.model, self.cipher, "v/", [
            os.path.join(self.dir, "src", name)
            for name in ("album", "hollow", "missing")])
        self.assertEqual({(i[2], i[3]) for i in plan.items},
                         {("album/one.jpg", 1), ("album/sub/two.jpg", 2)})
        self.assertEqual(plan.existing,
                         {"v/" + self.cipher.encrypt_path("album/one.jpg")})
        self.assertEqual(plan.folders, ["hollow"])
        self.assertEqual([name for name, _exc in plan.failed], ["missing"])


@needs_nacl
class VaultDialogTests(_VaultCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.app = _ensure_qapp()

    def _dialog(self, **kw):
        self.logged = []
        dlg = VaultDialog(None, self.model, "v/", log_fn=self.logged.append,
                          **kw)
        self.addCleanup(dlg.close)
        return dlg

    def _settle(self, dlg):
        self.assertTrue(_pump(self.app, lambda: not dlg.busy(), 20))

    def _unlock(self, dlg, password=PASSWORD):
        dlg._password.setText(password)
        dlg.unlock()
        self._settle(dlg)

    def _create(self, dlg):
        self._unlock(dlg)
        dlg._repeat.setText(PASSWORD)
        dlg._understood.setChecked(True)
        dlg.unlock()
        self._settle(dlg)

    def _names(self, dlg):
        return [dlg._tree.topLevelItem(i).text(0)
                for i in range(dlg._tree.topLevelItemCount())]

    def test_a_new_vault_asks_twice_and_warns(self):
        dlg = self._dialog()
        self._unlock(dlg)
        self.assertIsNone(dlg.session)
        self.assertFalse(dlg._new_box.isHidden())
        self.assertEqual(dlg._btn_unlock.text(), "Create vault")
        dlg._repeat.setText("something else")
        dlg._understood.setChecked(True)
        dlg.unlock()
        self.assertIn("do not match", dlg._status.text())
        dlg._repeat.setText(PASSWORD)
        dlg._understood.setChecked(False)
        dlg.unlock()
        self.assertIsNone(dlg.session)
        dlg._understood.setChecked(True)
        dlg.unlock()
        self._settle(dlg)
        self.assertIsNotNone(dlg.session)
        self.assertTrue(dlg.writable())
        self.assertEqual(dlg._password.text() + dlg._repeat.text(), "")

    def test_locking_keeps_where_the_vault_is_but_not_its_keys(self):
        dlg = self._dialog()
        self._create(dlg)
        dlg.lock()
        self.assertIsNone(dlg.session)
        self.assertEqual(dlg.place, ("v/", VaultOptions()))

    def test_a_write_that_fails_half_way_reads_the_folder_again(self):
        dlg = self._dialog()
        self._create(dlg)

        def _fail(*_args):
            raise RuntimeError("half done")

        with patch.object(dlg, "refresh") as refresh:
            dlg._start("Deleting…", _fail, lambda _r: None, writes=True)
            self._settle(dlg)
            self.assertIn("half done", refresh.call_args[0][0])

    def test_editing_the_password_starts_the_confirmation_over(self):
        dlg = self._dialog()
        self._unlock(dlg)
        dlg._password.textEdited.emit("x")
        self.assertTrue(dlg._new_box.isHidden())
        self.assertFalse(dlg._confirming)

    def test_the_wrong_password_never_gets_in(self):
        self._stored("a.txt", b"hello")
        dlg = self._dialog()
        self._unlock(dlg, "wrong")
        self.assertIsNone(dlg.session)
        self.assertIn("wrong", dlg._status.text())
        self.assertFalse(dlg.writable())
        dlg.upload([self._file("b", b"x")])
        self.assertFalse(self.store.ops("PUT"))

    def test_upload_browse_download_delete(self):
        dlg = self._dialog()
        self._create(dlg)
        self._file("album/secret name.jpg", b"pixels")
        dlg.upload([os.path.join(self.dir, "src", "album")])
        self.assertTrue(_pump(self.app, lambda: self._names(dlg) == ["album/"]
                              and not dlg.busy(), 20))
        self.assertEqual(dlg.touched, {"v/"})
        self.assertNotIn("secret name", "".join(self.store.objects))

        dlg._activated(dlg._tree.topLevelItem(0))
        self._settle(dlg)
        self.assertEqual(self._names(dlg), ["secret name.jpg"])
        dlg._go_up()
        self._settle(dlg)

        os.makedirs(self._out())
        dlg._tree.topLevelItem(0).setSelected(True)
        dlg.download(dlg._selected(), self._out())
        wanted = self._out("album", "secret name.jpg")
        self.assertTrue(_pump(self.app, lambda: os.path.exists(wanted)
                              and not dlg.busy(), 20))
        with open(wanted, "rb") as handle:
            self.assertEqual(handle.read(), b"pixels")

        with patch_app_wide("QMessageBox") as box:
            box.StandardButton = QMessageBox.StandardButton
            box.question.return_value = QMessageBox.StandardButton.No
            dlg.delete(dlg._entries)
            self.assertTrue(_pump(self.app, lambda: box.question.called
                                  and not dlg.busy(), 20))
            text = box.question.call_args[0][2]
            self.assertIn("1 folder(s)", text)
            self.assertIn("1 object(s)", text)
            self.assertEqual(len(self.store.objects), 1)
            box.question.return_value = QMessageBox.StandardButton.Yes
            dlg.delete(dlg._entries)
            self.assertTrue(_pump(self.app, lambda: not self.store.objects
                                  and not dlg.busy(), 20))
        self.assertNotIn("secret name", "\n".join(self.logged))
        self.assertNotIn(PASSWORD, "\n".join(self.logged))

    def test_existing_files_are_asked_about(self):
        self._stored("a", b"old")
        self._stored("b", b"old")
        dlg = self._dialog()
        self._unlock(dlg)
        self._file("a", b"new")
        before = dict(self.store.objects)
        with patch.object(OverwriteDialog, "exec", lambda _self: 0):
            dlg.upload([self._file("a", b"new")])
            self._settle(dlg)
        self.assertEqual(self.store.objects, before)
        with patch.object(OverwriteDialog, "exec",
                          lambda box: box._pick(OverwriteDialog.OVERWRITE)):
            dlg.upload([self._file("a", b"new")])
            key = "v/" + self.cipher.encrypt_path("a")
            self.assertTrue(_pump(self.app, lambda: self.store.objects[key]
                                  != before[key] and not dlg.busy(), 20))
        self.assertEqual(_open(self.cipher, self.store.objects[key]), b"new")

    def test_an_unreadable_row_is_shown_and_cannot_be_picked(self):
        self._stored("a", b"x")
        self.store.objects["v/readme.md"] = b"plain"
        dlg = self._dialog()
        self._unlock(dlg)
        self.assertEqual(len(self._names(dlg)), 2)
        self.assertIn("cannot be decrypted", self._names(dlg)[1])
        dlg._tree.selectAll()
        self.assertEqual([e.name for e in dlg._selected()], ["a"])

    def test_a_read_only_profile_can_look_only(self):
        self._stored("a", b"x")
        dlg = self._dialog(read_only=True)
        self._unlock(dlg)
        dlg._tree.topLevelItem(0).setSelected(True)
        self.assertFalse(dlg._btn_files.isEnabled())
        self.assertFalse(dlg._btn_delete.isEnabled())
        self.assertTrue(dlg._btn_download.isEnabled())

    def test_locking_forgets(self):
        self._stored("a", b"x")
        dlg = self._dialog()
        self._unlock(dlg)
        dlg.lock()
        self.assertIsNone(dlg.session)
        self.assertEqual(self._names(dlg), [])
        self.assertEqual(dlg._pages.currentIndex(), 0)

    def test_a_folder_that_cannot_be_listed_shows_no_old_rows(self):
        self._stored("docs/a", b"x")
        dlg = self._dialog()
        self._unlock(dlg)
        with patch.object(type(self.model), "vault_list",
                          side_effect=RuntimeError("denied")):
            dlg._activated(dlg._tree.topLevelItem(0))
            self._settle(dlg)
        self.assertEqual(self._names(dlg), [])
        self.assertIn("denied", dlg._status.text())


class VaultWindowTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.app = _ensure_qapp()

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="s3duck-vault-")
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.settings = QSettings(os.path.join(self.tmp, "s.ini"),
                                  QSettings.Format.IniFormat)
        with patch("main_window.DataModel", _StubModel):
            self.win = make_main_window(self.tmp, self.settings, bucket="bkt")
        self.addCleanup(self.win.close)
        self.win.data_model.bucket = "bkt"

    def test_the_tools_menu_opens_it(self):
        self.assertEqual(self.win.actVault.text(), "Encrypted vault…")
        with patch.object(type(self.win), "open_vault") as opened:
            self.win.actVault.trigger()
        opened.assert_called_once()

    def test_a_missing_library_is_explained(self):
        with patch("ui.window.vault.vault_available", lambda: False), \
                patch_app_wide("QMessageBox") as box:
            self.assertIsNone(self.win.open_vault())
        self.assertIn("PyNaCl", box.information.call_args[0][2])

    @needs_nacl
    def test_only_the_options_reach_the_settings(self):
        session = unlock_vault(
            types.SimpleNamespace(
                vault_sample=lambda _p: [],
                vault_probe=lambda *_a, **_kw: judge(None, [], CONTENT_NONE)),
            "safe/", PASSWORD, "second one", VaultOptions(encoding="base64"))

        def _exec(dlg):
            dlg.session = session
            dlg.place = (session.prefix, session.cipher.options)
            dlg.touched.add("safe/")
            return QDialog.DialogCode.Rejected

        with patch.object(VaultDialog, "exec", _exec), \
                patch.object(type(self.win), "navigate") as navigate:
            self.win.open_vault()
        navigate.assert_called_once()
        self.settings.sync()
        with open(self.settings.fileName(), encoding="utf-8") as handle:
            text = handle.read()
        self.assertNotIn(PASSWORD, text)
        self.assertNotIn("second one", text)
        places = json.loads(self.win.store.get_str(
            self.win.store.profile_key("vaults")))
        self.assertEqual(places["bkt"]["prefix"], "safe/")
        with patch.object(VaultDialog, "refresh"), \
                patch.object(VaultDialog, "exec", lambda _self: 0):
            dlg = self.win.open_vault()
        self.assertIs(dlg.session, session)
        self.assertEqual(dlg.options(), VaultOptions(encoding="base64"))


if __name__ == "__main__":
    unittest.main()
