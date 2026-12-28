"""The encrypted vault against a real server: multipart in, ranges out."""

import os
import tempfile
import unittest

from core.vault import (
    VaultCipher, VaultDataError, VaultOptions, encrypted_size, vault_available,
)
from core.vault_check import OPEN
from tests.e2e.harness import ServerCase, requires_server


@requires_server
@unittest.skipUnless(vault_available(), "PyNaCl is not installed")
class VaultTests(ServerCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.cipher = VaultCipher("correct horse", "salt", VaultOptions())
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.tmp = tmp.name

    def _local(self, name, body):
        path = os.path.join(self.tmp, name)
        with open(path, "wb") as handle:
            handle.write(body)
        return path

    def _store(self, prefix, rel, body):
        key = self.model.vault_key(self.cipher, prefix, rel)
        self.model.vault_upload_file(
            self.cipher, self._local("in", body), key)
        return key

    def _fetch(self, key, cipher=None):
        out = os.path.join(self.tmp, "out")
        self.model.vault_download_file(cipher or self.cipher, key, out)
        with open(out, "rb") as handle:
            return handle.read()

    def test_what_goes_in_comes_out_whole_or_multipart(self):
        for size in (0, 1, 65536, 20 * 1024 * 1024 + 7):
            with self.subTest(size=size):
                body = os.urandom(size)
                key = self._store("rt/", f"Dir/größe {size}.bin", body)
                head = self.model.client.head_object(
                    Bucket=self.bucket, Key=key)
                self.assertEqual(head["ContentLength"], encrypted_size(size))
                self.assertNotIn("Dir", key)
                self.assertEqual(self._fetch(key), body)
        walked = self.model.vault_walk(self.cipher, "rt/")
        self.assertEqual(walked.unreadable, [])
        self.assertEqual(
            sorted(entry[2] for entry in walked.files),
            [0, 1, 65536, 20 * 1024 * 1024 + 7])

    def test_a_download_that_breaks_off_is_resumed(self):
        body = os.urandom(3 * 1024 * 1024)
        key = self._store("resume/", "f", body)
        client, asked = self.model.client, []
        real = client.get_object

        def _cut(**kw):
            asked.append(kw.get("Range"))
            resp = real(**kw)
            if len(asked) == 1:
                stream, left = resp["Body"], [1_000_000]
                read = stream.read

                def _short(amount=None):
                    amount = min(amount or left[0], left[0])
                    left[0] -= amount
                    return read(amount) if amount else b""

                stream.read = _short
            return resp

        client.get_object = _cut
        try:
            self.assertEqual(self._fetch(key), body)
        finally:
            del client.get_object
        self.assertEqual(asked, [None, "bytes=1000000-"])

    def test_damage_or_the_wrong_password_leaves_no_file(self):
        key = self._store("bad/", "f", b"secret" * 50_000)
        raw = bytearray(self.model.client.get_object(
            Bucket=self.bucket, Key=key)["Body"].read())
        out = os.path.join(self.tmp, "never")
        with self.assertRaises(VaultDataError):
            self.model.vault_download_file(
                VaultCipher("wrong", "salt", VaultOptions()), key, out)
        raw[-1] ^= 1
        self.put(key, bytes(raw))
        with self.assertRaises(VaultDataError):
            self.model.vault_download_file(self.cipher, key, out)
        self.assertFalse(os.path.exists(out))

    def test_only_the_right_password_opens_it(self):
        self._store("probe/", "f", b"body")
        probe = self.model.vault_probe
        self.assertEqual(probe(self.cipher, "probe/").state, OPEN)
        self.assertFalse(probe(
            VaultCipher("wrong", "salt", VaultOptions()), "probe/").browsable)
