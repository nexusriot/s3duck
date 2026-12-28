"""Bulk edits and the versions browser's operations, asked of a real server.

Each of these rewrites, locks or permanently deletes many objects from one
confirmation, so what the server is left holding is checked, not what the
calls returned.
"""

import datetime

import botocore.exceptions

from core.bulk_edit import metadata_edit
from tests.e2e.harness import ServerCase, requires_server


@requires_server
class BulkMetadataTests(ServerCase):

    def test_an_edit_leaves_everything_it_does_not_name(self):
        self.put("m/a.txt", b"body", ContentType="text/plain",
                 ContentLanguage="en", Metadata={"keep": "1", "drop": "2"},
                 Tagging="team=infra")
        edit = metadata_edit(headers={"cache_control": "max-age=60"},
                             set_metadata={"new": "3"},
                             remove_metadata=["drop"])
        self.assertEqual(
            self.model.edit_object_metadata("m/a.txt", edit), "changed")
        head = self.model.client.head_object(Bucket=self.bucket, Key="m/a.txt")
        self.assertEqual(head["CacheControl"], "max-age=60")
        self.assertEqual(head["ContentType"], "text/plain")
        self.assertEqual(head["ContentLanguage"], "en")
        self.assertEqual(head["Metadata"], {"keep": "1", "new": "3"})
        self.assertEqual(self.model.client.get_object_tagging(
            Bucket=self.bucket, Key="m/a.txt")["TagSet"],
            [{"Key": "team", "Value": "infra"}])
        self.assertEqual(
            self.model.edit_object_metadata("m/a.txt", edit), "unchanged")


@requires_server
class VersionPurgeTests(ServerCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.model.client.put_bucket_versioning(
            Bucket=cls.bucket, VersioningConfiguration={"Status": "Enabled"})

    def _rows(self, prefix):
        return self.model.list_versions_page(prefix, recursive=True)["rows"]

    def test_only_the_named_versions_go(self):
        for body in (b"one", b"two", b"three"):
            self.put("p/f", body)
        old = [r for r in self._rows("p/") if not r["is_latest"]]
        self.assertEqual(len(old), 2)
        failures = self.model.purge_versions(
            [(r["key"], r["version_id"], False,
              r["last_modified"].timestamp()) for r in old])
        self.assertEqual(failures, [])
        self.assertEqual(len(self._rows("p/")), 1)
        self.assertEqual(self.model.client.get_object(
            Bucket=self.bucket, Key="p/f")["Body"].read(), b"three")

    def test_a_deleted_only_folder_is_still_shown(self):
        self.put("gone/x/f", b"1")
        self.model.client.delete_object(Bucket=self.bucket, Key="gone/x/f")
        page = self.model.list_versions_page("gone/")
        self.assertEqual(page["folders"], ["gone/x/"])


@requires_server
class NullVersionPurgeTests(ServerCase):

    def test_an_object_replaced_since_the_listing_is_left_alone(self):
        self.put("n/f", b"old")
        row = self.model.list_versions_page("n/")["rows"][0]
        self.assertEqual(row["version_id"], "null")
        stale = row["last_modified"].timestamp() - 60
        failures = self.model.purge_versions([("n/f", "null", False, stale)])
        self.assertEqual(len(failures), 1)
        self.assertEqual(self.keys("n/"), ["n/f"])
        self.assertEqual(self.model.purge_versions(
            [("n/f", "null", False, row["last_modified"].timestamp())]), [])
        self.assertEqual(self.keys("n/"), [])


@requires_server
class BulkLockTests(ServerCase):
    OBJECT_LOCK = True

    def _version(self, key):
        return self.model.client.head_object(
            Bucket=self.bucket, Key=key)["VersionId"]

    def test_governance_is_shortened_only_with_the_bypass(self):
        self.put("r/f", b"x")
        now = datetime.datetime.now(datetime.timezone.utc)
        far, near = (now + datetime.timedelta(days=d) for d in (10, 2))
        self.model.bulk_retention("r/f", "GOVERNANCE", far)
        with self.assertRaises((ValueError, botocore.exceptions.ClientError)):
            self.model.bulk_retention("r/f", "GOVERNANCE", near)
        self.model.bulk_retention("r/f", "GOVERNANCE", near, bypass=True)
        kept = self.model.client.get_object_retention(
            Bucket=self.bucket, Key="r/f")["Retention"]["RetainUntilDate"]
        self.assertLess(kept, far - datetime.timedelta(days=5))

    def test_a_held_version_is_reported_and_kept(self):
        self.put("h/f", b"x")
        self.model.bulk_legal_hold("h/f", True)
        version = self._version("h/f")
        try:
            failures = self.model.purge_versions([("h/f", version, False, 0)])
            self.assertEqual([f[:2] for f in failures], [("h/f", version)])
            self.assertEqual(self._version("h/f"), version)
        finally:
            self.model.bulk_legal_hold("h/f", False)
