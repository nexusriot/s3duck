"""Previews, re-checks and access logs, asked of a real server.

People delete on the strength of these answers, so they are compared with what
the server really holds: its version order, its listing order and its ETags.
"""

import datetime

from core.report_source import LIVE_CHANGED, LIVE_MISSING, LIVE_OK
from tests.e2e.harness import ServerCase, requires_server

UTC = datetime.timezone.utc


@requires_server
class LifecyclePreviewTests(ServerCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.model.client.put_bucket_versioning(
            Bucket=cls.bucket, VersioningConfiguration={"Status": "Enabled"})

    def _preview(self, prefix, days_ahead=30, **rule):
        # The clock is moved rather than the objects, which cannot be aged.
        now = datetime.datetime.now(UTC) + datetime.timedelta(days=days_ahead)
        return self.model.preview_lifecycle_rule(
            {"ID": "r", "Status": "Enabled", "Filter": {"Prefix": prefix},
             **rule}, now=now)

    def test_old_versions_are_counted_and_the_newest_kept(self):
        for body in (b"1", b"22", b"333", b"4444"):
            self.put("keep/f", body)
        self.put("other/f", b"outside")
        preview = self._preview("keep/", NoncurrentVersionExpiration={
            "NoncurrentDays": 7, "NewerNoncurrentVersions": 1})
        action = preview.actions["Delete old versions"]
        # 333 is the one kept; 4444 is current.
        self.assertEqual((action["now"], action["now_bytes"]), (2, 3))

    def test_nothing_is_due_before_its_age(self):
        self.put("young/f", b"body")
        preview = self._preview("young/", days_ahead=0, Expiration={"Days": 7})
        action = preview.actions["Delete objects"]
        self.assertEqual((action["now"], action["later"]), (0, 1))

    def test_a_marker_with_nothing_behind_it_is_the_only_one_removed(self):
        self.put("m/still", b"1")
        self.put("m/gone", b"1")
        client = self.model.client
        for key in ("m/still", "m/gone"):
            client.delete_object(Bucket=self.bucket, Key=key)
        for row in client.list_object_versions(
                Bucket=self.bucket, Prefix="m/gone")["Versions"]:
            client.delete_object(Bucket=self.bucket, Key="m/gone",
                                 VersionId=row["VersionId"])
        preview = self._preview(
            "m/", Expiration={"ExpiredObjectDeleteMarker": True})
        self.assertEqual(
            preview.actions["Remove expired delete markers"]["now"], 1)

    def test_a_history_over_a_page_boundary_stays_whole(self):
        for number in range(3):
            self.put("page/a", b"x")
            self.put("page/b", b"y")
        client = self.model.client
        real = client.get_paginator

        def _small(name):
            pages = real(name)
            paginate = pages.paginate
            pages.paginate = lambda **kw: paginate(
                PaginationConfig={"PageSize": 2}, **kw)
            return pages

        client.get_paginator = _small
        try:
            groups = list(self.model.scan_version_groups("page/"))
        finally:
            del client.get_paginator
        self.assertEqual([(key, len(rows)) for key, rows in groups],
                         [("page/a", 3), ("page/b", 3)])
        for _key, rows in groups:
            self.assertEqual([r["is_latest"] for r in rows],
                             [True, False, False])


@requires_server
class RecheckTests(ServerCase):

    def test_only_an_untouched_object_passes(self):
        for name in ("same", "rewritten", "deleted"):
            self.put(f"r/{name}", b"body")
        expected = {
            key: (size, etag) for key, size, _storage, etag, _modified
            in self.model.scan_prefix("r/")}
        self.put("r/rewritten", b"BODY")
        self.model.client.delete_object(Bucket=self.bucket, Key="r/deleted")
        self.assertEqual(self.model.recheck_objects(expected), {
            "r/same": LIVE_OK, "r/rewritten": LIVE_CHANGED,
            "r/deleted": LIVE_MISSING})


@requires_server
class AccessLogTests(ServerCase):

    def _line(self, when, key):
        return (f'owner {self.bucket} [{when:%d/%b/%Y:%H:%M:%S +0000}] '
                f'192.0.2.1 requester REQ1 REST.GET.OBJECT {key} '
                f'"GET /{key} HTTP/1.1" 200 - 10 10 5 4 "-" "agent" - '
                'host SigV4 cipher AuthHeader endpoint TLSv1.2 - -\n')

    def test_a_window_reads_only_its_own_files_in_both_layouts(self):
        noon = datetime.datetime(2026, 3, 10, 12, 0, tzinfo=UTC)
        hour = datetime.timedelta(hours=1)
        partition = f"part/123456789012/us-east-1/{self.bucket}/"
        for days, key in ((-3, "early"), (0, "inside%2Bname"), (3, "late")):
            when = noon + datetime.timedelta(days=days)
            body = self._line(when, key).encode()
            stamp = f"{when + hour:%Y-%m-%d-%H-%M-%S}-ABCDEF0123456789"
            self.put(f"flat/{stamp}", body)
            self.put(f"{partition}{when:%Y/%m/%d}/{stamp}", body)
        self.put("flat/readme.txt", b"not a log")
        for prefix, layout in (("flat/", {}), ("part/", {
                "TargetObjectKeyFormat": {"PartitionedPrefix": {
                    "PartitionDateSource": "DeliveryTime"}}})):
            with self.subTest(prefix=prefix):
                # MinIO has no server access logging to configure, so the
                # setting is given and everything after it is real.
                self.model.client.get_bucket_logging = lambda **_kw: {
                    "LoggingEnabled": {"TargetBucket": self.bucket,
                                       "TargetPrefix": prefix, **layout}}
                try:
                    found = self.model.read_access_logs(
                        noon - hour, noon + hour)
                finally:
                    del self.model.client.get_bucket_logging
                self.assertEqual([r["key"] for r in found["records"]],
                                 ["inside+name"])
                self.assertEqual(
                    (found["files_read"], found["unreadable"],
                     found["failed"], found["limits"]), (1, 0, [], []))
