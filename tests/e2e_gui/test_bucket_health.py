"""The health check against a real server's answers."""

import json

from core.bucket_health import PROBLEM, UNKNOWN, WARNING
from tests.e2e_gui.harness import GuiServerCase
from ui.dialogs.health import BucketHealthDialog


class BucketHealthTests(GuiServerCase):

    def _check(self, dlg):
        self.pump(lambda: not dlg.busy(), what="the health check")
        return {finding.title: finding for finding in dlg.findings}

    def test_the_report_follows_the_bucket(self):
        upload = self.s3.create_multipart_upload(
            Bucket=self.bucket, Key="half.bin")
        self.addCleanup(
            self.s3.abort_multipart_upload, Bucket=self.bucket,
            Key="half.bin", UploadId=upload["UploadId"])
        dlg = BucketHealthDialog(
            self.window, self.window.data_model.clone_for_worker(),
            self.bucket)
        self.addCleanup(dlg.close)
        found = self._check(dlg)
        self.assertEqual(found["Versioning"].level, WARNING)
        self.assertNotEqual(found["Public access"].level, PROBLEM)
        self.assertNotIn(UNKNOWN, {f.level for f in found.values()},
                         [f.detail for f in found.values()])

        self.s3.put_bucket_versioning(
            Bucket=self.bucket, VersioningConfiguration={"Status": "Enabled"})
        self.s3.put_bucket_policy(Bucket=self.bucket, Policy=json.dumps({
            "Version": "2012-10-17", "Statement": [{
                "Effect": "Allow", "Principal": {"AWS": ["*"]},
                "Action": ["s3:GetObject"],
                "Resource": [f"arn:aws:s3:::{self.bucket}/*"]}]}))
        dlg.again.click()
        found = self._check(dlg)
        self.assertEqual(found["Public access"].level, PROBLEM)
        self.assertIn("s3:GetObject", found["Public access"].detail)
        self.assertNotEqual(found["Versioning"].level, WARNING)
        self.assertIn("old versions", found["Lifecycle rules"].detail)
