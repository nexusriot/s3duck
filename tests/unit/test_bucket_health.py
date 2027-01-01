"""The bucket health check: its verdicts, its reads and its window."""

import json
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import botocore.exceptions
from PyQt6.QtWidgets import QApplication, QLabel, QPushButton

import main_window
from core.acl import ALL_USERS
from core.bucket_health import (
    BLOCK_FLAGS, FINE, FIX_ACCESS, FIX_LIFECYCLE, FIX_POLICY, FIX_UPLOADS,
    PROBLEM, UNKNOWN, WARNING, Finding, Unread, findings_text, judge_bucket,
    summarize_findings,
)
from core.policy_templates import grants_public_access, public_statements
from tests.support import _ensure_qapp, _pump, make_model
from ui.dialogs.bucket_settings import BucketSettingsDialog
from ui.dialogs.health import BucketHealthDialog

NOW = datetime(2027, 1, 31, tzinfo=timezone.utc)
DENIED = Unread("needs s3:X")
ABSENT_CALL = Unread("no such setting", unsupported=True)
EVERYTHING_ON = dict.fromkeys(BLOCK_FLAGS, True)
OWNER_ONLY = {"owner": {}, "grants": [
    {"type": "CanonicalUser", "id": "me", "permission": "FULL_CONTROL"}]}
PUBLIC_ACL = {"owner": {}, "grants": [
    {"type": "Group", "uri": ALL_USERS, "permission": "READ"}]}
RULE = {"Status": "Enabled", "Filter": {"Prefix": ""},
        "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7},
        "NoncurrentVersionExpiration": {"NoncurrentDays": 30}}


def _policy(principal="*", **extra):
    return json.dumps({"Statement": [dict({
        "Effect": "Allow", "Principal": principal, "Action": "s3:GetObject",
        "Resource": "arn:aws:s3:::b/*"}, **extra)]})


def _upload(days, size=None):
    return {"key": "k", "upload_id": "u", "size": size,
            "initiated": NOW - timedelta(days=days)}


def _judge(aws=True, **changed):
    facts = {"block": EVERYTHING_ON, "policy": None, "policy_status": None,
             "acl": OWNER_ONLY, "ownership": "BucketOwnerEnforced",
             "encryption": {"sse": "AES256", "kms_key": ""},
             "versioning": "Enabled", "lifecycle": [RULE], "uploads": []}
    facts.update(changed)
    return {f.title: f for f in judge_bucket(facts, aws, NOW)}


class VerdictTests(unittest.TestCase):

    def test_a_bucket_in_order_is_fine_throughout(self):
        found = _judge()
        self.assertEqual({f.level for f in found.values()}, {FINE})
        self.assertEqual(len(found), 6)

    def _public(self, **changed):
        return _judge(**dict({"block": None, "ownership": ""}, **changed))[
            "Public access"]

    def test_a_public_policy_or_acl_is_a_problem(self):
        found = self._public(policy=_policy())
        self.assertEqual((found.level, found.fix), (PROBLEM, FIX_POLICY))
        self.assertIn("s3:GetObject on arn:aws:s3:::b/*", found.detail)
        found = self._public(acl=PUBLIC_ACL)
        self.assertEqual((found.level, found.fix), (PROBLEM, FIX_ACCESS))
        self.assertIn("Everyone (public) READ", found.detail)
        found = self._public(policy=DENIED, policy_status=True)
        self.assertEqual(found.level, PROBLEM)

    def test_what_overrides_it_makes_it_fine_and_is_named(self):
        for changed in (
                {"policy": _policy(), "policy_status": True,
                 "block": {"RestrictPublicBuckets": True}},
                {"acl": PUBLIC_ACL, "block": {"IgnorePublicAcls": True}},
                {"acl": PUBLIC_ACL, "ownership": "BucketOwnerEnforced"}):
            found = self._public(**changed)
            self.assertEqual(found.level, FINE)
            self.assertIn("overrides", found.detail)

    def test_half_an_override_does_not(self):
        self.assertEqual(self._public(
            policy=_policy(), block={"IgnorePublicAcls": True,
                                     "BlockPublicPolicy": True}).level,
                         PROBLEM)
        self.assertEqual(self._public(
            acl=PUBLIC_ACL, block={"RestrictPublicBuckets": True}).level,
                         PROBLEM)

    def test_conditions_and_whom_to_believe(self):
        limited = _policy(Condition={"IpAddress": {"aws:SourceIp": "1.1.1.1"}})
        self.assertEqual(self._public(policy=limited).level, WARNING)
        self.assertEqual(
            self._public(policy=limited, policy_status=False).level, FINE)
        # MinIO calls a bucket anyone can download from "not public".
        self.assertEqual(self._public(
            policy=_policy(), policy_status=False, aws=False).level, PROBLEM)

    def test_what_could_not_be_read_is_never_fine(self):
        for what in ("policy", "acl"):
            found = self._public(**{what: DENIED})
            self.assertEqual((found.level, found.detail),
                             (UNKNOWN, "needs s3:X"))
        for what, title in (("block", "Block Public Access"),
                            ("encryption", "Default encryption"),
                            ("versioning", "Versioning"),
                            ("uploads", "Abandoned uploads"),
                            ("lifecycle", "Lifecycle rules")):
            self.assertEqual(_judge(**{what: DENIED})[title].level, UNKNOWN)
        # The service's own word, or both overrides, settle it without.
        self.assertEqual(
            self._public(policy=DENIED, policy_status=False).level, FINE)
        self.assertEqual(_judge(policy=DENIED, acl=DENIED)[
            "Public access"].level, FINE)

    def test_a_server_without_the_settings(self):
        found = _judge(aws=False, block=ABSENT_CALL, policy=ABSENT_CALL,
                       policy_status=ABSENT_CALL, acl=ABSENT_CALL,
                       ownership=ABSENT_CALL, encryption=None)
        self.assertNotIn("Block Public Access", found)
        self.assertEqual(found["Public access"].level, FINE)
        self.assertEqual(found["Default encryption"].level, WARNING)

    def test_block_public_access(self):
        title = "Block Public Access"
        self.assertEqual(_judge(block=None)[title].level, WARNING)
        self.assertNotIn(title, _judge(block=None, aws=False))
        found = _judge(block=dict(EVERYTHING_ON, BlockPublicPolicy=False))
        self.assertIn("off: BlockPublicPolicy.", found[title].detail)

    def test_versioning(self):
        for status, word in (("", "Off"), ("Suspended", "Suspended")):
            found = _judge(versioning=status)["Versioning"]
            self.assertEqual(found.level, WARNING)
            self.assertTrue(found.detail.startswith(word))

    def test_abandoned_uploads(self):
        title = "Abandoned uploads"
        found = _judge(uploads=[_upload(1), _upload(6.9)])[title]
        self.assertEqual(found.level, FINE)
        self.assertIn("2 unfinished", found.detail)
        found = _judge(uploads=[_upload(1, 9), _upload(8, 1024),
                                _upload(90, 1024)])[title]
        self.assertEqual((found.level, found.fix), (WARNING, FIX_UPLOADS))
        self.assertIn("2 upload(s) began", found.detail)
        self.assertIn("take up 2.0 KB", found.detail)
        found = _judge(uploads=[_upload(8), _upload(9, 1024)])[title]
        self.assertIn("at least 1.0 KB", found.detail)

    def test_lifecycle_gaps(self):
        def _rules(rules, **changed):
            return _judge(lifecycle=rules, **changed)["Lifecycle rules"]
        for none in (None, []):
            found = _rules(none)
            self.assertEqual((found.level, found.fix),
                             (WARNING, FIX_LIFECYCLE))
            self.assertIn("No rules.", found.detail)
            self.assertIn("No rule cleans up", found.detail)
            self.assertIn("No rule expires old versions", found.detail)
        found = _rules([dict(RULE, Status="Disabled")])
        self.assertIn("0 active rule(s), 1 switched off", found.detail)
        found = _rules([dict(RULE, Filter={"Prefix": "logs/"})])
        self.assertIn("only cleaned up in logs/", found.detail)
        self.assertIn("only expire in logs/", found.detail)
        found = _rules([dict(RULE, Filter={"Tag": {"Key": "a", "Value": "b"}})])
        self.assertIn("expire in objects its filter picks", found.detail)
        # Old versions are no concern of a bucket that never had any.
        abort_only = {k: v for k, v in RULE.items() if "Noncurrent" not in k}
        self.assertEqual(_rules([abort_only], versioning="").level, FINE)
        self.assertEqual(_rules([abort_only], versioning="Suspended").level,
                         WARNING)

    def test_the_worst_comes_first_and_the_text_has_it_all(self):
        facts = list(_judge(block=None, ownership="", policy=_policy(),
                            encryption=DENIED).values())
        self.assertEqual([f.level for f in facts],
                         [PROBLEM, WARNING, UNKNOWN, FINE, FINE, FINE])
        self.assertEqual(summarize_findings(facts),
                         "1 problem(s), 1 worth a look, 1 not checked, 3 fine")
        text = findings_text("b", facts)
        self.assertIn("[Problem] Public access: The bucket policy", text)
        self.assertEqual(len(text.splitlines()), 8)


class PolicyTests(unittest.TestCase):

    def test_every_way_to_name_everyone(self):
        for principal, want in (
                ("*", True), ({"AWS": "*"}, True), ({"AWS": ["x", "*"]}, True),
                ({"AWS": "arn:aws:iam::1:root"}, False),
                ({"Service": "x.amazonaws.com"}, False)):
            text = _policy(principal)
            self.assertEqual(bool(public_statements(text)), want, principal)
            self.assertEqual(grants_public_access(
                json.loads(text)["Statement"]), want)
        self.assertEqual(public_statements(_policy(Effect="Deny")), [])
        self.assertEqual(public_statements("nonsense"), [])
        self.assertEqual(public_statements("[]"), [])
        one = {"Effect": "Allow", "NotPrincipal": {"AWS": "x"},
               "NotAction": "s3:Put*", "NotResource": "r", "Condition": {"a": 1}}
        self.assertEqual(
            public_statements(json.dumps({"Statement": one})),
            [("everything except s3:Put* on all but r", True)])


def _error(code):
    return botocore.exceptions.ClientError(
        {"Error": {"Code": code, "Message": "m"}}, "Op")


class ReadTests(unittest.TestCase):

    def _facts(self, **answers):
        client = Mock()
        for call in ("get_public_access_block", "get_bucket_policy",
                     "get_bucket_policy_status", "get_bucket_encryption",
                     "get_bucket_ownership_controls",
                     "get_bucket_lifecycle_configuration"):
            getattr(client, call).side_effect = _error("NotImplemented")
        client.get_bucket_acl.return_value = {}
        client.get_bucket_versioning.return_value = {}
        for call, answer in answers.items():
            getattr(client, call).side_effect = (
                answer if isinstance(answer, Exception) else [answer])
        self.model = make_model(bucket="b")
        self.model._client = client
        self.model.list_multipart_uploads = Mock(return_value=[
            {"key": str(day), "upload_id": "u", "size": None,
             "initiated": datetime.now(timezone.utc) - timedelta(days=day)}
            for day in (1, 30, 40)])
        self.model._multipart_upload_size = Mock(
            side_effect=lambda _c, _b, key, _u: int(key))
        return self.model.read_bucket_health()

    def test_unset_unsupported_denied_and_failed_are_told_apart(self):
        facts = self._facts(
            get_public_access_block=_error(
                "NoSuchPublicAccessBlockConfiguration"),
            get_bucket_versioning=_error("AccessDenied"),
            get_bucket_lifecycle_configuration=_error("InternalError"))
        self.assertIsNone(facts["block"])
        self.assertTrue(facts["policy"].unsupported)
        self.assertIn("s3:GetBucketVersioning", facts["versioning"].reason)
        self.assertIn("InternalError", facts["lifecycle"].reason)
        self.assertEqual(facts["acl"]["grants"], [])

    def test_answers_are_unwrapped(self):
        facts = self._facts(
            get_bucket_encryption={"ServerSideEncryptionConfiguration": {
                "Rules": [{"ApplyServerSideEncryptionByDefault": {
                    "SSEAlgorithm": "aws:kms", "KMSMasterKeyID": "k"}}]}},
            get_bucket_ownership_controls={"OwnershipControls": {
                "Rules": [{"ObjectOwnership": "BucketOwnerEnforced"}]}},
            get_bucket_policy_status={"PolicyStatus": {"IsPublic": False}},
            get_bucket_versioning={"Status": "Enabled"})
        self.assertEqual(facts["encryption"], {"sse": "aws:kms",
                                               "kms_key": "k"})
        self.assertEqual(facts["ownership"], "BucketOwnerEnforced")
        self.assertIs(facts["policy_status"], False)
        self.assertEqual(facts["versioning"], "Enabled")

    def test_only_abandoned_uploads_are_sized(self):
        facts = self._facts()
        self.assertEqual([u["size"] for u in facts["uploads"]],
                         [None, 30, 40])

    def test_a_lost_connection_is_no_verdict(self):
        with self.assertRaises(ConnectionError):
            self._facts(get_bucket_policy=ConnectionError("gone"))

    def test_it_writes_nothing(self):
        self._facts()
        for name, _args, _kw in self.model._client.method_calls:
            self.assertTrue(name.startswith("get_"), name)


class WindowTests(unittest.TestCase):

    FOUND = [Finding(WARNING, "Versioning", "Off <b>x</b>.",
                     ("versioning", "")),
             Finding(FINE, "Encryption", "On.")]

    @classmethod
    def setUpClass(cls):
        cls._app = _ensure_qapp()

    def _dialog(self, outcomes, fix=None):
        self.checks = []

        def _check(_cancel):
            self.checks.append(1)
            outcome = outcomes[min(len(self.checks), len(outcomes)) - 1]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        model = types.SimpleNamespace(check_bucket_health=_check)
        model.bound_to_bucket = lambda _name: model
        dlg = BucketHealthDialog(None, model, "b", fix)
        self.addCleanup(dlg.close)
        self._wait(dlg)
        return dlg

    def _wait(self, dlg):
        self.assertTrue(_pump(self._app, lambda: not dlg.busy()))

    def _shown(self, dlg, kind):
        return [w.text() for w in dlg.rows.findChildren(kind)
                if not w.isHidden()]

    def test_findings_are_shown_and_a_fix_checks_again(self):
        fixed = []
        dlg = self._dialog([self.FOUND, self.FOUND[1:]],
                           lambda *fix: fixed.append(fix))
        self.assertEqual(dlg.headline.text(), "1 worth a look, 1 fine")
        self.assertIn("Off <b>x</b>.", self._shown(dlg, QLabel))
        [button] = dlg.rows.findChildren(QPushButton)
        button.click()
        self._wait(dlg)
        self.assertEqual(fixed, [("versioning", "")])
        self.assertEqual(dlg.headline.text(), "1 fine")
        self.assertEqual(self._shown(dlg, QPushButton), [])
        dlg.copy.click()
        self.assertIn("[Fine] Encryption: On.",
                      QApplication.clipboard().text())

    def test_another_bucket_offers_no_fixes(self):
        dlg = self._dialog([self.FOUND])
        self.assertEqual(self._shown(dlg, QPushButton), [])
        self.assertFalse(dlg.hint.isHidden())

    def test_a_failed_check_says_so(self):
        dlg = self._dialog([RuntimeError("no route"), self.FOUND])
        self.assertIn("no route", dlg.headline.text())
        self.assertFalse(dlg.copy.isEnabled())
        dlg.again.click()
        self._wait(dlg)
        self.assertEqual(len(dlg.findings), 2)

    def test_the_window_opens_it_for_the_right_bucket(self):
        for listing, target in ((True, "other"), (False, "b")):
            window = Mock()
            window._usage_target_from_selection.return_value = (target, "p/")
            window.in_bucket_list_mode.return_value = listing
            with patch.object(main_window, "BucketHealthDialog") as opened:
                main_window.MainWindow.bucket_health(window)
            _parent, _model, bucket, fix = opened.call_args.args
            self.assertEqual(bucket, target)
            self.assertEqual(fix is None, listing)
        fix("settings", "Policy")
        window.bucket_settings.assert_called_once_with("Policy")
        fix("uploads", "")
        window.show_incomplete_uploads.assert_called_once_with(prefix="")
        fix("versioning", "")
        window.bucket_versioning_ui.assert_called_once_with()

    def test_every_settings_tab_named_by_a_fix_exists(self):
        window = Mock()
        window.is_read_only.return_value = True
        with patch.object(BucketSettingsDialog, "reload"):
            model = make_model(bucket="b")
            dlg = BucketSettingsDialog(None, window, model)
        self.addCleanup(dlg.close)
        for tab in ("Policy", "Lifecycle", "Encryption && tags", "Access"):
            dlg.show_tab(tab)
            self.assertEqual(dlg.tabs.tabText(dlg.tabs.currentIndex()), tab)


if __name__ == "__main__":
    unittest.main()
