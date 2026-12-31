"""Renewable credentials, roles and MFA, CloudFront, and special locations."""

import io
import os
import re
import tempfile
import threading
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch

import botocore.exceptions
import botocore.httpsession
import botocore.session
from botocore.awsrequest import AWSResponse
from botocore.stub import Stubber
from PyQt6.QtCore import QEventLoop, QSettings, QTimer
from PyQt6.QtWidgets import QDialog

import s3.credentials as renewal
import s3duck
import s3duck_cli
from core.bucket_names import (
    ACCESS_POINT, ALIAS, DIRECTORY, GENERAL, bucket_name, location_kind,
    location_problem, location_region, split_location, zone_region,
)
from core.cdn import (
    changed_keys, encode_path, invalidation_paths, parse_path_map,
)
from core.credentials import RoleSettings
from core.job_footprint import job_footprint, overlap
from core.locations import (
    parse_location, parse_s3_location, same_store, serialize_location,
)
from core.profile import EXTRA_FIELDS, extra_fields
from model import Model
from s3.credentials import CredentialsExpired, CredentialSource
from s3.listing import TOKEN_MARKER
from s3.locations import LocationUnsupported
from settings import SettingsWindow
from tests.support import _ensure_qapp, make_main_window, make_model
from ui.dialogs import mfa
from ui.dialogs.cdn import CdnInvalidateDialog
from ui.window.cdn import CdnWindowMixin
from workers.transfer import Worker

ARN = "arn:aws:s3:eu-west-1:123456789012:accesspoint/my-ap"
OWN_ARN = "arn:aws:s3:eu-west-1:123456789012:accesspoint:my-ap"
ZONAL = "data--usw2-az1--x-s3"
ALIAS_NAME = "my-ap-abcdefgh-s3alias"
ROLE = "arn:aws:iam::123456789012:role/deploy"
MFA = "arn:aws:iam::123456789012:mfa/me"
ZONAL_HOST = f"https://{ZONAL}.s3express-usw2-az1.us-west-2.amazonaws.com"


def _iso(seconds):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def _keys(name, seconds=3600):
    return {"access_key": name, "secret_key": "s-" + name,
            "session_token": "t-" + name, "expires": _iso(seconds)}


class _Raw:
    def __init__(self, body):
        self._body = io.BytesIO(body)

    def stream(self, *_args, **_kwargs):
        yield self._body.read()

    def read(self, *args):
        return self._body.read(*args)


class Wire:
    """
    Answers a model's requests below botocore, after signing.

    Everything above -- hooks, endpoint resolution, retries, the managed
    transfer -- is the real thing.
    """

    def __init__(self, answer=None):
        self.requests = []
        self._answer = answer or (lambda _request: (200, b""))
        self._lock = threading.Lock()

    def attach(self, client):
        client.meta.events.register("before-send", self._send)
        return client

    def watch(self, model):
        """Answer for *model*'s clients, and for its clones' with them."""
        self._watched = getattr(model, "_clients", None) or \
            model._client_cache()
        _wires[id(self._watched)] = self
        return model

    def _send(self, request, **_kwargs):
        signed = request.headers.get("Authorization", b"")
        signed = signed.decode() if isinstance(signed, bytes) else signed
        scope = re.search(r"Credential=([^,]+)", signed)
        source = request.headers.get("x-amz-copy-source", b"")
        row = types.SimpleNamespace(
            method=request.method, url=request.url,
            host=request.url.split("?")[0],
            key=scope.group(1).split("/")[0] if scope else "",
            region=scope.group(1).split("/")[2] if scope else "",
            service=scope.group(1).split("/")[3] if scope else "",
            source=source.decode() if isinstance(source, bytes) else source)
        with self._lock:
            self.requests.append(row)
        if request.url.endswith("?session"):
            status, body = 200, (
                "<CreateSessionResult><Credentials><AccessKeyId>ZONAL"
                "</AccessKeyId><SecretAccessKey>s</SecretAccessKey>"
                "<SessionToken>t</SessionToken><Expiration>"
                + (datetime.now(timezone.utc) + timedelta(minutes=5))
                .strftime("%Y-%m-%dT%H:%M:%SZ")
                + "</Expiration></Credentials></CreateSessionResult>").encode()
            headers = {}
        else:
            answer = self._answer(row)
            status, body = answer[:2]
            headers = answer[2] if len(answer) > 2 else {}
        return AWSResponse(request.url, status, headers, _Raw(body))


# Wires by the client cache their model shares with its clones: a clone that
# built a client past the wire would send a real request.
_wires = {}
_build_client = Model._build_client


def _wired_build(model, *args):
    client = _build_client(model, *args)
    wire = _wires.get(id(model._client_cache()))
    return wire.attach(client) if wire else client


def setUpModule():
    for patcher in (
            patch.object(Model, "_build_client", _wired_build),
            patch.object(botocore.httpsession.URLLib3Session, "send",
                         side_effect=AssertionError("a real request"))):
        patcher.start()
        unittest.addModuleCleanup(patcher.stop)
    unittest.addModuleCleanup(_wires.clear)


EXPIRED = (400, b"<Error><Code>ExpiredToken</Code>"
                b"<Message>The provided token has expired.</Message></Error>")
EMPTY_LISTING = (200, b"<ListBucketResult><IsTruncated>false</IsTruncated>"
                      b"</ListBucketResult>")


def _listing(keys=(), prefixes=(), token=""):
    rows = "".join(
        f"<Contents><Key>{k}</Key><Size>1</Size><ETag>\"e\"</ETag>"
        "<LastModified>2026-01-01T00:00:00Z</LastModified>"
        "<StorageClass>EXPRESS_ONEZONE</StorageClass></Contents>"
        for k in keys)
    rows += "".join(f"<CommonPrefixes><Prefix>{p}</Prefix></CommonPrefixes>"
                    for p in prefixes)
    more = (f"<IsTruncated>true</IsTruncated>"
            f"<NextContinuationToken>{token}</NextContinuationToken>"
            if token else "<IsTruncated>false</IsTruncated>")
    return 200, f"<ListBucketResult>{more}{rows}</ListBucketResult>".encode()


def _profile(**fields):
    base = dict.fromkeys(EXTRA_FIELDS, "")
    base.update(credential_process="", aws_profile="", session_expires="")
    base.update(fields)
    return types.SimpleNamespace(**base)


def _minting_model(mints, first=None, **overrides):
    """A model whose credential process answers with *mints*, in turn."""
    first = first or _keys("OLD")
    model = make_model(access_key=first["access_key"],
                       secret_key=first["secret_key"],
                       session_token=first["session_token"], **overrides)
    left = list(mints)
    mint = Mock(side_effect=lambda: left.pop(0))
    model.use_profile_credentials(
        _profile(credential_process="helper " + str(id(mint)),
                 session_expires=first["expires"]), mint)
    model.mint = mint
    return model


class RenewalTests(unittest.TestCase):
    def test_fixed_keys_have_no_source(self):
        model = make_model()
        self.assertIsNone(model.use_profile_credentials(_profile(), None))
        self.assertEqual("AK", model.credential_identity)
        self.assertIn("aws_access_key_id", model._signing_session()[1])

    def test_an_expired_answer_renews_and_resends_the_request(self):
        model = _minting_model([_keys("NEW")], bucket="b")
        wire = Wire(lambda r: EXPIRED if r.key == "OLD" else (200, b""))
        wire.watch(model)
        model.client.put_object(Bucket="b", Key="k", Body=b"x")
        self.assertEqual(["OLD", "NEW"], [r.key for r in wire.requests])
        model.mint.assert_called_once()

    def test_running_parts_pick_up_the_new_keys(self):
        model = _minting_model([_keys("NEW")], bucket="b")
        state = types.SimpleNamespace(parts=0, lock=threading.Lock())

        def answer(request):
            if "uploads" in request.url:
                return 200, (b"<InitiateMultipartUploadResult><UploadId>u"
                             b"</UploadId></InitiateMultipartUploadResult>")
            if "partNumber" in request.url:
                with state.lock:
                    state.parts += 1
                    if request.key == "OLD" and state.parts > 1:
                        return EXPIRED
                return 200, b"", {"ETag": '"p"'}
            return 200, (b"<CompleteMultipartUploadResult><ETag>x</ETag>"
                         b"</CompleteMultipartUploadResult>")

        clone = model.clone_for_worker()
        wire = Wire(answer)
        wire.watch(clone)
        clone.client.upload_fileobj(
            io.BytesIO(b"x" * (30 * 1024 * 1024)), "b", "big",
            Config=clone.transfer_cfg_upload)
        self.assertEqual("NEW", wire.requests[-1].key)
        model.mint.assert_called_once()

    def test_many_threads_renew_once(self):
        model = _minting_model([_keys("NEW")])
        source = model.credential_source
        gate = threading.Barrier(12)
        results = []

        def refused():
            gate.wait()
            results.append(source.recover(0))

        threads = [threading.Thread(target=refused) for _ in range(12)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertEqual([True] * 12, results)
        model.mint.assert_called_once()

    def test_keys_about_to_end_are_renewed_before_signing(self):
        model = _minting_model([_keys("NEW")], first=_keys("OLD", -5))
        frozen = model.credential_source.get_frozen_credentials()
        self.assertEqual("NEW", frozen.access_key)

    def test_a_link_is_signed_with_the_renewed_keys(self):
        model = _minting_model([_keys("NEW")], first=_keys("OLD", -5),
                               bucket="b")
        url = model.presigned_get_url("k")
        self.assertIn("Credential=NEW", url)
        self.assertIn("X-Amz-Security-Token=t-NEW", url)

    def test_the_client_survives_a_renewal(self):
        model = _minting_model([_keys("NEW")], bucket="b")
        clone = model.clone_for_worker()
        before, key = model.client, model._client_key("e", "r", False)
        model.credential_source.renew()
        self.assertEqual(key, model._client_key("e", "r", False))
        self.assertIs(before, clone._make_client())
        self.assertIs(model.credential_source, clone.credential_source)

    def test_a_failed_renewal_says_why_and_is_not_repeated(self):
        model = _minting_model([], first=_keys("OLD", -5))
        model.mint.side_effect = RuntimeError("helper is not installed")
        for _ in range(3):
            with self.assertRaises(CredentialsExpired) as caught:
                model.credential_source.get_frozen_credentials()
            self.assertIn("helper is not installed", str(caught.exception))
        model.mint.assert_called_once()

    def test_the_same_keys_again_do_not_loop(self):
        old = _keys("OLD")
        model = _minting_model([old, old, old], first=old, bucket="b")
        wire = Wire(lambda _r: EXPIRED)
        wire.watch(model)
        # Newer botocore retries an expired token by itself; stand in for it
        # so that the pinned one covers this too.
        model.client.meta.events.register(
            "needs-retry.s3",
            lambda attempts, **_kwargs: 0 if attempts < 5 else None)
        with self.assertRaises(botocore.exceptions.ClientError):
            model.client.get_object(Bucket="b", Key="k")
        self.assertEqual(1, len(wire.requests))

    def test_other_refusals_are_left_alone(self):
        model = _minting_model([_keys("NEW")], bucket="b")
        wire = Wire(lambda _r: (403, b"<Error><Code>AccessDenied</Code>"
                                     b"</Error>"))
        wire.watch(model)
        with self.assertRaises(botocore.exceptions.ClientError):
            model.client.get_object(Bucket="b", Key="k")
        model.mint.assert_not_called()


class RoleTests(unittest.TestCase):
    def _source(self, replies, **fields):
        """A role source over a real, stubbed STS client."""
        client = botocore.session.Session().create_client(
            "sts", region_name="eu-west-1", aws_access_key_id="AK",
            aws_secret_access_key="SK")
        stub = Stubber(client)
        for method, params, reply in replies:
            if isinstance(reply, str):
                stub.add_client_error(method, reply, expected_params=params)
            else:
                stub.add_response(method, reply, params)
        stub.activate()
        self.addCleanup(stub.deactivate)
        source = CredentialSource(
            {"access_key": "AK", "secret_key": "SK"},
            role=RoleSettings.of(_profile(**fields)), sts=lambda _keys: client)
        return source, stub

    @staticmethod
    def _reply(name, seconds=3600):
        return {"Credentials": {
            "AccessKeyId": f"ASIA{name:0>12}", "SecretAccessKey": "s",
            "SessionToken": "t", "Expiration": datetime.now(timezone.utc)
            + timedelta(seconds=seconds)}}

    def test_a_role_is_assumed_with_every_field(self):
        source, stub = self._source([(
            "assume_role",
            {"RoleArn": ROLE, "RoleSessionName": "nightly",
             "ExternalId": "x-1", "DurationSeconds": 1800},
            self._reply("ONE"))], role_arn=ROLE, role_external_id="x-1",
            role_session_name="nightly", role_duration="1800")
        self.assertTrue(
            source.get_frozen_credentials().access_key.endswith("ONE"))
        stub.assert_no_pending_responses()
        self.assertEqual("AK", source.base_keys()["access_key"])

    def test_mfa_without_a_role_is_a_session_token(self):
        source, stub = self._source([(
            "get_session_token",
            {"SerialNumber": MFA, "TokenCode": "123456"},
            self._reply("ONE"))], mfa_serial=MFA)
        source.renew("123456")
        self.assertTrue(source.has_keys)
        stub.assert_no_pending_responses()

    def test_a_role_session_renews_itself(self):
        params = {"RoleArn": ROLE, "RoleSessionName":
                  RoleSettings(ROLE).request()[1]["RoleSessionName"]}
        source, _stub = self._source(
            [("assume_role", params, self._reply("ONE")),
             ("assume_role", params, self._reply("TWO"))], role_arn=ROLE)
        source.get_frozen_credentials()
        self.assertFalse(source.recover(source.generation))  # too soon after the first
        source._next_try = 0
        self.assertTrue(source.recover(source.generation))
        self.assertTrue(
            source.get_frozen_credentials().access_key.endswith("TWO"))

    def test_a_worker_never_asks_and_waits_for_the_window(self):
        source, _stub = self._source([(
            "assume_role", None, self._reply("ONE"))],
            role_arn=ROLE, mfa_serial=MFA)
        source.ask_code = Mock(side_effect=AssertionError("asked"))
        heard = threading.Event()
        source.add_listener(lambda event, _text: heard.set()
                            if event == "code-needed" else None)
        got = []
        worker = threading.Thread(target=lambda: got.append(
            source.get_frozen_credentials().access_key))
        worker.start()
        self.assertTrue(heard.wait(5))
        source.renew("123456")
        worker.join(5)
        self.assertEqual(1, len(got))
        source.ask_code.assert_not_called()

    def test_a_refusal_to_type_a_code_fails_the_job(self):
        source, _stub = self._source([], role_arn=ROLE, mfa_serial=MFA)
        source.add_listener(lambda _event, _text: source.decline())
        errors = []

        def work():
            try:
                source.get_frozen_credentials()
            except CredentialsExpired as exc:
                errors.append(str(exc))

        worker = threading.Thread(target=work)
        worker.start()
        worker.join(5)
        self.assertEqual(1, len(errors))
        self.assertIn("one-time code", errors[0])

    def test_sts_is_regional_and_goes_through_the_proxy(self):
        model = make_model(region_name="eu-west-1")
        model.proxy_url = "proxy:3128"
        model.ca_bundle = "/etc/ca.pem"
        with patch.object(renewal.boto3.session, "Session") as session:
            model._sts_factory()({"access_key": "A", "secret_key": "S",
                                  "session_token": ""})
        kwargs = session.return_value.client.call_args.kwargs
        self.assertEqual("https://sts.eu-west-1.amazonaws.com",
                         kwargs["endpoint_url"])
        self.assertEqual("/etc/ca.pem", kwargs["verify"])
        self.assertEqual("http://proxy:3128", kwargs["config"].proxies["https"])

    def test_two_connections_of_one_profile_share_a_session(self):
        profile = _profile(role_arn=ROLE, mfa_serial=MFA)
        one, two, other = make_model(), make_model(), make_model()
        source = one.use_profile_credentials(profile)
        self.assertIs(source, two.use_profile_credentials(profile))
        other.use_profile_credentials(_profile(role_arn=ROLE + "2"))
        self.assertNotEqual(one.credential_identity,
                            other.credential_identity)
        self.assertNotIn("SK", one.credential_identity)

    def test_problems_are_named(self):
        for fields in ({"role_arn": "deploy"}, {"mfa_serial": "a b"},
                       {"role_arn": ROLE, "role_duration": "60"},
                       {"role_external_id": "x"}):
            with self.subTest(fields):
                self.assertTrue(RoleSettings.of(_profile(**fields)).problem())


class MfaDialogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = _ensure_qapp()

    def test_only_six_digits_can_be_sent(self):
        dialog = mfa.MfaCodeDialog(None, RoleSettings(mfa_serial=MFA))
        ok = dialog.buttons.button(dialog.buttons.StandardButton.Ok)
        self.assertFalse(ok.isEnabled())
        dialog.codeEdit.setText("12345a")
        self.assertFalse(ok.isEnabled())
        dialog.codeEdit.setText("123456")
        self.assertTrue(ok.isEnabled())

    def test_a_refused_code_is_asked_for_again_with_the_reason(self):
        source = Mock(needs_code=True, has_keys=False, generation=0,
                      role=RoleSettings(mfa_serial=MFA))
        source.renew.side_effect = [RuntimeError("wrong code"), True]
        shown = []

        class _Dialog:
            def __init__(self, _parent, _role, problem=""):
                shown.append(problem)

            def exec(self):
                return QDialog.DialogCode.Accepted

            def code(self):
                return "123456"

        def run(_parent, _text, work):
            try:
                return work(None), None
            except Exception as exc:
                return None, exc

        with patch.object(mfa, "MfaCodeDialog", _Dialog), \
                patch.object(mfa, "run_with_progress", run):
            self.assertTrue(mfa.unlock_source(None, source))
        self.assertEqual(["", "wrong code"], shown)

    def test_nothing_is_asked_without_mfa(self):
        with patch.object(mfa, "MfaCodeDialog", side_effect=AssertionError):
            self.assertTrue(mfa.unlock_session(None, make_model()))


class ProfileFormTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = _ensure_qapp()

    def test_the_new_fields_round_trip_and_are_checked(self):
        window = SettingsWindow()
        self.addCleanup(window.close)
        for edit, value in zip(window.extraEdits, (
                ROLE, "x-1", "nightly", "3600", MFA, "E1ABCDEF2GHIJK",
                "site/ = /")):
            edit.setText(value)
        window.urlLineEdit.setText("https://s3.amazonaws.com")
        window.bucketName.setText(ARN)
        self.assertEqual("", window._extra_problem())
        window.setRetVal()
        self.assertEqual(
            (ROLE, "x-1", "nightly", "3600", MFA, "E1ABCDEF2GHIJK", "site/ = /"),
            tuple(window.retrunVal[-len(EXTRA_FIELDS):]))
        self.assertIn(OWN_ARN, window.retrunVal)
        window.urlLineEdit.setText("http://minio:9000")
        self.assertIn("AWS", window._extra_problem())

    def test_the_fields_are_saved_exported_and_imported(self):
        values = dict(zip(EXTRA_FIELDS, (
            ROLE, "x-1", "nightly", "3600", MFA, "E1ABCDEF2GHIJK", "a = /")))
        crypto = Mock(encrypt=lambda _text: b"")
        window = s3duck.Profiles()
        self.addCleanup(window.close)
        window.settings = QSettings("s3duck-tests-extra", "s3duck-tests-extra")
        window.settings.clear()
        self.addCleanup(window.settings.clear)
        window.items = [s3duck.SettingsItem(
            "prod", "https://s3.amazonaws.com", "us-east-1", OWN_ARN,
            b"", b"", "false", "false", b"", **values)]
        window.save_settings()
        raw = s3duck_cli.load_profiles(window.settings)[0]
        self.assertEqual(values, extra_fields(raw))
        self.assertEqual(OWN_ARN, raw["bucket_name"])
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "bundle.json")
            with patch.object(s3duck.QFileDialog, "getSaveFileName",
                              return_value=(path, "")), \
                    patch.object(s3duck.QFileDialog, "getOpenFileName",
                                 return_value=(path, "")), \
                    patch.object(window, "_ask_passphrase",
                                 return_value="correct horse"), \
                    patch.object(window, "_stored_key", return_value=b""), \
                    patch.object(s3duck, "load_profile_secrets",
                                 return_value=("AK", "SK", "")), \
                    patch.object(window, "_crypto_or_warn",
                                 return_value=crypto), \
                    patch.object(s3duck.QMessageBox, "information"):
                window.onExport()
                with open(path, "rb") as handle:
                    self.assertNotIn(ROLE.encode(), handle.read())
                window.onImport()
        self.assertEqual("prod-imported", window.items[1].name)
        self.assertEqual(values, extra_fields(window.items[1]))

    def test_a_profile_without_the_fields_reads_as_empty(self):
        self.assertEqual(dict.fromkeys(EXTRA_FIELDS, ""), extra_fields({}))


class CdnPathTests(unittest.TestCase):
    def test_paths_are_encoded_once(self):
        self.assertEqual("/a%20b/%C3%BC.txt", encode_path("a b/ü.txt"))

    def test_many_files_fold_into_their_folder(self):
        rows = [("b", f"img/{n}.png", False) for n in range(500)]
        self.assertEqual(["/img/*"], invalidation_paths(rows))

    def test_the_map_moves_and_limits_what_is_served(self):
        rows = parse_path_map("s3://b/site/ = /")
        # The root is what a visitor asks for to get its index document.
        self.assertEqual(["/", "/index.html"], invalidation_paths(
            [("b", "site/index.html", False), ("b", "raw/x", False),
             ("other", "site/y", False)], rows))

    def test_a_download_changes_nothing(self):
        self.assertEqual([], changed_keys("download", [("k", "/tmp/k")], "b"))


class CdnWindowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = _ensure_qapp()

    def _window(self):
        window = make_main_window(
            "/tmp", QSettings("s3duck-tests-cdn", "s3duck-tests-cdn"),
            cdn_distribution="E1ABCDEF2GHIJK")
        self.addCleanup(window.close)
        window.navigate = Mock()
        window.log = Mock()
        return window

    def _settle(self, window):
        window._cdn_thread.join(5)
        loop = QEventLoop()
        QTimer.singleShot(50, loop.quit)
        loop.exec()

    def test_jobs_that_end_together_make_one_invalidation(self):
        window = self._window()
        with patch.object(type(window.data_model), "invalidate_cdn",
                          return_value="I1") as send:
            window.cdn_changed(window.data_model, [("b", "a.txt", False)])
            window.cdn_changed(window.data_model, [("b", "b.txt", False)])
            send.assert_not_called()
            window.flush_cdn()
            self._settle(window)
        send.assert_called_once_with(["/a.txt", "/b.txt"])

    def test_a_failure_is_only_logged(self):
        window = self._window()
        with patch.object(type(window.data_model), "invalidate_cdn",
                          side_effect=RuntimeError("no permission")):
            window.cdn_changed(window.data_model, [("b", "a.txt", False)])
            window.flush_cdn()
            self._settle(window)
        self.assertTrue(any("no permission" in call.args[0]
                            for call in window.log.call_args_list))

    def test_a_finished_job_clears_what_it_changed(self):
        window = self._window()
        there = make_model(bucket="theirs")
        there.set_cdn("E2ABCDEF2GHIJK")
        entry = types.SimpleNamespace(
            method="move_to_profile", job=[("a", "x/a", False)],
            full_job=None, source_model=window.data_model,
            source_bucket="b", bucket="b", dest_model=there)
        with patch.object(window, "_send_invalidation") as send:
            window.cdn_after_job(entry)
            window.flush_cdn()
        self.assertEqual(
            [("E1ABCDEF2GHIJK", ["/a"]), ("E2ABCDEF2GHIJK", ["/x/a"])],
            [(call.args[0].cdn_distribution, call.args[1])
             for call in send.call_args_list])

    def test_nothing_happens_without_a_distribution(self):
        host = types.SimpleNamespace()
        CdnWindowMixin.cdn_changed(host, make_model(), [("b", "k", False)])
        self.assertFalse(hasattr(host, "_cdn_pending"))

    def test_the_request_is_one_cloudfront_accepts(self):
        client = botocore.session.Session().create_client(
            "cloudfront", region_name="us-east-1", aws_access_key_id="AK",
            aws_secret_access_key="SK")
        wire = Wire(lambda _r: (
            201, b"<Invalidation><Id>I1</Id></Invalidation>"))
        wire.attach(client)
        model = make_model()
        model.set_cdn("E1ABCDEF2GHIJK")
        with patch.object(model, "_control_client", return_value=client):
            self.assertEqual("I1", model.invalidate_cdn(["/a", "/b/*"]))
        self.assertIn("/distribution/E1ABCDEF2GHIJK/invalidation",
                      wire.requests[0].url)

    def test_only_an_aws_profile_can(self):
        model = make_model(endpoint_url="http://minio:9000")
        model.set_cdn("E1ABCDEF2GHIJK")
        self.assertIn("AWS", model.cdn_unavailable_reason())

    def test_the_dialog_counts_what_it_will_clear(self):
        dialog = CdnInvalidateDialog(None, "E1", ["/a", "/b*"])
        self.assertEqual(["/a", "/b*"], dialog.paths())
        dialog.pathsEdit.setPlainText("")
        self.assertFalse(dialog.buttons.button(
            dialog.buttons.StandardButton.Ok).isEnabled())


class CliTests(unittest.TestCase):
    def _run(self, model, *argv):
        out, err = io.StringIO(), io.StringIO()
        model.enter_bucket = lambda name: setattr(model, "bucket", name)
        code = s3duck_cli.main(list(argv), out=out, err=err,
                               model_factory=lambda _bucket: model)
        return code, out.getvalue(), err.getvalue()

    def test_removed_objects_are_cleared_from_the_cdn(self):
        model = make_model(bucket="b")
        model.set_cdn("E1ABCDEF2GHIJK")
        wire = Wire(lambda r: _listing(["a.txt"]) if r.method == "GET"
                    else (200, b"<DeleteResult/>"))
        wire.watch(model)
        with patch.object(model, "invalidate_cdn") as send:
            code, _out, err = self._run(model, "rm", "--force", "s3://b/a.txt")
        self.assertEqual((0, ""), (code, err))
        send.assert_called_once_with(["/a.txt"])

    def test_a_cdn_failure_does_not_fail_the_command(self):
        model = make_model(bucket="b")
        model.set_cdn("E1ABCDEF2GHIJK")
        wire = Wire(lambda r: _listing(["a.txt"]) if r.method == "GET"
                    else (200, b"<DeleteResult/>"))
        wire.watch(model)
        with patch.object(model, "invalidate_cdn",
                          side_effect=RuntimeError("denied")):
            code, _out, err = self._run(model, "rm", "--force", "s3://b/a.txt")
        self.assertEqual(0, code)
        self.assertIn("denied", err)

    def test_mfa_without_a_terminal_is_refused_up_front(self):
        profile = _profile(name="prod", mfa_serial=MFA, role_arn=ROLE)
        with patch.object(s3duck_cli.sys, "stdin",
                          Mock(isatty=lambda: False)):
            with self.assertRaises(s3duck_cli.CliError) as caught:
                s3duck_cli.start_session(
                    make_model(access_key="NOTTY"), profile)
        self.assertIn("MFA code", str(caught.exception))

    def test_mfa_on_a_terminal_is_asked_for(self):
        profile = _profile(name="prod", mfa_serial=MFA, role_arn=ROLE)
        model = make_model(access_key="TTY")
        with patch.object(s3duck_cli.sys, "stdin",
                          Mock(isatty=lambda: True)), \
                patch.object(s3duck_cli.getpass, "getpass",
                             return_value="123456"), \
                patch.object(CredentialSource, "renew") as renew:
            s3duck_cli.start_session(model, profile)
        self.assertEqual("123456", renew.call_args.args[0])

    def test_a_move_onto_itself_through_an_access_point_is_refused(self):
        model = make_model(bucket="data")
        wire = Wire(lambda _request: _listing(["a.txt"]))
        wire.watch(model)
        for argv in (("mv", "s3://data/a.txt", "s3://ap-abc-s3alias/a.txt"),
                     ("sync", "--delete", "s3://data/", f"s3://{ARN}/x/")):
            with self.subTest(argv=argv):
                code, _out, err = self._run(model, *argv)
                self.assertNotEqual(0, code)
                self.assertIn("overlap", err)

    def test_an_arn_is_split_from_its_key(self):
        self.assertEqual((OWN_ARN, "a/b.txt"),
                         s3duck_cli.object_key(f"s3://{ARN}/a/b.txt"))
        self.assertEqual((OWN_ARN, "a/"), s3duck_cli.remote(f"s3://{ARN}/a"))


class LocationNameTests(unittest.TestCase):
    AWS = "https://s3.amazonaws.com"

    def test_an_arn_keeps_its_name_and_loses_its_slash(self):
        self.assertEqual((OWN_ARN, "x/y"), split_location(f"{ARN}/x/y"))
        self.assertEqual(OWN_ARN, bucket_name(f" {ARN}/ "))
        self.assertEqual((OWN_ARN, "x/"), parse_s3_location(
            f"s3://{ARN}/x", "open-bucket"))
        self.assertEqual((OWN_ARN, ""), parse_s3_location(ARN, "open-bucket"))
        self.assertEqual((OWN_ARN, "x/"), parse_location(
            serialize_location(OWN_ARN, "x/")))

    def test_ordinary_addresses_are_read_as_before(self):
        self.assertEqual(("b", "x/y"), split_location("b/x/y"))
        self.assertEqual(("open", "a:b/"), parse_s3_location("a:b", "open"))
        self.assertEqual(("b", "k/"), parse_s3_location("s3://arn:aws:s3:::b/k"))

    def test_kinds(self):
        for name, kind in ((ARN, ACCESS_POINT), (ZONAL, DIRECTORY),
                           (ALIAS_NAME, ALIAS), ("plain", GENERAL)):
            with self.subTest(name):
                self.assertEqual(kind, location_kind(name, self.AWS))
        self.assertEqual(GENERAL, location_kind(ZONAL, "http://minio:9000"))

    def test_regions_come_from_the_name(self):
        self.assertEqual("eu-west-1", location_region(OWN_ARN))
        self.assertEqual("us-west-2", location_region(ZONAL))
        for zone, region in (("use1-az4", "us-east-1"),
                             ("apne1-az4", "ap-northeast-1"),
                             ("eun1-az1", "eu-north-1"),
                             ("usgw1-az1", "us-gov-west-1"),
                             ("usw2-lax1-az1", "us-west-2")):
            self.assertEqual(region, zone_region(zone))

    def test_what_cannot_be_opened_says_so(self):
        for name, word in (
                (ARN.replace(":s3:", ":s3-object-lambda:"), "Object Lambda"),
                ("arn:aws:s3::123456789012:accesspoint:x.mrap", "Multi-Region"),
                ("arn:aws:s3-outposts:us-east-1:123456789012:outpost:op-1:"
                 "accesspoint:x", "Outposts"),
                ("arn:aws:s3:eu-west-1:12:accesspoint:x", "Expected")):
            with self.subTest(name):
                self.assertIn(word, location_problem(bucket_name(name),
                                                     self.AWS))
        self.assertIn("minio", location_problem(OWN_ARN, "http://minio:9000"))


class SameBucketTests(unittest.TestCase):
    """An access point may front the very bucket a job reads from."""

    ALIAS = "ap-abc123-s3alias"

    def _move(self, job):
        model = Mock(bucket="data", parallel_files=1)
        worker = Worker(model, job)
        failures = []
        worker.error.connect(failures.append)
        worker.move()
        return model, failures

    def test_a_move_onto_itself_through_an_access_point_is_refused(self):
        for name in (OWN_ARN, self.ALIAS):
            with self.subTest(name=name):
                model, failures = self._move(
                    [("k", "k", False, name, "STANDARD")])
                self.assertTrue(failures)
                model.copy_object.assert_not_called()
                model.delete_exact.assert_not_called()

    def test_a_move_to_another_key_there_still_runs(self):
        model, failures = self._move(
            [("a/k", "b/k", False, self.ALIAS, "STANDARD")])
        self.assertEqual(failures, [])
        model.copy_object.assert_called_once()

    def test_a_folder_is_not_copied_into_itself_through_one(self):
        model = make_model()
        model.bucket = "data"
        with self.assertRaises(ValueError):
            model.copy_prefix("a/", "a/b/", dst_bucket=self.ALIAS)

    def test_two_profiles_are_one_store_and_jobs_wait_for_each_other(self):
        def side(bucket):
            return types.SimpleNamespace(
                bucket=bucket, access_key="AK", profile_endpoint_url="")
        self.assertTrue(same_store(side("data"), side(self.ALIAS)))
        self.assertFalse(same_store(side("data"), side("other")))
        one = job_footprint("delete", ["a/"], "data")
        two = job_footprint("delete", ["a/"], self.ALIAS)
        self.assertIsNotNone(overlap(one, two))


class LocationRoutingTests(unittest.TestCase):
    def _model(self, bucket="", answer=None, **overrides):
        model = make_model(bucket=bucket, **overrides)
        wire = Wire(answer or (lambda _r: EMPTY_LISTING))
        return wire.watch(model), wire

    def test_an_access_point_is_reached_in_its_own_region(self):
        model, wire = self._model(use_path=True)
        model.enter_bucket(ARN)
        self.assertEqual(1, len(wire.requests))
        sent = wire.requests[0]
        self.assertEqual("https://my-ap-123456789012.s3-accesspoint."
                         "eu-west-1.amazonaws.com/", sent.host)
        self.assertEqual(("eu-west-1", "s3"), (sent.region, sent.service))
        self.assertEqual(OWN_ARN, model.bucket)
        self.assertFalse(model.use_path)

    def test_a_directory_bucket_is_signed_with_a_session(self):
        model, wire = self._model()
        model.enter_bucket(ZONAL)
        session, listing = wire.requests
        self.assertTrue(session.url.endswith("?session"))
        self.assertEqual(ZONAL_HOST + "/", listing.host)
        self.assertEqual(("ZONAL", "us-west-2", "s3express"),
                         (listing.key, listing.region, listing.service))

    def test_an_alias_is_never_path_style(self):
        model, wire = self._model(use_path=True)
        model.enter_bucket(ALIAS_NAME)
        self.assertTrue(wire.requests[0].host.startswith(
            f"https://{ALIAS_NAME}.s3."))
        self.assertTrue(model.direct_object_url("k").startswith(
            f"https://{ALIAS_NAME}.s3."))

    def test_the_profile_bucket_binds_without_being_entered(self):
        for bucket, host in ((ZONAL, ZONAL_HOST),
                             (ARN, "https://my-ap-123456789012.s3-accesspoint."
                                   "eu-west-1.amazonaws.com")):
            with self.subTest(bucket):
                model, wire = self._model(bucket)
                model.list("x/")
                self.assertEqual(host + "/", wire.requests[-1].host)
                self.assertEqual(f"{host}/a%20b",
                                 model.direct_object_url("a b"))
                link = model.presigned_get_url("k")
                self.assertTrue(link.startswith(host + "/k?X-Amz-Algorithm"))

    def test_a_binding_survives_being_remembered(self):
        model, wire = self._model()
        model.enter_bucket(ZONAL)
        other, wire2 = self._model()
        other.binding_cache = dict(model.binding_cache)
        self.assertTrue(other.adopt_cached_binding(ZONAL))
        other.list("")
        other.confirm_binding({"x-amz-bucket-region": "us-west-2"})
        self.assertEqual("s3express", wire2.requests[-1].service)

    def test_copies_go_to_the_destination_and_name_the_source(self):
        ok = (200, b"<CopyObjectResult/>")
        model, wire = self._model("plain", lambda _r: ok)
        model._copy_object_routed("k", "k", dst_bucket=ZONAL,
                                  storage_class="STANDARD_IA")
        self.assertEqual((ZONAL_HOST + "/k", "s3express", "plain/k"),
                         (wire.requests[-1].host, wire.requests[-1].service,
                          wire.requests[-1].source))
        model, wire = self._model(ARN, lambda _r: ok)
        model._copy_object_routed("a b", "k", dst_bucket="plain")
        sent = wire.requests[-1]
        self.assertTrue(sent.host.startswith("https://plain.s3."))
        self.assertTrue(sent.source.replace("%3A", ":").startswith(
            f"{ARN}/object/a%20b"))

    def test_other_servers_keep_their_ordinary_buckets(self):
        model, wire = self._model(endpoint_url="http://minio:9000",
                                  use_path=True)
        model.enter_bucket(ZONAL)
        self.assertIn("minio:9000", wire.requests[0].host)
        self.assertEqual("s3", wire.requests[0].service)
        with self.assertRaisesRegex(ValueError, "minio"):
            model.enter_bucket(ARN)
        self.assertEqual(ZONAL, model.bucket)

    def test_what_a_location_lacks_is_refused_before_a_request(self):
        for bucket, call in (
                (ZONAL, lambda c, b: c.get_bucket_versioning(Bucket=b)),
                (ZONAL, lambda c, b: c.get_object_tagging(Bucket=b, Key="k")),
                (ZONAL, lambda c, b: c.put_object(
                    Bucket=b, Key="k", Tagging="a=b")),
                (OWN_ARN, lambda c, b: c.put_bucket_policy(
                    Bucket=b, Policy="{}"))):
            model, wire = self._model(bucket)
            with self.assertRaises(LocationUnsupported) as caught:
                call(model.client, bucket)
            self.assertEqual([], wire.requests)
            self.assertEqual("NotImplemented",
                             caught.exception.response["Error"]["Code"])

    def test_an_access_point_is_not_emptied_to_be_deleted(self):
        model, wire = self._model()
        with self.assertRaisesRegex(ValueError, "access point"):
            model.delete_bucket_recursive(OWN_ARN)
        self.assertEqual([], wire.requests)


class DirectoryListingTests(unittest.TestCase):
    def _model(self, answer):
        model = make_model(bucket=ZONAL)
        wire = Wire(answer)
        return wire.watch(model), wire

    @staticmethod
    def _asked(wire):
        return [r.url for r in wire.requests if "list-type" in r.url]

    def test_a_partial_prefix_lists_its_folder_and_filters(self):
        model, wire = self._model(lambda r: _listing(
            ["logs/b1", "logs/a1", "logs/a2"],
            token="" if "continuation" in r.url else "T"))
        found = [key for key, _size in model.get_keys("logs/a")]
        self.assertEqual(["logs/a1", "logs/a2"] * 2, found)
        for url in self._asked(wire):
            self.assertIn("prefix=logs%2F&", url)

    def test_load_more_resumes_with_the_services_token(self):
        def answer(request):
            if "continuation-token=T1" in request.url:
                return _listing(["a"])
            return _listing(["z", "m"], token="T1")

        model, wire = self._model(answer)
        first = model.list("", max_items=2)
        self.assertEqual(["z", "m"], [item.name for item in first])
        self.assertTrue(model.last_listing_truncated)
        marker = model.last_listing_marker
        self.assertTrue(marker.startswith(TOKEN_MARKER))
        rest = model.list("", max_items=2, start_after=marker)
        self.assertEqual(["a"], [item.name for item in rest])
        self.assertFalse(model.last_listing_truncated)
        self.assertNotIn("start-after", "".join(self._asked(wire)))

    def test_existence_is_a_head(self):
        model, wire = self._model(lambda r: (
            (200, b"", {"Content-Length": "7"}) if r.url.endswith("/a.txt")
            else (404, b"")))
        self.assertEqual({"a.txt"}, model.existing_keys(["a.txt"]))
        self.assertEqual(set(), model.existing_keys(["b.txt"]))
        self.assertEqual([], self._asked(wire))

    def test_directory_buckets_join_the_bucket_list(self):
        def answer(request):
            if "s3express-control" in request.url:
                return 200, (
                    b"<ListAllMyDirectoryBucketsResult><Buckets><Bucket>"
                    b"<Name>" + ZONAL.encode() + b"</Name></Bucket></Buckets>"
                    b"</ListAllMyDirectoryBucketsResult>")
            return 200, (b"<ListAllMyBucketsResult><Buckets><Bucket><Name>b"
                         b"</Name></Bucket></Buckets>"
                         b"</ListAllMyBucketsResult>")

        model = make_model(region_name="us-west-2")
        Wire(answer).watch(model)
        self.assertEqual(["b", ZONAL],
                         [item.name for item in model.list_buckets()])

    def test_a_refusal_costs_nothing_but_one_request(self):
        model = make_model(region_name="us-west-2")
        wire = Wire(lambda _r: (403, b"<Error><Code>AccessDenied</Code>"
                                     b"</Error>"))
        wire.watch(model)
        self.assertEqual([], model.list_directory_buckets())
        self.assertEqual([], model.list_directory_buckets())
        self.assertEqual(1, len(wire.requests))
        elsewhere = make_model(region_name="eu-central-1")
        self.assertEqual([], elsewhere.list_directory_buckets())


if __name__ == "__main__":
    unittest.main()
