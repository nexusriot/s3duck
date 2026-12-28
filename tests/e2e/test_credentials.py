"""Sessions that renew themselves, against a server that checks the keys."""

import os
import tempfile
import types

import botocore.exceptions

from tests.e2e.harness import ServerCase, make_model, requires_server

# MinIO ignores the role and gives the caller's own rights; the shape of the
# request and the temporary keys it returns are the real ones.
ROLE = "arn:aws:iam::123456789012:role/s3duck-test"
BOGUS = {"access_key": "GONE", "secret_key": "gonegonegone",
         "session_token": "eyJhbGciOiJIUzUxMiJ9.e30.x"}


def _profile(**fields):
    return types.SimpleNamespace(session_expires="", aws_profile="",
                                 credential_process="", **fields)


@requires_server
class AssumedRoleTests(ServerCase):

    def _model(self, **overrides):
        model = make_model(self.bucket, **overrides)
        source = model.use_profile_credentials(_profile(
            role_arn=ROLE, role_duration="900"))
        try:
            source.renew()
        except botocore.exceptions.ClientError as exc:
            self.skipTest(f"this server does not assume roles: {exc}")
        return model, source

    def test_a_session_signs_requests_and_the_profile_keys_do_not(self):
        model, source = self._model()
        self.assertTrue(source.expires)
        self.assertNotEqual(source.get_frozen_credentials().access_key,
                            model.access_key)
        self.assertTrue(source.get_frozen_credentials().token)
        self.put("role/f", b"body")
        self.assertEqual(model.client.get_object(
            Bucket=self.bucket, Key="role/f")["Body"].read(), b"body")
        # What may be saved is the profile's own pair, never the session.
        self.assertEqual(source.base_keys()["access_key"], model.access_key)
        self.assertEqual(source.base_keys()["session_token"], "")

    def test_keys_that_die_under_a_job_are_replaced_and_the_job_ends(self):
        model, source = self._model()
        clone = model.clone_for_worker()
        client = clone.client
        generation = source.generation
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "big")
            body = os.urandom(20 * 1024 * 1024)
            with open(path, "wb") as handle:
                handle.write(body)
            sent = []

            # The keys go bad between two parts of one multipart upload.
            def _spoil(**_kw):
                sent.append(1)
                if len(sent) == 2:
                    source._current = {**source._current, **BOGUS}
                    source.access_key = BOGUS["access_key"]
                    source.secret_key = BOGUS["secret_key"]
                    source.token = BOGUS["session_token"]
                    # Renewals are held 30 s apart; the first was just now.
                    source._next_try = 0

            client.meta.events.register_first(
                "before-call.s3.UploadPart", _spoil)
            clone.upload_file(path, "role/big")
        self.assertGreater(source.generation, generation)
        self.assertEqual(self.model.client.get_object(
            Bucket=self.bucket, Key="role/big")["Body"].read(), body)
