"""Keys that renew themselves under running jobs.

A botocore client asks its credentials object for keys each time it signs a
request. For a profile with fixed keys that object is a constant. For one
whose keys come from somewhere that can produce new ones -- a credential
process, a ~/.aws profile, an assumed role -- it is a CredentialSource, shared
by every client, clone and queued job of the profile. Renewing it is
therefore felt by a transfer already running, down to the next part of a
multipart upload, without any client being rebuilt.
"""

import hashlib
import logging
import threading
import time
import weakref
from urllib.parse import urlparse

import boto3
import botocore.config
import botocore.credentials
import botocore.exceptions
import botocore.session

from core.credentials import (
    EXPIRED_CODES, RoleSettings, connection_identity, parse_expiry,
    renewal_windows, sts_endpoint, sts_region,
)

log = logging.getLogger(__name__)

# How soon after an attempt the next automatic one may run. A source that
# failed, or that printed the same keys again, would otherwise be asked once
# per request.
RETRY_SECONDS = 30
# How long a job waits for somebody to type a one-time code.
CODE_WAIT_SECONDS = 15 * 60
# How often one request may be sent again with newer keys.
MAX_RESENDS = 2

_CONTEXT_GENERATION = "s3duck_credential_generation"
_CONTEXT_RESENDS = "s3duck_credential_resends"

# Live sources by what they were made from: two windows, or the second pane,
# on one profile then share a session instead of each asking for a one-time
# code. Weak, so a session is forgotten with the last model using it.
_sources = weakref.WeakValueDictionary()
_sources_lock = threading.Lock()


class CredentialsExpired(botocore.exceptions.ClientError):
    """
    The session ended and no new keys could be had.

    A ClientError, because it is what the service said about the request;
    only the text explains what would help.
    """

    def __init__(self, message, operation="Request"):
        super().__init__(
            {"Error": {"Code": "ExpiredToken", "Message": message}}, operation)
        self.message = message

    def __str__(self):
        return self.message


def _frozen(keys):
    return botocore.credentials.ReadOnlyCredentials(
        keys["access_key"], keys["secret_key"],
        keys.get("session_token") or None)


def _clean(keys) -> dict:
    keys = keys or {}
    return {name: str(keys.get(name) or "") for name in (
        "access_key", "secret_key", "session_token", "expires")}


class CredentialSource(botocore.credentials.Credentials):
    """
    The current keys of a profile and the way to get the next ones.

    ``mint()`` returns fresh keys of the profile itself, or is None when they
    are fixed. ``role`` is exchanged for a session on top of them through
    ``sts(keys)``, which returns an STS client signed with those keys.

    ``generation`` counts the keys handed out. A request remembers the one it
    was signed with, so of twenty parts refused at the same moment the first
    renews and the rest find the generation has moved on.
    """

    def __init__(self, keys, *, mint=None, role=None, sts=None, identity=""):
        self._base = _clean(keys)
        super().__init__(self._base["access_key"], self._base["secret_key"],
                         self._base["session_token"] or None, method="s3duck")
        self._mint = mint
        self.role = role or RoleSettings()
        self._sts = sts
        self.identity = identity
        self.generation = 0
        self._renewing = threading.RLock()
        self._changed = threading.Condition()
        self._declined = -1
        self._next_try = 0.0
        self._last_error = None
        self._listeners = []
        # Asks for a one-time code where there is no window to do it (the
        # CLI). Only ever called on the main thread.
        self.ask_code = None
        self._session = None
        self._current = None
        self._lifetime = 0.0
        if not self.role.active and self._base["access_key"]:
            self._remember(self._base)

    # What the outside asks

    @property
    def needs_code(self) -> bool:
        """Whether only a person can renew this session."""
        return self.role.needs_code

    @property
    def has_keys(self) -> bool:
        return self._current is not None

    @property
    def expires(self) -> float:
        """When the keys in use end, in epoch seconds; 0 if they do not say."""
        return parse_expiry((self._current or {}).get("expires"))

    @property
    def ended(self) -> bool:
        """Whether the keys in use say they are over."""
        expires = self.expires
        return bool(expires) and time.time() >= expires

    @property
    def due(self) -> bool:
        """Whether it is time to get the next keys, by the clock."""
        expires = self.expires
        return bool(expires) and (
            expires - time.time() <= renewal_windows(self._lifetime)[0])

    def base_keys(self) -> dict:
        """The profile's own keys: what may be stored, unlike a session."""
        return dict(self._base)

    def add_listener(self, listener):
        """``listener(event, text)`` on any thread, for "renewed", "failed"
        and "code-needed" (*text* is then the generation refused)."""
        if not self._listeners:
            self.ask_again()
        if listener not in self._listeners:
            self._listeners.append(listener)

    def remove_listener(self, listener):
        if listener in self._listeners:
            self._listeners.remove(listener)
        if not self._listeners:
            # Nobody is left to answer whoever is waiting for a code.
            self.decline()

    def _tell(self, event, text=""):
        for listener in list(self._listeners):
            try:
                listener(event, text)
            except Exception:
                log.exception("credential listener failed")

    # The botocore side

    def get_frozen_credentials(self):
        """What signs the next request; renews first when it is time to."""
        self._renew_if_due()
        current = self._current
        if current is None:
            raise CredentialsExpired(self._no_session_text())
        return _frozen(current)

    def session(self):
        """A boto3 session whose clients sign with this source."""
        if self._session is None:
            core = botocore.session.Session()
            core.register_component("credential_provider", _Provider(self))
            self._session = boto3.session.Session(botocore_session=core)
        return self._session

    def attach(self, client):
        """Have *client* renew and resend when the service says "expired"."""
        events = client.meta.events
        events.register("before-sign.s3", self._stamp)
        # First, because the first handler with an opinion decides: newer
        # botocore retries an expired token too, with the same refused keys.
        events.register_first("needs-retry.s3", self._on_response)
        return client

    def _stamp(self, request, **_kwargs):
        request.context[_CONTEXT_GENERATION] = self.generation

    def _on_response(self, response=None, operation=None, request_dict=None,
                     **_kwargs):
        """
        0 to send the request again, signed anew; None to leave it to botocore.

        Raises the service's answer when newer keys cannot help. Newer botocore
        would otherwise resend with the refused ones, and no return value stops
        it everywhere: older versions take False for "retry now".
        """
        if not response or request_dict is None:
            return None
        http, parsed = response
        status = getattr(http, "status_code", 0)
        if status < 400:
            return None
        code = str(((parsed or {}).get("Error") or {}).get("Code") or "")
        name = getattr(operation, "name", "") or "Request"
        # A HEAD has no body, so an expired token is a bare 400 there. It is
        # also what a missing SSE-C key looks like, hence the clock.
        silent = (name.startswith("Head") and status == 400
                  and self._past_end())
        if code not in EXPIRED_CODES and not silent:
            return None
        context = request_dict.setdefault("context", {})
        resends = context.get(_CONTEXT_RESENDS, 0)
        if resends < MAX_RESENDS:
            context[_CONTEXT_RESENDS] = resends + 1
            seen = context.get(_CONTEXT_GENERATION, self.generation)
            if self.recover(seen, name):
                return 0
        if silent:
            # The bare 400 may be about something else, such as the region,
            # which stays botocore's to sort out.
            return None
        raise botocore.exceptions.ClientError(parsed, name)

    def _past_end(self) -> bool:
        expires = self.expires
        return bool(expires) and time.time() >= expires - 60

    # Renewal

    def renew(self, code="", *, seen=None):
        """
        Get new keys now; raises when that fails.

        One at a time. A caller that passes the generation it *saw* returns
        at once when another thread renewed while it waited its turn.
        """
        with self._renewing:
            if seen is not None and self.generation != seen:
                return False
            self._next_try = time.time() + RETRY_SECONDS
            try:
                keys = self._fetch(code, minted=seen is None)
            except Exception as exc:
                self._last_error = exc
                raise
            self._last_error = None
            return self._install(keys)

    def adopt(self, keys):
        """Use keys of the profile somebody else just obtained for it."""
        with self._renewing:
            self._base = _clean(keys)
            if self.role.active:
                # They sign the next request to STS; the session goes on.
                return False
            return self._install(self._base)

    def decline(self):
        """Nobody will type a code for the current keys: stop waiting."""
        with self._changed:
            self._declined = self.generation
            self._changed.notify_all()

    def ask_again(self):
        """Take back a decline, for a person who now wants to be asked."""
        self._declined = -1

    @property
    def declined(self) -> bool:
        return self._declined == self.generation

    def _remember(self, keys):
        keys = _clean(keys)
        self._current = keys
        self.access_key = keys["access_key"]
        self.secret_key = keys["secret_key"]
        self.token = keys["session_token"] or None
        expires = parse_expiry(keys["expires"])
        self._lifetime = max(0.0, expires - time.time()) if expires else 0.0

    def _install(self, keys) -> bool:
        """Switch to *keys*; False when they are the ones already in use."""
        previous = self._current
        changed = previous is None or _frozen(previous) != _frozen(keys)
        if changed or parse_expiry(previous["expires"]) != parse_expiry(
                keys.get("expires")):
            self._remember(keys)
        if changed:
            with self._changed:
                self.generation += 1
                self._changed.notify_all()
            self._tell("renewed")
        return changed

    def _fetch(self, code, minted=False) -> dict:
        """
        New keys from wherever they come from.

        *minted* asks for the profile's own keys again even if they look
        good, which is what a refresh by hand means.
        """
        fresh = False
        base_end = parse_expiry(self._base["expires"])
        if self._mint is not None and (
                minted or not self.role.active or not self._base["access_key"]
                or (base_end and base_end - time.time() < 60)):
            self._base = _clean(self._mint())
            fresh = True
        if not self.role.active:
            return self._base
        try:
            return self._start_session(code)
        except botocore.exceptions.ClientError as exc:
            error = (exc.response.get("Error") or {}).get("Code", "")
            if fresh or self._mint is None or error not in EXPIRED_CODES:
                raise
        self._base = _clean(self._mint())
        return self._start_session(code)

    def _start_session(self, code) -> dict:
        if self.needs_code and not code:
            raise CredentialsExpired(self._no_session_text())
        method, params = self.role.request(code)
        reply = getattr(self._sts(self._base), method)(**params)
        minted = reply["Credentials"]
        end = minted.get("Expiration")
        return {
            "access_key": minted["AccessKeyId"],
            "secret_key": minted["SecretAccessKey"],
            "session_token": minted["SessionToken"],
            "expires": (end.isoformat() if hasattr(end, "isoformat")
                        else str(end or "")),
        }

    def _renew_if_due(self):
        # Read in this order: a renewal in between then makes *seen* too old,
        # which costs nothing, rather than too new.
        seen = self.generation
        current = self._current
        if self.needs_code:
            # Renewing takes a person, who is asked when the service refuses
            # the old keys (recover) or by the window ahead of time.
            if current is None:
                self._code_or_raise(seen, "Request")
            return
        if current is None:
            self._attempt(seen, required=True)
            return
        expires = parse_expiry(current["expires"])
        if not expires:
            return
        left = expires - time.time()
        ahead, blocking = renewal_windows(self._lifetime)
        if left > ahead or (left > 0 and time.time() < self._next_try):
            # Past the end it goes on: _attempt then has the reason the last
            # try failed, where a link signed anyway would just be dead.
            return
        if left > blocking:
            # One thread fetches the next keys while the others go on with
            # the current ones.
            if self._renewing.acquire(blocking=False):
                try:
                    self._attempt(seen, required=False)
                finally:
                    self._renewing.release()
            return
        self._attempt(seen, required=left <= 0)

    def _attempt(self, seen, *, required) -> bool:
        """Renew without a person; True when there are other keys than *seen*."""
        with self._renewing:
            if self.generation != seen:
                return True
            if time.time() < self._next_try:
                if self._last_error is not None and required:
                    raise CredentialsExpired(self._failure_text(
                        self._last_error)) from self._last_error
                return False
            try:
                return self.renew(seen=seen)
            except Exception as exc:
                text = self._failure_text(exc)
                self._tell("failed", text)
                if required:
                    raise CredentialsExpired(text) from exc
                log.warning("%s", text)
                return False

    def recover(self, seen, operation="Request") -> bool:
        """
        Get past an "expired" answer to a request signed with *seen*.

        True when it is worth sending again. Raises CredentialsExpired when
        renewing was possible in principle and failed.
        """
        if self.generation != seen:
            return True
        if self.needs_code:
            return self._code_or_raise(seen, operation)
        return self._attempt(seen, required=True)

    def _code_or_raise(self, seen, operation) -> bool:
        """
        Wait for a person to type a code, wherever one can be asked.

        Never asks from a worker thread: it reports that a code is needed and
        waits for the window to renew. The main thread does not wait, being
        the one that would have to show the question.
        """
        if threading.current_thread() is threading.main_thread():
            if self.ask_code is not None and not self.declined:
                code = self.ask_code(self.role)
                if code:
                    self.renew(code, seen=seen)
                    return True
                self.decline()
            raise CredentialsExpired(self._no_session_text(), operation)
        if self._listeners and not self.declined:
            self._tell("code-needed", str(seen))
            end = time.time() + CODE_WAIT_SECONDS
            with self._changed:
                while (self.generation == seen and not self.declined
                       and time.time() < end):
                    self._changed.wait(1.0)
        if self.generation != seen:
            return True
        raise CredentialsExpired(self._no_session_text(), operation)

    def refresh_ahead(self):
        """Renew in the background of an idle window, never raising."""
        try:
            if not self.needs_code and self.has_keys:
                self._renew_if_due()
        except Exception as exc:
            log.warning("credential refresh failed: %s", exc)

    def _no_session_text(self) -> str:
        what = self.role.describe()
        state = "has ended" if self.has_keys else "has not been started"
        return (f"The session for {what} {state}, and starting one takes a "
                "one-time code from the MFA device.")

    def _failure_text(self, exc) -> str:
        what = (f"Could not assume {self.role.describe()}" if self.role.active
                else "Could not renew the credentials")
        return f"{what}: {exc}"


class _Provider:
    """What a botocore session asks for credentials."""

    def __init__(self, source):
        self._source = source

    def load_credentials(self):
        return self._source


class RenewalMixin:
    """The model's side: which keys its clients sign with."""

    # None for a profile with fixed keys; its clients are built from
    # access_key/secret_key/session_token as they always were.
    credential_source = None

    def use_profile_credentials(self, profile, mint=None):
        """
        Sign with a renewable source when *profile* describes one.

        *profile* is anything with the profile's field names as attributes;
        *mint* is what utils.credential_mint made of it. Returns the source,
        or None when the keys are fixed -- which includes keys imported from
        ~/.aws that are not temporary: nothing about them expires, and
        whatever the file holds later may be another account's.
        """
        role = RoleSettings.of(profile)
        process = str(getattr(profile, "credential_process", "") or "")
        temporary = bool(self.session_token)
        if mint is not None and not process and not temporary:
            mint = None
        self.credential_source = None
        self._client = None
        if mint is None and not role.active:
            return None
        minted_by = (process or str(getattr(profile, "aws_profile", "") or "")
                     ) if mint is not None else ""
        keys = {"access_key": self.access_key, "secret_key": self.secret_key,
                "session_token": self.session_token,
                "expires": str(getattr(profile, "session_expires", "") or "")}
        identity = connection_identity(
            access_key=self.access_key, minted_by=minted_by, role=role)
        # Fixed keys are part of what a source is; minted ones are only its
        # latest state.
        parts = [identity, self.profile_endpoint_url or "",
                 self.profile_region or "", self.proxy_url, self.ca_bundle,
                 str(bool(self.no_ssl_check)), repr(role)]
        if mint is None:
            parts += [self.access_key, self.secret_key, self.session_token]
        name = hashlib.sha256("\0".join(parts).encode()).hexdigest()
        with _sources_lock:
            source = _sources.get(name)
            if source is None:
                source = _sources[name] = CredentialSource(
                    keys, mint=mint, role=role, sts=self._sts_factory(),
                    identity=identity)
            elif mint is not None and (
                    parse_expiry(keys["expires"])
                    > parse_expiry(source.base_keys()["expires"])):
                source.adopt(keys)
        self.credential_source = source
        return source

    @property
    def credential_identity(self) -> str:
        """The principal behind this connection, stable across renewals."""
        source = self.credential_source
        return source.identity if source is not None else str(
            self.access_key or "")

    def _credential_key(self) -> tuple:
        """The credentials' part of a cache key.

        The source itself, not its keys: a client reads those when it signs,
        so the same client stays right across a renewal.
        """
        source = self.credential_source
        if source is not None:
            return ("renewed", source)
        return (self.access_key, self.secret_key, self.session_token or "")

    def _signing_session(self) -> tuple:
        """``(session, client arguments)`` that sign as this profile."""
        source = self.credential_source
        if source is not None:
            return source.session(), {}
        params = {"aws_access_key_id": self.access_key,
                  "aws_secret_access_key": self.secret_key}
        if self.session_token:
            params["aws_session_token"] = self.session_token
        return self.session, params

    def _sts_factory(self):
        """
        ``sts(keys)``: an STS client reached the way this profile's S3 is.

        On AWS that is the STS of the profile's region. Any other server is
        asked at its own endpoint, which is where MinIO and Ceph answer
        AssumeRole -- their keys have no business at AWS.
        """
        region = sts_region(self.profile_region)
        host = (urlparse(self.profile_endpoint_url or "").hostname
                or "").lower()
        if host.endswith((".amazonaws.com", ".amazonaws.com.cn")):
            china = region.startswith("cn-")
            endpoint = sts_endpoint(
                region, "amazonaws.com.cn" if china else "amazonaws.com")
        else:
            endpoint = self.profile_endpoint_url
        config = {
            "connect_timeout": self.timeout,
            "read_timeout": self.read_timeout,
            "retries": {"max_attempts": self.retries, "mode": "standard"},
        }
        proxies = self.proxy_settings()
        if proxies:
            config["proxies"] = proxies
        params = {"endpoint_url": endpoint, "region_name": region,
                  "config": botocore.config.Config(**config)}
        if self.no_ssl_check:
            params["verify"] = False
        elif self.ca_bundle:
            params["verify"] = self.ca_bundle

        def sts(keys):
            # A session of its own: this runs on whichever thread needs the
            # keys, and the shared one may be building a client meanwhile.
            return boto3.session.Session().client(
                "sts", aws_access_key_id=keys["access_key"],
                aws_secret_access_key=keys["secret_key"],
                aws_session_token=keys["session_token"] or None, **params)
        return sts
