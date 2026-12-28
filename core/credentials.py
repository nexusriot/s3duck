"""Temporary credentials as plain values: when they lapse, which role to assume.

Nothing here talks to a service. ``s3.credentials`` renews what is described
here and hands the result to the clients.
"""

import re
from dataclasses import dataclass
from datetime import datetime

# The fields of a profile that describe an assumed role or an MFA session.
# Stored under these names in the settings file and in an exported bundle.
ROLE_FIELDS = ("role_arn", "role_external_id", "role_session_name",
               "role_duration", "mfa_serial")

DEFAULT_SESSION_NAME = "s3duck"
MIN_SESSION_SECONDS = 900
MAX_ROLE_SECONDS = 12 * 3600
MAX_TOKEN_SECONDS = 36 * 3600

# Renewal starts this long before the end of a session, or after three
# quarters of a session too short for that: a 15 minute session with a fixed
# 15 minute window would be renewed on every single request.
RENEW_AHEAD_SECONDS = 10 * 60
# Closer to the end than this, a request waits for the new keys instead of
# going out with the old ones.
RENEW_BLOCKING_SECONDS = 2 * 60

# What a service answers when the session behind a request is no longer good.
EXPIRED_CODES = frozenset({
    "ExpiredToken", "ExpiredTokenException", "InvalidToken",
    "TokenRefreshRequired", "InvalidClientTokenId", "InvalidAccessKeyId",
})

_SESSION_NAME = re.compile(r"[\w+=,.@-]{2,64}")
_EXTERNAL_ID = re.compile(r"[\w+=,.@:/-]{2,1224}")
_MFA_SERIAL = re.compile(r"[\w+=/:,.@-]{9,256}")
_ROLE_ARN = re.compile(r"arn:[\w-]+:[\w-]+:[\w-]*:[\w-]*:.+")


def parse_expiry(value) -> float:
    """
    Read a credential expiry into epoch seconds; 0 when there is not one.

    Accepts what the various credential helpers actually write: RFC 3339 with
    a ``Z`` or an offset, a naive local timestamp, or a bare epoch. Anything
    unparseable is treated as absent — a profile must not become unusable
    because a helper invented a new format.
    """
    if value is None:
        return 0.0
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value) if value > 0 else 0.0
    text = str(value).strip()
    if not text:
        return 0.0
    try:
        number = float(text)
    except ValueError:
        pass
    else:
        return number if number > 0 else 0.0
    candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError:
        return 0.0
    if parsed.tzinfo is None:
        parsed = parsed.astimezone()
    return float(parsed.timestamp())


def renewal_windows(lifetime) -> tuple:
    """``(ahead, blocking)`` seconds before the end of a session that long."""
    lifetime = max(0.0, float(lifetime or 0))
    return (min(RENEW_AHEAD_SECONDS, lifetime / 4),
            min(RENEW_BLOCKING_SECONDS, lifetime / 10))


@dataclass(frozen=True)
class RoleSettings:
    """What to ask STS for with a profile's own keys, if anything."""

    role_arn: str = ""
    external_id: str = ""
    session_name: str = ""
    duration: int = 0           # seconds; 0 is the service's default
    mfa_serial: str = ""

    @classmethod
    def of(cls, profile) -> "RoleSettings":
        """Read from anything carrying the ROLE_FIELDS as attributes."""
        def text(name):
            return str(getattr(profile, name, "") or "").strip()
        try:
            duration = int(float(text("role_duration") or 0))
        except ValueError:
            duration = 0
        return cls(text("role_arn"), text("role_external_id"),
                   text("role_session_name"), duration, text("mfa_serial"))

    @property
    def active(self) -> bool:
        return bool(self.role_arn or self.mfa_serial)

    @property
    def needs_code(self) -> bool:
        return bool(self.mfa_serial)

    def describe(self) -> str:
        return self.role_arn or f"an MFA session ({self.mfa_serial})"

    def problem(self) -> str:
        """Why STS would refuse these fields, or ""."""
        if self.role_arn and not _ROLE_ARN.fullmatch(self.role_arn):
            return ("The role must be an ARN, such as "
                    "arn:aws:iam::123456789012:role/name")
        if self.external_id and not _EXTERNAL_ID.fullmatch(self.external_id):
            return "The external ID has characters STS does not accept"
        if self.session_name and not _SESSION_NAME.fullmatch(
                self.session_name):
            return ("A session name is 2 to 64 letters, digits or "
                    "any of + = , . @ - _")
        if self.mfa_serial and not _MFA_SERIAL.fullmatch(self.mfa_serial):
            return ("The MFA device must be its serial number or ARN, such as "
                    "arn:aws:iam::123456789012:mfa/name")
        longest = MAX_ROLE_SECONDS if self.role_arn else MAX_TOKEN_SECONDS
        if self.duration and not (
                MIN_SESSION_SECONDS <= self.duration <= longest):
            return (f"A session lasts from {MIN_SESSION_SECONDS // 60} "
                    f"minutes to {longest // 3600} hours")
        if not self.role_arn and (self.external_id or self.session_name):
            return "An external ID or a session name needs a role ARN"
        return ""

    def request(self, code="") -> tuple:
        """``(STS method name, parameters)`` that start this session."""
        params = {}
        if self.duration:
            params["DurationSeconds"] = self.duration
        if self.mfa_serial:
            params["SerialNumber"] = self.mfa_serial
            params["TokenCode"] = str(code or "").strip()
        if not self.role_arn:
            return "get_session_token", params
        params["RoleArn"] = self.role_arn
        params["RoleSessionName"] = self.session_name or DEFAULT_SESSION_NAME
        if self.external_id:
            params["ExternalId"] = self.external_id
        return "assume_role", params


def code_problem(code) -> str:
    """Why *code* is not a one-time code, or ""."""
    text = str(code or "").strip()
    return "" if re.fullmatch(r"\d{6}", text) else (
        "The code is the 6 digits your authenticator shows")


def connection_identity(*, access_key="", minted_by="", role=None) -> str:
    """
    A name for the principal behind a connection that outlives its keys.

    Minted keys get a new id with every session, so the profile is named by
    where they come from, and an assumed role by the role on top of that.
    Queue records keep a hash of this: it has to come out the same after a
    restart, and different when the profile is pointed somewhere else.
    """
    base = f"minted:{minted_by}" if minted_by else str(access_key or "")
    if role is not None and role.role_arn:
        return f"role:{role.role_arn}|{role.external_id}|{base}"
    return base


def sts_region(region) -> str:
    """The region whose STS answers for a profile in *region*."""
    text = str(region or "").strip().lower()
    if not re.fullmatch(r"[a-z]{2,}(?:-[a-z]+)+-\d+", text):
        return "us-east-1"
    return text


def sts_endpoint(region, dns_suffix="amazonaws.com") -> str:
    """The regional STS endpoint: the global one is slower, is a single
    point of failure and issues tokens newer regions do not accept."""
    return f"https://sts.{sts_region(region)}.{dns_suffix}"
