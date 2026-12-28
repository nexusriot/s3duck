"""s3duck-cli: the same S3 layer without a window, for scripts and cron.

A scheduled sync needs a program that runs with the app closed; a daemon
inside the GUI would be a second application with none of the first one's
safeguards. This is the other route: the app's own Model, sync planner and
profile store, driven from the command line, so a crontab line can mirror a
folder at 02:00 with the same rules a Sync dialog applies by hand::

    0 2 * * *  s3duck-cli --profile backup sync ~/photos s3://archive/photos/

A saved profile brings the app's Transfer settings with it (parallelism,
part size, storage class, encryption, upload rules, bandwidth limit,
download verification), so a file sent from cron lands the way the same
file dragged into the window would.

Exit status: 0 when everything asked for was done, 1 when an operation
failed, 2 for a usage error.
"""

import argparse
import fnmatch
import getpass
import glob
import os
import posixpath
import re
import sys
import threading
import time

from PyQt6.QtCore import QSettings

from core.bucket_names import may_be_same_bucket, split_location
from core.credentials import code_problem
from core.integrity import file_matches_etag
from core.locations import parse_s3_location
from core.naming import _human_bytes
from core.parts import upload_part_size
from core.sync_plan import (
    LOCAL_DELETE_FLOOR, LOCAL_DELETE_RATIO,
    build_sync_plan, compare_listed_etags, listed_etag, local_delete_guard,
    local_form, make_sync_check, summarize_sync_plan,
)
from core.transfer_filter import build_filter
from core.transfer_settings import (
    apply_transfer_settings, rate_limit_now, read_transfer_settings,
)
from model import FSObjectType, Model, run_parallel, safe_local_path
from profile_switcher import decrypt_profile, load_profiles
from settings_store import SettingsStore
from utils import (
    CredentialError, CredentialStore, credential_mint, restrict_config_dir,
    run_credential_process, scan_local_tree,
)

EXIT_OK, EXIT_FAILED, EXIT_USAGE = 0, 1, 2

# SigV4 refuses a presigned link that lives longer than a week.
MAX_PRESIGN_SECONDS = 7 * 24 * 3600
_EXPIRES = re.compile(r"\s*(\d+)\s*([smhd]?)\s*")
_EXPIRES_UNITS = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400}
# Part sizes a multipart ETag is rebuilt at for `sync --checksum`, beside the
# profile's own: the app's default and the aws-cli / boto3 one are both 8 MiB.
_COMMON_PART_SIZES = (8 * 1024 * 1024, 16 * 1024 * 1024)
# What --checksum subtracts from a destination's mtime to make the planner
# read "the source is newer" for a pair whose content differs.
_STALE = 10 ** 9

_EPILOG = """\
locations:
  s3://bucket/key        one object
  s3://bucket/prefix/    everything under a prefix (cp, mv and rm want -r)
  s3://bucket/logs/*.gz  a wildcard: * and ? match within the key, and *
                         also crosses "/". Quote it, or the shell expands it
                         against local files first. A quoted local wildcard
                         ('logs/*.gz') is expanded here too.

filters (cp, mv, rm, sync, du):
  --exclude and --include take a glob matched against the path below the
  source (*.tmp at any depth, cache/ for a whole folder). Everything is
  included to start with and the LAST rule that matches a file decides, so
      --exclude '*' --include '*.jpg'
  moves only the JPEGs, and the two the other way round moves nothing.

Both sides of cp, mv and sync may be s3:// locations of the same profile;
the copy is then made by the service and no bytes pass through here.

exit status: 0 done, 1 an operation failed, 2 usage error
"""


# How often a run looks whether the bandwidth schedule entered a new window.
RATE_CHECK_SECONDS = 30


class CliError(Exception):
    """A failure worth one line on stderr and a non-zero exit."""

    def __init__(self, message, code=EXIT_FAILED):
        super().__init__(message)
        self.code = code


def is_remote(text) -> bool:
    return str(text or "").lower().startswith(("s3://", "s3a://"))


def has_wildcard(text) -> bool:
    return "*" in str(text) or "?" in str(text)


def split_wildcard(key):
    """``("logs/", "*.gz")`` for ``logs/*.gz``: the prefix to list, and the
    pattern for what is listed under it."""
    first = min(i for i, char in enumerate(key) if char in "*?")
    cut = key.rfind("/", 0, first) + 1
    return key[:cut], key[cut:]


def wildcard_matcher(pattern):
    """
    ``match(rel)`` for a key wildcard. Only ``*`` and ``?`` are special: a
    bracket is a character of the name ("Photos [2024]/*"), where fnmatch
    alone would read it as a class. Case matters, as it does in a key.
    """
    regex = re.compile(fnmatch.translate(pattern.replace("[", "[[]")))
    return lambda rel: regex.match(rel) is not None


def parse_expires(text) -> int:
    """Seconds from ``900``, ``15m``, ``12h`` or ``7d``."""
    match = _EXPIRES.fullmatch(str(text).lower())
    if not match:
        raise argparse.ArgumentTypeError(
            f"{text!r} is not a duration; write seconds, or 15m, 12h, 7d")
    seconds = int(match.group(1)) * _EXPIRES_UNITS[match.group(2)]
    if not 1 <= seconds <= MAX_PRESIGN_SECONDS:
        raise argparse.ArgumentTypeError(
            "a link can live from 1 second to 7 days")
    return seconds


class _FilterAction(argparse.Action):
    """--include and --exclude into ONE list: their order is the meaning."""

    def __call__(self, parser, namespace, values, option_string=None):
        rules = list(getattr(namespace, self.dest, None) or [])
        rules.append((option_string.lstrip("-"), values))
        setattr(namespace, self.dest, rules)


def _add_filters(command):
    command.add_argument("--exclude", dest="filters", action=_FilterAction,
                         default=[], metavar="PATTERN",
                         help="glob to leave out (repeatable)")
    command.add_argument("--include", dest="filters", action=_FilterAction,
                         default=[], metavar="PATTERN",
                         help="glob to keep after an earlier --exclude "
                              "(repeatable; the last matching rule wins)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="s3duck-cli",
        description="List, copy, move, sync, delete and measure S3 objects "
                    "with S3 Duck's profiles and transfer settings.",
        epilog=_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter)
    who = parser.add_argument_group("connection")
    who.add_argument("--profile", help="a profile saved in the S3 Duck app; "
                                       "its Transfer settings apply")
    who.add_argument("--settings", metavar="INI",
                     help="read profiles from this settings file instead of "
                          "the app's own")
    who.add_argument("--endpoint", help="endpoint URL, without a profile; "
                                        "keys come from AWS_ACCESS_KEY_ID / "
                                        "AWS_SECRET_ACCESS_KEY")
    who.add_argument("--region", default="us-east-1")
    who.add_argument("--path-style", action="store_true",
                     help="path-style addressing (MinIO and similar)")
    who.add_argument("--no-verify-ssl", action="store_true")
    parser.add_argument("-q", "--quiet", action="store_true",
                        help="print only errors")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("profiles", help="list the saved profiles")

    ls = sub.add_parser("ls", help="list buckets, or a prefix")
    ls.add_argument("location", nargs="?", default="",
                    help="s3://bucket/prefix/ (omit for the bucket list)")
    ls.add_argument("-r", "--recursive", action="store_true")

    cp = sub.add_parser(
        "cp", help="copy files, or with -r folders",
        description="Copy local files up, objects down, or objects to "
                    "another s3:// location of the same profile "
                    "(server-side). With several sources or a wildcard the "
                    "destination is a folder.")
    cp.add_argument("source", nargs="+",
                    help="local paths, or s3:// locations; wildcards allowed")
    cp.add_argument("destination")
    cp.add_argument("-r", "--recursive", action="store_true")
    cp.add_argument("--dry-run", action="store_true",
                    help="print what would be copied and change nothing")
    _add_filters(cp)

    mv = sub.add_parser(
        "mv", help="move files or objects: copy, then delete the source",
        description="Move local files up, objects down, or objects to "
                    "another s3:// location of the same profile. A source "
                    "is deleted only after its own copy succeeded.")
    mv.add_argument("source", nargs="+",
                    help="local paths, or s3:// locations; wildcards allowed")
    mv.add_argument("destination")
    mv.add_argument("-r", "--recursive", action="store_true")
    mv.add_argument("--dry-run", action="store_true",
                    help="print what would be moved and change nothing")
    _add_filters(mv)

    rm = sub.add_parser(
        "rm", help="delete objects",
        description="Delete objects. Asks before deleting unless --force is "
                    "given; with no terminal to ask on (cron) it refuses "
                    "without --force. On a versioned bucket this adds "
                    "delete markers and the versions stay.")
    rm.add_argument("location", nargs="+",
                    help="s3://bucket/key, a prefix with -r, or a wildcard")
    rm.add_argument("-r", "--recursive", action="store_true",
                    help="delete everything under the prefix")
    rm.add_argument("--dry-run", action="store_true",
                    help="print what would be deleted and change nothing")
    rm.add_argument("-f", "--force", action="store_true",
                    help="do not ask for confirmation")
    _add_filters(rm)

    du = sub.add_parser(
        "du", help="total size and object count under a prefix",
        description="Print size, object count and location for each prefix.")
    du.add_argument("location", nargs="+",
                    help="s3://bucket/prefix/ or a wildcard")
    du.add_argument("-b", "--breakdown", action="store_true",
                    help="also a line for each top-level folder")
    du.add_argument("--bytes", action="store_true",
                    help="exact byte counts instead of KB / MB / GB")
    _add_filters(du)

    presign = sub.add_parser(
        "presign", help="print a temporary download link for an object")
    presign.add_argument("location", help="s3://bucket/key")
    presign.add_argument("--expires", type=parse_expires, default=3600,
                         metavar="TIME",
                         help="how long the link works: seconds, or 15m, "
                              "12h, 7d (default 1h, at most 7d)")

    sync = sub.add_parser(
        "sync", help="make the destination match the source",
        description="Make the destination match the source: local to s3://, "
                    "s3:// to local, or s3:// to s3:// within the profile "
                    "(server-side copies).")
    sync.add_argument("source")
    sync.add_argument("destination")
    sync.add_argument("--delete", action="store_true",
                      help="also delete what the source no longer has")
    sync.add_argument("--dry-run", action="store_true",
                      help="print the plan and change nothing")
    sync.add_argument("--force", action="store_true",
                      help="with --delete, allow a run that deletes more than "
                           f"{LOCAL_DELETE_FLOOR} files and "
                           f"{int(LOCAL_DELETE_RATIO * 100)}%% of the "
                           "destination")
    sync.add_argument("--checksum", action="store_true",
                      help="compare same-size files by content (ETag) "
                           "instead of by modification time; a file whose "
                           "ETag cannot be reproduced (SSE-KMS, a multipart "
                           "upload of unknown part size) is transferred")
    _add_filters(sync)
    return parser


def open_settings(path=None):
    if path:
        return QSettings(path, QSettings.Format.IniFormat)
    return QSettings("s3duck", "s3duck")


def unlock(settings, environ=None):
    """
    Make the credential key available, asking for a passphrase if needed.

    ``S3DUCK_PASSPHRASE`` answers for an unattended run; without it a
    passphrase-sealed store asks on the terminal, and a cron job with no
    terminal fails here with a message rather than hanging.
    """
    environ = os.environ if environ is None else environ

    def ask(prompt):
        if environ.get("S3DUCK_PASSPHRASE"):
            return environ["S3DUCK_PASSPHRASE"]
        if not sys.stdin.isatty():
            raise CliError("the credential store is sealed with a passphrase; "
                           "set S3DUCK_PASSPHRASE for an unattended run")
        return getpass.getpass(prompt + " ")

    try:
        CredentialStore(settings, ask_passphrase=ask).load_key()
    except CredentialError as exc:
        raise CliError(str(exc)) from exc


def ask_mfa_code(role):
    """The one-time code for *role*, from the terminal; "" without one."""
    if not sys.stdin.isatty():
        return ""
    code = getpass.getpass(f"MFA code for {role.mfa_serial}: ").strip()
    problem = code_problem(code)
    if problem:
        raise CliError(problem)
    return code


def start_session(model, profile):
    """
    Let the profile's keys renew themselves during a long run, and assume its
    role. One that takes an MFA code is started here, before any work, so an
    unattended run fails with the reason instead of part of the way through.
    """
    def mint():
        return run_credential_process(profile.credential_process)

    source = model.use_profile_credentials(
        profile, mint if profile.credential_process
        else credential_mint("", profile.aws_profile))
    if source is None or not source.needs_code:
        return
    source.ask_code = ask_mfa_code
    if source.has_keys:
        return
    if not sys.stdin.isatty():
        raise CliError(
            f"profile {profile.name!r} needs an MFA code, and there is no "
            "terminal to ask for one; use a profile without MFA for an "
            "unattended run")
    try:
        source.renew(ask_mfa_code(source.role), seen=source.generation)
    except CliError:
        raise
    except Exception as exc:
        raise CliError(f"could not start the session: {exc}") from exc


def model_for_profile(settings, name, bucket=""):
    raws = [r for r in load_profiles(settings) if str(r.get("name")) == name]
    if not raws:
        raise CliError(f"no profile named {name!r}")
    unlock(settings)
    try:
        profile = decrypt_profile(settings, raws[0])
    except Exception as exc:
        raise CliError(f"could not read profile {name!r}: {exc}") from exc
    access, secret, token = (profile.access_key, profile.secret_key,
                             profile.session_token)
    if profile.credential_process:
        try:
            minted = run_credential_process(profile.credential_process)
        except Exception as exc:
            raise CliError(f"credential_process failed: {exc}") from exc
        access, secret, token = (minted["access_key"], minted["secret_key"],
                                 minted["session_token"])
        profile.session_expires = minted.get("expires", "")
    model = Model(profile.url, profile.region, access, secret, bucket,
                  profile.no_ssl_check, profile.use_path, session_token=token,
                  read_only=profile.read_only,
                  requester_pays=profile.requester_pays,
                  proxy_url=profile.proxy_url, ca_bundle=profile.ca_bundle)
    start_session(model, profile)
    model.set_cdn(profile.cdn_distribution, profile.cdn_path_map)
    # The window's Transfer settings: without them a cron upload ignored the
    # storage class, encryption, upload rules, part size and bandwidth limit
    # the same profile uses in the app.
    values = read_transfer_settings(SettingsStore(settings).get, name)
    apply_transfer_settings(model, values)
    if values["rate_schedule"]:
        threading.Thread(target=follow_rate_schedule, args=(model, values),
                         daemon=True).start()
    return model


def follow_rate_schedule(model, values, sleep=time.sleep):
    """Move *model*'s bandwidth limit with the clock, for a run that lasts
    past the edge of a window. Runs until the process ends."""
    current = rate_limit_now(values)
    while True:
        sleep(RATE_CHECK_SECONDS)
        wanted = rate_limit_now(values)
        if wanted == current:
            continue
        current = wanted
        limiter = model.rate_limiter
        if not wanted and limiter is not None:
            # A file in flight holds this very limiter: lift it in place.
            limiter.set_rate(0)
        model.set_rate_limit(wanted * 1024)


def model_for_args(args, bucket="", environ=None):
    environ = os.environ if environ is None else environ
    if args.profile:
        return model_for_profile(open_settings(args.settings), args.profile,
                                 bucket)
    if not args.endpoint:
        raise CliError("name a --profile, or an --endpoint with keys in the "
                       "environment", EXIT_USAGE)
    access = environ.get("AWS_ACCESS_KEY_ID", "")
    secret = environ.get("AWS_SECRET_ACCESS_KEY", "")
    if not access or not secret:
        raise CliError("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are not set")
    return Model(args.endpoint, args.region, access, secret, bucket,
                 args.no_verify_ssl, args.path_style,
                 session_token=environ.get("AWS_SESSION_TOKEN", ""))


def remote(text):
    bucket, prefix = parse_s3_location(text, "")
    if not bucket:
        raise CliError(f"not an s3:// location: {text}")
    return bucket, prefix


def object_key(text):
    """The exact key an s3:// argument names (no trailing slash added)."""
    raw = str(text).split("://", 1)[1]
    bucket, key = split_location(raw)
    if not bucket:
        raise CliError(f"not an s3:// location: {text}")
    return bucket, key


class Cli:
    def __init__(self, args, out=None, err=None, model_factory=None):
        self.args = args
        self.out = out or sys.stdout
        self.err = err or sys.stderr
        self._factory = model_factory or (lambda bucket: model_for_args(args, bucket))
        self._models = {}
        self._rules = list(getattr(args, "filters", None) or [])
        self._excluded = build_filter(self._rules)
        # Transfers run several files at once; one line at a time on stdout.
        self._print_lock = threading.Lock()
        # {bucket: [core.cdn.changed_keys row, ...]} of what was written.
        self._changes = {}

    def say(self, text):
        if not self.args.quiet:
            with self._print_lock:
                print(text, file=self.out)

    def warn(self, text):
        with self._print_lock:
            self.err.write(text)

    @staticmethod
    def _workers(model) -> int:
        """Files in flight at once: the profile's parallel-files setting.

        One at a time made a folder of small files cost a full round trip
        per file back to back; the window has always run several.
        """
        try:
            return max(1, int(getattr(model, "parallel_files", 1) or 1))
        except (TypeError, ValueError):
            return 1

    def model(self, bucket=""):
        """The model bound to *bucket*; one per bucket for the whole run."""
        if bucket not in self._models:
            model = self._factory(bucket)
            if bucket:
                model.enter_bucket(bucket)
            self._models[bucket] = model
        return self._models[bucket]

    def run(self) -> int:
        try:
            return getattr(self, "cmd_" + self.args.command)()
        finally:
            self._invalidate_cdn()

    def _changed(self, bucket, key):
        with self._print_lock:
            self._changes.setdefault(bucket, []).append((bucket, key, False))

    def _invalidate_cdn(self):
        """
        Clear what this run changed out of the profile's CloudFront cache.

        A failure is a warning: the objects are where they were asked to go,
        and an exit status of 1 would have a script send them again.
        """
        changes, self._changes = self._changes, {}
        rows = [row for found in changes.values() for row in found]
        model = next((self._models[bucket] for bucket in changes
                      if bucket in self._models), None)
        if not rows or not getattr(model, "cdn_distribution", ""):
            return
        try:
            paths = model.cdn_paths(rows)
            if not paths:
                return
            model.invalidate_cdn(paths)
        except Exception as exc:
            self.warn(f"CDN {model.cdn_distribution} was not invalidated: "
                      f"{exc}\n")
        else:
            self.say(f"invalidating {', '.join(paths)} on "
                     f"{model.cdn_distribution}")

    def cmd_profiles(self):
        for raw in load_profiles(open_settings(self.args.settings)):
            flags = []
            if str(raw.get("read_only")).lower() == "true":
                flags.append("read-only")
            print(f"{raw.get('name')}\t{raw.get('url')}\t{raw.get('region')}"
                  + (f"\t[{', '.join(flags)}]" if flags else ""), file=self.out)
        return EXIT_OK

    def cmd_ls(self):
        if not self.args.location:
            for item in self.model().list_buckets():
                print(item.name, file=self.out)
            return EXIT_OK
        bucket, prefix = remote(self.args.location)
        model = self.model(bucket)
        if self.args.recursive:
            for rel, (size, _mtime) in sorted(model.list_tree(prefix).items()):
                print(f"{size:>14}  {prefix}{rel}", file=self.out)
            return EXIT_OK
        for item in model.list(prefix):
            kind = "PRE" if item.type_ == FSObjectType.FOLDER else str(item.size)
            print(f"{kind:>14}  {prefix}{item.name}"
                  + ("/" if kind == "PRE" else ""), file=self.out)
        return EXIT_OK

    def _remote_tree(self, text, recursive=True):
        """
        ``(bucket, base, tree)`` for an s3:// argument that names many
        objects -- a wildcard, or a prefix -- with ``tree`` keyed by the path
        below ``base``; ``tree`` is None for one that names a single key.
        """
        bucket, key = object_key(text)
        if has_wildcard(bucket):
            raise CliError(f"a wildcard cannot name the bucket: {text}",
                           EXIT_USAGE)
        model = self.model(bucket)
        if has_wildcard(key):
            base, pattern = split_wildcard(key)
            match = wildcard_matcher(pattern)
            tree = {rel: entry for rel, entry in model.list_tree(base).items()
                    if match(rel)}
            if not tree:
                raise CliError(f"nothing matches {text}")
            return bucket, base, tree
        if recursive or not key or key.endswith("/"):
            base = key if not key or key.endswith("/") else key + "/"
            tree = model.list_tree(base)
            if not tree:
                # A typo'd prefix used to exit 0 with an empty folder: the
                # nightly backup that copies nothing and reports success.
                raise CliError(f"nothing found under s3://{bucket}/{base}")
            return bucket, base, tree
        return bucket, key, None

    def _remote_sources(self, sources):
        """``([(bucket, key, rel, size)], many)`` for s3:// source arguments.

        ``rel`` is where the object lands below the destination; ``many``
        says the destination has to be a folder.
        """
        items, many = [], len(sources) > 1
        for text in sources:
            bucket, base, tree = self._remote_tree(text, self.args.recursive)
            if tree is None:
                items.append((bucket, base, posixpath.basename(base), None))
                continue
            many = True
            # Two folders copied into one place keep their names, as
            # `cp -r a b dest/` does; one folder alone empties into it.
            stem = ""
            if len(sources) > 1 and base and not has_wildcard(text):
                stem = posixpath.basename(base.rstrip("/")) + "/"
            for rel in sorted(tree):
                items.append((bucket, base + rel, stem + rel, tree[rel][0]))
        return [item for item in items if not self._excluded(item[2])], many

    def _local_sources(self, sources):
        """``([(path, rel)], many)`` for local source arguments."""
        paths, globbed = [], set()
        for text in sources:
            if not os.path.lexists(text) and any(c in text for c in "*?["):
                found = sorted(glob.glob(text, recursive=True))
                if not found:
                    raise CliError(f"nothing matches {text}")
                paths.extend(found)
                globbed.update(found)
            else:
                paths.append(text)
        named = len(paths) > 1 or bool(globbed)
        items, many = [], named
        for path in paths:
            if not os.path.isdir(path):
                items.append((path, os.path.basename(path)))
                continue
            if not self.args.recursive:
                if path in globbed:
                    self.warn(f"skipped folder (use -r): {path}\n")
                    continue
                raise CliError(f"{path} is a folder; use -r", EXIT_USAGE)
            many = True
            stem = (os.path.basename(os.path.normpath(path)) + "/"
                    if named else "")
            for rel in sorted(scan_local_tree(path, strict=True)):
                items.append((os.path.join(path, *rel.split("/")), stem + rel))
        return [item for item in items if not self._excluded(item[1])], many

    def cmd_cp(self):
        return self._transfer(move=False)

    def cmd_mv(self):
        return self._transfer(move=True)

    def _transfer(self, move):
        name = "mv" if move else "cp"
        sources, dst = list(self.args.source), self.args.destination
        sides = {is_remote(text) for text in sources}
        if len(sides) > 1:
            raise CliError(f"{name}: the sources must be all local or all "
                           "s3://", EXIT_USAGE)
        from_remote, to_remote = sides.pop(), is_remote(dst)
        if not from_remote and not to_remote:
            raise CliError(f"{name} copies between a local path and s3://, or "
                           "between two s3:// locations; at least one side "
                           "must be remote", EXIT_USAGE)
        failed = 0
        ops = []
        if from_remote:
            items, many = self._remote_sources(sources)
            if move and any(getattr(self.model(bucket), "read_only", False)
                            for bucket in {item[0] for item in items}):
                raise CliError("this profile is read-only; mv would have to "
                               "delete the source")
        else:
            items, many = self._local_sources(sources)
        if to_remote:
            dst_bucket, dst_key = object_key(dst)
            folder = not dst_key or dst_key.endswith("/")
            dst_prefix = dst_key if folder else dst_key + "/"

            def landing(rel):
                if many:
                    return dst_prefix + rel
                return dst_key + rel if folder else dst_key

        if from_remote and to_remote:
            for bucket, key, rel, size in items:
                target = landing(rel)
                ops.append({
                    "kind": "copy", "src": f"s3://{bucket}/{key}",
                    "dst": f"s3://{dst_bucket}/{target}",
                    "remote": (bucket, key), "wrote": (dst_bucket, target),
                    "run": self._copy_op(bucket, key, dst_bucket, target, size)})
            # A copy that lands on one of its own sources overwrites it
            # before, or after, it is read -- and a move then deletes it.
            taken = {}
            for op in ops:
                bucket, key = op["remote"]
                taken.setdefault(key, set()).add(bucket)
            for op in ops:
                bucket, key = op["wrote"]
                if any(may_be_same_bucket(bucket, other)
                       for other in taken.get(key, ())):
                    raise CliError(f"{name}: the destination overlaps the "
                                   f"source at {op['dst']}")
        elif to_remote:
            model = self.model(dst_bucket)
            for path, rel in items:
                target = landing(rel)
                ops.append({
                    "kind": "upload", "src": path,
                    "dst": f"s3://{dst_bucket}/{target}", "local": path,
                    "wrote": (dst_bucket, target),
                    "run": (lambda path=path, target=target:
                            model.upload_file(path, target))})
        else:
            for bucket, key, rel, size in items:
                if many:
                    path, folder_path = safe_local_path(dst, rel), dst
                    if not path:
                        self.warn(f"skipped (escapes {dst}): {rel}\n")
                        failed += 1
                        continue
                elif os.path.isdir(dst):
                    path, folder_path = os.path.join(dst, rel), dst
                else:
                    path = dst
                    folder_path = os.path.dirname(os.path.abspath(dst))
                ops.append({
                    "kind": "download", "src": f"s3://{bucket}/{key}",
                    "dst": path, "remote": (bucket, key),
                    "run": self._download_op(bucket, key, path, folder_path,
                                             size)})
        seen = set()
        for op in ops:
            # Two sources with one name would be one file at the destination;
            # a move would then have deleted both and kept one.
            landing_at = op["dst"]
            if op["kind"] == "download" and sys.platform in (
                    "darwin", "win32"):
                # "Readme" and "README" are one file on these disks.
                landing_at = landing_at.casefold()
            if landing_at in seen:
                raise CliError(f"{name}: more than one source would land on "
                               f"{op['dst']}")
            seen.add(landing_at)
        verb = "move" if move else None
        if self.args.dry_run:
            for op in ops:
                print(f"{verb or op['kind']}\t{op['src']}\t{op['dst']}",
                      file=self.out)
            self.say(f"dry run: {len(ops)} file(s)")
            return EXIT_FAILED if failed else EXIT_OK
        done = []
        lock = threading.Lock()

        def _one(op):
            nonlocal failed
            label = verb or op["kind"]
            try:
                self.say(f"{label} {op['src']} -> {op['dst']}")
                op["run"]()
            except Exception as exc:
                with lock:
                    failed += 1
                self.warn(f"{label} {op['src']} failed: {exc}\n")
            else:
                with lock:
                    done.append(op)
                if "wrote" in op:
                    self._changed(*op["wrote"])

        workers = self._workers(next(iter(self._models.values()), None))
        run_parallel(ops, _one, workers)
        if move:
            failed += self._remove_moved(done)
        return EXIT_FAILED if failed else EXIT_OK

    def _copy_op(self, bucket, key, dst_bucket, dst_key, size):
        model = self.model(bucket)

        def _run():
            # Server-side: CopyObject, or UploadPartCopy past its 5 GB limit.
            # The listing's size spares the request that finds that limit.
            if size is None:
                model.copy_object(key, dst_key, dst_bucket=dst_bucket)
            else:
                model.copy_object(key, dst_key, dst_bucket=dst_bucket,
                                  size=size)
        return _run

    def _download_op(self, bucket, key, path, folder_path, size):
        model = self.model(bucket)

        def _run():
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            if size is None:
                model.download_file(key, path, folder_path)
            else:
                # The listing's size spares each small file its HEAD.
                model.download_file(key, path, folder_path, size=size)
        return _run

    def _remove_moved(self, done) -> int:
        """Delete the sources of the moves that succeeded; how many stayed."""
        left = 0
        by_bucket = {}
        for op in done:
            if "local" in op:
                try:
                    os.remove(op["local"])
                except OSError as exc:
                    left += 1
                    self.warn(f"moved, but could not remove {op['local']}: "
                              f"{exc}\n")
            else:
                bucket, key = op["remote"]
                by_bucket.setdefault(bucket, []).append(key)
        for bucket, keys in by_bucket.items():
            left += self._delete_batched(
                self.model(bucket), keys,
                f"moved, but could not delete from s3://{bucket}/")
        return left

    def _delete_batched(self, model, keys, complaint) -> int:
        """One DeleteObjects per thousand keys; how many were NOT deleted."""
        if not keys:
            return 0
        gone = set()

        keys = list(keys)

        def deleted(index):
            gone.add(index)
            self._changed(model.bucket, keys[index])

        try:
            model.delete_keys(keys, done_cb=deleted)
        except Exception as exc:
            missed = len(keys) - len(gone)
            self.warn(f"{complaint} {missed} file(s): {exc}\n")
            return missed
        return 0

    def _confirm(self, question):
        if self.args.force:
            return
        if not sys.stdin.isatty():
            raise CliError("nobody to confirm the delete with; check it with "
                           "--dry-run, then pass --force")
        self.err.write(question + " [y/N] ")
        self.err.flush()
        if sys.stdin.readline().strip().lower() not in ("y", "yes"):
            raise CliError("cancelled; nothing was deleted")

    def cmd_rm(self):
        targets = []        # (bucket, key, size); a key ending "/" is a marker
        for text in self.args.location:
            if not is_remote(text):
                raise CliError(f"rm deletes s3:// objects only: {text}",
                               EXIT_USAGE)
            bucket, key = object_key(text)
            if has_wildcard(bucket):
                raise CliError(f"a wildcard cannot name the bucket: {text}",
                               EXIT_USAGE)
            model = self.model(bucket)
            if has_wildcard(key):
                base, pattern = split_wildcard(key)
                match = wildcard_matcher(pattern)
                found = [(k, size) for k, size in model.get_keys(base)
                         if k and not k.endswith("/") and match(k[len(base):])]
                if not found:
                    raise CliError(f"nothing matches {text}")
            elif self.args.recursive:
                base = key if not key or key.endswith("/") else key + "/"
                # Folder markers go with an unfiltered tree; under a filter
                # the folders that still hold something keep theirs.
                found = [(k, size) for k, size in model.get_keys(base)
                         if k and (not self._rules or not k.endswith("/"))]
                if not found:
                    raise CliError(f"nothing found under s3://{bucket}/{base}")
            elif not key or key.endswith("/"):
                raise CliError(f"{text} is a prefix; use -r", EXIT_USAGE)
            else:
                base = key[:len(key) - len(posixpath.basename(key))]
                found = [(k, size) for k, size in model.get_keys(key)
                         if k == key]
                if not found:
                    raise CliError(
                        f"nothing found at {text} (a prefix wants -r)")
            for found_key, size in found:
                if found_key.endswith("/") or not self._excluded(
                        found_key[len(base):]):
                    targets.append((bucket, found_key, int(size or 0)))
        targets = sorted(set(targets))
        total = _human_bytes(sum(size for _b, _k, size in targets))
        if self.args.dry_run or not targets:
            for bucket, key, _size in targets:
                print(f"delete\ts3://{bucket}/{key}", file=self.out)
            self.say(f"{'dry run: ' if self.args.dry_run else ''}"
                     f"{len(targets)} object(s), {total}")
            return EXIT_OK
        self._confirm(f"delete {len(targets)} object(s), {total}, from "
                      f"{', '.join(self.args.location)}?")
        failed = 0
        for bucket in sorted({bucket for bucket, _k, _s in targets}):
            model = self.model(bucket)
            keys = [key for b, key, _s in targets if b == bucket]
            for key in keys:
                self.say(f"delete s3://{bucket}/{key}")
            failed += self._delete_batched(
                model, [key for key in keys if not key.endswith("/")],
                f"delete failed in s3://{bucket}/ for")
            # delete_keys reads a trailing "/" as "everything under it";
            # a marker is one exact key, and is deleted as one.
            markers = [key for key in keys if key.endswith("/")]
            if markers:
                try:
                    model.delete_exact(markers)
                except Exception as exc:
                    failed += len(markers)
                    self.warn(f"delete failed in s3://{bucket}/ for "
                              f"{len(markers)} folder marker(s): {exc}\n")
        self.say(f"{len(targets) - failed} of {len(targets)} object(s) deleted")
        return EXIT_FAILED if failed else EXIT_OK

    def cmd_du(self):
        def line(size, count, where):
            shown = str(size) if self.args.bytes else _human_bytes(size)
            print(f"{shown:>14}  {count:>9}  {where}", file=self.out)

        for text in self.args.location:
            if not is_remote(text):
                raise CliError(f"du measures s3:// locations only: {text}",
                               EXIT_USAGE)
            bucket, key = object_key(text)
            if has_wildcard(bucket):
                raise CliError(f"a wildcard cannot name the bucket: {text}",
                               EXIT_USAGE)
            model = self.model(bucket)
            if has_wildcard(key):
                base, pattern = split_wildcard(key)
                match, where = wildcard_matcher(pattern), text
            else:
                base = remote(text)[1]
                match, where = (lambda _rel: True), f"s3://{bucket}/{base}"
            groups = {}
            total = count = 0
            for rel, entry in model.list_tree(base).items():
                if not match(rel) or self._excluded(rel):
                    continue
                size = int(entry[0])
                total += size
                count += 1
                head, sep, _rest = rel.partition("/")
                group = groups.setdefault(head + sep if sep else "", [0, 0])
                group[0] += size
                group[1] += 1
            if self.args.breakdown:
                for name in sorted(groups):
                    line(groups[name][0], groups[name][1],
                         f"s3://{bucket}/{base}{name}" if name
                         else f"s3://{bucket}/{base} (files directly here)")
            line(total, count, where)
        return EXIT_OK

    def cmd_presign(self):
        text = self.args.location
        if not is_remote(text):
            raise CliError(f"not an s3:// location: {text}", EXIT_USAGE)
        bucket, key = object_key(text)
        if not key or key.endswith("/") or has_wildcard(key):
            raise CliError("presign needs one object: s3://bucket/key",
                           EXIT_USAGE)
        print(self.model(bucket).presigned_get_url(key, self.args.expires),
              file=self.out)
        return EXIT_OK

    def _by_content(self, model, local, local_tree, remote_tree, upward):
        """
        The two trees as the planner wants them, with --checksum's verdict
        written into the DESTINATION's mtime: equal to the source's where
        the bytes are the same, long before it where they are not or cannot
        be shown to be. Sizes are left alone, so a size difference still
        reads as one.

        A local file is hashed against the listed ETag -- a plain MD5
        directly, a multipart one rebuilt at the part sizes an upload would
        have used. Nothing else proves two copies equal, so an ETag that is
        no digest of the bytes (SSE-KMS, SSE-C) or was cut at an unknown
        part size means the file is transferred.
        """
        chunks = {int(getattr(model, "multipart_chunksize_bytes", 0) or 0),
                  *_COMMON_PART_SIZES}
        local_out = dict(local_tree)
        remote_out = {rel: tuple(entry[:2])
                      for rel, entry in remote_tree.items()}
        for rel, entry in remote_tree.items():
            here = rel if upward else local_form(rel)
            if here not in local_tree:
                continue
            size, mtime = int(entry[0]), entry[1]
            local_size, local_mtime = local_tree[here]
            if int(local_size) != size:
                continue
            path = os.path.join(local, *here.split("/"))
            guesses = [upload_part_size(size, chunk) for chunk in chunks
                       if chunk]
            try:
                same = file_matches_etag(path, listed_etag(entry),
                                         guesses) is True
            except OSError:
                same = False
            if upward:
                remote_out[rel] = (size, local_mtime if same
                                   else local_mtime - _STALE)
            else:
                local_out[here] = (local_size, mtime if same
                                   else mtime - _STALE)
        return local_out, remote_out

    def _gate(self, plan, destination, delete_action):
        """
        The actions of *plan* that still have to run, or None when the run
        ends here (a dry run, or nothing to do -- both already printed).
        Raises when --delete would take more than an unattended run may.
        """
        actions = [a for a in plan if a.get("action") != "skip"]
        if self.args.delete and not self.args.dry_run and not self.args.force:
            # The same refusal the window's unattended watch makes: a typo'd
            # prefix, an emptied bucket or an unmounted folder makes every
            # destination file an "extra", and cron would delete them all.
            managed = sum(1 for rel in destination if not self._excluded(rel))
            allowed, deletes = local_delete_guard(
                actions, managed, action=delete_action)
            if not allowed:
                raise CliError(
                    f"refusing to delete {deletes} of {managed} file(s) at "
                    "the destination in one run; check the paths with "
                    "--dry-run, then pass --force if that is really meant")
        summary = ", ".join(f"{count} {name}" for name, count in
                            sorted(summarize_sync_plan(plan).items()) if count)
        if self.args.dry_run or not actions:
            for action in actions:
                print(f"{action['action']}\t{action['rel']}", file=self.out)
            self.say(f"{'dry run: ' if self.args.dry_run else ''}"
                     f"{len(actions)} change(s); {summary}")
            return None
        return actions

    def cmd_sync(self):
        src, dst = self.args.source, self.args.destination
        if is_remote(src) and is_remote(dst):
            return self._sync_remote(src, dst)
        if is_remote(src) == is_remote(dst):
            raise CliError("sync runs between a local folder and s3://, or "
                           "between two s3:// locations", EXIT_USAGE)
        upward = is_remote(dst)
        local = src if upward else dst
        bucket, prefix = remote(dst if upward else src)
        model = self.model(bucket)
        if upward or os.path.isdir(local):
            local_tree = scan_local_tree(local, strict=True)
        else:
            local_tree = {}
        remote_tree = model.list_tree(prefix, with_etag=True)
        content_check = None
        if self.args.checksum:
            planned = self._by_content(model, local, local_tree, remote_tree,
                                       upward)
        else:
            planned = (local_tree, remote_tree)
            # An object written by the last sync is newer than the file it
            # came from; the same bytes are not fetched back for that.
            content_check = make_sync_check(local, model, prefix)
        # A callable, not a joined string: the matcher splits a string on
        # whitespace, which turned "My Documents/" into "My" and "Documents/".
        plan = build_sync_plan(
            *planned, direction="upload" if upward else "download",
            delete_extra=self.args.delete, exclude=self._excluded,
            content_check=content_check)
        actions = self._gate(plan, remote_tree if upward else local_tree,
                             "delete_remote" if upward else "delete_local")
        if actions is None:
            return EXIT_OK
        failed = 0
        failed_lock = threading.Lock()
        transfers = []
        remote_deletes = []
        for action in actions:
            rel, kind = action["rel"], action["action"]
            # The containment check guards what is WRITTEN or REMOVED here.
            # Applied to every action it also refused to upload a symlinked
            # source file (which the scan had listed) and to delete a remote
            # extra whose key is not a legal local name.
            if kind in ("download", "delete_local"):
                path = safe_local_path(local, rel)
                if not path:
                    self.warn(f"skipped (escapes {local}): {rel}\n")
                    failed += 1
                    continue
            else:
                path = os.path.join(local, *rel.split("/"))
            if kind == "delete_remote":
                remote_deletes.append(rel)
            else:
                transfers.append((rel, kind, path))

        def _one(item):
            nonlocal failed
            rel, kind, path = item
            try:
                self.say(f"{kind} {rel}")
                if kind == "upload":
                    model.upload_file(path, prefix + rel)
                    self._changed(bucket, prefix + rel)
                elif kind == "download":
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    known = remote_tree.get(rel)
                    model.download_file(prefix + rel, path, local,
                                        size=known[0] if known else None)
                elif kind == "delete_local":
                    os.remove(path)
            except Exception as exc:
                with failed_lock:
                    failed += 1
                self.warn(f"{kind} {rel} failed: {exc}\n")

        run_parallel(transfers, _one, self._workers(model))
        # One DeleteObjects per thousand extras, not a request each.
        for rel in remote_deletes:
            self.say(f"delete_remote {rel}")
        failed += self._delete_batched(
            model, [prefix + rel for rel in remote_deletes],
            "delete_remote failed for")
        self.say(f"{len(actions) - failed} of {len(actions)} change(s) done")
        return EXIT_FAILED if failed else EXIT_OK

    def _sync_remote(self, src, dst):
        """s3:// to s3:// within the profile: copies made by the service."""
        src_bucket, src_prefix = remote(src)
        dst_bucket, dst_prefix = remote(dst)
        if may_be_same_bucket(src_bucket, dst_bucket) and (
                src_prefix.startswith(dst_prefix)
                or dst_prefix.startswith(src_prefix)):
            # One inside the other: the copies would be listed as sources on
            # the next run, and --delete would see the source as extras.
            raise CliError("sync: the source and the destination overlap",
                           EXIT_USAGE)
        source, target = self.model(src_bucket), self.model(dst_bucket)
        with_etag = {"with_etag": True} if self.args.checksum else {}
        src_tree = source.list_tree(src_prefix, **with_etag)
        dst_tree = target.list_tree(dst_prefix, **with_etag)
        planned = {rel: tuple(entry[:2]) for rel, entry in dst_tree.items()}
        if self.args.checksum:
            # Equal ETags are the same bytes; anything else -- different, or
            # two multipart ETags that cannot be compared -- is copied.
            for rel, entry in dst_tree.items():
                theirs = src_tree.get(rel)
                if theirs is None or int(theirs[0]) != int(entry[0]):
                    continue
                same = compare_listed_etags(
                    listed_etag(theirs), listed_etag(entry)) is True
                planned[rel] = (entry[0], theirs[1] if same
                                else theirs[1] - _STALE)
        # The planner's "upload" direction: the first tree is the source and
        # keys are compared verbatim, which is what two prefixes need.
        plan = build_sync_plan(
            {rel: tuple(entry[:2]) for rel, entry in src_tree.items()},
            planned, direction="upload", delete_extra=self.args.delete,
            exclude=self._excluded)
        for action in plan:
            if action.get("action") == "upload":
                action["action"] = "copy"
        actions = self._gate(plan, dst_tree, "delete_remote")
        if actions is None:
            return EXIT_OK
        failed = 0
        failed_lock = threading.Lock()
        copies = [a["rel"] for a in actions if a["action"] == "copy"]
        extras = [a["rel"] for a in actions if a["action"] == "delete_remote"]

        def _one(rel):
            nonlocal failed
            try:
                self.say(f"copy {rel}")
                source.copy_object(src_prefix + rel, dst_prefix + rel,
                                   dst_bucket=dst_bucket,
                                   size=src_tree[rel][0])
                self._changed(dst_bucket, dst_prefix + rel)
            except Exception as exc:
                with failed_lock:
                    failed += 1
                self.warn(f"copy {rel} failed: {exc}\n")

        run_parallel(copies, _one, self._workers(source))
        for rel in extras:
            self.say(f"delete_remote {rel}")
        failed += self._delete_batched(
            target, [dst_prefix + rel for rel in extras],
            "delete_remote failed for")
        self.say(f"{len(actions) - failed} of {len(actions)} change(s) done")
        return EXIT_FAILED if failed else EXIT_OK


def main(argv=None, out=None, err=None, model_factory=None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return EXIT_USAGE if exc.code else EXIT_OK
    err = err or sys.stderr
    try:
        return Cli(args, out=out, err=err, model_factory=model_factory).run()
    except CliError as exc:
        err.write(f"s3duck-cli: {exc}\n")
        return exc.code
    except Exception as exc:
        err.write(f"s3duck-cli: {exc}\n")
        return EXIT_FAILED


def _entry() -> int:
    # The cron user never opens the window, so the config directory is
    # closed from here too (utils.restrict_config_dir says why). Only on a
    # real launch: main() is also what the tests call.
    restrict_config_dir(os.path.dirname(open_settings().fileName()))
    return main()


if __name__ == "__main__":
    sys.exit(_entry())
