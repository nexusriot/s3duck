"""Saved sync jobs: a named folder, prefix, direction and delete policy.

What the Sync dialog had on its form, kept under a name so that the sync that
was previewed in the window is the one ``s3duck-cli run NAME`` repeats from
cron. Jobs belong to a profile and hold no credentials.
"""

import json
import os
import re
import shlex

SETTING = "sync_jobs"
UPLOAD, DOWNLOAD, BOTH = "upload", "download", "both"
DIRECTIONS = (UPLOAD, DOWNLOAD, BOTH)


def clean_job_name(name) -> str:
    """One printable line: the name is typed on a command line."""
    return re.sub(r"\s+", " ", str(name or "")).strip()


def make_job(name, *, bucket, prefix, local, direction, exclude="",
             delete=False, checksum=False) -> dict:
    """
    A job as it is stored. The folder is made absolute, because cron runs
    from another directory than the one it was typed in. A two-way job has
    neither switch: its deletions come from the recorded state.
    """
    one_way = direction != BOTH
    return {"name": clean_job_name(name), "bucket": str(bucket or ""),
            "prefix": str(prefix or ""), "local": os.path.abspath(local),
            "direction": direction, "exclude": str(exclude or ""),
            "delete": bool(delete and one_way),
            "checksum": bool(checksum and one_way)}


def _read_job(raw):
    """One stored job, or None when it does not say exactly what to do.

    Nothing is filled in by guesswork: a job may delete files with nobody
    watching.
    """
    if not isinstance(raw, dict):
        return None
    texts = [raw.get(field) for field in ("name", "bucket", "local")]
    if not all(isinstance(text, str) and text for text in texts):
        return None
    if raw.get("direction") not in DIRECTIONS or not os.path.isabs(
            raw["local"]):
        return None
    if not all(isinstance(raw.get(field, ""), str)
               for field in ("prefix", "exclude")):
        return None
    if not all(isinstance(raw.get(field, False), bool)
               for field in ("delete", "checksum")):
        return None
    return make_job(raw["name"], bucket=raw["bucket"],
                    prefix=raw.get("prefix", ""), local=raw["local"],
                    direction=raw["direction"],
                    exclude=raw.get("exclude", ""),
                    delete=raw.get("delete", False),
                    checksum=raw.get("checksum", False))


def parse_jobs(text) -> list:
    """The stored jobs; an unreadable one is left out, not half understood."""
    try:
        rows = json.loads(text or "[]")
    except (TypeError, ValueError):
        return []
    if not isinstance(rows, list):
        return []
    return [job for job in map(_read_job, rows) if job and job["name"]]


def serialize_jobs(jobs) -> str:
    return json.dumps(list(jobs or []))


def find_job(jobs, name):
    name = clean_job_name(name)
    return next((job for job in jobs or [] if job["name"] == name), None)


def put_job(jobs, job) -> list:
    """*jobs* with *job* in it, replacing the one of the same name."""
    kept = [row for row in jobs or [] if row["name"] != job["name"]]
    return sorted(kept + [job], key=lambda row: row["name"].lower())


def remove_job(jobs, name) -> list:
    return [row for row in jobs or [] if row["name"] != name]


def read_jobs(store) -> list:
    """The jobs of a SettingsStore's profile."""
    return parse_jobs(store.get_str(store.profile_key(SETTING)))


def write_jobs(store, jobs):
    store.set(store.profile_key(SETTING), serialize_jobs(jobs))
    # Another process reads these: the CLI, possibly a moment from now.
    store.qsettings.sync()


def job_remote(job) -> str:
    return f"s3://{job['bucket']}/{job['prefix']}"


def job_options(job) -> list:
    """What a job does besides copying, in words."""
    out = []
    if job["delete"]:
        out.append("delete extras")
    if job["checksum"]:
        out.append("compare contents")
    if job["exclude"].strip():
        out.append(f"exclude {job['exclude'].strip()}")
    return out


def cli_program(environ, here) -> list:
    """How a shell starts the command-line tool of this copy of the app.

    An AppImage installs no ``s3duck-cli``; the file itself is the tool. Its
    variables reach every program started from one, so they only count when
    this code (``here``) lies inside that image.
    """
    image, mount = environ.get("APPIMAGE"), environ.get("APPDIR")
    if image and mount and os.path.realpath(here).startswith(
            os.path.join(os.path.realpath(mount), "")):
        return [image, "--cli"]
    return ["s3duck-cli"]


def job_command(profile, name) -> str:
    """The shell command that runs a job."""
    words = cli_program(os.environ, __file__) + [
        f"--profile={profile}", "run"]
    if name.startswith("-"):
        words.append("--")
    return " ".join(shlex.quote(word) for word in words + [name])
