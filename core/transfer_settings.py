"""The saved Transfer settings, read once and applied to a model.

The window read these keys in one place and the command line read none of
them, so a cron sync ran with the default part size, no storage class, no
upload rules and no download verification whatever Transfer settings said.
Both now go through here: ``read_transfer_settings`` takes any
``get(key, default)`` (a SettingsStore's, or a dict's) and never raises on
what a hand-edited file holds, and ``apply_transfer_settings`` hands the
values to the model's own setters, which do the clamping.
"""

from datetime import datetime

from core.bandwidth_schedule import limit_at, minute_of_day, parse_schedule
from core.transfer_jobs import FOLDER_MARKERS_ALL, FOLDER_MARKERS_EMPTY
from core.upload_rules import parse_content_type_overrides, parse_upload_rules

_TRUE = ("true", "1", "yes", "on")


def _flag(value, default) -> bool:
    if value is None or value == "":
        return bool(default)
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in _TRUE


def _number(value):
    """An int, or None for a missing or unreadable value (keep the default)."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# On/off settings that are nothing but a model attribute:
# settings key -> (attribute, default).
MODEL_SWITCHES = {
    "store_mtime_metadata": ("store_mtime_metadata", False),
    "adaptive_throttle": ("adaptive_throttle", False),
    "parallel_walk": ("parallel_walk", False),
}
# Kept per profile ("<key>/<profile>"): whether the per-object encryption of
# a copy matters depends on the buckets behind the profile.
PRESERVE_COPY_ENCRYPTION = "preserve_copy_encryption"
FOLDER_MARKERS_KEY = "folder_markers"


def read_switches(get, profile="") -> dict:
    """The switches above, the per-profile one and the folder markers."""
    values = {key: _flag(get(key, None), default)
              for key, (_attribute, default) in MODEL_SWITCHES.items()}
    values[PRESERVE_COPY_ENCRYPTION] = _flag(
        get(f"{PRESERVE_COPY_ENCRYPTION}/{profile or 'default'}", None), True)
    values[FOLDER_MARKERS_KEY] = (
        FOLDER_MARKERS_EMPTY
        if str(get(FOLDER_MARKERS_KEY, "") or "") == FOLDER_MARKERS_EMPTY
        else FOLDER_MARKERS_ALL)
    return values


def apply_switches(model, values) -> None:
    for key, (attribute, default) in MODEL_SWITCHES.items():
        if key == "adaptive_throttle":
            continue
        setattr(model, attribute, bool(values.get(key, default)))
    model.set_adaptive_throttle(bool(values.get("adaptive_throttle", False)))
    model.preserve_copy_encryption = bool(
        values.get(PRESERVE_COPY_ENCRYPTION, True))
    model.folder_markers = values.get(FOLDER_MARKERS_KEY) or FOLDER_MARKERS_ALL


def read_transfer_settings(get, profile="") -> dict:
    """
    The transfer settings as plain values, from ``get(key, default)``.

    A number that is missing or unreadable comes back as None, which
    ``apply_transfer_settings`` reads as "leave the model's default".
    """
    def text(key):
        value = get(key, "")
        return "" if value is None else str(value)

    return {
        "transfer_concurrency": _number(get("transfer_concurrency", None)),
        "parallel_files": _number(get("parallel_files", None)),
        "rate_limit_kbps": _number(get("rate_limit_kbps", 0)) or 0,
        "rate_schedule": parse_schedule(text("rate_limit_schedule")),
        "verify_downloads": _flag(get("verify_downloads", None), False),
        "resumable_uploads": _flag(get("resumable_uploads", None), True),
        "multipart_threshold_mb": _number(get("multipart_threshold_mb", None)),
        "multipart_chunksize_mb": _number(get("multipart_chunksize_mb", None)),
        "storage_class": text("upload_storage_class"),
        "sse": text("upload_sse"),
        "kms_key_id": text("upload_kms_key"),
        "checksum_algorithm": text("upload_checksum"),
        "detect_content_type": _flag(get("detect_content_type", None), True),
        "content_type_overrides": parse_content_type_overrides(
            text("content_type_overrides")),
        "upload_rules": parse_upload_rules(text("upload_rules")),
        "switches": read_switches(get, profile),
    }


def rate_limit_now(values, now=None) -> int:
    """The bandwidth limit in force at *now*, schedule included, in KB/s."""
    return limit_at(values.get("rate_schedule"),
                    minute_of_day(now or datetime.now()),
                    values.get("rate_limit_kbps") or 0)


def apply_transfer_settings(model, values) -> None:
    """Configure *model* from what ``read_transfer_settings`` returned."""
    if values.get("transfer_concurrency") is not None:
        model.set_transfer_concurrency(values["transfer_concurrency"])
    if values.get("parallel_files") is not None:
        model.set_parallel_files(values["parallel_files"])
    model.set_rate_limit(rate_limit_now(values) * 1024)
    model.verify_downloads = bool(values.get("verify_downloads"))
    model.resumable_uploads = bool(values.get("resumable_uploads", True))
    model.set_multipart_sizes(
        threshold_mb=values.get("multipart_threshold_mb"),
        chunksize_mb=values.get("multipart_chunksize_mb"))
    model.set_upload_options(
        storage_class=values.get("storage_class") or "",
        sse=values.get("sse") or "",
        kms_key_id=values.get("kms_key_id") or "",
        checksum_algorithm=values.get("checksum_algorithm") or "")
    model.set_content_type_options(
        detect=bool(values.get("detect_content_type", True)),
        overrides=values.get("content_type_overrides") or {})
    model.set_upload_rules(values.get("upload_rules") or [])
    apply_switches(model, values.get("switches") or {})
