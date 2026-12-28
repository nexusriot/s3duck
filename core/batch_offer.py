"""When a bulk edit is large enough to be worth handing to S3 Batch
Operations, and what can honestly be said about doing so.

A job there saves time, not money: S3 makes the same requests, at the same
price, and adds a fee per job and per object. So it is offered, never chosen
for the user, and only where the job would do exactly what was asked for --
or where the difference can be stated in one sentence.
"""

from core.batch_ops import (
    COPY_STORAGE_CLASSES, RESTORE_TIERS, parse_tags,
)

# Above this many objects the hours a desktop spends sending one request
# each start to matter.
BATCH_OFFER_THRESHOLD = 50_000
JOB_FEE = 0.25
FEE_PER_MILLION = 1.00


def job_fee(objects) -> float:
    """What AWS adds on top of the requests themselves, in dollars."""
    return JOB_FEE + FEE_PER_MILLION * max(0, int(objects)) / 1_000_000


def prefix_is_expressible(prefix) -> bool:
    """
    Whether the batch dialog keeps this prefix as it is: it trims spaces and
    leading slashes, which here would name other objects.
    """
    prefix = str(prefix or "")
    return bool(prefix) and prefix == prefix.strip() and \
        not prefix.startswith("/")


def tags_preset(add, remove, replace):
    """
    ``(preset, warning)`` for a bulk tag edit, or ``(None, "")`` when no
    batch job does the same thing.

    Batch Operations can only replace an object's whole tag set, so removing
    single tags has no equivalent, and adding to what is there has one that
    must be warned about.
    """
    add = dict(add or {})
    if not add:
        return ({"operation": "delete_tags"}, "") if replace else (None, "")
    if remove and not replace:
        return None, ""
    text = ", ".join(f"{k}={v}" for k, v in add.items())
    try:
        if dict(parse_tags(text)) != add:
            return None, ""     # a comma or "=" the dialog's field splits at
    except ValueError:
        return None, ""
    warning = "" if replace else (
        "A batch job REPLACES each object's whole tag set: tags already on "
        "the objects and not listed in your edit would be lost. The ordinary "
        "job adds yours and keeps the rest.")
    return {"operation": "tag", "tags": text}, warning


def restore_preset(days, tier):
    tier = str(tier or "").upper()
    if tier not in RESTORE_TIERS:
        return None             # Expedited: not available to batch jobs
    return {"operation": "restore", "days": int(days), "tier": tier}


def storage_class_preset(storage_class):
    if storage_class not in COPY_STORAGE_CLASSES:
        return None
    return {"operation": "storage_class", "storage_class": storage_class}


def offer_text(prefix, warning="") -> str:
    text = (
        f"“{prefix}” holds more than {BATCH_OFFER_THRESHOLD:,} objects.\n\n"
        "S3 Batch Operations can do this inside AWS, without this computer "
        "staying on. It saves time, not money: AWS charges "
        f"${JOB_FEE:.2f} per job plus ${FEE_PER_MILLION:.2f} per million "
        "objects, on top of the same per-request charges the ordinary job "
        "pays. It also needs an IAM role that S3 can assume.")
    return f"{text}\n\n{warning}" if warning else text
