"""S3 Intelligent-Tiering archive configurations, and Object Ownership.

Both are small bucket documents where the dangerous part is not the request
but what it means, so the wording lives beside the rules that check it.
"""

import copy
import re

ARCHIVE = "ARCHIVE_ACCESS"
DEEP_ARCHIVE = "DEEP_ARCHIVE_ACCESS"
MIN_DAYS = {ARCHIVE: 90, DEEP_ARCHIVE: 180}
MAX_DAYS = 730
TIER_LABELS = {ARCHIVE: "Archive Access", DEEP_ARCHIVE: "Deep Archive Access"}
_ID = re.compile(r"^[A-Za-z0-9._-]{1,64}$")

OWNERSHIP_MODES = ("BucketOwnerEnforced", "BucketOwnerPreferred", "ObjectWriter")
OWNERSHIP_LABELS = {
    "BucketOwnerEnforced": "Bucket owner enforced — ACLs disabled",
    "BucketOwnerPreferred": "Bucket owner preferred — ACLs enabled",
    "ObjectWriter": "Object writer — ACLs enabled",
}
OWNERSHIP_EFFECTS = {
    "BucketOwnerEnforced": (
        "ACLs are DISABLED for the bucket and every object in it. Access "
        "given through an ACL, public-read included, stops working at once; "
        "only policies decide. Uploads that send an ACL other than "
        "bucket-owner-full-control are refused. The bucket owner owns every "
        "object, whoever uploaded it."),
    "BucketOwnerPreferred": (
        "ACLs are in force. An object another account uploads belongs to the "
        "bucket owner only if it was sent with the "
        "bucket-owner-full-control ACL; otherwise its uploader owns it."),
    "ObjectWriter": (
        "ACLs are in force, and each object belongs to the account that "
        "uploaded it: the bucket owner may be unable to read what another "
        "account writes here."),
}


def ownership_consequence(current, wanted) -> str:
    """What changing from *current* to *wanted* does, for the confirmation."""
    text = OWNERSHIP_EFFECTS.get(wanted, "")
    if current == "BucketOwnerEnforced" and wanted != current:
        text += ("\n\nACLs were disabled until now: the ones stored before "
                 "that take effect again, public grants included.")
    return text


def tiering_prefix(config) -> str:
    return str(((config or {}).get("Filter") or {}).get("Prefix") or "")


def tiering_problem(config) -> str:
    """Why the editor cannot show this configuration faithfully, or ""."""
    config = config or {}
    node = config.get("Filter") or {}
    if set(node) - {"Prefix"}:
        return ("It is filtered by object tag, which this editor cannot "
                "represent.")
    seen = set()
    for tier in config.get("Tierings") or []:
        name, days = tier.get("AccessTier"), tier.get("Days")
        if name not in MIN_DAYS or name in seen:
            return f"It uses the access tier {name} in a way this editor cannot show."
        seen.add(name)
        if not MIN_DAYS[name] <= int(days or 0) <= MAX_DAYS:
            return f"Its {TIER_LABELS[name]} tier starts after {days} day(s)."
    return ""


def summarize_tiering(config) -> str:
    """One readable line for a configuration."""
    config = config or {}
    node = config.get("Filter") or {}
    both = node.get("And") or {}
    prefix = str(node.get("Prefix") or both.get("Prefix") or "")
    parts = [f"prefix '{prefix}'" if prefix else "whole bucket"]
    tags = list(both.get("Tags") or [])
    if node.get("Tag"):
        tags.insert(0, node["Tag"])
    parts += [f"tagged {t.get('Key')}={t.get('Value')}" for t in tags]
    for tier in sorted(config.get("Tierings") or [],
                       key=lambda t: int(t.get("Days") or 0)):
        name = tier.get("AccessTier")
        parts.append(f"{TIER_LABELS.get(name, name)} after {tier.get('Days')}d")
    return " · ".join(parts)


def build_tiering(config_id, *, prefix="", enabled=True, archive_days=None,
                  deep_days=None, base=None) -> dict:
    """The configuration document, or ValueError saying what is wrong with it."""
    config_id = str(config_id or "").strip()
    if not _ID.match(config_id):
        raise ValueError(
            "The name must be 1 to 64 letters, digits, dots, dashes or "
            "underscores.")
    tiers = []
    for name, days in ((ARCHIVE, archive_days), (DEEP_ARCHIVE, deep_days)):
        if days is None:
            continue
        if not MIN_DAYS[name] <= int(days) <= MAX_DAYS:
            raise ValueError(
                f"{TIER_LABELS[name]} takes {MIN_DAYS[name]} to {MAX_DAYS} "
                "days without access.")
        tiers.append({"Days": int(days), "AccessTier": name})
    if not tiers:
        raise ValueError("Choose at least one archive tier.")
    if len(tiers) == 2 and int(deep_days) <= int(archive_days):
        raise ValueError(
            "Deep Archive Access must start later than Archive Access, or "
            "nothing would ever be in Archive Access.")
    config = copy.deepcopy(dict(base or {}))
    config.update(Id=config_id, Tierings=tiers,
                  Status="Enabled" if enabled else "Disabled")
    prefix = str(prefix or "")
    if prefix:
        config["Filter"] = {"Prefix": prefix}
    else:
        config.pop("Filter", None)
    return config


def describe_archive_status(head) -> str:
    """Which Intelligent-Tiering tier a HEAD says the object is in, or ""."""
    head = head or {}
    status = str(head.get("ArchiveStatus") or "")
    if status:
        return (f"{TIER_LABELS.get(status, status)} — must be restored "
                "before it can be read")
    if head.get("StorageClass") == "INTELLIGENT_TIERING":
        return "Not archived — readable now"
    return ""
