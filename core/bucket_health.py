"""What is worth a look in a bucket's settings, out of what was read of them.

A setting that could not be read is never reported as fine: that is its own
verdict, with what was missing.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from core.acl import describe_grantee, public_grants
from core.lifecycle import lifecycle_filter_is_simple, lifecycle_rule_scope
from core.multipart import abort_rule_days
from core.naming import _human_bytes
from core.policy_templates import public_statements

PROBLEM, WARNING, UNKNOWN, FINE = "problem", "warning", "unknown", "fine"
LEVELS = (PROBLEM, WARNING, UNKNOWN, FINE)
LEVEL_NAMES = {PROBLEM: "Problem", WARNING: "Worth a look",
               UNKNOWN: "Not checked", FINE: "Fine"}

# An upload still running after this long is taken to be abandoned.
STALE_DAYS = 7
BLOCK_FLAGS = ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy",
               "RestrictPublicBuckets")

# Where a finding can be put right.
FIX_ACCESS = ("settings", "Access")
FIX_POLICY = ("settings", "Policy")
FIX_ENCRYPTION = ("settings", "Encryption && tags")
FIX_LIFECYCLE = ("settings", "Lifecycle")
FIX_VERSIONING = ("versioning", "")
FIX_UPLOADS = ("uploads", "")


@dataclass(frozen=True)
class Unread:
    """A setting there is no answer about."""
    reason: str
    unsupported: bool = False    # the server has no such setting at all


@dataclass(frozen=True)
class Finding:
    level: str
    title: str
    detail: str
    fix: tuple = ()


def stale_uploads(uploads, now=None) -> list:
    limit = (now or datetime.now(timezone.utc)) - timedelta(days=STALE_DAYS)
    return [upload for upload in uploads
            if upload.get("initiated") and upload["initiated"] < limit]


def _unread(title, *answers) -> Finding:
    """The verdict when *answers* held no answer."""
    reasons = dict.fromkeys(answer.reason for answer in answers)
    return Finding(UNKNOWN, title, " ".join(reasons))


def _open_policy(facts, aws) -> tuple:
    """``(sentences, conditional sentences, unread)`` about the policy."""
    policy, public = facts["policy"], facts["policy_status"]
    unread = [policy] if isinstance(policy, Unread) \
        and not policy.unsupported else []
    statements = [] if isinstance(policy, Unread) \
        else public_statements(policy)
    told = [f"The bucket policy lets everyone use {text}."
            for text, conditional in statements if not conditional]
    limited = [f"The bucket policy lets everyone who meets its conditions "
               f"use {text}." for text, conditional in statements
               if conditional]
    if public is True:
        return told or limited or [
            "The service reports the bucket policy as public."], [], []
    # Other services answer "not public" by rules of their own: MinIO says so
    # of a bucket anyone can download from.
    if public is False and aws:
        return [], [], []
    return told, limited, unread


def _public_access(facts, aws) -> Finding:
    title = "Public access"
    block = facts["block"] if isinstance(facts["block"], dict) else {}
    acls_off = (block.get("IgnorePublicAcls")
                or facts["ownership"] == "BucketOwnerEnforced")
    policy_off = block.get("RestrictPublicBuckets")
    told, limited, unread = _open_policy(facts, aws)
    acl = facts["acl"]
    grants = []
    if isinstance(acl, Unread):
        if not acl.unsupported and not acls_off:
            unread.append(acl)
    else:
        grants = [f"The bucket ACL gives {describe_grantee(grant)} "
                  f"{grant['permission']}."
                  for grant in public_grants(acl["grants"])]
    found = ([] if policy_off else told) + ([] if acls_off else grants)
    fix = FIX_POLICY if told and not policy_off else FIX_ACCESS
    if found:
        return Finding(
            PROBLEM, title, " ".join(found)
            + " That is right for a public download site and wrong for "
            "anything else.", fix)
    if limited and not policy_off:
        return Finding(WARNING, title, " ".join(limited), FIX_POLICY)
    if policy_off:
        unread = [answer for answer in unread if answer is not facts["policy"]]
    if unread:
        return _unread(title, *unread)
    text = "Neither the bucket policy nor the bucket ACL opens it to everyone"
    if (told or limited) and policy_off or grants and acls_off:
        text = ("The bucket is opened to everyone by its policy or ACL, but "
                "Block Public Access or Object Ownership overrides that")
    if not acls_off and not (isinstance(acl, Unread) and acl.unsupported):
        text += (". An object can still be public by an ACL of its own, which "
                 "is not looked at here")
    return Finding(FINE, title, text + ".")


def _block(facts, aws) -> list:
    title, block = "Block Public Access", facts["block"]
    if isinstance(block, Unread):
        return [] if block.unsupported else [_unread(title, block)]
    if block is None:
        return [Finding(
            WARNING, title, "Not set on this bucket, so one careless policy "
            "or ACL can publish it. The account may have its own setting, "
            "which cannot be seen from here.", FIX_ACCESS)] if aws else []
    off = [flag for flag in BLOCK_FLAGS if not block.get(flag)]
    if off:
        return [Finding(WARNING, title, f"Switched off: {', '.join(off)}.",
                        FIX_ACCESS)]
    return [Finding(FINE, title, "All four settings are on.")]


def _encryption(facts, aws) -> Finding:
    title, found = "Default encryption", facts["encryption"]
    if isinstance(found, Unread):
        return _unread(title, found)
    if found:
        text = f"New objects are encrypted with {found['sse']}"
        if found.get("kms_key"):
            text += f", key {found['kms_key']}"
        return Finding(FINE, title, text + ". Objects written before this was "
                       "set stay as they were.")
    if aws:
        return Finding(FINE, title, "None is set; AWS encrypts new objects "
                       "with its own keys (AES256) all the same.")
    return Finding(
        WARNING, title, "None is set: objects are stored unencrypted unless "
        "the upload asks for it or the server does it on its own.",
        FIX_ENCRYPTION)


def _versioning(facts) -> Finding:
    title, status = "Versioning", facts["versioning"]
    if isinstance(status, Unread):
        return _unread(title, status)
    if status == "Enabled":
        return Finding(FINE, title, "On: a deleted or overwritten object can "
                       "be brought back.")
    state = "Suspended" if status == "Suspended" else "Off"
    return Finding(WARNING, title, f"{state}: an object deleted or "
                   "overwritten now is gone for good.", FIX_VERSIONING)


def _uploads(facts, now) -> Finding:
    title, uploads = "Abandoned uploads", facts["uploads"]
    if isinstance(uploads, Unread):
        return _unread(title, uploads)
    stale = stale_uploads(uploads, now)
    if not stale:
        text = "None"
        if uploads:
            text += (f"; {len(uploads):,} unfinished upload(s) began in the "
                     f"last {STALE_DAYS} days")
        return Finding(FINE, title, text + ".")
    sizes = [upload["size"] for upload in stale
             if upload.get("size") is not None]
    text = (f"{len(stale):,} upload(s) began more than {STALE_DAYS} days ago "
            "and never finished")
    if sizes:
        least = "" if len(sizes) == len(stale) else "at least "
        text += (f". Their parts take up {least}{_human_bytes(sum(sizes))}, "
                 "which no listing shows and which is billed")
    return Finding(WARNING, title, text + ".", FIX_UPLOADS)


def _lifecycle(facts, aws) -> Finding:
    title, rules = "Lifecycle rules", facts["lifecycle"]
    if isinstance(rules, Unread):
        return _unread(title, rules)
    rules = rules or []
    active = [rule for rule in rules if rule.get("Status") == "Enabled"]

    def _where(action) -> list:
        """The prefixes of the active rules that have *action*."""
        return [lifecycle_rule_scope(rule) or "objects its filter picks"
                for rule in active if rule.get(action)]

    gaps = []
    if abort_rule_days(rules) is None:
        part = _where("AbortIncompleteMultipartUpload")
        gaps.append(
            f"Abandoned uploads are only cleaned up in {', '.join(part)}."
            if part else "No rule cleans up abandoned uploads." + (
                "" if aws else " Some services do that on their own."))
    if facts["versioning"] in ("Enabled", "Suspended"):
        whole = any(rule.get("NoncurrentVersionExpiration")
                    and not lifecycle_rule_scope(rule)
                    and lifecycle_filter_is_simple(rule) for rule in active)
        part = _where("NoncurrentVersionExpiration")
        if not whole:
            gaps.append(
                f"Old versions only expire in {', '.join(part)}." if part
                else "No rule expires old versions, so every one is kept, "
                "and billed, until someone deletes it.")
    count = f"{len(active):,} active rule(s)" if rules else "No rules"
    if len(active) != len(rules):
        count += f", {len(rules) - len(active):,} switched off"
    if gaps:
        return Finding(WARNING, title, f"{count}. {' '.join(gaps)}",
                       FIX_LIFECYCLE)
    return Finding(FINE, title, f"{count}. Abandoned uploads"
                   + (" and old versions" if facts["versioning"] in (
                       "Enabled", "Suspended") else "") + " are cleaned up.")


def judge_bucket(facts, aws=True, now=None) -> list:
    """
    Findings, the worst first, for what was read of a bucket.

    *facts* holds, or has an Unread for: ``block`` (flags, None if unset),
    ``policy`` (text), ``policy_status`` (bool, None if unknown), ``acl``
    (from parse_acl), ``ownership`` (text), ``encryption`` (dict),
    ``versioning`` (text), ``lifecycle`` (rules), ``uploads`` (list).
    """
    found = [
        _public_access(facts, aws), *_block(facts, aws),
        _encryption(facts, aws), _versioning(facts), _uploads(facts, now),
        _lifecycle(facts, aws)]
    return sorted(found, key=lambda finding: LEVELS.index(finding.level))


def summarize_findings(findings) -> str:
    counts = {level: sum(f.level == level for f in findings)
              for level in LEVELS}
    words = {PROBLEM: "problem(s)", WARNING: "worth a look",
             UNKNOWN: "not checked", FINE: "fine"}
    return ", ".join(f"{count} {words[level]}"
                     for level, count in counts.items() if count)


def findings_text(bucket, findings) -> str:
    """The report as plain text, to paste elsewhere."""
    return "\n".join([f"{bucket}: {summarize_findings(findings)}", ""] + [
        f"[{LEVEL_NAMES[f.level]}] {f.title}: {f.detail}" for f in findings])
