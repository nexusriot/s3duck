"""What a lifecycle rule would hit, counted from a listing before it is saved.

The service applies a rule about once a day and nothing it deletes comes back,
so the count has to err on the side of saying what it does not know: tags are
not in a listing, and neither are Object Lock or the bucket's other rules.
"""

from datetime import datetime, timedelta, timezone

from core.lifecycle import lifecycle_rule_extras, lifecycle_rule_scope

DAY = timedelta(days=1)
# Smaller than this and S3 does not transition an object by default.
MIN_TRANSITION_BYTES = 128 * 1024
ALL_CLASSES_MINIMUM = "all_storage_classes_128K"
VARIES_MINIMUM = "varies_by_storage_class"

# S3 only moves an object down this list, never up.
_COLDNESS = {
    "STANDARD": 0, "REDUCED_REDUNDANCY": 0, "STANDARD_IA": 1,
    "INTELLIGENT_TIERING": 2, "ONEZONE_IA": 3, "GLACIER_IR": 4,
    "GLACIER": 5, "DEEP_ARCHIVE": 6,
}
TOP_PREFIXES = 8


def _utc(value):
    if value is None:
        return None
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def due_at(since, days):
    """When an age rule fires: *days* later, rounded up to midnight UTC."""
    moment = _utc(since).astimezone(timezone.utc) + timedelta(days=int(days))
    midnight = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight if midnight == moment else midnight + DAY


def rule_needs_versions(rule) -> bool:
    """Whether only a version listing can answer for this rule."""
    rule = rule or {}
    return bool(rule.get("NoncurrentVersionExpiration")
                or rule.get("NoncurrentVersionTransitions")
                or (rule.get("Expiration") or {}).get(
                    "ExpiredObjectDeleteMarker"))


def rule_needs_uploads(rule) -> bool:
    return bool((rule or {}).get("AbortIncompleteMultipartUpload"))


def rule_needs_current(rule) -> bool:
    rule = rule or {}
    expiration = rule.get("Expiration") or {}
    return bool(rule.get("Transitions") or expiration.get("Date")
                or expiration.get("Days") is not None)


class LifecyclePreview:
    """
    Totals for one rule, fed a row at a time.

    ``actions`` maps a label to ``{"now", "now_bytes", "later",
    "later_bytes", "next"}``: what the service would act on at its next run,
    and what it would reach only as the objects age.
    """

    def __init__(self, rule, now=None, minimum=""):
        self.rule = dict(rule or {})
        self.now = _utc(now) or datetime.now(timezone.utc)
        self.minimum = minimum or ""
        self.scope = lifecycle_rule_scope(self.rule)
        self.extras = lifecycle_rule_extras(self.rule)
        self.actions = {}
        self.seen = self.seen_bytes = 0
        self.matched = self.matched_bytes = 0
        self.too_small = 0
        self.by_prefix = {}
        self.unavailable = []
        self.versioning = ""
        for label in self._labels():
            self._action(label)

    def _labels(self):
        rule = self.rule
        expiration = rule.get("Expiration") or {}
        if expiration.get("Days") is not None or expiration.get("Date"):
            yield "Delete objects"
        for transition in rule.get("Transitions") or []:
            yield f"Move to {transition.get('StorageClass')}"
        if expiration.get("ExpiredObjectDeleteMarker"):
            yield "Remove expired delete markers"
        if rule.get("NoncurrentVersionExpiration"):
            yield "Delete old versions"
        for transition in rule.get("NoncurrentVersionTransitions") or []:
            yield f"Move old versions to {transition.get('StorageClass')}"
        if rule_needs_uploads(rule):
            yield "Abort incomplete uploads"

    def _action(self, label):
        return self.actions.setdefault(label, {
            "now": 0, "now_bytes": 0, "later": 0, "later_bytes": 0,
            "next": None})

    def _hit(self, label, size, due, key):
        action = self._action(label)
        if due <= self.now:
            action["now"] += 1
            action["now_bytes"] += size
            rest = key[len(self.scope):]
            top = rest.split("/", 1)[0] + "/" if "/" in rest else "(files)"
            count, total = self.by_prefix.get(top, (0, 0))
            self.by_prefix[top] = (count + 1, total + size)
            return
        action["later"] += 1
        action["later_bytes"] += size
        if action["next"] is None or due < action["next"]:
            action["next"] = due

    def _in_scope(self, key, size) -> bool:
        low, high = self.extras["min_size"], self.extras["max_size"]
        return (key.startswith(self.scope)
                and (low is None or size > low)
                and (high is None or size < high))

    def _due(self, action, since, days_field="Days"):
        if action.get(days_field) is not None:
            return due_at(since, action[days_field]) if since else None
        return _utc(action.get("Date"))

    def _held_by_minimum(self, size, target) -> bool:
        # A size filter in the rule replaces the bucket-wide default.
        if size >= MIN_TRANSITION_BYTES or not self.minimum or \
                self.extras["min_size"] is not None or \
                self.extras["max_size"] is not None:
            return False
        return not (self.minimum == VARIES_MINIMUM
                    and target in ("GLACIER", "DEEP_ARCHIVE"))

    def _transition(self, transitions, field, prefix, key, size, storage,
                    since, eligible=lambda _t: True):
        """Count the one transition that applies: the coldest that is due,
        or else the next to come."""
        rank = _COLDNESS.get(storage or "STANDARD", 0)
        due, pending, small = [], [], False
        for transition in transitions or []:
            target = str(transition.get("StorageClass") or "")
            when = self._due(transition, since, field)
            if when is None or _COLDNESS.get(target, 0) <= rank or \
                    not eligible(transition):
                continue
            if self._held_by_minimum(size, target):
                small = True
                continue
            (due if when <= self.now else pending).append((when, target))
        if due:
            when, target = max(due, key=lambda d: _COLDNESS.get(d[1], 0))
            self._hit(prefix + target, size, when, key)
        elif pending:
            when, target = min(pending)
            self._hit(prefix + target, size, when, key)
        elif small:
            self.too_small += 1

    def add_current(self, key, size, storage, modified):
        """One current object."""
        size, modified = int(size or 0), _utc(modified)
        self.seen += 1
        self.seen_bytes += size
        if not self._in_scope(key, size):
            return
        self.matched += 1
        self.matched_bytes += size
        expires = self._due(self.rule.get("Expiration") or {}, modified)
        if expires is not None:
            self._hit("Delete objects", size, expires, key)
            if expires <= self.now:
                return      # S3 deletes rather than moving first
        self._transition(self.rule.get("Transitions"), "Days", "Move to ",
                         key, size, storage, modified)

    def add_versions(self, key, rows):
        """
        Every version of one key, newest first, as dicts with ``size``,
        ``storage_class``, ``last_modified``, ``is_latest`` and
        ``is_delete_marker``.
        """
        rows = list(rows or [])
        expiration = self.rule.get("Expiration") or {}
        filtered = (self.extras["tags"] or self.extras["min_size"] is not None
                    or self.extras["max_size"] is not None)
        if (expiration.get("ExpiredObjectDeleteMarker") and len(rows) == 1
                and rows[0]["is_delete_marker"]
                and key.startswith(self.scope)):
            self._hit("Remove expired delete markers", 0, self.now, key)
        noncurrent = self.rule.get("NoncurrentVersionExpiration") or {}
        transitions = self.rule.get("NoncurrentVersionTransitions") or []
        older = 0
        since = None
        for row in rows:
            size = int(row.get("size") or 0)
            if row["is_latest"]:
                if not row["is_delete_marker"]:
                    self.add_current(key, size, row.get("storage_class"),
                                     row.get("last_modified"))
                since = _utc(row.get("last_modified"))
                continue
            # A version ages from the moment the next one replaced it, not
            # from when it was written.
            replaced, since = since, _utc(row.get("last_modified"))
            position, older = older, older + 1
            if replaced is None or not self._in_scope(key, size) or \
                    (row["is_delete_marker"] and filtered):
                continue

            def _beyond_kept(action, at=position):
                return at >= int(action.get("NewerNoncurrentVersions") or 0)

            due = self._due(noncurrent, replaced, "NoncurrentDays")
            if due is not None and _beyond_kept(noncurrent):
                self._hit("Delete old versions", size, due, key)
                if due <= self.now:
                    continue
            if not row["is_delete_marker"]:
                self._transition(
                    transitions, "NoncurrentDays", "Move old versions to ",
                    key, size, row.get("storage_class"), replaced,
                    eligible=_beyond_kept)

    def add_upload(self, key, initiated):
        """One incomplete multipart upload; its size would cost a request."""
        days = (self.rule.get("AbortIncompleteMultipartUpload") or {}).get(
            "DaysAfterInitiation")
        if days is None or initiated is None or not key.startswith(self.scope):
            return
        self._hit("Abort incomplete uploads", 0, due_at(initiated, days), key)

    def top_prefixes(self) -> list:
        """``[(prefix, count, bytes)]`` of what is hit now, biggest first."""
        rows = [(name, count, size)
                for name, (count, size) in self.by_prefix.items()]
        return sorted(rows, key=lambda r: (-r[2], -r[1], r[0]))[:TOP_PREFIXES]

    def caveats(self) -> list:
        """What the figures cannot take into account, as sentences."""
        out = list(self.unavailable)
        if self.extras["tags"]:
            out.append(
                "The rule is filtered by tag, and a listing does not carry "
                "tags: these figures ignore that filter, so they are the "
                "most it could hit.")
        if self.rule.get("Status") != "Enabled":
            out.append("The rule is disabled: it does nothing until it is "
                       "enabled.")
        if self.too_small:
            out.append(
                f"{self.too_small} object(s) under 128 KB are left out: the "
                "bucket's default minimum size keeps them from moving.")
        elif not self.minimum and (
                self.rule.get("Transitions")
                or self.rule.get("NoncurrentVersionTransitions")):
            out.append("Whether small objects are exempt from moving is not "
                       "known for this server; they are counted.")
        if "Delete objects" in self.actions and \
                self.versioning in ("Enabled", "Suspended"):
            out.append(
                "The bucket is versioned: deleting a current object leaves a "
                "delete marker, and with versioning enabled its bytes stay "
                "(and are billed) as an old version until a rule removes "
                "those.")
            out.append(
                "S3 also removes a delete marker with no versions left behind "
                "it once it is old enough for this rule. Such markers hold no "
                "data and are not counted here.")
        if "Abort incomplete uploads" in self.actions:
            out.append("The size of incomplete uploads is not measured.")
        if any(int(action.get("NewerNoncurrentVersions") or 0) for action in
               [self.rule.get("NoncurrentVersionExpiration") or {},
                *(self.rule.get("NoncurrentVersionTransitions") or [])]):
            out.append(
                "Old delete markers are counted among the newest versions a "
                "rule keeps. S3 does not document whether it counts them, so "
                "for keys that were deleted and written again the real number "
                "may differ.")
        out.append(
            "Not checked: Object Lock and legal holds, which keep a version "
            "from being deleted; pending replication; and the bucket's other "
            "rules, which may act on the same objects first.")
        return out
