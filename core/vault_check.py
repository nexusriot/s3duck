"""Whether a password and a set of options belong to an existing vault.

rclone's format stores nothing to check a password against, so the only
evidence is the objects themselves: do their names decrypt, and does the first
block of one of them authenticate. Writing under the wrong answer mixes two
keys in one prefix, so everything short of a clear yes blocks writing.
"""

from typing import NamedTuple

from core.vault import (
    NAME_ENCODINGS, NAME_MODES, NAMES_OFF, NAMES_STANDARD, VaultNameError,
    VaultOptions,
)

# What was found under the prefix.
EMPTY = "empty"              # nothing: a new vault would begin here
OPEN = "open"                # the password and options are right
UNVERIFIED = "unverified"    # only empty files with readable names
DAMAGED = "damaged"          # names decrypt, no sampled content does
MISMATCH = "mismatch"        # wrong password or options

# What the sampled bodies said.
CONTENT_NONE = "none"        # nothing with a body to try
CONTENT_OK = "ok"
CONTENT_BAD = "bad"

# Decrypting with a wrong key yields a plausible name about once in a
# million, and a listing page is a thousand names.
MIN_READABLE_SHARE = 0.05


class NameEvidence(NamedTuple):
    total: int
    readable: int        # the whole path makes sense under the options
    keyed: int           # ... and some of it was decrypted with the key
    dirs_for: int        # folder names that agree with the folder option
    dirs_against: int    # folder names that contradict it


class VaultVerdict(NamedTuple):
    state: str
    message: str = ""
    foreign: int = 0
    total: int = 0

    @property
    def writable(self) -> bool:
        return self.state in (EMPTY, OPEN, UNVERIFIED)

    @property
    def browsable(self) -> bool:
        return self.state != MISMATCH


def _opens(fn, name) -> bool:
    try:
        fn(name)
    except VaultNameError:
        return False
    return True


def readable_path(cipher, rel) -> bool:
    return _opens(cipher.decrypt_path, rel)


def weigh_names(cipher, rels) -> NameEvidence:
    """Judge *rels*, keys relative to the vault's prefix."""
    total = readable = keyed = dirs_for = dirs_against = 0
    standard = cipher.options.names == NAMES_STANDARD
    for rel in rels:
        total += 1
        *dirs, name = rel.split("/")
        dirs = [part for part in dirs if part]
        file_ok = bool(name) and _opens(cipher.decrypt_file_name, name)
        sealed = [cipher.opens_as_dir(part) for part in dirs] if standard \
            else []
        if cipher.seals_dirs:
            dirs_ok = all(sealed)
            dirs_for += sum(sealed)
            # A folder that does not decrypt around a file that does was
            # stored under its own name; around a file that does not, it is
            # simply not part of the vault.
            if file_ok:
                dirs_against += len(sealed) - sum(sealed)
        else:
            dirs_ok = True
            dirs_against += sum(sealed)
            if file_ok:
                dirs_for += len(sealed) - sum(sealed)
        if dirs_ok and (file_ok or not name):
            readable += 1
            if standard and (file_ok or (cipher.seals_dirs and dirs)):
                keyed += 1
    return NameEvidence(total, readable, keyed, dirs_for, dirs_against)


def _dirs_contradict(evidence) -> bool:
    return bool(evidence.dirs_against) and not evidence.dirs_for


def describe_options(options) -> str:
    if options.names == NAMES_OFF:
        return "file names not encrypted"
    return (f"file names encrypted as {options.encoding}, folder names "
            + ("encrypted" if options.encrypt_dirs else "not encrypted"))


def suggest_options(cipher, rels, content=CONTENT_NONE):
    """Options under which *rels* do make sense with this key, or None."""
    choices = [VaultOptions(NAMES_STANDARD, dirs, encoding)
               for encoding in NAME_ENCODINGS for dirs in (True, False)]
    if content == CONTENT_OK:
        choices.append(VaultOptions(NAMES_OFF, True, "base32"))
    for options in choices:
        if options == cipher.options:
            continue
        evidence = weigh_names(cipher.with_options(options), rels)
        proof = (evidence.readable if options.names == NAMES_OFF
                 else evidence.keyed)
        if (proof and proof >= evidence.total * MIN_READABLE_SHARE
                and not _dirs_contradict(evidence)):
            return options
    return None


def judge(cipher, rels, content) -> VaultVerdict:
    """The verdict on a listing page and the bodies sampled from it."""
    rels = list(rels)
    if not rels:
        return VaultVerdict(EMPTY)
    evidence = weigh_names(cipher, rels)
    foreign = evidence.total - evidence.readable

    def _verdict(state, message=""):
        return VaultVerdict(state, message, foreign, evidence.total)

    enough = evidence.keyed >= evidence.total * MIN_READABLE_SHARE
    if not evidence.readable or _dirs_contradict(evidence):
        suggestion = suggest_options(cipher, rels, content)
        if suggestion is not None:
            return _verdict(MISMATCH,
                            "The password is right but the options are not. "
                            "This vault looks like: "
                            f"{describe_options(suggestion)}.")
        if content == CONTENT_OK:
            return _verdict(MISMATCH,
                            "The password is right but the file names do not "
                            "decrypt; the name options are wrong.")
        return _verdict(MISMATCH,
                        "Nothing here decrypts: the password, the second "
                        "password or the options are wrong, or this prefix "
                        "is not a vault.")
    if content == CONTENT_OK:
        return _verdict(OPEN)
    if content == CONTENT_BAD:
        if evidence.keyed and enough:
            return _verdict(DAMAGED,
                            "The names decrypt but the content that was "
                            "tried does not, so nothing can be written here.")
        return _verdict(MISMATCH,
                        "The content does not decrypt: the password, the "
                        "second password or the options are wrong.")
    if evidence.keyed and enough:
        return _verdict(OPEN)
    return _verdict(UNVERIFIED,
                    "There is only empty content here, so the password "
                    "cannot be checked against it.")


def options_to_record(prefix, options) -> dict:
    """What may be remembered of a vault: where it is and how it is read."""
    return {"prefix": str(prefix or ""), "names": options.names,
            "encrypt_dirs": bool(options.encrypt_dirs),
            "encoding": options.encoding}


def options_from_record(record) -> tuple:
    """``(prefix, options)``; anything unusable falls back to the defaults."""
    record = record if isinstance(record, dict) else {}
    default = VaultOptions()
    names, encoding = record.get("names"), record.get("encoding")
    return str(record.get("prefix") or ""), VaultOptions(
        names if names in NAME_MODES else default.names,
        bool(record.get("encrypt_dirs", default.encrypt_dirs)),
        encoding if encoding in NAME_ENCODINGS else default.encoding)
