"""Deterministic identity keys.

A sync engine is only as good as its answer to "is this the same person?".
Get it wrong and you either duplicate every contact or merge two strangers.

The rule here: an identity key is derived purely from the record's own content,
never from a remote id. Two systems that have never spoken to each other must
independently arrive at the same key for the same human, or the ledger cannot
match them.
"""

from __future__ import annotations

import hashlib
import re
import unicodedata

# Extension markers must be stripped BEFORE digits are extracted. A CRM that
# stores "(679) 793-5298 x523" will otherwise contribute the extension's digits
# to a naive last-10 slice and produce a key that matches nobody.
_EXTENSION = re.compile(r"\s*(?:x|ext\.?|#|,).*$", re.IGNORECASE)
_NON_DIGIT = re.compile(r"[^0-9]")
_DOT_SUFFIX = re.compile(r"\+.*$")


def normalize_phone(raw: str | None) -> str | None:
    """Last 10 significant digits, extension removed first.

    Returns None when there are not enough digits to be an identity claim.
    Ten digits is the North American assumption this was built against; for
    international data, key on E.164 and pass the country in explicitly rather
    than widening this function.
    """
    if not raw:
        return None
    digits = _NON_DIGIT.sub("", _EXTENSION.sub("", raw))
    if len(digits) < 10:
        return None
    return digits[-10:]


def normalize_email(raw: str | None) -> str | None:
    """Lowercase, NFKC, and gmail-style plus-addressing removed.

    louis+upwork@example.com and louis@example.com are one mailbox. Treating
    them as two contacts is the most common source of "why do I have this
    person twice" in a synced dataset.
    """
    if not raw:
        return None
    cleaned = unicodedata.normalize("NFKC", raw).strip().lower()
    if "@" not in cleaned:
        return None
    local, _, domain = cleaned.rpartition("@")
    if not local or not domain:
        return None
    return f"{_DOT_SUFFIX.sub('', local)}@{domain}"


def identity_key(*, email: str | None = None, phone: str | None = None) -> str | None:
    """Stable key for a contact, or None if the record cannot be identified.

    Email wins over phone because a shared household or office line is a real
    collision and a shared mailbox is rarer. A record that yields no key is
    never synced: refusing to guess is cheaper than merging two people.
    """
    mail = normalize_email(email)
    if mail:
        return "e:" + hashlib.sha256(mail.encode()).hexdigest()[:32]
    tel = normalize_phone(phone)
    if tel:
        return "p:" + hashlib.sha256(tel.encode()).hexdigest()[:32]
    return None
