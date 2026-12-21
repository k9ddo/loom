"""The one rule for contact-shaped text, and the keyed hashes entity records store.

Every plane that keeps a contact out of what it stores in clear shares `CONTACT_RE`: an
entity address (`server.knowledge.domain.addresses`) refuses a key that holds one, and
the person keep-out list reads the email addresses a text names with it
(`server.erasure.domain.keep_out`).

An entity record stores each match-key value only as an HMAC-SHA256 under the
deployment's entity hash key, which `server.memory.app.entity_key.ensure` loads into this
process once (docs/architecture/entity-identity.md#the-entity-hash-key). The key is never
the root secret: a root-secret rotation reseals it and changes no hash. A contact value
is keyed from its person hash (`server.erasure.domain.person_hash.person_hash(org,
"email", v)`), the form a stored speaker scope and a keep-out entry already hold, so
every caller normalises an email one way. The caller computes that hash: core imports no
plane.

Pure: no I/O.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from collections.abc import Iterable
from typing import Final

from server.core.errors import BackendUnavailableError

# An email address anywhere in the text: deliberately broad, so a value that only looks
# like one is still refused. A local part, `@`, and a domain with at least one dot.
CONTACT_RE: Final = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
# The labels each kind of key is drawn under: a value never hashes alike under two.
PERSON_LABEL: Final = b"loom-person-key"
MATCH_LABEL: Final = b"loom-entity-match-key"
ENTITY_KEY_BYTES: Final = 32
_HEX64: Final = re.compile(r"[0-9a-f]{64}")

_entity_key: bytes | None = None


class EntityKeyUnavailable(BackendUnavailableError):
    """503: the entity hash key is not loaded in this process, so no entity value is
    hashed; the caller retries once it loads."""


def contains_contact(text: str) -> bool:
    """Whether `text` holds a contact anywhere, a bracketed one (`<ada@example.com>`) too."""
    return CONTACT_RE.search(text) is not None


def set_entity_key(key: bytes) -> None:
    """Load the entity hash key; `entity_key.ensure()` calls it once per process."""
    global _entity_key
    if len(key) != ENTITY_KEY_BYTES:
        raise ValueError(f"an entity hash key is {ENTITY_KEY_BYTES} bytes")
    _entity_key = key


def entity_key_loaded() -> bool:
    return _entity_key is not None


def entity_keyed(label: bytes, value: str) -> str:
    """HMAC-SHA256 of `value` under a key drawn from the entity hash key for `label`, hex:
    a reader without the key cannot test a guessed value against it. EntityKeyUnavailable
    before the key is loaded."""
    if _entity_key is None:
        raise EntityKeyUnavailable(
            "the entity hash key is not loaded on this replica yet; retry", retry_after_s=5
        )
    key = hmac.new(_entity_key, label, hashlib.sha256).digest()
    return hmac.new(key, value.encode(), hashlib.sha256).hexdigest()


def person_key(email_hash: str) -> str:
    """The person key of a contact, from its person hash (64 hex); ValueError for any
    other argument, so a raw email is never keyed."""
    if not _HEX64.fullmatch(email_hash):
        raise ValueError("a person key is drawn from a person hash")
    return entity_keyed(PERSON_LABEL, email_hash)


def contact_match_key(name: str, email_hash: str) -> str:
    """The stored match key of a contact value of match key `name`."""
    return f"{name}:{person_key(email_hash)}"


def match_key(org: str, name: str, value: str) -> str:
    """The stored match key of a non-contact value of match key `name`: trimmed and
    case-folded, as an entity address folds a person's key, so the value parsed back from
    a lookup alias's address hashes alike whatever its case."""
    folded = value.strip().casefold()
    return f"{name}:" + entity_keyed(MATCH_LABEL, f"{org}\0{name}\0{folded}")


def contact_keys(email_hashes: Iterable[str]) -> list[str]:
    """The person keys of person hashes, sorted and distinct."""
    return sorted({person_key(h) for h in email_hashes})
