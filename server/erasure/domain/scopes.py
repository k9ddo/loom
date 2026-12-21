"""The scope values of erasure requests as `loom.erasure_requests` holds them, and the
placeholder a user erasure writes over what it scrubs.

Pure and I/O-free: the erasure plane validates and runs its sagas by them, and a plane
that waits for an erasure's scope judges by `may_cover` whether an unfinished erasure may
reach the namespace its work touches (memory intake by `may_cover_intake`, the one reader
a session scope fences). A one-time copy of the first Postgres-mode boot leaves out the
rows `Unfinished` covers (`server/core/mode_steps.py`).
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from server.core.naming import is_mirror_name, is_reserved_name, named
from server.erasure.domain.person_hash import (
    label_hashes,
    normalize_identifier,
    person_hash,
    title_token_hashes,
)
from server.knowledge.domain.session_refs import MAX_SESSION_ID, NO_SESSION

# What a user erasure writes in place of the identifiers it scrubs (a user id, a memory
# key, a usage label's principal and run). A client may name a run so too; the run form
# of `run.retract_credit` answers that run as not found.
ERASED = "<erased>"

# The columns of a document version that name a person other than its writer, each with
# the column of when it was set: who published the revision from a draft (at its text
# write), who protected the document, and who chose the hidden passages every reader is
# served. The names a user erasure blanks on documents others wrote, in place: a
# document write reads them again under its source's claim.
PERSON_COLUMNS = {
    "published_by": "ingested_at",
    "protected_by": "protected_at",
    "hidden_visible_by": "hidden_visible_at",
}

# The migration that adds the session erasure's index and ledger TTL. A `session` scope is
# written only once every live replica runs it: a build before it refuses the scope type
# (rolling-upgrade rule 3). tests/unit/test_session_migrations.py ties it to the file.
SESSION_ERASURE_MIGRATION = 205

# The migration that creates loom.erasure_hold_waits. Every erasure step skips documents
# under legal hold from this build on, so an erasure whose scope holds a held document,
# and the placement of a hold, wait until every live replica runs it (rolling-upgrade
# rule 327). tests/unit/test_hold_waits_migration.py ties it to the file.
# not a setting: a migration's number
HOLD_WAITS_MIGRATION = 253

# The migration that creates loom.speaker_suppressions and the ledger's `reference` and
# `detail` columns. A `speaker` scope, and a non-empty `reference` on any scope, is written
# only once every live replica runs it (rolling-upgrade rule 386).
# tests/unit/test_erasure_census_speaker.py ties it to the file. Not a setting.
SPEAKER_ERASURE_MIGRATION = 261

# The migration whose build keys a speaker erasure by the person's upstream ids, writes
# their hashes into the keep-out entry, strips the code plane's change-history rows
# (`speaker.code_rows`) and rewrites the copies a mirror line includes. A confirmation that
# does any of these waits until every live replica runs it: an older build parses no such
# scope and has no such step. tests/unit/test_speaker_prepare_refusals.py ties it to the
# file. Not a setting.
PERSON_SOURCES_MIGRATION = 321

# The most namespaces one speaker preview searches, and one speaker erasure names, as a
# `namespace_list` erasure's (`NAMESPACE_LIST_MAX`).
MAX_SPEAKER_NAMESPACES = 500  # not a setting: the wire contract
# Per identifier kind, in one speaker request.
MAX_IDENTIFIERS = 20  # not a setting: the wire contract
# The admin's edits one speaker request's selection carries: documents left out or with
# names deselected. It bounds the ledger row, never the person's documents, which the
# preview record holds.
MAX_SELECTED_DOCUMENTS = 5_000  # not a setting: the wire contract
# The most documents a speaker preview lists per namespace, live and deleted each.
MAX_PREVIEW_DOCUMENTS = 1000  # not a setting: the wire contract's address bound follows

# The tables a session saga empties, and the column each keys the session by. The census
# and the rebuild-copy count both read it, so they cannot disagree on what a session holds.
SESSION_TABLES: dict[str, str] = {
    "loom.conversations": "thread_id",
    "loom.conversation_threads": "thread_id",
    "loom.conversation_embeddings": "thread_id",
    "loom.conversation_states": "thread_id",
    "loom.memory_evidence": "session_id",
    "loom.memory_extraction_queue": "session_id",
    "loom.memory_user_corrections": "session_id",
    "loom.memory_suggestion_jobs": "session_id",
    "loom.memory_suggestions": "session_id",
    "loom.memory_suggestion_rejections": "session_id",
    "loom.run_state": "session_id",
    "loom.run_checks": "session_id",
    "loom.run_intents": "session_id",
    "loom.code_run_links": "session_id",
}
_SESSION_KEYS = frozenset({"namespace", "session_id"})


@dataclass(frozen=True, slots=True)
class SessionScope:
    """One session of one namespace: what a `session` scope erases."""

    namespace: str
    session_id: str


def parse_session_scope(scope_value: str) -> SessionScope:
    """The session a `session` scope names: a JSON object of exactly `namespace` and
    `session_id`, both strings. Raises ValueError, its message ready for the caller, for
    anything else, for an empty namespace, and for a session id that names no session
    ('' or '-') or is longer than any stored one."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError:
        raise ValueError("session scope_value: not JSON") from None
    if not isinstance(parsed, dict) or set(parsed) != _SESSION_KEYS:
        raise ValueError(
            'session scope_value: expected a JSON object of "namespace" and "session_id"'
        )
    namespace, session_id = parsed["namespace"], parsed["session_id"]
    if not isinstance(namespace, str) or not isinstance(session_id, str) or not namespace:
        raise ValueError(
            "session scope_value: namespace and session_id must be strings, the namespace not empty"
        )
    if named(session_id) is None:
        raise ValueError(f"session scope_value: {NO_SESSION}")
    if len(session_id) > MAX_SESSION_ID:
        raise ValueError(
            f"session scope_value: session_id is longer than {MAX_SESSION_ID} characters"
        )
    return SessionScope(namespace, session_id)


def census_scope_type(scope_type: str) -> str:
    """The scope a saga's residue census counts: a user's, a session's or a speaker's as
    it is, and a namespace's for every namespace scope (one name or a list)."""
    return scope_type if scope_type in ("user_id", "session", "speaker") else "namespace"


def parse_namespace_list(scope_value: str) -> list[str]:
    """The namespaces of a `namespace_list` scope: a JSON array of strings or
    an object with a `namespaces` array. Duplicates fold; order is kept."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError as e:
        raise ValueError(f"not JSON ({e.msg})") from None
    raw = parsed.get("namespaces") if isinstance(parsed, dict) else parsed
    if not isinstance(raw, list) or not all(isinstance(x, str) and x.strip() for x in raw):
        raise ValueError("expected a JSON array of non-empty strings")
    seen: dict[str, None] = {}
    for x in raw:
        seen.setdefault(x.strip(), None)
    return list(seen)


def scope_namespaces(scope_type: str, scope_value: str) -> list[str]:
    """The namespaces a namespace, namespace-list, session or speaker scope names; none for
    any other scope. ValueError for a value it cannot read, and for a speaker scope in its
    request form: only its stored or fence form (`speaker_fence_of`) is read."""
    if scope_type == "namespace":
        return [scope_value]
    if scope_type == "namespace_list":
        return parse_namespace_list(scope_value)
    if scope_type == "session":
        return [parse_session_scope(scope_value).namespace]
    if scope_type == "speaker":
        return list(speaker_fence_of(scope_value).namespaces)
    return []


def _scope_namespaces(scope_type: str, scope_value: str) -> list[str]:
    """`scope_namespaces`, and none for a value it cannot read (which the saga refuses as
    unreadable)."""
    try:
        return scope_namespaces(scope_type, scope_value)
    except ValueError:
        return []


def names_reserved(scope_type: str, scope_value: str) -> bool:
    """Whether a namespace scope names a mirror or a code store."""
    return any(is_reserved_name(ns) for ns in _scope_namespaces(scope_type, scope_value))


def only_reserved(scope_type: str, scope_value: str) -> bool:
    """Whether a namespace scope names mirrors and code stores and nothing else: such a saga
    is a platform admin's to see."""
    names = _scope_namespaces(scope_type, scope_value)
    return bool(names) and all(is_reserved_name(ns) for ns in names)


def shown_scope(scope_type: str, scope_value: str) -> str:
    """A saga's scope as it is answered or audited: a mirror's or a code store's name as
    `-`, a namespace list without them, a speaker scope as its counts
    (`speaker_summary`), every other scope as it is."""
    if scope_type == "speaker":
        return speaker_summary(scope_value)
    if scope_type == "namespace":
        return "-" if is_reserved_name(scope_value) else scope_value
    names = _scope_namespaces(scope_type, scope_value)
    kept = [ns for ns in names if not is_reserved_name(ns)]
    if kept == names:
        return scope_value
    parsed = json.loads(scope_value)
    return json.dumps({**parsed, "namespaces": kept} if isinstance(parsed, dict) else kept)


def names_namespace(scope_type: str, scope_value: str, namespace: str) -> bool | None:
    """Whether a namespace scope names `namespace`: None for a scope that is not a
    namespace's, or a list it cannot read."""
    if scope_type == "namespace":
        return scope_value == namespace
    if scope_type == "namespace_list":
        try:
            return namespace in parse_namespace_list(scope_value)
        except ValueError:
            return None
    return None


def may_cover(scope_type: str, scope_value: str, namespace: str) -> bool:
    """Whether an erasure of this scope may reach rows of `namespace`. A user scope always
    may (a caller narrows those by writer); an unreadable list or unknown scope does too.
    A session scope never does: it deletes one session's raw turns, which only memory
    intake waits for (`may_cover_intake`). Nor does a speaker scope: it touches only
    discussion documents and extractor decisions, whose readers ask
    `may_cover_documents`; answering True would stop every memory feature of its
    namespaces while it runs."""
    if scope_type in ("session", "speaker"):
        return False
    return names_namespace(scope_type, scope_value, namespace) is not False


def may_cover_documents(scope_type: str, scope_value: str, namespace: str) -> bool:
    """Whether an erasure of this scope may reach the documents of `namespace`: a speaker
    scope its own namespaces (every one when its value cannot be read), any other scope
    as `may_cover`. What readers of document text and originals ask."""
    if scope_type != "speaker":
        return may_cover(scope_type, scope_value, namespace)
    try:
        return namespace in speaker_fence_of(scope_value).namespaces
    except ValueError:
        return True


def may_cover_intake(
    scope_type: str, scope_value: str, namespace: str, sessions: Collection[str]
) -> bool:
    """Whether an unfinished erasure may reach intake of rows of `namespace` whose session
    ids are `sessions`: a session scope only its own session's rows (an unreadable one
    every row), a speaker scope none (late extractor rows are the saga's to purge), any
    other scope as `may_cover`."""
    if scope_type == "speaker":
        return False
    if scope_type != "session":
        return may_cover(scope_type, scope_value, namespace)
    try:
        scope = parse_session_scope(scope_value)
    except ValueError:
        return True
    return scope.namespace == namespace and scope.session_id in sessions


def _scope_object(scope_value: str) -> dict[str, Any] | None:
    """A `namespace_list` scope_value written as an object; None for a bare array or
    text that is not JSON."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def parse_external_flag(scope_value: str, default: bool = True) -> bool:
    """The `external` flag a `namespace_list` object stores, so a resumed saga (the
    recovery worker re-reads the ledger row) keeps the requester's choice; `default`
    for a bare array or a missing key."""
    return bool((_scope_object(scope_value) or {}).get("external", default))


def names_purge(scope_value: str) -> bool:
    """Whether a `namespace_list` object still carries the removed `purge` key, which the
    request names in `ignored_args`: every erasure deletes."""
    return "purge" in (_scope_object(scope_value) or {})


@dataclass(frozen=True, slots=True)
class Unfinished:
    """The scopes of the sagas the erasure ledger has not completed, abandoned ones
    included: the rows a one-time copy of the first Postgres-mode boot leaves out, so a saga
    resumed after it meets none it brought back. `orgs` holds the orgs of a namespace list
    that cannot be read or a scope type no build knows, which may reach any row of the org;
    `session_orgs` those of a session scope that cannot be read, which may reach the rows of
    any session of the org, never a row outside one. The session scopes reach only a step
    that passes a row's session to `covers`, as `run_claims_copied`,
    `queue_carried:knowledge_uploads` and `queue_carried:memory_extraction_queue` do. A
    speaker saga adds no scope, read or not: its steps (`speaker_saga.SPEAKER_STEPS`) change
    its suppression entries, documents, their versions and the decisions that quote the
    person, none of which a step copies."""

    orgs: frozenset[str] = frozenset()
    namespaces: frozenset[tuple[str, str]] = frozenset()
    users: frozenset[tuple[str, str]] = frozenset()
    sessions: frozenset[tuple[str, str, str]] = frozenset()
    session_orgs: frozenset[str] = frozenset()

    def covers(self, org: str, namespace: str, user_id: str, session_id: str = "-") -> bool:
        """Whether a row of this identity is in one of the scopes."""
        return (
            org in self.orgs
            or (org, namespace) in self.namespaces
            or (org, user_id) in self.users
            or (org, namespace, session_id) in self.sessions
            or (org in self.session_orgs and named(session_id) is not None)
        )

    def refuse_unread(self) -> None:
        """Raise while `orgs` is not empty, for a step that cannot copy an org's rows when
        it cannot tell which of them an erasure reaches."""
        if self.orgs:
            raise RuntimeError(
                "the erasure ledger holds an unfinished erasure whose namespace list cannot be "
                f"read or whose scope type is unknown, of org(s) {sorted(self.orgs)!r}; "
                "correct it before this build serves (docs/operations/upgrades.md, the full "
                "stop from 1.4)"
            )


def unfinished(rows: Iterable[Mapping[str, Any]]) -> Unfinished:
    """The scopes of these ledger rows (`org`, `scope_type`, `scope_value`)."""
    orgs: set[str] = set()
    namespaces: set[tuple[str, str]] = set()
    users: set[tuple[str, str]] = set()
    sessions: set[tuple[str, str, str]] = set()
    session_orgs: set[str] = set()
    for row in rows:
        org, scope_type, value = str(row["org"]), row["scope_type"], str(row["scope_value"])
        if scope_type == "user_id":
            users.add((org, value))
        elif scope_type == "namespace":
            namespaces.add((org, value))
        elif scope_type == "namespace_list":
            try:
                namespaces.update((org, ns) for ns in parse_namespace_list(value))
            except ValueError:
                orgs.add(org)
        elif scope_type == "session":
            try:
                session = parse_session_scope(value)
            except ValueError:
                session_orgs.add(org)
            else:
                sessions.add((org, session.namespace, session.session_id))
        elif scope_type == "speaker":
            pass  # it reaches no table a step copies
        else:
            orgs.add(org)
    return Unfinished(
        orgs=frozenset(orgs),
        namespaces=frozenset(namespaces),
        users=frozenset(users),
        sessions=frozenset(sessions),
        session_orgs=frozenset(session_orgs),
    )


# ---- The speaker scope (docs/architecture/speaker-erasure.md) ----

_STORED = "speaker:v1"  # a stored speaker scope's `v`: renaming it is a ledger format change
_FENCE = "speaker:fence"  # what FENCE_SCOPE_VALUE builds from a stored scope
DecisionReach = Literal["org", "scope"]
_REQUEST_KEYS = frozenset(
    {
        "preview_id",
        "namespaces",
        "identifiers",
        "selection",
        "titles",
        "include_naming_decisions",
        "retitle_later",
        "mirrors",
    }
)
# A request key that is accepted, never read, and named in `ignored_args`: the preview
# record holds the turns.
IGNORED_REQUEST_KEYS = frozenset({"preview_turns"})
_STORED_KEYS = _REQUEST_KEYS | {
    "v",
    "title_tokens",
    "narrowed",
    "decisions_reach",
    "preview_sha256",
    "report",
}
_IDENTIFIER_KINDS = ("emails", "slack_user_ids", "speaker_names")
# The person's upstream ids, `<kind>:<id>` as the source writes the id (a code-host
# login): beside the other identifiers, and stored only when there are any, so a scope
# without them reads on a build before PERSON_SOURCES_MIGRATION.
_UPSTREAM_IDS = "upstream_ids"
# What a confirmation does with the copies a mirror line names.
MirrorChoice = Literal["include", "leave"]
_MIRROR_CHOICES = frozenset({"include", "leave"})
_SLACK_ID = re.compile(r"^[UW][A-Z0-9]{2,20}$")
_HASH = re.compile(r"^[0-9a-f]{64}$")
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_TITLE_CHOICES = frozenset({"retitle", "keep"})


@dataclass(frozen=True, slots=True)
class SpeakerScope:
    """One person's words in the meetings and chats of some namespaces: what a `speaker`
    scope erases. Identifiers and selected labels are clear in a request and hashed
    (`person_hash`) once stored. The documents erased are those the preview `preview_id`
    recorded, as `selection` narrows them, and the person's matches past them."""

    namespaces: tuple[str, ...]
    emails: tuple[str, ...]
    slack_user_ids: tuple[str, ...]
    speaker_names: tuple[str, ...]
    # The admin's edits of the preview's choices: namespace -> address -> labels (name
    # hashes once stored); () leaves the document out. A recorded document it does not name
    # keeps the names the preview selected.
    selection: Mapping[str, Mapping[str, tuple[str, ...]]]
    titles: Mapping[str, Mapping[str, str]]  # namespace -> address -> retitle | keep
    include_naming_decisions: bool
    retitle_later: bool
    hashed: bool
    title_tokens: tuple[str, ...] = ()  # stored only
    # The preview record's id; '' only in a request of an earlier release, which the
    # confirmation answers `preview_stale`, and in a scope an earlier build stored, whose
    # selection names every document it erases.
    preview_id: str = ""
    preview_sha256: str = ""  # stored only
    report: tuple[str, str] = ("", "")  # (namespace, report_id)
    # stored: the documents whose labels the admin narrowed, copied to the entries
    narrowed: Mapping[str, Mapping[str, tuple[str, ...]]] = field(default_factory=dict)
    decisions_reach: DecisionReach = "scope"
    # `<kind>:<id>` in a request, `person_hash(org, "uid", ...)` once stored.
    upstream_ids: tuple[str, ...] = ()
    # mirror namespace -> include | leave, per mirror line of the preview; a line not named
    # is left: its copies stay.
    mirrors: Mapping[str, MirrorChoice] = field(default_factory=dict)

    @property
    def included_mirrors(self) -> tuple[str, ...]:
        """The mirrors whose copies of the person's items the erasure rewrites, by name."""
        return tuple(sorted(m for m, choice in self.mirrors.items() if choice == "include"))

    @property
    def needs_person_sources(self) -> bool:
        """Whether its confirmation keys the person by an upstream id or rewrites a
        mirror's copies, which only a build at PERSON_SOURCES_MIGRATION does."""
        return bool(self.upstream_ids or self.included_mirrors)


def _strings(value: object, what: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise ValueError(f"speaker scope_value: {what} must be a list of strings")
    return tuple(value)


def _by_document(
    value: object, what: str, namespaces: Collection[str]
) -> dict[str, dict[str, tuple[str, ...]]]:
    if not isinstance(value, dict):
        raise ValueError(f"speaker scope_value: {what} must be an object")
    out: dict[str, dict[str, tuple[str, ...]]] = {}
    for ns, docs in value.items():
        if ns not in namespaces:
            raise ValueError(f"speaker scope_value: {what} names a namespace outside namespaces")
        if not isinstance(docs, dict):
            raise ValueError(f"speaker scope_value: {what} must map addresses to lists")
        out[ns] = {str(uri): _strings(v, what) for uri, v in docs.items()}
    return out


def _titles(value: object, namespaces: Collection[str]) -> dict[str, dict[str, str]]:
    if not isinstance(value, dict):
        raise ValueError("speaker scope_value: titles must be an object")
    out: dict[str, dict[str, str]] = {}
    for ns, docs in value.items():
        if ns not in namespaces or not isinstance(docs, dict):
            raise ValueError("speaker scope_value: titles names a namespace outside namespaces")
        if any(c not in _TITLE_CHOICES for c in docs.values()):
            raise ValueError("speaker scope_value: a title choice is retitle or keep")
        out[ns] = {str(uri): str(c) for uri, c in docs.items()}
    return out


def _speaker_namespaces(value: object) -> tuple[str, ...]:
    names = _strings(value, "namespaces")
    if not names or len(names) > MAX_SPEAKER_NAMESPACES:
        raise ValueError(f"speaker scope_value: name 1 to {MAX_SPEAKER_NAMESPACES} namespaces")
    if any(ns in ("", "*") for ns in names):
        raise ValueError("speaker scope_value: name the namespaces the preview answered")
    return tuple(dict.fromkeys(names))


def _identifiers(value: object, *, hashed: bool) -> tuple[tuple[str, ...], ...]:
    """(emails, slack_user_ids, speaker_names, upstream_ids)."""
    kinds = (*_IDENTIFIER_KINDS, _UPSTREAM_IDS)
    if not isinstance(value, dict) or set(value) - set(kinds):
        raise ValueError(
            "speaker scope_value: identifiers holds emails, slack_user_ids, speaker_names "
            "and upstream_ids"
        )
    found = tuple(_strings(value.get(k, []), k) for k in kinds)
    if not any(found):
        raise ValueError("speaker scope_value: name at least one identifier")
    if any(len(ids) > MAX_IDENTIFIERS for ids in found):
        raise ValueError(f"speaker scope_value: at most {MAX_IDENTIFIERS} identifiers of a kind")
    emails, slack, names, upstream = found
    if hashed:
        if not all(_HASH.match(h) for ids in found for h in ids):
            raise ValueError("speaker scope_value: a stored identifier is a 64-hex hash")
        return found
    if any("@" not in e for e in emails) or any(not _SLACK_ID.match(x) for x in slack):
        raise ValueError("speaker scope_value: an email holds '@'; a Slack id is U… or W…")
    if any(not normalize_identifier("name", n) for n in names):
        raise ValueError("speaker scope_value: a speaker name is blank")
    if any(not normalize_identifier("uid", u) for u in upstream):
        raise ValueError("speaker scope_value: an upstream id is KIND:ID")
    return found


def _mirrors(value: object, namespaces: Collection[str]) -> dict[str, MirrorChoice]:
    if not isinstance(value, dict) or len(value) > MAX_SPEAKER_NAMESPACES:
        raise ValueError(
            f"speaker scope_value: mirrors maps at most {MAX_SPEAKER_NAMESPACES} mirrors to a "
            "choice"
        )
    out: dict[str, MirrorChoice] = {}
    for code, choice in value.items():
        if not is_mirror_name(str(code)) or code in namespaces:
            raise ValueError("speaker scope_value: mirrors names the mirror a preview line names")
        if choice not in _MIRROR_CHOICES:
            raise ValueError("speaker scope_value: a mirror choice is include or leave")
        out[str(code)] = choice
    return out


def _hashes(value: Mapping[str, Mapping[str, tuple[str, ...]]], what: str) -> int:
    n = 0
    for docs in value.values():
        for hashes in docs.values():
            if not all(_HASH.match(h) for h in hashes):
                raise ValueError(f"speaker scope_value: {what} holds 64-hex hashes only")
            n += len(hashes)
    return n


def parse_speaker_scope(scope_value: str) -> SpeakerScope:
    """A `speaker` scope in its request form (clear identifiers, no `v`) or its stored
    form (`v` = speaker:v1, hashed). ValueError, never quoting an identifier, for any
    shape outside the wire contract."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError:
        raise ValueError("speaker scope_value: not JSON") from None
    if not isinstance(parsed, dict):
        raise ValueError("speaker scope_value: expected a JSON object")
    hashed = "v" in parsed
    if hashed and parsed["v"] != _STORED:
        raise ValueError("speaker scope_value: unknown version")
    known = _STORED_KEYS if hashed else _REQUEST_KEYS | IGNORED_REQUEST_KEYS
    if unknown := set(parsed) - known:
        raise ValueError(f"speaker scope_value: unknown keys {sorted(unknown)}")
    preview_id = parsed.get("preview_id", "")
    if preview_id and not (isinstance(preview_id, str) and _UUID.match(preview_id)):
        raise ValueError("speaker scope_value: preview_id is the id the preview answered")
    namespaces = _speaker_namespaces(parsed.get("namespaces"))
    emails, slack, names, upstream = _identifiers(parsed.get("identifiers"), hashed=hashed)
    selection = _by_document(parsed.get("selection", {}), "selection", namespaces)
    if sum(len(d) for d in selection.values()) > MAX_SELECTED_DOCUMENTS:
        raise ValueError(
            f"speaker scope_value: narrow at most {MAX_SELECTED_DOCUMENTS:,} documents"
        )
    narrowed = _by_document(parsed.get("narrowed", {}), "narrowed", namespaces)
    title_tokens = _strings(parsed.get("title_tokens", []), "title_tokens")
    if hashed:
        # Stored labels and title tokens are name hashes: a clear one never reaches a fence.
        _hashes(selection, "selection")
        _hashes(narrowed, "narrowed")
        if not all(_HASH.match(h) for h in title_tokens):
            raise ValueError("speaker scope_value: title_tokens holds 64-hex hashes only")
    elif any(
        not normalize_identifier("name", x)
        for d in selection.values()
        for v in d.values()
        for x in v
    ):
        raise ValueError("speaker scope_value: a selected name is blank")
    reach = parsed.get("decisions_reach", "scope")
    if reach not in ("org", "scope"):
        raise ValueError("speaker scope_value: decisions_reach is org or scope")
    report = parsed.get("report") or {}
    if not isinstance(report, dict):
        raise ValueError("speaker scope_value: report must be an object")
    preview = parsed.get("preview_sha256", "")
    if preview and not (isinstance(preview, str) and _HASH.match(preview)):
        raise ValueError("speaker scope_value: preview_sha256 is a 64-hex hash")
    return SpeakerScope(
        namespaces=namespaces,
        emails=emails,
        slack_user_ids=slack,
        speaker_names=names,
        selection=selection,
        titles=_titles(parsed.get("titles", {}), namespaces),
        include_naming_decisions=bool(parsed.get("include_naming_decisions", False)),
        retitle_later=bool(parsed.get("retitle_later", False)),
        hashed=hashed,
        title_tokens=title_tokens,
        preview_id=str(preview_id),
        preview_sha256=str(preview or ""),
        report=(str(report.get("namespace") or ""), str(report.get("report_id") or "")),
        narrowed=narrowed,
        decisions_reach=reach,
        upstream_ids=upstream,
        mirrors=_mirrors(parsed.get("mirrors", {}), namespaces),
    )


def hashed_identifiers(org: str, scope: SpeakerScope) -> dict[str, list[str]]:
    """A request's identifiers as its stored form holds them: each kind's `person_hash`
    values, sorted and distinct."""
    return {
        "emails": sorted({person_hash(org, "email", e) for e in scope.emails}),
        "slack_user_ids": sorted({person_hash(org, "slack_id", x) for x in scope.slack_user_ids}),
        "speaker_names": label_hashes(org, scope.speaker_names),
        _UPSTREAM_IDS: sorted({person_hash(org, "uid", u) for u in scope.upstream_ids}),
    }


def hash_speaker_scope(
    org: str,
    scope: SpeakerScope,
    *,
    preview_sha256: str,
    narrowed: Mapping[str, Mapping[str, Sequence[str]]],
    decisions_reach: DecisionReach,
    report: tuple[str, str] = ("", ""),
) -> str:
    """The stored form of a request's scope: every identifier and selected label as its
    `person_hash`, the title token hashes added; `narrowed` holds name hashes already.
    Sorted keys, compact: the text the ledger and every fence reader hold. The upstream
    ids and the mirror choices are stored only when there are any."""
    identifiers = hashed_identifiers(org, scope)
    if not identifiers[_UPSTREAM_IDS]:
        del identifiers[_UPSTREAM_IDS]
    stored: dict[str, Any] = {
        "v": _STORED,
        "preview_id": scope.preview_id,
        "namespaces": list(scope.namespaces),
        "identifiers": identifiers,
        "title_tokens": sorted(title_token_hashes(org, scope.speaker_names, scope.emails)),
        "selection": {
            ns: {uri: label_hashes(org, labels) for uri, labels in docs.items()}
            for ns, docs in scope.selection.items()
        },
        "narrowed": {
            ns: {uri: sorted(set(hashes)) for uri, hashes in docs.items()}
            for ns, docs in narrowed.items()
            if docs
        },
        "titles": {ns: dict(docs) for ns, docs in scope.titles.items()},
        "include_naming_decisions": scope.include_naming_decisions,
        "retitle_later": scope.retitle_later,
        "decisions_reach": decisions_reach,
        "preview_sha256": preview_sha256,
        "report": {"namespace": report[0], "report_id": report[1]},
    }
    if scope.mirrors:
        stored["mirrors"] = dict(scope.mirrors)
    return json.dumps(stored, sort_keys=True, separators=(",", ":"))


def speaker_summary(scope_value: str) -> str:
    """A speaker scope as anyone who may read its saga gets it: its namespaces and how
    many identifiers of each kind, never a hash or an address; '{}' when unreadable."""
    try:
        scope = parse_speaker_scope(scope_value)
    except ValueError:
        return "{}"
    return speaker_summary_of(
        scope.namespaces,
        len(scope.emails),
        len(scope.slack_user_ids),
        len(scope.speaker_names),
        len(scope.upstream_ids),
    )


def speaker_summary_of(
    namespaces: Sequence[str], emails: int, slack_ids: int, names: int, upstream: int = 0
) -> str:
    """`speaker_summary` from its parts, as a ledger page reads them; the upstream ids'
    count only where there are any."""
    identifiers = {"emails": emails, "slack_user_ids": slack_ids, "speaker_names": names}
    if upstream:
        identifiers[_UPSTREAM_IDS] = upstream
    return json.dumps({"namespaces": list(namespaces), "identifiers": identifiers}, sort_keys=True)


@dataclass(frozen=True, slots=True)
class SpeakerFence:
    """What a fence reads of a speaker saga: the namespaces whose documents it rewrites,
    and the reach of the decisions it purges."""

    namespaces: tuple[str, ...]
    decisions_reach: DecisionReach


def speaker_fence_of(scope_value: str) -> SpeakerFence:
    """The fence of a speaker scope, from its stored form or the fence form a ledger read
    builds (`ledger_sql.FENCE_SCOPE_VALUE`). ValueError otherwise: the caller fails
    closed."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError:
        raise ValueError("speaker scope_value: not JSON") from None
    if not isinstance(parsed, dict) or parsed.get("v") not in (_STORED, _FENCE):
        raise ValueError("speaker scope_value: not a stored or fence form")
    reach = parsed.get("decisions_reach")
    if reach not in ("org", "scope"):
        raise ValueError("speaker scope_value: decisions_reach is org or scope")
    return SpeakerFence(_speaker_namespaces(parsed.get("namespaces")), reach)


def names_ignored_keys(scope_value: str) -> list[str]:
    """The request keys of a speaker scope that are accepted and never read
    (`IGNORED_REQUEST_KEYS`), for `ignored_args`."""
    return sorted(IGNORED_REQUEST_KEYS & set(_scope_object(scope_value) or {}))
