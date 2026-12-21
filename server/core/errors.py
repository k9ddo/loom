"""Server-side error taxonomy.

Mirrors the SDK's exception hierarchy at `sdk/python/loom/errors.py`: every
server `code` is a class the SDK deserializes via `errors.from_response`.
"""

from __future__ import annotations

import itertools
import json
import logging
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, get_args

from server.core.listed_names import quoted_name

if TYPE_CHECKING:
    from fastapi import FastAPI

    from server.core.read_envelope import BoundBy


class LoomServerError(Exception):
    """Base class. Subclasses set `code` (matches the SDK's `ERROR_CODES`)
    and `status_code`."""

    code: str = "INTERNAL_ERROR"
    status_code: int = 500

    def __init__(self, message: str = "", **extra: Any) -> None:
        super().__init__(message)
        self.message = message
        self.extra: dict[str, Any] = extra

    def to_detail(self) -> dict[str, Any]:
        d: dict[str, Any] = {"code": self.code, "message": self.message}
        d.update(self.extra)
        return d

    def headers(self) -> dict[str, str] | None:
        """The retry hint on the standard header too, for any client or proxy."""
        hint = self.extra.get("retry_after_s")
        return {"Retry-After": str(hint)} if hint is not None else None


class ValidationError(LoomServerError):
    """422 — the body fails the op's input model, or the handler refuses a value it was
    sent, with `detail.reason` where the op names one. `decision.review` answers it with
    `reason` `not_a_decision` for a memory that is no decision, `hash` for an
    `if_match_sha256` that is not a 64-character content hash, `marked_wrong` for a review
    of a decision marked wrong by someone the caller cannot reopen for,
    `nothing_to_withdraw` for a withdraw with no confirmation or mark of the caller's
    standing, `no_change` for a correction that changes nothing, `key_change` for one
    that changes the category or scenario, `fields` for `fields` sent with an action other
    than `correct`, `reason` for a `reason` sent with an action other than `reject`, and
    `review_history_full` for a decision past the review record limit.
    `memory.reject` answers it with `reason` `use_decision_review` for a decision the
    decision extractor mined, which `decision.review` marks wrong. `decision.record`
    answers it with `reason` `supersedes_proposed` for `supersedes` sent with stage
    `proposed`. `erasure.request` answers it with `reason` `preview_mismatch` for a
    speaker scope whose `preview_sha256` is not the hash of its preview's record with its
    selection, or whose selection names a document the preview did not list: build the
    request from the preview answer and send it unchanged. `erasure.speaker_preview`
    answers it with `reason` `preview_org_too_large` for `["*"]` over more namespaces with
    meetings or chats than `erasure_preview_org_max_namespaces` in the caller's view,
    naming and counting none: preview named namespaces (`namespace.list` lists them), 500
    at a time, or ask a platform admin to raise the setting.
    `memory.set_aside` answers it with `reason` `field_missing` and `field` for a call with
    no `reason` and no `restore`, or with reason `other` and no note, `note_sensitive` for a
    note that reads as a secret or other high-sensitivity text, and `not_a_kind` for a key
    whose readable rows are no requirement, hypothesis, experiment or decision.
    `experiment.record` and `memory.link` answer it with `reason` `planned_has_outcome` for
    a supports, validates or refutes outcome from a planned experiment.
    `namespace.register_ontology` answers it with `reason` `relation_fields_on_kind`,
    `relation_name`, `relation_endpoint`, `relation_direction`, `relation_attribute`,
    `relation_attributes_max`, `relation_alias_conflict`, `relations_max` or
    `relation_unreadable`, with the `field` at fault for a relation field;
    `transitive_on_kind`, `aliases_on_attribute`, `description_too_long`, `code_refs_max`,
    `alias_taken` or `name_taken` (with the `other` entry they name); or, for a code ref,
    `ref_syntax`, `ref_repository_required`, `ref_repository_unknown`,
    `ref_repository_ambiguous`, `ref_not_indexed`, `ref_path_missing`, `ref_symbol_missing`
    or `ref_symbol_ambiguous`, with the ref's 1-based `index` and `text`; and nothing was
    written. `facts.traverse` with `closure` answers it with `reason`
    `closure_needs_one_relation`, or `relation_not_transitive` with `relation`.
    `namespace.confirm_ontology` answers it with `reason` `ontology_not_accepted` for an
    entry that is not accepted. The assistant answers it with `reason` `question_too_long`
    for a question over 20,000 characters.
    A source card's write (`knowledge.source.add`, `.update`, `code.repo.set_documents`)
    answers it with `reason` `description_lint` for a description that instructs agents,
    names an operation or a `loom_` word, links to another origin or holds a hidden or
    control character, `reserved_prefix` for a tag of a prefix Loom sets itself and
    `tag_syntax` for a tag not of the form `<prefix>:<value>` or with a hidden or control
    character, these with `findings` naming every refusing finding, `item_not_taggable`
    for item tags on an item whose copies carry no item key, and `too_many_items`;
    nothing was written. A card field sent beside another change answers `BAD_CONFIG`
    with `reason` `card_alone`, and one sent to a connected or crawl add `card_after_add`.
    A source's declared rate sent beside another change answers `reason` `rate_alone`,
    and one the source does not take (a crawl source's, a method class its client never
    sends) `rate_budget`; `discover_org_wide` sent beside another change answers
    `discovery_alone`.
    `knowledge.source.worker.put` answers it with `field` `access` and `reason`
    `namespace_source` for an access list sent to a source every reader of its namespace
    reads, and `knowledge.bulk_add` with `field` `source` and `reason`
    `access_needs_source` for an entry that carries an access list, which only a mirrored
    source's upload stores; nothing was written. Any document write answers it with
    `reason` `access_list_not_in_mirror` for a row that would store an access list
    outside a mirror, where every reader of the namespace would read it; nothing was
    written. `knowledge.source.worker_assign` and its preview answer `BAD_CONFIG` with
    `reason` `bound_above_cap`, `setting` and `limit` for a `permission_lag_bound_s`
    above the deployment's cap: send a bound within `limit` seconds, or have a platform
    admin raise the setting.
    `knowledge.suites.publish` answers it with `field` and `case_id` for a case's pin:
    `reason` `pin_outside_namespace` for one that names another namespace, `pin_shape`
    for one without the field its kind names its item by or with one its kind does not
    use, `pin_repeated` for one that repeats an earlier pin of the case, `pin_not_found`
    for one that names no item of the namespace, and `pin_not_current` for one that asks
    for a revision that is not its item's current one.
    `live.query` answers it with `reason` `limit_exceeded`, `setting`
    `live_query_max_calls` and `limit` for a request with more calls than that setting
    allows; nothing was run. A page read of a `live.query` handle answers it with `reason`
    `handle_expired`, `expired_at` and, for the caller that stored the handle while its
    rows are kept, `next`, the call that makes the result again.
    `live.source.add` and `live.source.rotate` answer it with `reason` `checklist` and
    `checks` (each check's number, verdict, sentence and the statement that fixes it) for
    a check the target failed, `check_timeout` for a checklist past its bound, and
    `engine_unavailable` for an engine this build does not serve; `live.source.add` with
    `credential_required` for a call that must send the credential. Nothing was stored, and
    a rotate keeps the stored credential. `live.source.set_spec` answers it with `reason`
    `spec_invalid` and `findings` (each finding's field, rule, detail, operation id and
    sentence) for a spec that fails its checks, and `description_lint` with `findings` for
    an operation's title, description, tags or parameter description that instructs
    agents, names an operation or a `loom_` word, links anywhere or holds a hidden or
    control character; `live.source.approve` with `digest_mismatch` for a digest that is
    not the source's pending spec, `spec_incomplete` for a pending spec whose stored rows
    no longer give its digest, `spec_invalid` for one the source's limits no longer allow,
    and `check_failed` with `checks` for an operation whose golden parameters do not
    return its declared columns; both with `engine_unavailable` for an engine that serves
    no spec. Nothing was stored. `knowledge.source.held` answers it with `reason`
    `item_id_missing` for a release or a purge with no `item_id`, `held_item_purged` for a
    release of a purged item and `held_item_released` for a purge of a released one;
    nothing was written.
    Every read op, and `erasure.speaker_preview`, answers it with `reason`
    `reply_budget_too_small` (`ReplyBudgetTooSmallError`) when the reply does not fit its
    reply budget with one item kept, clipped where it can be, or one character of its
    text, or an answer that is never cut does not fit whole.
    `search.query` and `knowledge.search` answer it with `reason` `limit_exceeded`
    (`LimitExceededError`) and `field`, `setting`, `limit` and `sent` for a `top_k`, or a
    count of `sources` or `kinds`, past the setting that bounds it (`search_top_k_max`,
    `search_sources_max`), and with `reason` `unknown_source`, `field`, the 0-based `index`
    of the first refused entry and `nearest` (up to five readable source names close to
    it, which the message lists too) for a source name that is not one the caller can
    read: the same answer whether the source does not exist or sits where the caller
    cannot read. `search.query` answers it with `reason` `sources_without_section` and
    `field` for `sources` or `kinds` sent with `sections` that hold no section they
    filter (`knowledge`, or the live sources).
    `insights.query` answers it with `reason` `limit_exceeded` (`field` `doc_sets`) for
    more document sets than `insights_doc_sets_max`, and the search's `limit_exceeded` and
    `unknown_source` for a set's `sources` and `kinds`; with `DocSetRefusedError` and
    `name`, `reason` `doc_set_unsupplied` for a statement that reads `docs_<name>` after
    FROM or JOIN while `doc_sets` names no such set, `doc_set_unreferenced` for a set the
    statement never reads that way, and `doc_set_no_word` for a set whose `query` holds no
    word to match."""

    code = "VALIDATION_FAILED"
    status_code = 422


class SelfLinkError(ValidationError):
    """422 — `memory.link` names one key at both ends of an edge, or as its own successor:
    a key never links to itself, and nothing was written. `field` is `to_key` for equal
    ends, or `successor_key` for a re-point whose successor is the edge's `from_key`. A
    tombstone of a self link stored before this refusal is accepted."""

    code = "SELF_LINK"
    status_code = 422


class VectorInputTooLargeError(ValidationError):
    """422 — an entity filter exceeds 64 raw names, or its summary seeds exceed 256
    distinct names. Narrow the query or filter; the names asked are never truncated
    (a name's cluster above 256 names is cut, noted `identity_capped`)."""

    code = "VECTOR_INPUT_TOO_LARGE"
    status_code = 422


class ScopeTooLargeError(ValidationError):
    """422 — the scope is too large: a search, a coding-agent report, a source's retention
    preview or a cost summary by group would read past its bound. A memory.search or
    memory.search_trace of a namespace past `search_scope_ceiling_rows` vector rows: narrow
    it with read_scope (own_user with user_id, own_session with session_id), user_id,
    session_id or session_ids, or an agent under scope private. A `code.agent_use` or
    `code.agent_sessions` read past its budget: fewer days (since_days), one branch or one
    client. A `knowledge.source.set_retention` whose preview would read more than 200,000
    of the source's documents or chat threads in scope past the cut-off: set a longer
    retention first and shorten it in steps. A `cost.summary` grouped by `idp_group` under
    the Postgres authority, for an org whose groups hold more than
    `cost_group_members_ceiling_rows` member rows (`field` `group_by`, with `ceiling`):
    group by other dimensions."""

    code = "SCOPE_TOO_LARGE"
    status_code = 422


class BadConfigError(ValidationError):
    """422 — a document source's config or items it cannot use, or a change it cannot
    make; the message, Loom's own, names what to fix."""

    code = "BAD_CONFIG"
    status_code = 422


class SecretRefusedError(ValidationError):
    """422 — a document write's text holds a credential-shaped value and the secret
    policy that applies to it (its source's, else `knowledge_secret_policy_default`) is
    `refuse`; nothing was stored. `detail.kinds` names the detector kinds, never the
    values; a `knowledge.bulk_add` names the entry at fault in `entry`, and refuses the
    whole call. Remove the value, or ask a namespace admin to change the source's policy,
    or an operator to change `knowledge_secret_policy_default` for a write with no source.
    A source worker's put answers VALIDATION_FAILED with `reason` `secret_refused` and the
    same `kinds` instead: every worker build counts that code against the one document
    and goes on past it."""

    code = "SECRET_REFUSED"
    status_code = 422

    def __init__(self, *, kinds: Sequence[str], entry: int | None = None) -> None:
        super().__init__(
            "The text holds a credential-shaped value and the secret policy refuses it; "
            "remove the value, or ask a namespace admin to change the source's secret policy, "
            "or an operator to change knowledge_secret_policy_default for a write with no "
            "source.",
            reason="secret_refused",
            kinds=sorted(set(kinds)),
            **({"entry": entry} if entry is not None else {}),
        )


class RuleUncheckableError(ValidationError):
    """422 — a `participant` exclusion rule on a source whose credential cannot read
    participants: the message names the missing read scope (`missing_scope`). Add the
    scope at the store, rotate the credential, then add the rule again."""

    code = "RULE_UNCHECKABLE"
    status_code = 422


class KnownAsOfInFutureError(ValidationError):
    """422 — a read of the past names a record time later than now by more than the
    clock tolerance; the message names the field. Send an instant at or before now."""

    code = "KNOWN_AS_OF_IN_FUTURE"
    status_code = 422


class AsOfAmbiguousError(ValidationError):
    """422 — a read of the past names its record time twice: `known_as_of` with
    `as_of_basis="knowledge_time"`, or `version` with `known_as_of` or `as_of`. The
    message names the fields and what to send instead."""

    code = "AS_OF_AMBIGUOUS"
    status_code = 422


class DateRangeEmptyError(ValidationError):
    """422 — a read names `until` earlier than `since`, a date range that holds no
    document or memory row: swap the two bounds."""

    code = "DATE_RANGE_EMPTY"
    status_code = 422


class PastTimeUnsupportedError(ValidationError):
    """422 — the request carries a time field (`known_as_of`, `as_of`, `as_of_basis`) the
    op cannot honour, or combines one with an argument that only today's state answers.
    The message names the field and the op. Nothing was read at another time."""

    code = "PAST_TIME_UNSUPPORTED"
    status_code = 422


class OrderRecentNeedsAWordError(ValidationError):
    """422 — a search ordered by date (`knowledge.search` with `order: "recent"`, or a
    `search.query` whose query holds no word) names no word, no `contains` and no filter
    that says which documents to list. `detail.admits` names the filters that count and
    `detail.list_op` the op that reads documents by date without any: add a word or one
    of them, or call `knowledge.list`."""

    code = "ORDER_RECENT_NEEDS_A_WORD"
    status_code = 422


class LimitExceededError(ValidationError):
    """422 `VALIDATION_FAILED`, `reason` `limit_exceeded` — a request names more of a list,
    or a larger count, than the setting that bounds it: `field` is the request field,
    `setting` the setting, `limit` its value and `sent` what the request named. Send at
    most `limit`, or ask a platform admin to raise the setting."""

    def __init__(self, *, field: str, setting: str, limit: int, sent: int) -> None:
        super().__init__(
            f"{field}: {sent} sent, at most {limit} (setting {setting}).",
            reason="limit_exceeded",
            field=field,
            setting=setting,
            limit=limit,
            sent=sent,
        )


class DocSetRefusedError(ValidationError):
    """422 `VALIDATION_FAILED` — an `insights.query` whose `doc_sets` and statement do not
    match, or whose set cannot be read as sent: `reason` says which, `name` names the
    set. Fix the set or the statement as the message says."""

    def __init__(self, message: str, *, reason: str, name: str) -> None:
        super().__init__(message, reason=reason, name=name)


# The refusal of a source name a search cannot read. It never holds the name sent, so an
# unknown name and one in a namespace the caller cannot read answer the same bytes.
UNKNOWN_SOURCE: Final = (
    "A source in `{field}` is not one this caller can read. {close} "
    "knowledge.catalog lists the sources you can read."
)
NEAREST_SOME: Final = (
    "Readable sources close to it: {names}; send one of them or leave `{field}` out."
)
NEAREST_NONE: Final = "No readable source name is close to it; leave `{field}` out."
# The most readable names the refusal suggests.
NEAREST_SOURCES_MAX: Final = 5  # not a setting: a hint's length, read by a model


def unknown_source(field: str, index: int, nearest: Sequence[str]) -> ValidationError:
    """The refusal of the source name at `index` of `field`, with `nearest`: readable names
    only, chosen by the caller from the readable set. The message lists them too, since a
    tool's text carries the message and never `detail`; the refusal is the same for a
    name that does not exist and one the caller cannot read, because `nearest` is ranked
    over readable names alone."""
    close = (
        NEAREST_SOME.format(names=", ".join(nearest), field=field)
        if nearest
        else NEAREST_NONE.format(field=field)
    )
    return ValidationError(
        UNKNOWN_SOURCE.format(field=field, close=close),
        reason="unknown_source",
        field=field,
        index=index,
        nearest=list(nearest),
    )


class ReplyBudgetTooSmallError(ValidationError):
    """422 `VALIDATION_FAILED`, `reason` `reply_budget_too_small` — the reply does not fit
    its budget with one item kept, clipped where it can be, or one character of its text,
    or, for an answer that is never cut (a person preview, a memory chain), whole.
    `min_reply_chars` is the least budget that serves it, `bound_by` what set the budget
    (`call`, `connection` or `transport_ceiling`), `narrow` the input fields that make the
    reply smaller and `next_step` the action: a retry at `min_reply_chars` only when the
    call's own `reply_chars` set the budget, since a larger one is clamped back to the
    connection's value or the ceiling."""

    def __init__(
        self,
        *,
        min_reply_chars: int,
        bound_by: BoundBy,
        chars: int,
        narrow: Sequence[str],
        hints: Mapping[str, str] | None = None,
    ) -> None:
        options = " or ".join((hints or {}).get(name, name) for name in narrow)
        fact, step = _REPLY_BUDGET_WORDS[bound_by]
        next_step = step.format(min=min_reply_chars, narrow=f" with {options}" if options else "")
        super().__init__(
            f"{fact.format(chars=chars, min=min_reply_chars)} {next_step}",
            reason="reply_budget_too_small",
            min_reply_chars=min_reply_chars,
            bound_by=bound_by,
            narrow=list(narrow),
            next_step=next_step,
        )


# Per bound: the fact, then the step, whose `{narrow}` is " with <the fields>" or nothing.
# Only the call's own value is worth raising: a larger `reply_chars` is clamped back to the
# connection's value or the transport ceiling.
_REPLY_BUDGET_WORDS: Final[dict[str, tuple[str, str]]] = {
    "call": (
        "reply_chars {chars} is below the {min} characters this reply needs.",
        "Retry with reply_chars of at least {min}, or narrow the call{narrow}.",
    ),
    "connection": (
        "The connection's reply_chars {chars} is below the {min} characters this reply needs.",
        "Narrow the call{narrow}; the connection's reply_chars caps this call, so a larger "
        "reply_chars cannot help.",
    ),
    "transport_ceiling": (
        "The transport ceiling mcp_reply_max_chars ({chars}) is below the {min} characters "
        "this reply needs.",
        "Narrow the call{narrow}; the transport ceiling caps this call, so a larger "
        "reply_chars cannot help.",
    ),
}


class GlossaryNeedsLexicalError(ValidationError):
    """422 — a `knowledge.search` sends `glossary` with `search_mode: "semantic"`: send
    `"hybrid"` or `"lexical"`, or leave `glossary` out."""

    code = "GLOSSARY_NEEDS_LEXICAL"
    status_code = 422


class GlossaryOrderRecentError(ValidationError):
    """422 — a `knowledge.search` sends `glossary` with `order: "recent"`: send
    `order: "relevance"`, or leave `glossary` out."""

    code = "GLOSSARY_ORDER_RECENT"
    status_code = 422


class TooManyTokensError(ValidationError):
    """422 — a `knowledge.search` asks for `match: "all"` with more words in its query
    than one statement takes a term for: shorten the query, or send `contains` for an
    exact string."""

    code = "TOO_MANY_TOKENS"
    status_code = 422


class CursorInvalidError(ValidationError):
    """422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`,
    `code.session_timeline`, `entity.history`) cannot be read as one this op issued: start
    again without a cursor."""

    code = "CURSOR_INVALID"
    status_code = 422


class CursorVersionUnknownError(ValidationError):
    """422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`,
    `code.session_timeline`, `entity.history`) was issued in a form this build does not
    read: start again without a cursor."""

    code = "CURSOR_VERSION_UNKNOWN"
    status_code = 422


class CursorFiltersChangedError(ValidationError):
    """422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`,
    `code.session_timeline`, `entity.history`) was made for another query or filters:
    send those, or start again without it."""

    code = "CURSOR_FILTERS_CHANGED"
    status_code = 422


class CursorNeedsOrderRecentError(ValidationError):
    """422 — a `knowledge.search` sends a `cursor` without `order: "recent"`: only a
    search ordered by date is paged."""

    code = "CURSOR_NEEDS_ORDER_RECENT"
    status_code = 422


class CursorOrderChangedError(ValidationError):
    """422 — the `cursor` of a `knowledge.list` was issued for another order of the list:
    under the other `order`, or by a list by time and sent with `delimiter` to list a
    folder in path order. Start again without a cursor."""

    code = "CURSOR_ORDER_CHANGED"
    status_code = 422


class AuthInsufficientError(LoomServerError, PermissionError):
    """A public 403 that remains catchable as ``PermissionError`` internally.

    Domain callers handle authorization failures as ``PermissionError``
    while the transport receives the stable structured error code. A knowledge report
    or a correction answers it when the directory ties the token to two accounts: the
    record needs one person. `knowledge.corrections.checkpoint` and
    `knowledge.corrections.close` answer it to an admin of the namespace who did not open
    the correction: its opener records the stages and the result. A document's
    protection and a namespace's protected prefixes are changed only by a person over
    HTTP (`reason: person_only`, with `refused_action`), which is also the answer to an
    agent's setting change that would close marks on protected documents in a namespace
    it cannot read; a protection is removed only by its setter or an admin of the
    namespace (`reason: protection_owner`, with `can_remove`). `decision.review` answers it
    to a caller who may read the decision but not take the action, with `reason`:
    `writer_required` (confirming a document's or a recorded decision, a service
    account's confirm, and every correction or mark need write access), `not_participant`
    (none of the caller's verified emails is among the meeting's or the Slack
    conversation's recorded emails), `no_participant_emails` (the item recorded none, so
    only writers confirm), `admin_required` (marking wrong a decision another person
    confirmed or edited, or one that is pinned) or `person_required` (a call with no
    person or service account behind it, or a service account's correction, mark or
    withdraw); the message names no email. `memory.set_aside` answers it with `reason:
    not_permitted` when every kind row at the key the caller can read is another
    person's: only a team row or the caller's own is set aside, whatever the caller's
    role. Every op answers it with `reason: subject_refused` when the subject a trusted
    caller acts for is refused (revoked, deprovisioned, or an `sa:` subject naming no
    active bot). The assistant answers it with `reason`: `org_wide` for an org-wide token,
    `narrowed` for a token whose reads are narrower than its namespace,
    `token_expires_soon` (with `left_s`) for a token that expires sooner than an answer
    may run, and `no_read` for a caller that cannot read the namespace.
    """

    code = "AUTH_INSUFFICIENT"
    status_code = 403


class SessionProtectionRequiredError(LoomServerError):
    """409 — session-content operations need the client's protection promise; a protection
    proof that could not be read answers 503 `BACKEND_UNAVAILABLE` instead."""

    code = "SESSION_PROTECTION_REQUIRED"
    status_code = 409

    def __init__(self) -> None:
        super().__init__("This operation requires a client that protects session content")


class IdentityIncompleteError(LoomServerError):
    """A scoped token was presented without org+namespace in the request
    body, or a call without a token named a namespace but no org on a server
    that is not single-user. NOT a permissions failure — the caller may be
    authorized; the request did not say where. Distinct
    from AUTH_INSUFFICIENT (403) so callers stop chasing their token when
    the real fix is 'put org/namespace in the body'."""

    code = "IDENTITY_INCOMPLETE"
    status_code = 400


class NotFoundError(LoomServerError):
    code = "RESOURCE_NOT_FOUND"
    status_code = 404


class NamespaceNotFoundError(LoomServerError):
    """404 — the namespace is not one the caller may name here: a missing one, or one an
    org-wide read hides from it, answered alike, with no reason."""

    code = "NAMESPACE_NOT_FOUND"
    status_code = 404


class UnknownBranchError(LoomServerError):
    """404 — a code call named `<repository>@<branch>` and the repository indexes no such
    branch the caller can read. `branches` lists the ones the caller can read; retry
    with one of them."""

    code = "UNKNOWN_BRANCH"
    status_code = 404

    def __init__(
        self,
        message: str = "",
        *,
        repository: str = "",
        branch: str = "",
        branches: list[str] | None = None,
    ) -> None:
        super().__init__(message, repository=repository, branch=branch, branches=branches or [])


class RunRequiredError(LoomServerError):
    """422 — No run_id was sent and the X-Loom-Run-Id header names no active run in this
    namespace: pass run_id. The header is a claim, not an address: a claimed run that is
    absent or closed answers this, never 404."""

    code = "RUN_REQUIRED"
    status_code = 422


class RunNotYoursError(LoomServerError):
    """409 — the run is another principal's: only the run's own person, or any writer for
    a service run, may write this. The message names what to do instead."""

    code = "RUN_NOT_YOURS"
    status_code = 409


class OneRepoRequiredError(LoomServerError):
    """422 — `run.active` was sent `pr_number` with no entry in `repos`, or with several:
    name exactly the one repository the pull request belongs to."""

    code = "ONE_REPO_REQUIRED"
    status_code = 422


class RunNotActiveError(LoomServerError):
    """409 — `question.ask` named a run that is closed (`status` says how): only an active
    run asks a person. Begin a run, or ask on the run that is still working."""

    code = "RUN_NOT_ACTIVE"
    status_code = 409


class QuestionLimitError(LoomServerError):
    """409 — the run already holds five open questions (`open_questions` lists their ids
    and titles). Nothing was asked: wait for an answer, or dismiss one with task.cancel,
    before asking another."""

    code = "QUESTION_LIMIT"
    status_code = 409


class QuestionInboxTakenError(LoomServerError):
    """409 — the run namespace's default question inbox (`inbox`) is registered to another
    namespace. Nothing was asked: pass `to`, an inbox starting with `questions-` that your
    namespace's people answer."""

    code = "QUESTION_INBOX_TAKEN"
    status_code = 409


class NotAQuestionInboxError(LoomServerError):
    """422 — `question.ask`'s `to` names an inbox (`inbox`) whose name does not start with
    `questions-`. A question waits only in a question inbox: pass one, or leave `to` out
    to ask in the run namespace's default inbox."""

    code = "NOT_A_QUESTION_INBOX"
    status_code = 422


class QuestionAnsweredError(LoomServerError):
    """409 — the question was already answered, or an earlier decision settled it; the
    answer is the decision `decision_key` in `decision_namespace`. A second answer is not
    recorded: revise that decision instead."""

    code = "QUESTION_ANSWERED"
    status_code = 409


class QuestionDismissedError(LoomServerError):
    """409 — the question was dismissed (its task cancelled, marked won't do or failed),
    so nothing waits for an answer and none is recorded."""

    code = "QUESTION_DISMISSED"
    status_code = 409


class DocumentLockedError(LoomServerError):
    """423 — nothing was stored because what the call changes is locked: a memory under a
    lock (only its user unlocks it), a document mirrored from a repository file (edit that
    file and commit), or a document a person protected against agents' writes (leave it
    and tell the user). This class raises the documents' refusals, and its `reason` says
    which: `mirrored_from_repository` names `repo` and `repo_path`; `document_protected`
    covers a document a person protected and an address under a protected prefix, and
    names `protected_by`, `protected_at`, `refused_action` and `prefix`, and `source_uris`
    for a call refused whole. A setting change that would close marks on protected
    documents answers it with `refused_action` naming the setting and no document.
    `server.memory.domain.lock` raises the memory's."""

    code = "LOCKED"
    status_code = 423


class DraftLimitError(LoomServerError):
    """409 — an agent's text write under Agent drafts, or a one-path `code.draft_doc` call
    by anyone under any review policy (a tree's answers `stopped`), that would hold one
    draft too many: 20 waiting drafts per author in a namespace (`reason:
    author_drafts_max`) or 100 in the namespace (`reason: namespace_drafts_max`). Nothing
    was stored: ask the user to review the waiting drafts before writing more."""

    code = "DRAFT_LIMIT"
    status_code = 409


class DraftOutdatedError(LoomServerError):
    """409 — a person's publish of a document draft that a newer revision overtook, or
    whose document was deleted, after the draft was made. The draft is now `outdated`:
    reject it, or ask its author for a new draft."""

    code = "DRAFT_OUTDATED"
    status_code = 409


class IdempotentConflictError(LoomServerError):
    """409 — the idempotency key was sent before with another body: the write it keyed is
    already recorded. Send a new key for a new write; the first body sent again with this
    key replays that write's answer."""

    code = "IDEMPOTENT_CONFLICT"
    status_code = 409


class PreconditionFailedError(LoomServerError):
    """409 — `if_match_sha256` mismatch, a stale `approved_sha256`, an erasure during a
    `namespace.restore`, or a copy rule refused for its source, its ceiling of 100 or
    its schedule's revision. A schedule is refused when it is sent with a save that
    stores a new revision, or for a revision the rule is not at, and with `reason:
    "unverified"` on a deployment that does not require sign-in, which no retry
    changes. A mismatch returns the live hash so the caller can retry without a
    separate read, and an empty hash for a row graded `high`: a read by key serves
    that one; for `approved_sha256`, show the current text again and approve
    that, never resend the returned hash unseen.
    An allow of two definitions and a confirm that two disagree (`conflicts.resolve`)
    return the second one's live hash as `peer_current_sha256`. A copy rule's refusal
    carries no hash: delete the rule and save another, or delete a rule first; for a
    schedule, save the rule without one when the message says its revision is not
    stored, preview the revision the message names, then consent to it. A service
    account's `memory.copy_rule.run` answers it for a rule that is not due, with
    `next_due` (UTC): call again then; and where scheduled and requested runs are
    turned off (`copy_rule_runs_enabled`), which an operator changes. A category
    register's refusal carries no hash: list the categories again. `org.set_retention`
    answers it, with no hash, on a ClickHouse-only deployment (set each namespace's
    `retention_days`), and until every table under namespace retention reads its
    retention stamps and every live process runs the release that added it: retry once
    the backfill and the rollout are done. On a ClickHouse-only deployment
    `namespace.register` answers it, with no hash, for a `retention_days` or `warm_days`
    that would render a table's TTL past the server's `max_query_size`: clear another
    namespace's value, or have the operator raise the limit.
    `/v1/admin/tenant_quota.set` answers it on a ClickHouse-only deployment to a request
    that sets a `memories` or `documents` limit, which only the Postgres memory authority
    holds; a clear is taken in both modes. `knowledge.corrections.open` answers it with
    `reason: "attempts_exhausted"` once one opener's input set has had 20 attempts: open a
    correction on another set of inputs. `knowledge.corrections.cancel` answers it with
    `reason: "state"` and the `state` of a correction that is closed: only an open
    correction is cancelled. `knowledge.corrections.checkpoint` and
    `knowledge.corrections.close` answer it with `reason: "state"` and the `state` of a
    correction that is not open, a closed one's `result` beside it: open the same inputs
    again for the next attempt. A checkpoint also answers it with `reason:
    "stage_differs"` when the stage's name is stored with other content: record the
    stage under another name. `namespace.join` answers it with `reason: "no_admin"` for
    a request on a restricted namespace with no admin, which nobody could approve: ask
    again once the namespace has an admin. `knowledge.vector_search_set` answers it with
    `reason: "not_eligible"` when `hnsw` may not be set for the namespace: the message
    is the sentence `knowledge.vector_search_status` answers as `refusal`.
    `skill.decide` answers it for a publish of a skill revision whose evidence is gone
    (`reason: "evidence_unavailable"`, with `positions` and `contributors`): a
    contributor saves the revision again without those entries.
    `curator.opinions_request` answers it for a prerequisite of the curator that does
    not hold, with `gate`, `title` and `changed_by` as `curator.status` lists it under
    `setup`: the role named changes it; and while the namespace's newest request is
    open, with its `request_id` and `state` (`queued` or `running`): ask again once
    `curator.status` reports it closed. `code.repo_group.set` answers it with
    `current_version` when `if_version` is stale, 0 where no live group has the name: list
    the group again and send that version, or 0 to create it. `org.sso.set`, `org.sso.get`
    and `org.sso.delete` answer it on a ClickHouse-only deployment, and `org.sso.set` where
    an org's connection would not serve (no org hosts, or a cell that requires SCIM), for
    an issuer that is the deployment's own or not a public https host, and for a second
    connection with an issuer the org has or a second enabled one: the message says which.
    `memory.link` answers it to a `reaffirm` with a `successor_key` that is not what
    replaced the rows at `to_key` now, with `reason: "successor_changed"` and the live
    replacements in `successors`: send one of their keys; and with `reason:
    "no_successor"` and empty `successors` when no live row replaced them: send
    `reaffirm` without `successor_key`.
    `knowledge.update_metadata` answers it for `protected: true` on a repository's
    document (`reason: "mirrored_from_repository"`, with `repo` and `repo_path`): it is
    read-only in Loom already; protect the file in the repository. It answers it to a
    `confirm` whose decision changed again since the version it names (`reason:
    "decision_changed"`, with `index`, `namespace`, `key` and `version_now`): read the
    decision again and confirm with `version_now`.
    `entity.decide` answers it with `blocking_decisions`, each `{decision_id, decision,
    names, actor, decided_at, reason}`: for a `same` or a `different` a decision in force
    refuses (`reason: "blocking_decisions"`; revoke the one named, then decide again),
    and for a revoke by names that matches several decisions in force (`reason:
    "ambiguous_decision"`; send `decision_id`). It answers it with `reason:
    "cluster_too_large"` when the names' clusters are larger than one identity read
    gathers, which no retry changes.
    `knowledge.draft_decide` answers it with `reason: "draft_decided"` and the `state` of
    a draft already decided the other way, and with `reason: "draft_live"` for a draft
    whose text the live revision already holds: reject it with a note.
    `knowledge.legal_hold.place`, and `update` with `add_targets`, answer it from a
    server of an older release that cannot place holds (`reason:
    "holds_not_in_release"`): it reads and releases holds; a later release places them.
    `knowledge.legal_hold.update` and `release` answer it with `confirm` and a
    `preview_sha256` that no longer matches what the change lets run (`reason:
    "preview_stale"`, a fresh `would_run`, no hash): show the new counts and preview again.
    `decision.review` answers it to a confirm whose `if_match_sha256` is not the
    decision's content: read the decision again and confirm what it says.
    `knowledge.source.set_retention` answers it with `reason` `preview_stale` (a fresh
    `would_delete`, no hash), `change_pending` (with `pending_change`), `change_applied`
    or `change_unreadable` (with `change_ids`: cancel each with `cancel_pending`): show
    the new counts to the person and preview again.
    `code.draft_doc` answers it with `reason: "index_not_ready"` for a repository with no
    indexed head yet: draft once its first index finishes (`code.index_status`).
    `code.repo.remove` answers it with code `DOCUMENTS_PLACED` for a repository whose
    Markdown documents are in a collection or still leave one, and `code.repo.remove_all`
    lists such a branch under `refused` with that code: turn the documents off with
    `code.repo.set_documents`, then remove it once `code.repos` shows
    `documents.leaving` false.
    `erasure.request` with a `speaker` scope answers it with `reason: "preview_stale"` and
    `documents` (each `{namespace, source_uri}`) when the person's words in a selected
    document changed since the preview, or when Loom no longer holds the preview's record
    (more than 89 days old, or made by an earlier release; `documents` names the documents
    the selection edits): show the person's documents again and preview again. A request
    with no `preview_id` was built by a client older than the server: reload the
    dashboard, or upgrade the CLI or SDK, then preview again. It also answers it with
    `reason: "suppressions_full"`, `namespace` and `setting` when a namespace already keeps
    `erasure_keep_out_max_entries` erased people out of later syncs: remove entries no
    longer needed, or have a platform admin raise the setting, then erase again.
    `/v1/admin/settings.set` answers it with `reason: "fleet_not_ready"` and `setting`
    for a value that waits for every live process to run the release that applies it
    (`outbound_hosts_mode=enforce`, `knowledge_source_max_documents` above 200,000,
    `erasure_keep_out_max_entries` above 10,000): set it once the rollout ends.
    A confirmed widening (`knowledge.source.worker_assign` from `mirrored` to
    `namespace`) answers it with `reason: "preview_required"` when sent without the
    `preview_sha256` of its dry run, and with `reason: "preview_changed"` when that hash
    no longer matches what the change does now: show the new dry run and confirm its hash.
    `namespace.confirm_ontology` answers it, with nothing written, for a stale ref in a
    repository the caller cannot read (`reason: "ontology_ref_unreadable"`: an admin who
    reads it confirms), a Missing one (`reason: "ontology_ref_missing"`, with `ref`: remove
    or replace it first), and a stale ref that changed at a commit not among
    `seen_commits` (`reason: "ontology_changed_since_seen"`, with `unseen`, each `{ref,
    commit}`: read those changes and confirm again).
    Any other op that answers it names the precondition in its own description, and the
    message says which one failed."""

    code = "PRECONDITION_FAILED"
    status_code = 409

    def __init__(
        self,
        message: str = "",
        *,
        current_sha256: str = "",
        peer_current_sha256: str | None = None,
        **extra: Any,
    ) -> None:
        super().__init__(message, current_sha256=current_sha256, **extra)
        if peer_current_sha256 is not None:
            self.extra["peer_current_sha256"] = peer_current_sha256


class DependsOnNotLinkedError(LoomServerError):
    """500, or the failed write's own server status (503 when ClickHouse did not answer or
    timed out) — a record op (`decision.record`, `requirement.record`, `hypothesis.record`,
    `experiment.record`) recorded its row and record, and the edges to some of its `depends_on` or
    `derived_from` keys were not written. `memory_key` and `record_id` name what was
    recorded and `depends_on_failed` the keys: call the op again with the same fields,
    which restates the record and writes them, or add them with `memory.link`.
    `resting_documents` and `resting_documents_total` name the documents resting on a
    decision when the call changed its claims. The same call sent again, which an SDK sends
    on its own after this 5xx, names none: `memory.backlinks` on the key lists them."""

    code = "DEPENDS_ON_NOT_LINKED"
    status_code = 500

    def __init__(
        self,
        message: str = "",
        *,
        status: int = 500,
        memory_key: str = "",
        record_id: str = "",
        depends_on_failed: list[str] | None = None,
        resting_documents: list[dict[str, str]] | None = None,
        resting_documents_total: int = 0,
    ) -> None:
        super().__init__(
            message,
            memory_key=memory_key,
            record_id=record_id,
            depends_on_failed=depends_on_failed or [],
            resting_documents=resting_documents or [],
            resting_documents_total=resting_documents_total,
        )
        self.status_code = status


class ChecksRequiredError(LoomServerError):
    """409 — a write holds new served text under a memory key or a document address a
    required regression suite covers, and the suite holds no satisfied checks for that
    exact text at its current revision. Nothing was written. `held` lists up to 50 held
    keys in batch order, each
    with `memory_key`, `suite`, `revision`, `state`, the deciding set's `passed`, `failed`
    and `unavailable` cases, its `drifted` cases (left out of the counts because their
    pinned evidence changed, which only a publish that pins the current evidence
    clears), and `content_sha256`, the hash results are recorded under;
    `held_total` counts every held key. An administrator of the namespace records passing
    results for each hash with `knowledge.suites.submit_results`; the same write then
    succeeds. Results cannot clear drifted cases: for an entry with `drifted` above 0 the
    message names first the publish that pins the current evidence, which writes a new
    revision, then results for the hash at that revision. A token narrowed below the
    namespace reads `state` as '' and no counts.
    `content_sha256` is '' for a row graded `high` whose value the request did not carry:
    read the row with `memory.get_by_id` for its hash, or, when a restore is refused, the
    key's newest version with `memory.history`, or, when a namespace rollback is refused,
    the key's newest version at or before the rollback's instant with `memory.history`
    (`until`). Resending the write alone changes nothing.

    A document write answers it the same way for new text under an address a required
    suite covers: each `held` entry carries `source_uri` in place of `memory_key`, and
    its `content_sha256`, the hash of the document's title and text, is always served.
    Results for a document are recorded with `source_uri`. Nothing of the refused
    revision is stored, and the stored revision stays served."""

    code = "CHECKS_REQUIRED"
    status_code = 409
    # The entries `detail.held` serves; the error keeps every one in `held`.
    WIRE_MAX = 50
    # The read the message names for the hash of a `high` row the request did not carry.
    # A restore's key holds no live row, so `memory.get_by_id` answers nothing for it.
    LIVE_ROW_READ = "the row with memory.get_by_id"
    DELETED_ROW_READ = "the key's newest version with memory.history"
    # A rollback holds an earlier version: the live row holds another text and hash.
    ROLLED_BACK_ROW_READ = (
        "the key's newest version at or before the rollback's instant with "
        "memory.history (its `until`)"
    )

    def __init__(self, held: Sequence[Any], *, narrowed: bool = False) -> None:
        super().__init__("")
        # Each entry answers `wire(narrowed=..., value_carried=...)` with its served shape
        # (`server.memory.domain.suite_gate.Held`); a held document answers
        # `wire(narrowed=...)` (`server.knowledge.domain.document_gate.HeldDocument`).
        self.held = list(held)
        self.narrowed = narrowed
        self.value_carried = False
        self.hash_read = self.LIVE_ROW_READ
        self._render()

    def mark_value_carried(self, carried: bool = True) -> ChecksRequiredError:
        """Say whether the request carried the held values, which decides whether the
        hash of a row graded `high` is served. Returns the error, to raise."""
        self.value_carried = carried
        self._render()
        return self

    def mark_hash_read(self, read: str) -> ChecksRequiredError:
        """Name the read that serves the hash of a held `high` row, as the message
        words it (`LIVE_ROW_READ` unless told). Returns the error, to raise."""
        self.hash_read = read
        self._render()
        return self

    def _render(self) -> None:
        # A held document always serves its hash, so its entry takes no `value_carried`.
        wire = [
            entry.wire(narrowed=self.narrowed)
            if hasattr(entry, "source_uri")
            else entry.wire(narrowed=self.narrowed, value_carried=self.value_carried)
            for entry in self.held
        ]
        self.extra = {"held": wire[: self.WIRE_MAX], "held_total": len(wire)}
        self.message = _checks_required_message(wire, self.hash_read)
        self.args = (self.message,)


def _cases_drifted(drifted: int) -> str:
    cases = f"{drifted} case" if drifted == 1 else f"{drifted} cases"
    return f"{cases} drifted: the pinned evidence changed or is gone"


def _repin_commands(suite: str) -> str:
    """The CLI's re-pin of `suite`, whole. The suite's namespace stays a placeholder: the
    caller acts in the namespace it called."""
    return (
        f"`loom suites show {suite} --namespace <namespace> --out suite.json`, then "
        "`loom suites publish suite.json --namespace <namespace> --repin --apply`"
    )


def suite_repin_remedy(suite: str, drifted: int) -> str:
    """What clears the drifted cases of a required suite, as a reviewer reads it: only a
    publish that pins the current evidence, and a pin of evidence that is gone is
    removed first, since a re-pin of it answers `pin_not_found`."""
    return (
        f"{_cases_drifted(drifted)}. Pin the current evidence on the Regression suites "
        f"page (Pin current evidence), or run {_repin_commands(suite)}; for evidence that "
        "is gone, remove its pin or its case from suite.json first"
    )


def _checks_required_message(wire: list[dict[str, Any]], hash_read: str) -> str:
    """The one sentence of the refusal, worded from its first entry: a memory key's, or
    a document's when the entry names a `source_uri`. An entry with drifted cases names
    the re-pin first: the publish writes a revision, and results count only at it."""
    first = wire[0]
    document = "source_uri" in first
    state = f", {first['state']}" if first["state"] else ""
    # A narrowed token is served no counts, so its entry names no drift.
    drifted = first.get("drifted") or 0
    # The re-pin is the administrator's step, as the results are: the writer reading the
    # refusal may not be the one who acts.
    repin = (
        "pins the current evidence (Pin current evidence on the Regression suites page, or "
        f"{_repin_commands(first['suite'])}, with any pin whose evidence is gone, or its "
        "case, removed from suite.json first), then "
        if drifted
        else ""
    )
    at = " at the new revision" if drifted else ""
    if first["content_sha256"]:
        act = (
            f"an administrator of the namespace {repin}records passing results{at} for "
            f"content hash {first['content_sha256']} with knowledge.suites.submit_results"
            f"{' (source_uri)' if document else ''}, then send the same write again"
        )
    else:
        act = (
            f"read {hash_read} for its content hash; an administrator of the namespace "
            f"{repin}records passing results{at} for it with "
            "knowledge.suites.submit_results, then send the same write again"
        )
    if drifted:
        act = f"{_cases_drifted(drifted)}; {act}"
    more = len(wire) - 1
    one, many = ("document is", "documents are") if document else ("key is", "keys are")
    rest = f"; {more} more {one if more == 1 else many} held" if more else ""
    name = first["source_uri"] if document else first["memory_key"]
    return (
        f"'{name}' is held by required regression suite '{first['suite']}' "
        f"(revision {first['revision']}{state}): {act}{rest}."
    )


class CollectionNameTakenError(LoomServerError):
    """409 — no name could be had: the one asked for is used or was a deleted
    collection's (`deleted`), or every name a title derives is taken; `suggestion` is
    a free name when one was found, else ''."""

    code = "COLLECTION_NAME_TAKEN"
    status_code = 409

    def __init__(self, message: str = "", *, deleted: bool = False, suggestion: str = "") -> None:
        super().__init__(message, deleted=deleted, suggestion=suggestion)


class DefinitionPromotionRefusedError(LoomServerError):
    """422 — a definition is promoted only from its live namespace-wide row under a
    `definition/` key, to that same key, and a row of another type is never promoted under
    a `definition/` key."""

    code = "DEFINITION_PROMOTION_REFUSED"
    status_code = 422


class SensitiveDefinitionRefusedError(LoomServerError):
    """422 — a definition labelled `medium`, or whose value reads as `medium` or `high`, is
    not promoted: the shared layer serves it to every reader of the namespace."""

    code = "SENSITIVE_DEFINITION_REFUSED"
    status_code = 422


class DefinitionCeilingError(LoomServerError):
    """409 — the promotion would leave the namespace past `memory_shared_definitions_max`
    shared definitions: at the ceiling, demote one to add a new key; past it, demote
    until at most that many remain."""

    code = "DEFINITION_CEILING"
    status_code = 409


class DefinitionNameTakenError(LoomServerError):
    """409 — another shared definition holds this term or an alias; `conflicting_keys`
    names those definitions and `names` the folded names they hold."""

    code = "DEFINITION_NAME_TAKEN"
    status_code = 409

    def __init__(self, message: str = "", *, conflicting_keys: list[str], names: list[str]) -> None:
        super().__init__(message, conflicting_keys=conflicting_keys, names=names)


class TenancyRefusedError(LoomServerError):
    """503 — this cell's Postgres refused a row for an org the cell holds no tenancy row for
    (its org triggers), or a tenancy row (its `loom.tenancy` guard;
    docs/architecture/cells.md): the session that wrote it is not marked as one that ran the
    tenancy check. Nothing was written. A served request meets it only when this process's
    sessions lost the marker (a pooler or proxy that drops the startup parameter: point
    LOOM_PG_DSN straight at Postgres; `loom doctor` names it), a fault of the server, not of
    the call: not retried, since only an operator clears it. A writer that predates the
    check, or a script, meets the SQLSTATE itself; a current Loom with LOOM_CELL unset meets
    this error."""

    code = "TENANCY_REFUSED"
    status_code = 503


class WrongCellError(LoomServerError):
    """409 — the org a verified call acts in is placed in another cell of this
    deployment, or in none and the caller may not place it (docs/architecture/cells.md).
    Nothing was written; the client calls the org's own cell. `detail.org` names the org
    and `detail.cell` its cell when the router named one ('' otherwise): the SDKs carry
    both on `WrongCell`, and `GET /cells/lookup` gives that cell's host."""

    code = "WRONG_CELL"
    status_code = 409

    def __init__(self, org: str, *, cell: str = "") -> None:
        if cell:
            message = (
                f"org {quoted_name(org)} is not held by this cell: it is placed in cell {cell!r}. "
                "Call that cell."
            )
        else:
            message = (
                f"org {quoted_name(org)} is not held by this cell. An org reaches a cell through a "
                "request with a token of that org."
            )
        super().__init__(message, org=org, cell=cell)


class QuotaExceededError(LoomServerError):
    """409 — the write would take its org past its limit on what it holds, under the
    Postgres memory authority: `unit` (`memories` or `documents`), `limit`, and the org's
    `usage` as counted at `measured_at` (UTC). `adding` is what the write adds. Nothing
    was written. Revisions of live memories and sources, deletes and erasure stay open:
    delete what the org no longer needs, or ask a platform admin to raise the org's limit
    (`/v1/admin/tenant_quota.set`)."""

    code = "QUOTA_EXCEEDED"
    status_code = 409

    def __init__(self, unit: str, limit: int, usage: int, adding: int, measured_at: str) -> None:
        super().__init__(
            f"this org holds {usage} live {unit}, and adding {adding} would pass its limit "
            f"of {limit}: delete some, or ask a platform admin to raise the limit",
            unit=unit,
            limit=limit,
            usage=usage,
            adding=adding,
            measured_at=measured_at,
        )


class RepoQuotaError(LoomServerError):
    """409 — the org holds as many repository indexes as its limit (`limit`): an
    org's own limit set through `/v1/admin/tenant_quota.set`, else
    `code_self_service_max_repos`. Nothing was added; remove one (`code.repo.remove`) or ask
    a platform admin to raise the limit."""

    code = "REPO_QUOTA"
    status_code = 409

    def __init__(self, limit: int) -> None:
        super().__init__(
            f"this org already holds {limit} repository indexes; remove one or ask a "
            "platform admin to raise the limit",
            limit=limit,
        )


class RunChecksLimitError(LoomServerError):
    """409 — `run.progress` or `run.complete` reported checks whose new ids would take the
    run past the distinct check ids it may hold (`limit`); `held` is how many it holds.
    Nothing was written; a report of at most `limit - held` new ids, or of ids the run
    holds, is stored. Report a long-lived job's checks under runs of its own."""

    code = "RUN_CHECKS_LIMIT"
    status_code = 409

    def __init__(self, limit: int, held: int) -> None:
        super().__init__(
            f"this call's new check ids would take the run past {limit}: it holds {held}, "
            f"room for {max(limit - held, 0)} more",
            limit=limit,
            held=held,
        )


class OrgSuspendedError(LoomServerError):
    """403 — the org a call acts in is not active in this cell's org registry, or with no
    router in the deployment's own org directory: suspended, or in a state this build does
    not know (docs/architecture/cells.md, "Suspending an org"). The call wrote nothing; a
    platform admin can make the org active again with org.update. Worker passes leave the
    org's queued work in place until it is active again."""

    code = "ORG_SUSPENDED"
    status_code = 403

    def __init__(self, org: str, state: str) -> None:
        super().__init__(
            f"org {quoted_name(org)} is {state}, not active: this cell refuses calls in it",
            org=org,
            state=state,
        )


class OrgNotFoundError(LoomServerError):
    """404 — the org a call acts in has no row in this cell's org registry, which is
    required here (docs/architecture/cells.md, "The org registry"). Nothing was written."""

    code = "ORG_NOT_FOUND"
    status_code = 404

    def __init__(self, org: str) -> None:
        super().__init__(
            "this cell's org registry, which is required here, has no row for org "
            f"{quoted_name(org)}: a platform admin creates it with org.create",
            org=org,
        )


class OrgExistsError(LoomServerError):
    """409 — `org.create` names an org the org directory holds from another create request,
    an org placed before the directory registered it, or another spelling of a placed org's
    name; with no router, a sign-up names an org already in use (docs/architecture/cells.md,
    "The org directory"). Nothing was written; `org.get` reads the org, or create it under
    another name."""

    code = "ORG_EXISTS"
    status_code = 409

    def __init__(self, message: str, org: str) -> None:
        super().__init__(message, org=org)


class OrgNameRetiredError(LoomServerError):
    """409 — `org.create`, a sign-up or an import names an org that was deleted or is being
    deleted: a deleted org's name is never used again (docs/architecture/cells.md,
    "Deleting an org"). Nothing was written; create the org under another name."""

    code = "ORG_NAME_RETIRED"
    status_code = 409

    def __init__(self, org: str) -> None:
        super().__init__(f"org {quoted_name(org)} was deleted, and its name is retired", org=org)


class OrgNotSuspendedError(LoomServerError):
    """409 — `org.delete` names an org that is not suspended: a platform admin suspends an
    org with org.update before deleting it (docs/architecture/cells.md, "Deleting an
    org"). Nothing was written."""

    code = "ORG_NOT_SUSPENDED"
    status_code = 409

    def __init__(self, message: str, org: str) -> None:
        super().__init__(message, org=org)


class OrgDeleteGraceError(LoomServerError):
    """409 — `org.delete` names an org suspended less than `LOOM_ORG_DELETE_GRACE_DAYS` ago,
    with no `immediate` (docs/architecture/cells.md, "Deleting an org"). Nothing was
    written; delete it after `deletable_at`, or with `immediate` and a reason."""

    code = "ORG_DELETE_GRACE"
    status_code = 409

    def __init__(self, message: str, org: str, deletable_at: str) -> None:
        super().__init__(message, org=org, deletable_at=deletable_at)


class OrgRegistryRequiredError(LoomServerError):
    """409 — `org.delete` on a first cell whose org registry is not required yet: a deleted
    org has no live row, and only a required registry refuses an org with none
    (docs/architecture/cells.md, "The org registry"). Nothing was written; an operator makes
    the registry required first."""

    code = "ORG_REGISTRY_REQUIRED"
    status_code = 409

    def __init__(self, message: str) -> None:
        super().__init__(message)


class CellFullError(LoomServerError):
    """409 — `org.create` found every cell it may place the new org on closed, not attached,
    or at its placement limit (`loom cell limit`); the message names each cell and why.
    Nothing was written; an operator raises a limit, opens a cell or attaches one."""

    code = "CELL_FULL"
    status_code = 409


class OwnerClaimSpentError(LoomServerError):
    """409 — an org's owner claim was redeemed, expired or reissued before this redeem spent
    it (docs/architecture/cells.md, "Owner claims"). Nothing was written; a platform admin
    reissues the claim with `org.update`."""

    code = "OWNER_CLAIM_SPENT"
    status_code = 409


class DomainClaimedError(LoomServerError):
    """409 — another org verified this mail domain (docs/architecture/cells.md, "Platform
    sign-in"): one org holds a domain. Nothing was written; that org's admin releases it
    with `org.domain.remove`."""

    code = "DOMAIN_CLAIMED"
    status_code = 409


class DirectoryReconcilingError(LoomServerError):
    """409 — the cell an org is placed on has not read the router's org directory to its end
    since its last control claim or a directory restore, so the directory writes no row of
    its orgs yet; the message names the cell. Nothing was written; the cell catches up within
    seconds: retry after `retry_after_s`."""

    code = "DIRECTORY_RECONCILING"
    status_code = 409

    def __init__(self, message: str, *, retry_after_s: int = 5) -> None:
        super().__init__(message, retry_after_s=retry_after_s)


class OrgRegistryUnavailableError(LoomServerError):
    """503 — the org ops need the router's org directory, which the first cell of a router
    serves (`LOOM_CELL` set, under the Postgres authority), an org's own cell for its
    `remove_org_admin`, and `org.scim.*` the Postgres authority, which holds an org's SCIM
    tokens. Here an org is the claim its tokens carry. Not retried: only the deployment's
    configuration changes it."""

    code = "ORG_REGISTRY_UNAVAILABLE"
    status_code = 503

    def __init__(self, message: str) -> None:
        super().__init__(message)


class SourceReplacedError(LoomServerError):
    """409 — the document source was removed and added again as another source
    during the call (an update's or a rotate's probe, a sync request, a push
    confirmation, an archive import); act on the current one."""

    code = "SOURCE_REPLACED"
    status_code = 409


class ImportInProgressError(LoomServerError):
    """409 — the document source already has an archive import job previewing, queued,
    running, cancelling, waiting to undo or undoing (`job_id`, `state`). A previewing,
    queued or running job can be stopped with `cancel_job`; for the others, wait for it to
    end. Nothing was written."""

    code = "IMPORT_IN_PROGRESS"
    status_code = 409


class SourceWorkerNamespaceSharedError(LoomServerError):
    """409 — the agent whose namespace it is has lent it to another agent, so no document
    source is assigned to a worker subject there: the copies would reach readers the
    assignment never named. The agent takes its shares back (`grants.unshare_agent`)
    first."""

    code = "SOURCE_WORKER_NAMESPACE_SHARED"
    status_code = 409


class NamespaceHoldsAssignedSourceError(LoomServerError):
    """409 — the namespace holds a document source assigned to its agent's worker
    subject, so the agent does not lend it to another agent: who reads those copies is
    not widened in Loom. Remove the source (`knowledge.source.remove`) first."""

    code = "NAMESPACE_HOLDS_ASSIGNED_SOURCE"
    status_code = 409


class SourceRetiringError(LoomServerError):
    """409 — the copies of a source assigned to a worker subject are still being retired.
    Until the retirement is cleared, no source takes the name of a removed one, and a
    switched one, whose copies at its previous home are going, takes no other switch;
    retry then, or use another name."""

    code = "SOURCE_RETIRING"
    status_code = 409


class SourcePausedError(LoomServerError):
    """409 — the worker source is paused, so it takes no refresh request. Resume it with
    `knowledge.source.update` (`paused: false`), then ask again."""

    code = "SOURCE_PAUSED"
    status_code = 409


class SourceAddressTakenError(LoomServerError):
    """409 — a document that a worker subject uploads for its source has an address
    another writer's live document already holds. Nothing was written, and that
    document is left as it is."""

    code = "SOURCE_ADDRESS_TAKEN"
    status_code = 409


class ClaimLostError(LoomServerError):
    """409 — the turn a worker subject claimed on a document source is no longer its
    own: the turn ran past its bound, the source's registration was rewritten (changed,
    paused or removed), the claim is not one the server issued, or the caller is not
    the source's worker subject. Nothing was written. Call
    `knowledge.source.worker.claim` again for the next turn."""

    code = "CLAIM_LOST"
    status_code = 409


class ErasureRunningError(LoomServerError):
    """409 — an erasure that will still run covers the namespace: a document source added
    or updated now would outlast it, since its first step may already have read the
    namespace's sources. Retry once the erasure finishes (`erasure.status`). A knowledge
    report or a correction is refused the same way while an erasure that reaches the row,
    its namespace's or one of the people it names, is unfinished or finished after the
    request began, and a live source's add, rotate or remove while an erasure of its
    namespace is."""

    code = "ERASURE_RUNNING"
    status_code = 409


class LegalHoldError(LoomServerError):
    """423 — a legal hold preserves a document the call would delete, move or strip of its
    source:* tags (knowledge.delete, knowledge.bulk_delete, knowledge.move,
    knowledge.source.exclude, knowledge.add/upsert/bulk_add/update_metadata/ingest, a
    knowledge.move whose copy would replace a deleted document at its destination, and a
    knowledge.source.held purge, which deletes the document's earlier versions).
    Nothing was written, for any document of the call, unless a move met a hold placed
    while it ran, under one document's claims: that document stays, and every other
    document the call moved stays moved (`moved` names them). It names every held
    document of the call (`held`, `held_count`) and their namespace (`namespace`, a
    move's destination for a deleted document there); a namespace admin's answer also
    names the holds (`hold_ids`), anyone else's none. Leave the documents out and call
    again; a namespace admin releases a hold when its matter closes. namespace.delete,
    collection.delete and code.repo.remove refuse the same way while a legal hold is active
    on the namespace (`hold_ids` names the holds); nothing is removed."""

    code = "LEGAL_HOLD"
    status_code = 423


class HoldsUnreadableError(LoomServerError):
    """503 — the namespace's legal holds could not be read, so every document of it is held:
    nothing was changed, unless a move met it for one document, under its claims or when
    the erasures waiting on it could not be read: that document stays, and every other
    document the call moved stays moved (`moved` names them). Retry after `retry_after_s`."""

    code = "HOLDS_UNREADABLE"
    status_code = 503

    def __init__(self, message: str = "", *, retry_after_s: int = 5, **extra: Any) -> None:
        super().__init__(message, retry_after_s=retry_after_s, **extra)


class ReadsLlmFreeError(LoomServerError):
    """409 — `memory.ask` or `code.ask` asked for a model's answer while
    `LOOM_READS_LLM_FREE` is on. Resending the same request never succeeds;
    the retrieval-only flag the message names returns the recalled evidence."""

    code = "READS_LLM_FREE"
    status_code = 409


class GrantWouldDowngradeError(LoomServerError):
    """409 — `grants.create` asked for a role below the subject's current
    active grant on that namespace. The grants table is a
    ReplacingMergeTree keyed on (org, namespace, subject), so the insert would
    silently replace an admin with a viewer. Carries both roles; the caller
    repeats the call with `replace=true` to lower the grant on purpose."""

    code = "GRANT_WOULD_DOWNGRADE"
    status_code = 409

    def __init__(
        self, message: str = "", *, current_role: str = "", requested_role: str = ""
    ) -> None:
        super().__init__(message, current_role=current_role, requested_role=requested_role)


class GrantBusyError(LoomServerError):
    """503 — the call lost a race on a row it changes: another change held the grant,
    account or bot past the wait, changed it after the call read it, or moved the bot to
    another org; send it again.

    The call did not make the change the race was over. Retry after `retry_after_s`: an
    admin route (`/v1/admin/bots.*`, `/v1/admin/sso.*`) sent again as it was reads the row
    afresh and admits the org it is in then; an op is resent as its idempotency allows."""

    code = "GRANT_BUSY"
    status_code = 503

    def __init__(self, message: str = "", *, retry_after_s: int = 1) -> None:
        super().__init__(message, retry_after_s=retry_after_s)


class OverloadedError(LoomServerError):
    """503 — too busy, retry: a namespace's document-source lease, definition-promotion or
    credit-retraction claim, the ClickHouse pool or its streams, ClickHouse's shared memory,
    the process's Postgres pool or one of its classes of Postgres sessions, the document
    bucket's transfers or streams, an override's lock, the blacklist's regex matchers, or a
    conversation delete or compaction stayed contended. The ClickHouse pool: every pooled
    connection was busy past `ch_pool_wait_ms`, or no slot of the pool's share freed within
    the statement's class deadline; the Postgres pool or a session class
    (`pg.PgPoolBusyError`, `pg.PgSessionBusyError`): every connection or session stayed in
    use past `pg_acquire_wait_ms`, or a background task's statement timeout; ClickHouse's
    memory: a statement found the server's or the ClickHouse user's memory, which every
    query shares, used up; the lock or lease: a sibling held it past its wait; the matchers:
    the org's share of them stayed busy, and the write is refused rather than stored
    unchecked; a conversation compaction: writes to the thread's embeddings kept landing;
    insights.query while its replica's probe has no answer from ClickHouse, or, with
    `doc_sets`, before the probe found the form a document set takes (`retry_after_s` 5); a
    document source a build without items cannot read, while such a build may still serve; a
    source another write changed during an update's or a rotate's probe;
    `knowledge.corrections.open` while a live replica lacks the corrections table
    (`retry_after_s` 30) or while another open of the same inputs by the same opener holds
    their claim, and a checkpoint, a close or a cancel of a correction likewise; a service
    account's `memory.copy_rule.run` while a live replica lacks the copy rule run table
    (`retry_after_s` 30), or while another run of the rule is writing; a retention
    lengthening (`namespace.register`, `org.set_retention`) a table's full hold list cannot
    take, until its next hold restamp; `namespace.register` turning a namespace's review
    rule on while a live replica lacks the rule's column (`retry_after_s` 30); a write the
    review rule checks while the namespace's rule cannot be read (`retry_after_s` 1); a
    session erasure or `conversation.delete` while a live replica lacks the session scope
    (`retry_after_s` 30); a speaker erasure while a live replica lacks the speaker scope or
    the read receipts' person columns and private store (`reason: "rollout_incomplete"`,
    `retry_after_s` 30); an erasure request with a `reference` while
    a live replica lacks the speaker scope (`retry_after_s` 30); a `conversation.delete`
    while the caller has three session deletes unfinished (`retry_after_s` 60); a write of a
    knowledge document whose source's claim another write held past its 10 s wait (`reason:
    "source_busy"`, `retry_after_s` 2; nothing was written); a `knowledge.grep` call while
    every grep slot of the process stayed busy past `ch_pool_wait_ms` (`reason:
    "grep_busy"`); an agent's document change while its namespace's review rules cannot be
    read (`reason: "rules_unread"`, `retry_after_s` 5; nothing was written); turning
    protection on while a live replica runs a build that does not enforce it (`reason:
    "rollout_incomplete"`, `retry_after_s` 30); `decision.review` while a live replica lacks
    the review records table (`retry_after_s` 30), while another review of the decision is
    being saved (`retry_after_s` 1), or while a namespace erasure runs or the erasure ledger
    cannot be read when an attestation no record explains must be recorded first
    (`retry_after_s` 2; nothing was written); `session.brief_save` while another save of the
    same session brief held its claim past the 10 s wait (`retry_after_s` 2; nothing was
    written); `code.repo.set_pr_decisions` while another save of the same trunk's switches
    held its claim past the 5 s wait (`retry_after_s` 1; nothing was written); the
    assistant while this web process already runs its limit of answers in the namespace
    (`reason: "answer_slots"`, `retry_after_s` 5); the fleet
    gate of a workstream brief's close (`session.brief_close`) while a live replica lacks
    the workstream marks table (`retry_after_s` 30); a `memory.move` of a requirement,
    hypothesis, experiment or decision row that holds kind status or set-aside tags while a
    live replica runs a build that drops them, and a `hypothesis.record`,
    `requirement.record`, `experiment.record` or `memory.set_aside` while one does
    (`retry_after_s` 30; nothing was written); a `code.scip_ingest` part whose upload lease
    ended before it was stored (`retry_after_s` 1; nothing was stored); an `org.issuers.set`
    naming required claim conditions while a live replica runs a build that does not enforce
    them (`reason: "rollout_incomplete"`, `retry_after_s` 30; nothing was written); a
    `knowledge.source.update` with `secret_policy` or `secret_allow_patterns`, or a
    `knowledge.source.held` list, while a live replica runs a build that does not screen
    documents (`reason: "rollout_incomplete"`, `retry_after_s` 30, the text
    `machines.ROLLOUT_INCOMPLETE`; nothing was written); a `knowledge.source.held` release
    or purge while a live replica runs a build whose purge of a document's older versions
    deletes the decision (the same reason, retry and text; nothing was written); a
    `knowledge.source.held` call on a mirrored source whose readers could not be checked
    (`retry_after_s` 30; nothing was listed or written); a `knowledge.source.add`,
    `.update` or `.worker_assign` turning `discover_org_wide` on while a live replica runs
    a build that does not read it (`reason: "rollout_incomplete"`, `retry_after_s` 30;
    nothing was written); a
    `knowledge.suites.publish` while a live replica runs a build that serves no suite, or
    that drops or does not check what the publish carries (a document selection, the
    requirement, a case's pin), its text naming what that replica lacks (`retry_after_s`
    30; nothing was written); a write
    that waits until every live replica runs its build (`reason: "rollout_incomplete"`,
    `retry_after_s` 30, the text `machines.ROLLOUT_INCOMPLETE`; nothing was written): a
    source rule or control, a source card, a legal hold on a mirrored source or a
    repository's documents, a repository documents option with a collection, link rules,
    path facets or `{doc_path}` (`code.repo.set_documents`), a `namespace.register` or
    `collection.settings_set` that sets an archive field (`archived_on`,
    `preferred_namespaces`, `archived_down_rank_factor`) or changes the attribution
    opt-out list (its dry run too), a
    `namespace.register_ontology` that sends a relation field,
    an archive import (`knowledge.source.import_archive`), a source's assignment to a
    worker subject, its preview and a pause, a resume or a `discover_org_wide` change of
    an assigned source (`knowledge.source.worker_assign`, `.worker_assign_preview`,
    `.update`), an assignment or its preview with `access: mirrored`, a
    `knowledge.ingest` of an audio or video upload, and a live source's add, rotate
    or remove while a live replica lacks the live source tables; a live source's add,
    rotate or remove while another change of the namespace's live sources holds their
    claim (`retry_after_s` 1; nothing was written); an archive import while the
    org already runs `knowledge_source_archive_jobs_max_per_org` jobs (`reason: "busy"`,
    `retry_after_s` 60; nothing was written); a `cost.summary` grouped by `idp_group` under
    the Postgres authority while the process's `cost_group_reads_max_concurrent` slots for
    such reads stayed busy past the op's budget (`reason: "group_reads_busy"`,
    `retry_after_s` 1); a document write whose text the secret screen's detector failed on
    while a live replica runs a build that cannot read a held passage (`reason:
    "screen_failed"`, `retry_after_s` 30; nothing was written: once every replica can, the
    retry holds the text); a `namespace.confirm_ontology` while a check of one of the
    entry's repositories held its refs lease past the 10 s wait (`reason:
    "repository_busy"`, `retry_after_s` 10, `repo` when the caller reads the repository;
    nothing was written); a page read of a `live.query` handle while the caller's access
    to a page's namespace or its operation's audience cannot be verified (`reason:
    "reach_unverified"`, `retry_after_s` 5); a `code.paths_ingest` part 0 while its
    namespace holds `WAITING_BATCHES_MAX` batches that wait to be applied, or that would
    take the stored parts of its org's waiting batches past
    `code_paths_org_waiting_max_bytes` (`retry_after_s` 60; nothing was stored), or a part
    whose start or part lease another upload holds (`retry_after_s` 1).
    Safe to resend on an idempotent op, or when it came before the handler ran;
    `retry_after_s` is the wait."""

    code = "OVERLOADED"
    status_code = 503

    def __init__(self, message: str = "", *, retry_after_s: int = 1, **extra: Any) -> None:
        super().__init__(message, retry_after_s=retry_after_s, **extra)


class OverrideBusyError(OverloadedError):
    """OVERLOADED because another web process was updating the same runtime
    override; the admin route waits it out, and nothing changed."""


class RateLimitedError(LoomServerError):
    """429 — the caller is over one of its admission limits (the org's in-flight requests,
    memory vector scans, knowledge.grep calls or cost.summary reads by idp_group under the
    Postgres authority, `reason: "group_reads_org_busy"`), or the assistant's share of the
    namespace's daily model cost cap is spent (`reason: "daily_cap"`, `retry_after_s`
    3600); `retry_after_s` is the hint the SDK's retry layer honours. A refusal by a token
    bucket names the bucket in `tier`: `namespace`, `slot`, `org`, `actor`, `subject` or
    `trust_domain`."""

    code = "RATE_LIMITED"
    status_code = 429

    def __init__(self, message: str = "", *, retry_after_s: int = 1, **extra: Any) -> None:
        super().__init__(message, retry_after_s=retry_after_s, **extra)


class GatewayRequiredError(LoomServerError):
    """503 — a model call named a host LOOM_INFERENCE_GATEWAY_HOSTS does not
    list while the gateway is required (`LOOM_INFERENCE_GATEWAY_REQUIRED`, or a
    workload token); the message names the host. Also every data-plane request
    on a server whose saved model configuration the check refuses, until a
    replacement is saved or the configuration is reset; that answer names no
    host. A setting to fix, not an outage: never retried. A classifier or
    reranker refused the same way fails open instead: the caller's type, or
    the input order, stays."""

    code = "GATEWAY_REQUIRED"
    status_code = 503


class EgressRefused(LoomServerError):
    """503 — an outbound call named a host the outbound host allowlist does not list
    while `outbound_hosts_mode` is `enforce`; the message names the host, and nothing
    was sent to it. A setting to fix, not an outage: never retried, and no provider is
    marked failing for it. A webhook or tracker host check answers the same sentence
    through its own refusal."""

    code = "EGRESS_REFUSED"
    status_code = 503


class ModelCallRefused(LoomServerError):
    """403 — the inference gateway refused the call for the identity it was made
    for: that identity's refusal, not the provider's failure. The answer is one
    `LOOM_INFERENCE_IDENTITY_REFUSALS_JSON` lists under `refused` (an agent over
    its budget, an agent not allowed). It is not retried, marks no provider
    failing and switches no org off; a background job leaves that identity's
    calls to the same model for `LOOM_INFERENCE_REFUSAL_COOLDOWN_SECONDS`.
    `gateway_status` and `gateway_code` say what the gateway answered."""

    code = "MODEL_CALL_REFUSED"
    status_code = 403

    def __init__(self, message: str = "", *, hold_s: float = 0.0, **extra: Any) -> None:
        super().__init__(message, **extra)
        # How long a job leaves the identity's calls to that route and model (0: none
        # held); not part of the answer.
        self.hold_s = hold_s


class ModelCallDeferred(ModelCallRefused):
    """503 — the inference gateway asked the call's identity to wait for
    `retry_after_s`, its `Retry-After`. The answer is one
    `LOOM_INFERENCE_IDENTITY_REFUSALS_JSON` lists under `wait` (too many of the
    agent's requests in progress). A request's call asked to wait two seconds or
    less waits once and asks again first; a background job holds that identity's
    calls to the same model as long. The SDKs raise it as `BackendUnavailable`,
    the wait in `detail.retry_after_s` and the `Retry-After` header."""

    code = "MODEL_CALL_DEFERRED"
    status_code = 503


class ModelEndpointInsecure(ModelCallRefused):
    """503 — a model call for a restricted scope named a plain-HTTP or keyless endpoint
    whose host is neither loopback nor listed with a reason in
    `model_endpoint_insecure_allowed`; nothing was sent. The message names the endpoint's
    setting, and its host only to a platform admin. A setting to fix: never retried. A
    background job leaves the scope's calls for `hold_s`, no attempt spent; a reranker or
    a classifier keeps its input order or the caller's type."""

    code = "MODEL_ENDPOINT_INSECURE"
    status_code = 503


class BackendUnavailableError(LoomServerError):
    """503 — ClickHouse, the document bucket, a cell's tenancy read or placement, the
    router's directory or git failed, an `at_commit` read's mirror is not ready, or a
    session-protection proof was not read. The router's lookup and operator API send the
    code for their directory. `retry_after_s` is the wait: 1 s, unless the router named
    one, the mirror read asks for half of `LOOM_CODE_BOOTSTRAP_MIRROR_RETRY_S` (at most
    60 s either way), a credit retraction's mutation check or a session-protection proof
    that was not read asks for 5 s, a brief save whose insert was not confirmed asks for
    30 s, or a memory deletion met a write fence left to expire, when it is the seconds
    until that fence expires (1 to 60). A knowledge report or a correction answers it
    when the directory that names the token's person could not be read, or when its
    write fence stayed contended: resend the same call. A list at
    another time answers it when each of its three readings of a page met an erasure the
    reading before it lacked: resend once the erasures have landed. `cost.summary` answers
    it when the cost rollup refreshed between its two reads three times running: resend
    the call. `decision.record` answers it when the store did not answer, or did not
    confirm a retirement, while it retired the decisions `supersedes` names, once the
    decision itself was recorded: resend the same call, which supersedes them.
    A read of several memory keys answers it when each of its four fetches lacked the
    version its locate had just named for a key, because the key was written again and
    that version merged away, or the fetch's replica trails the locate's: resend the
    call.
    `code.draft_doc` answers it with `reason: "index_unread"` when the repository's index
    could not be read before anything was drafted: resend the call.
    `namespace.confirm_ontology` answers it with `reason: "ref_access_unread"` when the
    repository registry or a grant that decides whether the caller reads a stale ref's
    repository could not be read: nothing was written; resend the call.
    `namespace.register` and `collection.settings_set` answer it with `reason:
    "optout_unreadable"` and a 5 s wait when a change to the attribution opt-out list
    finds the stored list unreadable: nothing was changed, so resend the call.
    A call sent with an idempotency key answers it with `reason: "idempotency_unavailable"`
    when the store of stored answers or of in-progress claims did not answer: nothing
    ran, so resend the same call with the same key.
    With no router, every call in an org answers it while this process has not read the
    deployment's org directory within `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`, and
    org.update answers it, with a 30 s wait, for a suspension while a live replica runs a
    build that would still serve the org: resend once the rollout ends.
    `live.source.check` answers it, with a 30 s wait, under `outbound_hosts_mode=enforce`
    while its process has not read the approved live source hosts: nothing was checked.
    `knowledge.access.explain` answers it when a grant, an org admin row, an access list, a
    membership or a directory row that decides its answer could not be read: resend the call.
    `namespace.try_ontology` answers it with `reason: "vocabulary_unread"` and a 10 s wait
    when the namespace's team vocabulary could not be read, never an empty block: resend
    the call.
    `knowledge.source.held` answers it with `reason: "sealing_unavailable"`, `retryable:
    false` and no retry hint when a held value cannot be opened, because the secret it
    was sealed under is not set on this server: an operator fixes the deployment's
    settings, and nothing was written.

    The proof is not read when it runs past its deadline, or when the store is too busy
    to run one of its statements: every pooled connection in use, or ClickHouse short of
    shared memory or at its limit of simultaneous queries. The session-content gate runs
    it before the body is validated, so resending that refusal is safe on any op.

    `entity.decide` answers it with `reason: "identity_unavailable"` when the identity
    of its names could not be read with sequential consistency in its slice, and nothing
    was decided. Once the decision's audit row is written, a failure of the identity key,
    the graph mark or the decision's rows answers it with `outcome_unknown: true`: resend
    the same call, which writes the same decision. `entity.history` answers it with
    `reason: "identity_unavailable"` to a continuation by `entity` whose identity could
    not be read: resend the same cursor. The assistant answers it with `reason:
    "spend_unread"` when its spend in the namespace could not be read: an unread spend is
    never under the cap. Nothing ran yet, so that refusal is `retryable` on the op as on
    the assistant's chat route.

    `session.brief_save` answers it with `outcome_unknown: true` once its insert was
    sent and the claim it holds ran out or the insert was not confirmed: the revision may
    be stored. Sent again after `retry_after_s` (30 s, by when an unconfirmed insert can
    no longer land), the save answers `already-saved` when the brief's newest revision
    holds its session and `event_cursor`; otherwise it is merged again, and items the
    model words differently are kept twice. Before the insert it answers without the
    field, and nothing was written.

    A removal (a delete, a clear, a redaction, a source or namespace removal, an erasure)
    answers it with `reason: "governance_outbox_unavailable"` when its governance record
    could not be written first (`GovernanceOutboxUnavailable`): nothing was removed, and the
    refusal is `retryable`.

    The router sends the code without raising this class; on an operator change it means
    the change may have been made.

    The public message deliberately excludes the driver URL and credentials;
    operators get the concrete connection error from health and server logs.
    """

    code = "BACKEND_UNAVAILABLE"
    status_code = 503

    def __init__(
        self,
        message: str = "",
        *,
        operation: str = "",
        outcome_unknown: bool = False,
        retry_after_s: int = 1,
        reason: str = "",
        retryable: bool | None = None,
    ) -> None:
        # `retryable`: True for a refusal raised before the op ran, which a resend of an op
        # that is not idempotent may follow too; None leaves it to the code's class.
        super().__init__(
            message,
            operation=operation,
            outcome_unknown=outcome_unknown,
            retry_after_s=retry_after_s,
            **({"reason": reason} if reason else {}),
            **({"retryable": retryable} if retryable is not None else {}),
        )


class GovernanceOutboxUnavailable(BackendUnavailableError):
    """503 `BACKEND_UNAVAILABLE` with `reason: "governance_outbox_unavailable"`: a removal's
    governance record could not be written before the removal, so nothing was removed.
    Resend the same call."""

    def __init__(self) -> None:
        super().__init__(
            "The change was not made: its governance record could not be written. "
            "Retry; nothing changed.",
            reason="governance_outbox_unavailable",
            retryable=True,
        )


class BackendTimeoutError(LoomServerError):
    """504 — a ClickHouse statement ran past its class deadline (reads 30 s,
    writes 60 s, DDL 300 s). The slot is released and the
    statement is not retried; `detail` names the class and the bound."""

    code = "BACKEND_TIMEOUT"
    status_code = 504

    def __init__(
        self, message: str = "", *, statement_class: str = "", timeout_s: float = 0.0
    ) -> None:
        super().__init__(message, statement_class=statement_class, timeout_s=timeout_s)


class RequestDeadlineError(LoomServerError):
    """504 — a write the request was about to start was refused: the request ran past its
    write deadline, 600 s after the check that admitted it. The writes it started before
    then stand; a retry is admitted with a deadline of its own."""

    code = "REQUEST_DEADLINE"
    status_code = 504


# A read the server could not make now (down, past its deadline, out of connections):
# answered 503/504 so a caller retries, never a refusal or an empty answer.
BACKEND_NOT_NOW = (BackendUnavailableError, BackendTimeoutError, OverloadedError)

# The org registry's refusals (docs/architecture/cells.md, "The org registry"): the
# caller's, never retried. A path that turns them into its own answer names this tuple, so
# a refusal added here reaches every such path.
ORG_REFUSED = (OrgSuspendedError, OrgNotFoundError)


class EmbedTimeoutError(LoomServerError):
    """503 — the query embedding did not answer within
    `memory_search_embed_bound_s` on any attempt. The search wrote nothing;
    an SDK caller has already retried it."""

    code = "EMBED_TIMEOUT"
    status_code = 503


class ProviderUnavailableError(LoomServerError):
    """503 — a model or embedding provider did not answer after the client's own retries.
    No connection, a timeout, or a status the client retries (`RETRYABLE_STATUS`) on its
    last try, once the call's retry budget (`LOOM_LLM_RETRY_TOTAL_S`,
    `LOOM_EMBEDDING_RETRY_TOTAL_S`) leaves no time for another. The op that
    needed the answer stops there: `memory.set` and `memory.bulk_set` embed before they
    write, so they have stored nothing, and `memory.ask` has no answer without its
    synthesis. `provider` and `model` name the call; the message names the last failure's
    status and any error code the body adds to it, never the provider's answer body. A
    request the provider refused (another 4xx) keeps its own error, and a leg that can do
    without the call drops and is named in `degraded` instead."""

    code = "PROVIDER_UNAVAILABLE"
    status_code = 503


class ProviderRefusedError(LoomServerError):
    """503 — a model or embedding provider refused the call as configured: 401 or 403 for
    the deployment's credentials, 404 for a model it does not serve. Every later call fails
    the same way until an operator fixes the key or the model name, so a resend changes
    nothing. `provider` and `model` name the call, `provider_status` is what the provider answered
    and `provider_code` the error code its body gave, left out when there is none; the
    message never carries the provider's own text, which can quote part of the key."""

    code = "PROVIDER_REFUSED"
    status_code = 503


class RetryBudgetExhaustedError(ProviderUnavailableError):
    """503 — this server's retries to a model or embedding provider are past their share
    of its first attempts, so no retry was sent. The share is
    `LOOM_UPSTREAM_RETRY_BUDGET_RATIO` of the first attempts over the last 60 s, and never
    fewer than 3 retries a minute; the call ends with its last failure as the cause. The
    provider is failing many calls at once: back off for `retry_after_s` before resending.
    `provider` and `model` name the call; the message names the last failure's status and
    any error code the body adds to it, as PROVIDER_UNAVAILABLE's does."""

    code = "RETRY_BUDGET_EXHAUSTED"
    status_code = 503

    def __init__(
        self, provider: str, *, retry_after_s: int, model: str = "", failure: str = ""
    ) -> None:
        # The retry loop knows only the provider; `unavailable_after_retries`, around every
        # provider call, raises the error again with the model and the last failure.
        retries = (
            f"the {provider} model {model} failed ({failure}); retries to it"
            if model
            else f"retries to {provider}"
        )
        super().__init__(
            f"{retries} are past this server's share of first attempts "
            f"(upstream_retry_budget_ratio); no retry was sent; try again in {retry_after_s} s",
            provider=provider,
            model=model,
            retry_after_s=retry_after_s,
        )


class CodedWidthMismatchError(LoomServerError):
    """503 — a vector in the write is not the width its `Quantized` column was
    created at, so ClickHouse would refuse the insert. `memory.set`, `bulk_set`,
    `update` / `update_by_id` and the `knowledge.*` writes are refused before any
    of their rows lands, every other write at the insert that carries the vector;
    `/v1/health` reports `coded_width_mismatch`."""

    code = "CODED_WIDTH_MISMATCH"
    status_code = 503

    def __init__(
        self, message: str = "", *, column: str = "", stored: int = 0, written: int = 0
    ) -> None:
        super().__init__(message, column=column, stored=stored, written=written)


class SchemaPendingError(LoomServerError):
    """503 — the statement names a table that a migration this build carries
    but the service has not applied would create. Refused
    before it reaches ClickHouse, so a leg that treats a failed read as
    additive continues and the ledger row says which table it went without;
    a statement with no such fallback fails the request with the table and
    the migration named."""

    code = "SCHEMA_PENDING"
    status_code = 503

    def __init__(self, message: str = "", *, table: str = "", migration: str = "") -> None:
        super().__init__(message, table=table, migration=migration)


def caller_text(e: BaseException) -> str:
    """An error as a caller-facing field shows it: a Loom error's code and message,
    which are written for callers; any other error's kind only, since its text can
    carry a statement, a server address or a remote response. The caller logs the
    text."""
    if isinstance(e, LoomServerError):
        return f"{e.code}: {e.message}" if e.message else e.code
    return type(e).__name__


def error_code(e: BaseException) -> str:
    """An error's code as a coverage leg names it: a Loom error's own, else
    `INTERNAL_ERROR`, whose text stays in the server log."""
    return e.code if isinstance(e, LoomServerError) else "INTERNAL_ERROR"


def error_kind(e: BaseException) -> str:
    """An error as a surface without a token shows it: a Loom error's code, any other
    error's class. Even a Loom error's message can name a host (a gateway refusal
    names the one it refused)."""
    return e.code if isinstance(e, LoomServerError) else type(e).__name__


# When each (place, kind) was last logged by `shown_unauthenticated`.
_logged_at: dict[tuple[str, str], float] = {}


def shown_unauthenticated(log: logging.Logger, place: str, e: BaseException) -> str:
    """`error_kind(e)` for a surface any caller can poll without a token, with the
    text logged at most once a minute per place and kind, however often it is polled."""
    kind = error_kind(e)
    now = time.monotonic()
    if now - _logged_at.get((place, kind), float("-inf")) >= 60.0:
        _logged_at[(place, kind)] = now
        log.warning("%s failed: %s: %s", place, type(e).__name__, e)
    return kind


# The wire codes of the `LoomServerError` classes, as `caller_text` leads with them.
_LOOM_CODES: set[str] = set()


def _is_loom_code(word: str) -> bool:
    """`word` is the code of a `LoomServerError` class loaded (`BACKEND_UNAVAILABLE`).
    A known code is a set lookup; an upper-case word not in the set walks the classes
    again, since a module imported later can add one (`ERROR` from a driver walks
    each time, and is not one)."""
    if word in _LOOM_CODES or not word.isupper():
        return word in _LOOM_CODES
    todo: list[type[LoomServerError]] = [LoomServerError]
    while todo:
        cls = todo.pop()
        _LOOM_CODES.add(cls.code)
        todo.extend(cls.__subclasses__())
    return word in _LOOM_CODES


def stored_caller_text(text: str) -> str:
    """An error a row stored, cut to `caller_text`'s shape: `<CODE>: <message>` is kept
    whole when `<CODE>` is a Loom error's (a driver's `ERROR: ...` is not),
    `<Kind>: <text>` (what a build before `caller_text` stored) keeps the kind, and
    text in neither shape reads as `""`. For a field read back from a table that
    an older build may have written. A bare identifier is kept whatever its case
    (`ConnectTimeout`, `gaierror`): one word carries no statement or address. Before
    `: <text>`, a kind is a class name that ends in `Error` or `Exception`, so a
    driver's own lead word (`Code: 241. ...`) is not one."""
    kind, sep, rest = text.partition(": ")
    if rest and _is_loom_code(kind):
        return text
    if not kind.isidentifier():
        return ""
    if not sep:
        return kind
    if kind[0].isupper() and kind.endswith(("Error", "Exception")):
        return kind
    return ""


class AnalysisUnavailableError(LoomServerError):
    """`insights.query` cannot run on this replica: the probe each process
    runs on an interval found, or a statement's login met, the analyst
    ClickHouse user missing, wider than the allowlist, or refusing this
    replica's key or password. Only an operator's fix ends
    it, so it is not retried: `loom doctor` names the cause and the fix. A
    replica whose probe has no answer from ClickHouse, or a ClickHouse short
    of memory, answers OVERLOADED instead. A call with `doc_sets` answers it
    too where the analyst user reads neither form a document set takes
    (health finding `analysis_doc_sets_unavailable`)."""

    code = "ANALYSIS_UNAVAILABLE"
    status_code = 503


class AssistantUnavailableError(LoomServerError):
    """The native assistant cannot answer: it is disabled, lacks a provider, model, price or
    credentials, has a zero answer ceiling, or uses a route Loom refuses while the inference
    gateway is required. Those routes are Bedrock, Vertex, and a local model at a host
    LOOM_INFERENCE_GATEWAY_HOSTS does not list. With auth off the assistant also refuses while
    the revocation list or signing keyring its answer tokens are checked against is not fresh,
    retryable since each clears once the process next reads its own table, loom.revoked_tokens
    or loom.signing_keys, from ClickHouse or, under the Postgres authority, from Postgres.
    `detail.reason` names the refusal; `/v1/health` reports a configured assistant that
    cannot answer."""

    code = "ASSISTANT_UNAVAILABLE"
    status_code = 503


class AssistantSelfCallError(LoomServerError):
    """An assistant answer's own token, or a token delegated from one, asked the
    assistant: the assistant never calls itself (docs/architecture/assistant.md)."""

    code = "ASSISTANT_SELF_CALL"
    status_code = 403


# Why an assistant answer ended unfinished, as `AssistantUpstreamError.reason` names it.
UpstreamReason = Literal[
    # An answer bound ran out: the question needs more than one answer may read or write.
    "step_budget",
    "tool_budget",
    "cost_ceiling",
    "token_budget",
    "context_bound",
    "output_bound",
    "output_token_cap",
    "result_bound",
    # The answer ran past its total deadline.
    "deadline",
    # The answer's sources or names could not be checked.
    "unverified_citation",
    "unknown_name",
    # A tool call or the model failed.
    "tool_failed",
    "model_failed",
    # The model provider refused the request itself: only a configuration change ends it.
    "provider_refused",
]
# The bounds an answer ran out of: the same question asked again meets them again.
ANSWER_BOUNDS: Final[tuple[UpstreamReason, ...]] = (
    "step_budget",
    "tool_budget",
    "cost_ceiling",
    "token_budget",
    "context_bound",
    "output_bound",
    "output_token_cap",
    "result_bound",
)


class AssistantUpstreamError(LoomServerError):
    """The native assistant could not complete its answer, with `detail.reason`: an
    answer bound ran out (`step_budget`, `tool_budget`, `cost_ceiling`, `token_budget`,
    `context_bound`, `output_bound`, `output_token_cap`, `result_bound`), the answer ran
    past its deadline (`deadline`), its sources or names could not be checked
    (`unverified_citation`, `unknown_name`), a tool call or the model failed
    (`tool_failed`, `model_failed`), or the model provider refused the request itself
    (`provider_refused`). `retryable` follows the reason: false for a bound and for a
    provider's refusal (category `configuration`), true otherwise, with `retry_after_s` 5.
    Each answer spends model budget, so clients ask again explicitly rather than retrying
    it."""

    code = "ASSISTANT_UPSTREAM_FAILED"
    status_code = 503

    def __init__(self, message: str = "", *, reason: UpstreamReason) -> None:
        if reason == "provider_refused":
            super().__init__(message, reason=reason, category="configuration", retryable=False)
        elif reason in ANSWER_BOUNDS:
            super().__init__(message, reason=reason)  # no wait ends a bound
        else:
            super().__init__(message, reason=reason, retry_after_s=5)


# How a caller acts on an error without knowing its code: `category` says whose move it
# is, `retryable` whether resending the same request unchanged can succeed later (after
# `retry_after_s` when the error names one). The status decides unless the code is listed;
# an error that knows better (a refusal whose check could not run) sets its own.
ErrorCategory = Literal["input", "auth", "capacity", "dependency", "configuration", "internal"]

# Codes that mean a call ran out of time, whatever their category.
TIMEOUT_CODES = frozenset({"BACKEND_TIMEOUT", "EMBED_TIMEOUT"})

CLASS_BY_CODE: dict[str, tuple[ErrorCategory, bool]] = {
    # Busy or not ready, not down: the same request succeeds once that passes. On an op
    # that is not idempotent a handler's answer may follow a write (OVERLOADED too: each
    # statement waits for a pool slot), so there it is not retryable (`handler_failure_detail`).
    "OVERLOADED": ("capacity", True),
    "GRANT_BUSY": ("capacity", True),
    "ERASURE_RUNNING": ("capacity", True),
    "IDEMPOTENT_IN_PROGRESS": ("capacity", True),
    "MODEL_CALL_DEFERRED": ("capacity", True),
    "MODEL_CHANGE_IN_PROGRESS": ("capacity", True),
    "CONFIG_DRIFT": ("capacity", True),
    "IDEMPOTENT_TAKEN_OVER": ("capacity", True),
    "ADMISSION_CONTENDED": ("capacity", True),
    "PROJECTION_BEHIND": ("capacity", True),
    "MIRROR_BEHIND": ("capacity", True),
    "DIRECTORY_RECONCILING": ("capacity", True),
    # Passing results for the held text end it; resending the same write alone does not.
    "CHECKS_REQUIRED": ("input", False),
    # Committed already, and its message says not to make the write again.
    "PUBLICATION_PENDING": ("dependency", False),
    # The decision is recorded; the same call again restates it and writes the edges.
    "DEPENDS_ON_NOT_LINKED": ("dependency", True),
    # Only an operator's fix ends these; resending changes nothing.
    "SESSION_PROTECTION_REQUIRED": ("configuration", False),
    "SCHEMA_PENDING": ("configuration", False),
    "TENANCY_REFUSED": ("configuration", False),
    "OVERRIDE_NOT_STORED": ("configuration", False),
    "CODED_WIDTH_MISMATCH": ("configuration", False),
    "PROVIDER_REFUSED": ("configuration", False),
    "ANALYSIS_UNAVAILABLE": ("configuration", False),
    "ORG_REGISTRY_UNAVAILABLE": ("configuration", False),
    "CELL_FULL": ("configuration", False),
    # The org holds its limit: a delete or a raised limit ends it, not a resend.
    "QUOTA_EXCEEDED": ("capacity", False),
    "REPO_QUOTA": ("capacity", False),
    # The run holds its limit of checks: a resend with new ids never fits.
    "RUN_CHECKS_LIMIT": ("capacity", False),
    # The run holds its limit of open questions: an answer or a dismissal ends it.
    "QUESTION_LIMIT": ("capacity", False),
    # The source's import job may run for hours, so a resend does not help; the job's end
    # or a cancel does.
    "IMPORT_IN_PROGRESS": ("capacity", False),
    "ASSISTANT_UNAVAILABLE": ("configuration", False),
    "ASSISTANT_UPSTREAM_FAILED": ("dependency", True),
    "GATEWAY_REQUIRED": ("configuration", False),
    "MODEL_ENDPOINT_INSECURE": ("configuration", False),
    "EGRESS_REFUSED": ("configuration", False),
    "INTEGRATION_NOT_CONFIGURED": ("configuration", False),
    "MODEL_CALLS_DISABLED": ("configuration", False),
    "NO_SIGNING_KEY": ("configuration", False),
    # The router's lookup before any cell is registered: a settled answer, not an outage.
    "NO_CELL": ("configuration", False),
    # The router's operator API with no LOOM_ROUTER_OPERATOR_SHA256: nothing was done.
    "NO_OPERATOR_CREDENTIAL": ("configuration", False),
    # The router's operator API names a cell the directory does not hold: a settled answer.
    "NO_SUCH_CELL": ("input", False),
    # A cell's administration read before `loom cell automation` registered its bots.
    "ADMINISTRATION_UNPROVISIONED": ("configuration", False),
    # The router's administration census or point read names a cell that is not serving and
    # enforced: a first cell mid-attach, or a later cell, which `loom cell remove` takes out.
    "CELL_NOT_READY": ("configuration", False),
    # The router's placement of a new org name past cell.ORG_MAX_BYTES: no resend places it.
    "ORG_TOO_LONG": ("input", False),
    # A registration's probe: the listener is past its rate, unreachable, or unable to
    # read a store; or the first cell's upstream (its main port) cannot be reached yet.
    "PROBE_BUSY": ("capacity", True),
    "PROBE_UNREACHABLE": ("dependency", True),
    # The provider fails many calls at once: the same request may succeed after the wait.
    "RETRY_BUDGET_EXHAUSTED": ("dependency", True),
    # Listed, not left to the status: the MCP screen's refusals carry none.
    "RATE_LIMITED": ("capacity", True),
    "AUTH_INVALID": ("auth", False),
    "AUTH_INSUFFICIENT": ("auth", False),
    "ASSISTANT_SELF_CALL": ("auth", False),
    "POLICY_FORBIDDEN": ("auth", False),
    "NAMESPACE_NOT_ACCESSIBLE": ("auth", False),
    "ORG_MISMATCH": ("auth", False),
}


# The refusals that can say their check could not run (a grant or a policy trace that could
# not be read); the errors reference lists them.
UnverifiedCode = Literal["AUTH_INSUFFICIENT", "POLICY_FORBIDDEN", "NAMESPACE_NOT_ACCESSIBLE"]
UNVERIFIED_CODES = frozenset(get_args(UnverifiedCode))


def unverified_class(code: UnverifiedCode, unverified: bool) -> dict[str, Any]:
    """The class of a `code` refusal whose check could not run: the caller may be allowed,
    so the same request can succeed once the store answers. Empty when the check ran.
    `code` is checked by its type only: mypy keeps each call site's code in
    `UNVERIFIED_CODES`, which the errors reference lists."""
    return {"category": "dependency", "retryable": True} if unverified else {}


def error_class(code: str, status: int) -> tuple[ErrorCategory, bool]:
    """`(category, retryable)` for an error `code` answered with HTTP `status`
    (0 for an MCP refusal that has none)."""
    if code in CLASS_BY_CODE:
        return CLASS_BY_CODE[code]
    if status in (401, 403):
        return "auth", False
    if status in (408, 429):
        return "capacity", True
    if status in (502, 503, 504):
        return "dependency", True
    if status >= 500:
        return "internal", False
    return "input", False


def classified(detail: dict[str, Any], status: int) -> dict[str, Any]:
    """`detail` with the `category` and `retryable` every coded error body carries,
    unless the error set them itself."""
    category, retryable = error_class(str(detail.get("code") or ""), status)
    return {
        **detail,
        "category": detail.get("category", category),
        "retryable": detail.get("retryable", retryable),
    }


def default_code(status: int) -> str:
    """The code a 4xx raised with no code of its own is answered under on MCP."""
    return {
        400: "BAD_REQUEST",
        403: "AUTH_INSUFFICIENT",
        404: "RESOURCE_NOT_FOUND",
        409: "CONFLICT",
        422: "VALIDATION_FAILED",
        423: "LOCKED",
        429: "RATE_LIMITED",
    }.get(status, f"HTTP_{status}")


# A 401 means the credential itself failed: the client must re-authenticate, so MCP
# answers it as a transport error, never a refusal.
NOT_REFUSALS = frozenset({401})


def status_and_detail(e: BaseException) -> tuple[int, Any, dict[str, str]] | None:
    """The status, detail and headers of a LoomServerError or an HTTPException; None for
    any other error."""
    if isinstance(e, LoomServerError):
        return int(e.status_code), e.to_detail(), {}
    status = getattr(e, "status_code", None)
    if isinstance(status, int) and hasattr(e, "detail"):  # fastapi/starlette HTTPException
        return status, getattr(e, "detail", None), dict(getattr(e, "headers", None) or {})
    return None


def wire_code(error: BaseException | str | None, row_code: str) -> str:
    """The code MCP answers `error` under, which the request metrics carry for it on both
    transports: the detail's own code, else the default code of a 4xx refusal, else
    INTERNAL_ERROR. A 401 is never a refusal, so without a code it is INTERNAL_ERROR.
    `row_code` for an error with no status."""
    if not isinstance(error, BaseException) or (got := status_and_detail(error)) is None:
        return row_code
    status, detail, _ = got
    if isinstance(detail, dict) and detail.get("code"):
        return str(detail["code"])
    if 400 <= status < 500 and status not in NOT_REFUSALS:
        return default_code(status)
    return "INTERNAL_ERROR"


def handler_failure_detail(detail: Any, status: int, idempotent: bool) -> Any:
    """A handler's 5xx on an op that is not idempotent may follow a write the call
    made, so resending it unchanged is not safe: `retryable` false. A 4xx, an idempotent
    op, a detail with no code (which carries no class at all) and an error that names
    `retryable` itself (a refusal raised before any write) are left as they are."""
    if idempotent or status < 500 or not isinstance(detail, dict) or not detail.get("code"):
        return detail
    return {**detail, "retryable": detail.get("retryable", False)}


# Each code's entry in the error catalogue; an HTTP error names it in a `Link` header.
ERROR_CATALOGUE_URL = "https://github.com/ClickHouse/loom/blob/main/docs/reference/errors.md"


def error_help_link(code: str) -> str:
    """The RFC 8288 `Link` value pointing a client at `code`'s catalogue entry."""
    return f'<{ERROR_CATALOGUE_URL}#{code.lower()}>; rel="help"'


def _with_help_link(headers: dict[str, str] | None, detail: object) -> dict[str, str] | None:
    code = detail.get("code") if isinstance(detail, dict) else None
    if not isinstance(code, str) or not code:
        return headers
    return {**(headers or {}), "Link": error_help_link(code)}


def loads_keeping_non_finite(text: str) -> Any:
    """JSON text parsed with any non-finite number (`Infinity`, `NaN`) kept as a
    string, so the result serialises again: a constraint of a 422's error may hold one."""
    return json.loads(text, parse_constant=str)


def items_keeping_non_finite(text: str) -> Iterator[Any]:
    """The items of a JSON array written without whitespace between them, decoded one
    at a time as `loads_keeping_non_finite` decodes them: a reader that stops early
    decodes none of the rest."""
    decode = json.JSONDecoder(parse_constant=str).raw_decode
    at = 1
    while text[at] != "]":
        item, at = decode(text, at)
        yield item
        if text[at] == ",":
            at += 1


ERRORS_LISTED = 20  # not a setting: a wire bound of a validation refusal
ERROR_TEXT_CHARS = 500  # not a setting: a wire bound of a validation refusal
LOC_SEGMENTS = 16  # not a setting: a wire bound of a validation refusal
LOC_SEGMENT_CHARS = 64  # not a setting: a wire bound of a validation refusal
_CUT = "…"


def cut_text(text: str, chars: int) -> str:
    """`text` when it is at most `chars` characters, else its first `chars - 1` and `…`."""
    return text if len(text) <= chars else text[: chars - 1] + _CUT


def _listed_loc(loc: Sequence[Any]) -> list[Any]:
    kept = [
        cut_text(segment, LOC_SEGMENT_CHARS) if isinstance(segment, str) else segment
        for segment in loc[:LOC_SEGMENTS]
    ]
    return kept if len(loc) <= LOC_SEGMENTS else [*kept[: LOC_SEGMENTS - 1], _CUT]


def _listed_error(error: dict[str, Any]) -> dict[str, Any]:
    listed: dict[str, Any] = {}
    if "type" in error:
        listed["type"] = error["type"]
    if "loc" in error:
        listed["loc"] = _listed_loc(error["loc"])
    if "msg" in error:
        msg = str(error["msg"])
        if error.get("type") == "value_error":
            # A validator's own sentence, without the prefix pydantic puts before it.
            msg = msg.removeprefix("Value error, ")
        listed["msg"] = cut_text(msg, ERROR_TEXT_CHARS)
    ctx = {
        name: cut_text(value, ERROR_TEXT_CHARS) if isinstance(value, str) else value
        for name, value in (error.get("ctx") or {}).items()
        if not isinstance(value, list | dict)
    }
    if ctx:
        listed["ctx"] = ctx
    return listed


def listed_errors(errors: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The errors a validation refusal lists: the first `ERRORS_LISTED` of `errors`,
    each with its `type`, its `loc` (at most `LOC_SEGMENTS` segments, a string one at
    most `LOC_SEGMENT_CHARS` characters), its `msg` (a validator's sentence as raised)
    and the scalar values of its `ctx`
    (each text at most `ERROR_TEXT_CHARS` characters). A cut is marked `…`. No error
    has `input`, and a `msg` or `ctx` text that quotes a value of the call is cut like
    any other."""
    return [_listed_error(error) for error in itertools.islice(errors, ERRORS_LISTED)]


def register_exception_handler(app: FastAPI) -> None:
    """Turn any LoomServerError into `{"detail": {"code", "message", ...}}`, give every
    coded HTTP error its `category` and `retryable` fields and a
    `Link: <catalogue#code>; rel="help"` header, and keep a request body's 422 JSON-safe."""
    from fastapi import Request
    from fastapi.encoders import jsonable_encoder
    from fastapi.exception_handlers import http_exception_handler
    from fastapi.exceptions import RequestValidationError
    from fastapi.responses import JSONResponse, Response
    from starlette.exceptions import HTTPException as StarletteHTTPException

    from server.core.request_work import flag_response, mirror_marked

    @app.exception_handler(LoomServerError)
    async def _handle_loom_error(_: Request, exc: LoomServerError) -> JSONResponse:
        detail = classified(exc.to_detail(), exc.status_code)
        return JSONResponse(
            status_code=exc.status_code,
            content=flag_response({"detail": detail}),
            headers=_with_help_link(exc.headers(), detail),
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http_error(request: Request, exc: StarletteHTTPException) -> Response:
        headers = _with_help_link(getattr(exc, "headers", None), exc.detail)
        detail = exc.detail
        if isinstance(detail, dict) and detail.get("code"):
            detail = classified(detail, exc.status_code)
        if mirror_marked() and exc.status_code not in (204, 304):
            return JSONResponse(
                status_code=exc.status_code,
                content=flag_response({"detail": detail}),
                headers=headers,
            )
        # Never write onto exc: a module-level HTTPException is raised on every request.
        answer = StarletteHTTPException(exc.status_code, detail=detail, headers=headers)
        return await http_exception_handler(request, answer)

    @app.exception_handler(RequestValidationError)
    async def _handle_request_validation(_: Request, exc: RequestValidationError) -> JSONResponse:
        # FastAPI's own 422 with the errors a refusal lists (`listed_errors`). An error's
        # `input` is dropped before the encode, so no value of the body is serialised.
        first = [
            {name: value for name, value in error.items() if name not in ("input", "url")}
            for error in itertools.islice(exc.errors(), ERRORS_LISTED)
        ]
        errors = listed_errors(loads_keeping_non_finite(json.dumps(jsonable_encoder(first))))
        return JSONResponse(status_code=422, content=flag_response({"detail": errors}))
