"""knowledge.source.set_rules — one source's exclusion rules, previewed, confirmed and
added or removed (docs/architecture/source-governance.md).

A rule fetches nothing from the moment it is saved: its row is written under the lease,
after the pending change that holds back its deletion and before any candidate. A rule
that matches stored items deletes them for good an hour after the confirm (a pending
change `cancel_pending` stops), a `document` rule at once; adding one needs a dry run's
`preview_sha256` and the source's name in `confirm`, and removing any rule needs the
name; sending a stored `document` rule again finishes a removal an earlier confirm left
undone (`_unswept`). Every scan, count and hash is read outside the namespace's sources
lease; under it the op re-reads the rules and the change rows, compares them with what
the plan read and writes (`preview_stale` when they moved). A held document is no reason
to refuse a rule: its deletion is deferred on the hold.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from server.core.ch import sequential_reads
from server.core.datetimes import utc_now
from server.core.errors import (
    BadConfigError,
    NotFoundError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.app import admin_mail
from server.knowledge.api.models_sources import (
    KnowledgeSourceSetRulesInput,
    KnowledgeSourceSetRulesOutput,
    RetentionByType,
    RuleInput,
    RulePreview,
    RuleUnchecked,
    WouldDelete,
)
from server.knowledge.app import (
    document_removals,
    mirrors,
    source_controls,
    source_draw,
    source_rules,
)
from server.knowledge.app import sources as source_ops
from server.knowledge.app.source_controls import (
    DECISION_COUNT_MAX,
    SourceState,
    UnreadableChange,
    pending_view,
    read_state,
    require_governable,
)
from server.knowledge.app.source_rules import StoredMatches
from server.knowledge.domain import slack as slack_domain
from server.knowledge.domain import sources as domain
from server.knowledge.domain.legal_holds import HeldSet
from server.knowledge.domain.removal_request import audit_requester, requester_of
from server.knowledge.domain.source_controls import (
    PENDING_DELAY,
    PREVIEW_TTL,
    RULES_UNREADABLE,
    UNREADABLE_RESTORED,
    Change,
    StateDelta,
    bucket_of,
    by_type_of,
    digest_sorted,
    live_buckets,
    merge_blocked,
    new_pass_id,
    restored_sentence,
    rule_removed_sentence,
    swept_of,
    utc_instant,
)
from server.knowledge.domain.source_rules import (
    MAX_RULES,
    UNREADABLE_LABEL,
    Rule,
    RuleSet,
    asked_reason,
    canonical,
    parse_rule,
    rule_number,
)
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR, KnowledgeSource
from server.knowledge.store import source_controls as controls_store
from server.knowledge.store import source_governance as gov_store
from server.knowledge.store import source_rules as store
from server.knowledge.store.source_governance import StoredItem
from server.memory.app import decision_lineage
from server.memory.app.provenance import writer_actor
from server.memory.domain.lineage import item_type_of
from server.observability import metrics

log = logging.getLogger(__name__)

_STALE = "The documents changed since this preview. Review the new counts and confirm again."
_LIMIT = "This source has 100 exclusion rules, the most it takes. Remove one first."


@dataclass(frozen=True, slots=True)
class RemovedRule:
    rule_id: str
    rule: Rule | None  # None: a rule this build cannot read
    row: Mapping[str, Any]  # the row as read, rewritten removed and blanked


# ======================================================================================
# The op
# ======================================================================================


async def handle_knowledge_source_set_rules(
    input: KnowledgeSourceSetRulesInput,
) -> KnowledgeSourceSetRulesOutput:
    name = domain.normalize_name(input.name)
    _require_shape(input)
    if input.cancel_pending:
        return await _cancel_call(input, name)
    # Everything below reads outside the sources lease; a dry run never takes it.
    with sequential_reads():
        src = await source_ops._source_or_404(input.org, input.namespace, name)
    require_governable(src)
    src = await mirrors.homed(src)
    rows = await _rule_rows(src)
    ruleset, bad = source_rules.decoded(src, rows)
    state = await read_state(src)
    if not state.changes_readable:
        raise source_controls._change_unreadable(state)
    parsed = await _resolve_documents(src, [_parsed(src, i, r) for i, r in enumerate(input.add)])
    if not input.dry_run:
        await source_rules.require_rules_fleet(parsed)
        if any(r.reason or r.requester for r in parsed):
            await source_rules.require_privacy_fleet()
    removed = [_existing(src, ruleset, rows, bad, rid) for rid in input.remove]
    added, duplicates = _without_duplicates(parsed, ruleset, input.remove)
    if len(ruleset.rules) + len(bad) - len(removed) + len(added) > MAX_RULES:
        raise BadConfigError(_LIMIT, reason="rule_limit")
    await _require_rule_credentials(src, added)
    docs = [a for a in added if a.kind == "document"]
    copies = await _require_live_copies(src, docs)
    held = await source_controls._held(src)
    scanned = [a for a in added if a.kind != "document"]
    matches = await source_rules.stored_matches(src, scanned) if scanned else StoredMatches()
    matches = matches.with_documents(docs, copies, kind=src.kind)
    hashed = _hashed(matches)
    returns_now, returns_exact = await _returns_now(src, state, removed)
    values = {
        "op": "set_rules",
        "source_id": src.source_id,
        "add": [_hashed_rule(a) for a in added],
        "remove": sorted(r.rule_id for r in removed),
    }
    planned = (ruleset.versions, tuple(bad), state.fingerprint())
    now = utc_now()
    as_of = bucket_of(now)
    previews = _previews(
        input, added, removed, duplicates, matches, titled=src.access != domain.MIRRORED_ACCESS
    )
    if input.dry_run:
        would = (
            await _would_delete(src, matches, held, as_of, values, hashed, with_hash=True)
            if hashed
            else None
        )
        return await _answer(
            src,
            previews=previews,
            would_delete=would,
            returns_now=returns_now,
            returns_now_exact=returns_exact,
            changed=False,
        )
    redo, redo_copies = await _unswept(src, ruleset, duplicates)
    if not added and not removed:  # every rule asked for is stored already
        matches = matches.with_documents(redo, redo_copies, kind=src.kind)
        deleted = await _deleted_now(src, redo, matches, held, as_of)  # before the purge
        await _tell_admins(src, await _remove_documents(src, redo, matches, held))
        return await _answer(src, previews=previews, would_delete=deleted, changed=bool(redo))
    await _confirmed(src, input, matches, held, now, values, hashed, removed)
    written, changes, cancelled, matches = await _under_lease(
        src, input, planned, added, removed, matches, held
    )
    matches = matches.with_documents(redo, redo_copies, kind=src.kind)
    docs = [*redo, *written]
    deleted = await _deleted_now(src, docs, matches, held, as_of)  # counted before the purge
    await _after_lease(src, docs, changes, cancelled, matches, held)
    ids = {a.rule_id: w.rule_id for a, w in zip(added, written, strict=True)}
    return await _answer(
        src,
        previews=_written_previews(previews, ids),
        would_delete=deleted,
        pending_changes=changes,
        removed=_removal_sentence(removed),
        changed=True,
    )


async def _require_rule_credentials(src: KnowledgeSource, added: Sequence[Rule]) -> None:
    """A stored credential that no longer opens what an added rule reads refuses as such:
    rotate it. A recording source's participant rule reads attendees, and a Slack rule
    its scopes."""
    if src.kind == "recording" and any(a.kind == "participant" for a in added):
        await source_rules.require_participants_readable(source_ops._stored_credential(src))
    if src.kind == "slack" and slack_domain.rule_scopes(added):  # none for Slack-id rules
        # At call time: no Slack client at this module's load.
        from server.knowledge.app import slack_sources

        with source_draw.live_scope(src):
            await slack_sources.require_rule_scopes(source_ops._stored_credential(src), added)


def _require_shape(input: KnowledgeSourceSetRulesInput) -> None:
    if input.cancel_pending:
        if input.add or input.remove or input.dry_run or input.confirm or input.preview_sha256:
            raise ValidationError("cancel_pending: send it alone")
        return
    if not input.add and not input.remove:
        raise ValidationError("Send at least one rule in add or remove.")
    if len(set(input.remove)) != len(input.remove):
        raise ValidationError("remove names a rule twice.")


async def _rule_rows(src: KnowledgeSource) -> list[dict[str, Any]]:
    """The source's active rule rows, read on the primary."""
    with sequential_reads():
        return await store.read_active(src.org, src.namespace, [src.name])


async def _resolve_documents(src: KnowledgeSource, rules: Sequence[Rule]) -> list[Rule]:
    """Each parsed `document` rule's value, a stored address or a Drive or Slack link,
    resolved to the stored address in one read, so only the address is stored and
    matched; `unknown_document` when no document of the namespace has it."""
    asked = [str(r.value["address"]) for r in rules if r.kind == "document"]
    if not asked:
        return list(rules)
    found: Mapping[str, str | None] = {}  # a namespace with no mirror holds no mirrored copy
    if domain.has_home(src):
        namespace, _tag = domain.home(src)
        found = await source_ops.document_addresses_in(src.org, namespace, asked, src=src)
    return [_resolved(src, r, found) if r.kind == "document" else r for r in rules]


def _resolved(src: KnowledgeSource, rule: Rule, found: Mapping[str, str | None]) -> Rule:
    value = str(rule.value["address"])
    address = found.get(value)
    if address is None:
        i = _index(rule)
        raise BadConfigError(
            f"add[{i}]: no document {domain.shown(value)} in {src.namespace!r}",
            reason="unknown_document",
            index=i,
        )
    _, stored, keys = parse_rule(src.kind, rule.kind, {"address": address}, rule.note)
    return replace(rule, value=stored, match_keys=keys)


def _parsed(src: KnowledgeSource, i: int, r: RuleInput) -> Rule:
    """An added rule under its provisional id `add:<i>`; BAD_CONFIG names `add[i]`. A
    `document` rule keeps its reason (default privacy) and its requester (default the
    caller); another kind takes neither, and a mirrored source takes no other kind. A
    mirrored source's rule keeps no note: every admin reads the rules, and a document's
    note is its title, which only the readers the copy's access admits may know."""
    if r.kind != "document":
        if r.reason is not None or r.requester.strip():
            raise BadConfigError(
                f"add[{i}]: reason and requester go with a document rule only",
                reason="field_not_for_kind",
                index=i,
            )
        if not domain.served(src):
            raise BadConfigError(
                f"add[{i}]: a mirrored source takes document rules only; the deletions "
                "other rules open run in namespace sources alone",
                reason="rule_kind",
                index=i,
            )
    note = "" if src.access == domain.MIRRORED_ACCESS else r.note.strip()
    reason, requester = "", ""
    try:
        kind, value, keys = parse_rule(src.kind, r.kind, r.value, note)
        if kind == "document":
            reason = asked_reason(kind, r.reason)
            requester = requester_of(r.requester, writer_actor())
    except BadConfigError as e:
        raise BadConfigError(f"add[{i}]: {e.message}", **{**e.extra, "index": i}) from None
    return Rule(f"add:{i}", kind, value, keys, note, "", utc_now(), reason, requester)


def _hashed_rule(rule: Rule) -> dict[str, Any]:
    """An added rule as the preview hash binds it: a `document` rule's reason and
    requester too, so a confirm cannot change them."""
    out = canonical(rule.kind, rule.value)
    if rule.kind == "document":
        out |= {"reason": rule.reason, "requester": rule.requester}
    return out


def _existing(
    src: KnowledgeSource,
    ruleset: RuleSet,
    rows: Sequence[Mapping[str, Any]],
    bad: Sequence[str],
    rule_id: str,
) -> RemovedRule:
    rule = next((r for r in ruleset.rules if r.rule_id == rule_id), None)
    if rule is None and rule_id not in bad:
        raise NotFoundError(
            f"no rule {domain.shown(rule_id)} of source {src.name!r}", reason="rule_not_found"
        )
    row = next(r for r in rows if str(r.get("rule_id")) == rule_id)
    return RemovedRule(rule_id, rule, row)


def _without_duplicates(
    added: Sequence[Rule], ruleset: RuleSet, removing: Sequence[str]
) -> tuple[list[Rule], dict[int, str]]:
    """The added rules no stored rule the call keeps (or earlier added one) already says,
    and {index: the id that says it} of the others."""
    gone = set(removing)
    seen: dict[tuple[str, tuple[str, ...]], str] = {
        (r.kind, r.match_keys): r.rule_id for r in ruleset.rules if r.rule_id not in gone
    }
    kept: list[Rule] = []
    duplicates: dict[int, str] = {}
    for rule in added:
        key = (rule.kind, rule.match_keys)
        if key in seen:
            duplicates[_index(rule)] = seen[key]
            continue
        seen[key] = rule.rule_id
        kept.append(rule)
    return kept, duplicates


def _index(rule: Rule) -> int:
    return int(rule.rule_id.removeprefix("add:"))


async def _unswept(
    src: KnowledgeSource, ruleset: RuleSet, duplicates: Mapping[int, str]
) -> tuple[list[Rule], dict[str, StoredItem]]:
    """The stored `document` rules a confirm sends again whose removal never finished, and
    their live copies: not marked swept (a confirm that failed after writing the rule) and
    still holding a copy where the source's copies live. The call removes them now, since
    a mirrored source has no governance pass to; the rule was confirmed when written."""
    # not served: the copies are read without their content
    stored = {r.rule_id: r for r in ruleset.rules if r.kind == "document"}
    named = [stored[rid] for rid in dict.fromkeys(duplicates.values()) if rid in stored]
    if not named or not domain.has_home(src):
        return [], {}
    gov = (await gov_store.read_states(src.org, src.namespace, [src.name])).get(src.name)
    done = swept_of(gov.detail) if gov is not None and gov.source_id == src.source_id else []
    todo = [r for r in named if r.rule_id not in done]
    if not todo:
        return [], {}
    addresses = [str(r.value["address"]) for r in todo]
    copies = await gov_store.stored_copies(src.org, *domain.home(src), addresses)
    return [r for r, a in zip(todo, addresses, strict=True) if a in copies], copies


async def _require_live_copies(src: KnowledgeSource, docs: Sequence[Rule]) -> dict[str, StoredItem]:
    """Each `document` rule's live copy of this source: one read. A resolved address that
    is no live copy (a tombstone in its restore window, another writer's document) has
    nothing to delete."""
    # not served: the copies are read without their content
    if not docs:
        return {}
    addresses = [str(d.value["address"]) for d in docs]
    copies = await gov_store.stored_copies(src.org, *domain.home(src), addresses)
    for rule, address in zip(docs, addresses, strict=True):
        if address not in copies:
            i = _index(rule)
            raise BadConfigError(
                f"add[{i}]: {domain.shown(address)} is no live copy of source {src.name!r}.",
                reason="not_a_copy",
                index=i,
            )
    return copies


def _hashed(matches: StoredMatches) -> list[str]:
    """What the confirm binds: matched addresses and `partial:` entries, sorted."""
    return sorted(matches.all_uris() | {"partial:" + a for a in matches.all_partial()})


async def _under_lease(
    src: KnowledgeSource,
    input: KnowledgeSourceSetRulesInput,
    planned: tuple[Any, ...],
    added: Sequence[Rule],
    removed: Sequence[RemovedRule],
    matches: StoredMatches,
    held: HeldSet,
) -> tuple[list[Rule], list[Change], list[str], StoredMatches]:
    """Under the sources lease: re-read the source, its rules and its state, compare them
    with `planned`, then write (`_write_rules`, `_sync_after_rules`). Rules or changes
    that moved since the plan refuse (`_refusal_on_rules`, read after the lease)."""
    async with source_ops.sources_lease(input.org, input.namespace):
        with sequential_reads():
            again = await source_ops._source_or_404(input.org, input.namespace, src.name)
        fresh_rules, fresh_bad = source_rules.decoded(again, await _rule_rows(again))
        fresh = await read_state(again)
        if (fresh_rules.versions, tuple(fresh_bad), fresh.fingerprint()) == planned:
            # Under the lease: the rules keep matching items out from now (Gate.recheck).
            written, changes, cancelled, keyed = await _write_rules(
                src, added, removed, fresh, matches, held
            )
            if cancelled:
                await source_controls._add_unsettled(src, cancelled)
            left = set(fresh_bad) - {r.rule_id for r in removed}
            await _sync_after_rules(
                src, full_turn=bool(removed), clear=() if left else (RULES_UNREADABLE,)
            )
            return written, changes, cancelled, keyed
    raise await _refusal_on_rules(replace(again, mirror=src.mirror), fresh, input, held)


def _matched_items(matches: StoredMatches) -> list[StoredItem]:
    unique = {i.uri: i for items in matches.matches.values() for i in items}
    return [unique[u] for u in sorted(unique)]


async def _would_delete(
    src: KnowledgeSource,
    matches: StoredMatches,
    held: HeldSet,
    as_of: datetime,
    values: Mapping[str, Any],
    hashed: Sequence[str],
    *,
    with_hash: bool,
) -> WouldDelete:
    """The counts of the items the rules remove whole, held ones apart; the hash over
    `hashed`."""
    items = _matched_items(matches)
    unheld = [i for i in items if not held.covers(src.name, i.uri)]
    unfrozen = frozen = 0
    counted = [i.uri for i in unheld[:DECISION_COUNT_MAX]]
    for page in itertools.batched(counted, decision_lineage.REMOVAL_EFFECTS_MAX):
        effects = await decision_lineage.removal_effects(src.org, src.namespace, list(page))
        for a, b in effects.values():
            unfrozen, frozen = unfrozen + a, frozen + b
    sha = ""
    if with_hash:
        encoded = [h.encode() for h in hashed]
        sha = await asyncio.to_thread(digest_sorted, values, as_of, encoded)
    return WouldDelete(
        documents=len(unheld),
        by_type=RetentionByType(**by_type_of(item_type_of(i.metadata) for i in unheld)),
        decisions_deleted=unfrozen,
        restorable=False,
        decisions_kept=frozen,
        decisions_exact=len(unheld) <= DECISION_COUNT_MAX,
        documents_on_hold=len(items) - len(unheld),
        unknown_time=0,
        shortened=0,  # a rule removes an item whole
        shortened_on_hold=0,
        as_of=as_of,
        expires_at=as_of + PREVIEW_TTL,
        preview_sha256=sha,
        store_check=None,
    )


async def _deleted_now(
    src: KnowledgeSource,
    written: Sequence[Rule],
    matches: StoredMatches,
    held: HeldSet,
    as_of: datetime,
) -> WouldDelete | None:
    """What the call's `document` rules deleted at once (a held copy waits for its hold),
    without a hash; None without one."""
    docs = {r.rule_id for r in written if r.kind == "document"}
    if not docs:
        return None
    mine = StoredMatches(matches={k: v for k, v in matches.matches.items() if k in docs})
    return await _would_delete(src, mine, held, as_of, {}, [], with_hash=False)


async def _bucket_of_hash(
    values: Mapping[str, Any], hashed: Sequence[str], now: datetime, sha: str
) -> datetime | None:
    """The live bucket whose preview `sha` is, newest first; the addresses do not depend
    on the bucket."""
    if len(sha) != 64:
        return None
    encoded = [h.encode() for h in hashed]

    def find() -> datetime | None:
        return next(
            (b for b in live_buckets(now) if digest_sorted(values, b, encoded) == sha), None
        )

    return await asyncio.to_thread(find)


async def _confirmed(
    src: KnowledgeSource,
    input: KnowledgeSourceSetRulesInput,
    matches: StoredMatches,
    held: HeldSet,
    now: datetime,
    values: Mapping[str, Any],
    hashed: Sequence[str],
    removed: Sequence[RemovedRule],
) -> None:
    """A removal, or a rule that deletes, needs the source's name; one that deletes also
    a hash one of the live buckets still answers."""
    if not removed and not hashed:
        return
    as_of = bucket_of(now)
    if domain.normalize_name(input.confirm) != src.name:
        extra: dict[str, Any] = {}
        if hashed:
            would = await _would_delete(src, matches, held, as_of, values, hashed, with_hash=False)
            extra["would_delete"] = would.model_dump(mode="json")
        raise ValidationError(
            f"Type the source's name ({domain.shown(src.name)}) in `confirm` to "
            + ("delete these documents." if hashed else "remove the rule."),
            code="CONFIRM_REQUIRED",
            **extra,
        )
    if hashed and await _bucket_of_hash(values, hashed, now, input.preview_sha256) is None:
        would = await _would_delete(src, matches, held, as_of, values, hashed, with_hash=False)
        raise PreconditionFailedError(
            _STALE, reason="preview_stale", would_delete=would.model_dump(mode="json")
        )


async def _refusal_on_rules(
    src: KnowledgeSource,
    fresh: SourceState,
    input: KnowledgeSourceSetRulesInput,
    held: HeldSet,
) -> Exception:
    """The refusal of a confirm whose rules or changes moved after its plan: an unreadable
    change, else `preview_stale` with the counts of the rules as they read now."""
    # not served: the refusal answers counts only
    if not fresh.changes_readable:
        return source_controls._change_unreadable(fresh)
    ruleset, _ = source_rules.decoded(src, await _rule_rows(src))
    parsed = await _resolve_documents(src, [_parsed(src, i, r) for i, r in enumerate(input.add)])
    added, _ = _without_duplicates(parsed, ruleset, input.remove)
    docs = [a for a in added if a.kind == "document"]
    scanned = [a for a in added if a.kind != "document"]
    matches = await source_rules.stored_matches(src, scanned) if scanned else StoredMatches()
    copies = await gov_store.stored_copies(
        src.org, *domain.home(src), [str(d.value["address"]) for d in docs]
    )
    matches = matches.with_documents(docs, copies, kind=src.kind)
    now = utc_now()
    would = await _would_delete(
        src, matches, held, bucket_of(now), {}, _hashed(matches), with_hash=False
    )
    return PreconditionFailedError(
        _STALE, reason="preview_stale", would_delete=would.model_dump(mode="json")
    )


# ======================================================================================
# Under the lease
# ======================================================================================


async def _write_rules(
    src: KnowledgeSource,
    added: Sequence[Rule],
    removed: Sequence[RemovedRule],
    fresh: SourceState,
    matches: StoredMatches,
    held: HeldSet,
) -> tuple[list[Rule], list[Change], list[str], StoredMatches]:
    """The added rules under their `r_<n>` ids and the removed ones blanked, in one
    insert, between two change inserts: before it each added rule's pending change (one
    with matches or partial items, other than a `document` rule), after it each removed
    rule's pending change cancelled. A change whose rule is not active deletes nothing,
    so a write that fails part way deletes nothing early, and governance, which reads
    rules before changes, never sees a rule without the change that holds it back. At
    most seven statements. Answers the written rules, the opened changes, the cancelled
    change ids and `matches` keyed by the written ids."""
    actor, now = writer_actor(), utc_now()
    written: list[Rule] = []
    if added:
        # Past every id a change names too: a confirm whose rule insert failed left a
        # change for an id the rules table never got, and a new rule under that id would
        # be the one that change's cancel removes.
        named = (rule_number(c.rule_id) for c in fresh.changes if c.cause == "rule")
        first = max(
            await store.next_rule_no(src.org, src.namespace, src.name), 1 + max(named, default=0)
        )
        written = [
            replace(r, rule_id=f"r_{first + k}", created_by=actor, created_at=utc_instant(now))
            for k, r in enumerate(added)
        ]
    keyed = matches.keyed({a.rule_id: w.rule_id for a, w in zip(added, written, strict=True)})
    opened = [
        w
        for w in written
        if w.kind != "document" and (keyed.matches.get(w.rule_id) or keyed.partial.get(w.rule_id))
    ]
    gone = {r.rule_id for r in removed}
    to_cancel = [
        c for c in fresh.changes if c.cause == "rule" and c.state == "pending" and c.rule_id in gone
    ]
    changes: list[Change] = []
    if opened:
        n = await controls_store.next_change_no(src.org, src.namespace)
        changes = [
            _rule_change(src, f"pc_{n + k}", w, keyed.of_rule_id(w.rule_id), held, actor, now)
            for k, w in enumerate(opened)
        ]
    cversion = (
        await controls_store.change_next_version(src.org, src.namespace)
        if changes or to_cancel
        else 0
    )
    if changes:
        await controls_store.insert_changes(
            [controls_store.change_row(src, c, version=cversion) for c in changes]
        )
    version = await store.rules_next_version(src.org, src.namespace, src.name)
    await store.insert(
        [store.rule_row(src, w, actor=actor, version=version) for w in written]
        + [store.removed_from_read(src, r.row, actor=actor, version=version) for r in removed]
    )
    if to_cancel:
        cancelled = [replace(c, state="cancelled", changed_at=now) for c in to_cancel]
        await controls_store.insert_changes(
            [controls_store.change_row(src, c, version=cversion) for c in cancelled]
        )
    return written, changes, [c.change_id for c in to_cancel], keyed


def _rule_change(
    src: KnowledgeSource,
    change_id: str,
    rule: Rule,
    items: Sequence[StoredItem],
    held: HeldSet,
    actor: str,
    now: datetime,
) -> Change:
    unheld = [i for i in items if not held.covers(src.name, i.uri)]
    return Change(
        change_id=change_id,
        source_id=src.source_id,
        cause="rule",
        rule_id=rule.rule_id,
        state="pending",
        deletes_at=now + PENDING_DELAY,
        documents=len(unheld),
        by_type=by_type_of(item_type_of(i.metadata) for i in unheld),
        previous={},
        next={"rule_id": rule.rule_id},
        confirmed_by=actor,
        created_at=now,
        changed_at=now,
    )


async def _sync_after_rules(src: KnowledgeSource, *, full_turn: bool, clear: Sequence[str]) -> None:
    """Under the lease: one read of the sync state, and at most one write holding both a
    full sync request (what a removed rule kept out comes back) and the cleared block."""
    state = await source_ops._read_state(src)
    changes: dict[str, Any] = {}
    detail = domain.json_object(state.get("detail", ""))
    if full_turn and (asked := source_ops._request_over(detail, full=True)) is not None:
        changes |= asked
    stored = detail.get("blocked")
    merged = merge_blocked(stored, checked=clear, found=())
    if merged != (stored if isinstance(stored, list) else []):
        changes["blocked"] = merged
    if changes:
        await source_ops._update_state(src, state, changes)


# ======================================================================================
# After the lease: idempotent and crash-safe
# ======================================================================================


async def _after_lease(
    src: KnowledgeSource,
    written: Sequence[Rule],
    changes: Sequence[Change],
    cancelled: Sequence[str],
    matches: StoredMatches,
    held: HeldSet,
) -> None:
    """A `document` rule's copy deleted for good now (`_remove_documents`); candidates for
    each opened change; cancelled changes' candidates cancelled; then, last, the source's
    admins told of the removals. A crash here leaves an unswept `document` rule: the next
    governance pass sweeps a namespace source's, and sending the rule again sweeps any
    source's (`_unswept`), a mirrored one's included, which no pass visits."""
    removed = await _remove_documents(
        src, [r for r in written if r.kind == "document"], matches, held
    )
    for change in changes:
        items = [source_rules.item_of(i) for i in matches.of_rule_id(change.rule_id)]
        await source_controls._record_change_candidates(src, change, items)
    for change_id in cancelled:
        await document_removals.cancel_candidates(src.org, src.namespace, change_id)
    await _tell_admins(src, removed)


async def _remove_documents(
    src: KnowledgeSource, docs: Sequence[Rule], matches: StoredMatches, held: HeldSet
) -> dict[str, tuple[int, int]]:
    """Each `document` rule's copy removed for good where the source's copies live
    (deferred while held) and the rule marked swept. Answers, for each reason, how many
    copies were removed and how many a legal hold defers."""
    if not docs:
        return {}
    pass_id = new_pass_id()
    namespace, _tag = domain.home(src)
    counts: dict[str, tuple[int, int]] = {}
    for rule in docs:
        out = await document_removals.privacy_remove(
            src.org,
            namespace,
            matches.of_rule(rule),
            cause="rule",
            source=src,
            pass_id=pass_id,
            actor=SYNC_WORKER_ACTOR,
            held=held,
            decided=document_removals.decided_for(src, "rule"),
            rule_id=rule.rule_id,
        )
        reason = asked_reason(rule.kind, rule.reason)
        metrics.record_governance_removals(
            kind=src.kind,
            cause="rule",
            reason=reason,
            removed=len(out.removed),
            deferred=len(out.deferred),
        )
        removed, deferred = counts.get(reason, (0, 0))
        counts[reason] = (removed + len(out.removed), deferred + len(out.deferred))
        await note_removed(src, rule.rule_id, len(out.removed), swept=True)
    return counts


async def _tell_admins(src: KnowledgeSource, counts: Mapping[str, tuple[int, int]]) -> None:
    """The source's admins emailed once for each reason (`counts`: removed, deferred) that
    found a copy, a mirror's count withheld."""
    for reason, (removed, deferred) in counts.items():
        await admin_mail.tell_source_admins(
            src.org,
            src.namespace,
            source=src.name,
            documents=removed + deferred,
            held=deferred,
            withheld=not domain.served(src),
            reason=reason,
        )


async def note_removed(src: KnowledgeSource, rule_id: str, n: int, *, swept: bool) -> None:
    """A rule's removed count, and with `swept` the rule marked swept, under a short hold
    of the lease. A failure leaves the rule unswept: the next pass sweeps it again."""
    try:
        async with source_ops.sources_lease(src.org, src.namespace):
            await gov_store.update_state(
                src.org,
                src.namespace,
                src.name,
                source_id=src.source_id,
                delta=StateDelta(
                    rule_removed_add={rule_id: n} if n else {},
                    swept_add=(rule_id,) if swept else (),
                ),
            )
    except Exception as e:  # noqa: BLE001 — a count and a mark the next pass writes again
        log.warning("knowledge.source.set_rules: %s: removal not noted: %s", src.name, e)


# ======================================================================================
# Answers
# ======================================================================================


def _previews(
    input: KnowledgeSourceSetRulesInput,
    added: Sequence[Rule],
    removed: Sequence[RemovedRule],
    duplicates: Mapping[int, str],
    matches: StoredMatches,
    *,
    titled: bool,
) -> list[RulePreview]:
    """One preview per entry of `add` (a duplicate names the stored rule), then one per
    removed rule. Without `titled` (a mirrored source) a sample names no title: the copy's
    title is for the readers its access admits, not every admin."""
    by_index = {_index(a): a for a in added}
    out: list[RulePreview] = []
    for i in range(len(input.add)):
        if i in duplicates:
            out.append(
                RulePreview(index=i, rule_id=duplicates[i], kind=input.add[i].kind, matches=0)
            )
            continue
        rule = by_index[i]
        hits = len(matches.matches.get(rule.rule_id, []))
        partial = len(matches.partial.get(rule.rule_id, []))
        count, reason = matches.unchecked.get(rule.rule_id, (0, ""))
        warnings: list[Any] = []
        if rule.kind == "participant" and "speaker_name" in rule.value:
            warnings.append("name_only")
        if matches.total and (hits + partial) * 2 > matches.total:
            warnings.append("over_half")
        out.append(
            RulePreview(
                index=i,
                kind=rule.kind,
                matches=hits,
                partial=partial,
                sample=[
                    s if titled else s.model_copy(update={"title": ""})
                    for s in matches.samples.get(rule.rule_id, [])
                ],
                unchecked=RuleUnchecked(count=count, reason=reason),
                warnings=warnings,
                meeting_id=matches.meeting_ids.get(rule.rule_id, ""),
            )
        )
    out += [
        RulePreview(rule_id=r.rule_id, kind=r.rule.kind if r.rule else "", matches=0)
        for r in removed
    ]
    return out


def _written_previews(previews: Sequence[RulePreview], ids: Mapping[str, str]) -> list[RulePreview]:
    """A confirm's previews: each added rule's names the id it was written under."""
    return [
        p.model_copy(update={"rule_id": ids[f"add:{p.index}"]})
        if p.index is not None and f"add:{p.index}" in ids
        else p
        for p in previews
    ]


async def _returns_now(
    src: KnowledgeSource, state: SourceState, removed: Sequence[RemovedRule]
) -> tuple[int, bool]:
    """Items a removed rule kept out that the store still lists inside retention (the
    sync state's `kept_out`), and whether that is exact (no bound cut a removed rule's
    ids)."""
    if not removed:
        return 0, True
    detail = domain.json_object((await source_ops._read_state(src)).get("detail", ""))
    kept = detail.get("kept_out")
    kept = kept if isinstance(kept, dict) else {}
    cut = detail.get("kept_cut")
    cut = set(cut) if isinstance(cut, list) else set()
    controls = state.stored.controls if state.stored is not None else None
    cutoff = controls.cutoff(utc_now()) if controls is not None else None
    total, exact = 0, True
    for r in removed:
        ids = kept.get(r.rule_id)
        for at in ids.values() if isinstance(ids, dict) else ():
            total += int(cutoff is None or not isinstance(at, str) or _not_before(at, cutoff))
        exact = exact and r.rule_id not in cut
    return total, exact


def _not_before(at: str, cutoff: datetime) -> bool:
    try:
        return utc_instant(datetime.fromisoformat(at.replace("Z", "+00:00"))) >= cutoff
    except ValueError:
        return True  # an unread time counts: the store may still list it


def _removal_sentence(removed: Sequence[RemovedRule]) -> str:
    if not removed:
        return ""
    parts = [rule_removed_sentence(r.rule.label()) for r in removed if r.rule is not None]
    if any(r.rule is None for r in removed):
        parts.append(f"{UNREADABLE_LABEL} was removed; add it again if it is still needed.")
    return " ".join(parts)


async def _answer(
    src: KnowledgeSource,
    *,
    changed: bool,
    previews: Sequence[RulePreview] = (),
    would_delete: WouldDelete | None = None,
    returns_now: int = 0,
    returns_now_exact: bool = True,
    pending_changes: Sequence[Change] = (),
    removed: str = "",
) -> KnowledgeSourceSetRulesOutput:
    """The answer with the source's rules as they read now: three reads (rules, the
    governance row, the sync state) and the change rows. A mirrored source's rules carry
    no value: a document rule's address names a copy only the readers its access admits
    may know of, and every admin reads the rules."""
    ruleset, bad = source_rules.decoded(src, await _rule_rows(src))
    gov = (await gov_store.read_states(src.org, src.namespace, [src.name])).get(src.name)
    sync = await source_ops._read_state(src)
    state = await read_state(src)
    rules = source_rules.rule_outs(
        ruleset,
        bad,
        gov_detail=gov.detail if gov is not None and gov.source_id == src.source_id else {},
        sync_detail=domain.json_object(sync.get("detail", "")),
        pending={
            c.rule_id: c.change_id
            for c in state.changes
            if c.cause == "rule" and c.state == "pending"
        },
    )
    if src.access == domain.MIRRORED_ACCESS:
        rules = [r.model_copy(update={"value": {}}) for r in rules]
    return KnowledgeSourceSetRulesOutput(
        name=src.name,
        rules=rules,
        previews=list(previews),
        would_delete=would_delete,
        returns_now=returns_now,
        returns_now_exact=returns_now_exact,
        pending_changes=[pending_view(c, admin=True) for c in pending_changes],
        removed=removed,
        changed=changed,
    )


# ======================================================================================
# Cancel: a rule's pending change, which removes the rule and deletes nothing
# ======================================================================================


async def _cancel_call(
    input: KnowledgeSourceSetRulesInput, name: str
) -> KnowledgeSourceSetRulesOutput:
    async with source_ops.sources_lease(input.org, input.namespace):
        with sequential_reads():
            src = await source_ops._source_or_404(input.org, input.namespace, name)
        require_governable(src)
        rows = await _rule_rows(src)
        state = await read_state(src)
        change, label = await _cancel(src, rows, state, input.cancel_pending)
    # After the lease: paged and idempotent.
    await document_removals.cancel_candidates(src.org, src.namespace, change.change_id)
    sentence = (
        UNREADABLE_RESTORED
        if isinstance(change, UnreadableChange)
        else restored_sentence(change, rule_label=label)
    )
    return await _answer(src, changed=True, removed=sentence)


async def _cancel(
    src: KnowledgeSource,
    rows: Sequence[Mapping[str, Any]],
    state: SourceState,
    change_id: str,
) -> tuple[Change | UnreadableChange, str]:
    """Under the lease: the rule removed and blanked, then the change cancelled (a change
    whose rule is gone deletes nothing, so a failure between the two is safe), the change
    in `unsettled`, a full sync requested so what the rule kept out comes back."""
    bad = next((c for c in state.unreadable_changes if c.change_id == change_id), None)
    if bad is not None:
        await source_controls._cancel_unreadable(src, state, bad)
        return bad, ""
    change = state.change(change_id)
    if change is None:
        raise NotFoundError(
            f"no change {domain.shown(change_id)} of source {src.name!r}",
            reason="change_not_found",
        )
    if change.cause != "rule":
        raise ValidationError(
            f"{change_id} is a retention change: cancel it with knowledge.source.set_retention",
            reason="retention_change",
        )
    if change.state == "applied":
        raise PreconditionFailedError(
            f"This change applied at {change.deletes_at:%H:%M} UTC; its documents are deleted.",
            reason="change_applied",
        )
    row = next((r for r in rows if str(r.get("rule_id")) == change.rule_id), None)
    label = ""
    if row is not None:
        ruleset, _ = source_rules.decoded(src, [row])
        label = ruleset.rules[0].label() if ruleset.rules else UNREADABLE_LABEL
    if change.state == "cancelled" and row is None:
        return change, label  # a retry: its candidates are cancelled again after the lease
    if row is not None:
        version = await store.rules_next_version(src.org, src.namespace, src.name)
        await store.insert(
            [store.removed_from_read(src, row, actor=writer_actor(), version=version)]
        )
    if change.state != "cancelled":
        await source_controls._write_change_state(src, change, "cancelled")
    await source_controls._add_unsettled(src, (change.change_id,))
    await source_ops.request_full_turn(src)
    return change, label


# ======================================================================================
# Audit subject: ids, kinds and counts, never a value or a note
# ======================================================================================


def set_rules_audit_subject(input: KnowledgeSourceSetRulesInput, response: Any) -> dict[str, Any]:
    previews = response.get("previews") or []
    would = response.get("would_delete") or {}
    if input.cancel_pending:
        action = "cancel"
    elif input.dry_run:
        action = "preview"
    elif input.add and input.remove:
        action = "change"
    else:
        action = "add" if input.add else "remove"
    added = [
        {
            "index": p["index"],
            "rule_id": p.get("rule_id", ""),
            "kind": p.get("kind", ""),
            **_asked_by(input.org, input.add[p["index"]]),
        }
        for p in previews
        if p.get("index") is not None
    ]
    removed = [
        {"rule_id": p.get("rule_id", ""), "kind": p.get("kind", "")}
        for p in previews
        if p.get("index") is None
    ]
    return {
        "org": input.org,
        "namespace": input.namespace,
        "name": response["name"],
        "action": action,
        "dry_run": input.dry_run,
        "added": added,
        "removed": removed,
        "change_ids": [c.get("id", "") for c in response.get("pending_changes") or []]
        or ([input.cancel_pending] if input.cancel_pending else []),
        "matches": sum(int(p.get("matches") or 0) for p in previews),
        "documents": int(would.get("documents") or 0),
        "changed": bool(response.get("changed")),
    }


def _asked_by(org: str, rule: RuleInput) -> dict[str, str]:
    """A `document` rule's reason and the requester sent, as an audit row names them
    (`audit_requester`); {} for another kind."""
    if rule.kind != "document":
        return {}
    return {"reason": asked_reason(rule.kind, rule.reason), **audit_requester(org, rule.requester)}


__all__ = [
    "handle_knowledge_source_set_rules",
    "note_removed",
    "set_rules_audit_subject",
]
