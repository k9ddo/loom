"""`erasure.speaker_preview`: where one person's words and items are across the sources of
the namespaces an admin names (meetings, chats, written threads, a repository's change
history), and what an erasure of them would change (docs/architecture/speaker-erasure.md).

The person's upstream ids are resolved before any block, each with the step that found it:
a chat member id a map stores beside one of the person's emails (S8) or a chat
workspace's lookup answers for an email, and each id the request gives, the code-host
logins among them; a chat member id the request leaves out is none of them. Every block
matches documents by the person's keys, every chat member id among them, as an erasure
built from the answer does, and in a repository's namespace lists the change-history rows
of the person's code-host logins, each login answered as those rows write it; a history
read from elsewhere than the code host names no login, and its block says it was not
searched. The chat member ids stay within what an erasure request takes (MAX_IDENTIFIERS):
a namespace whose ids would take them past it is not searched.
The ids and the search forms are answered to the requester only: nothing stored holds
them in clear.

Each page of a namespace block hands its rows of the preview record to one writer
(`speaker_items.PreviewWriter`), which inserts them before the answer: what it listed,
under the answer's `preview_id`, as addresses, revisions, name, turn and run hashes and
decision keys, never text. A confirmation reads the record, so its request carries only
the admin's edits. The audit row holds hashed identifiers. One deadline bounds the whole
call: the upstream lookups take at most LOOKUP_S of it, no namespace block starts after
it, and a namespace not searched is answered in `unchecked_namespaces`, never dropped.
Blocks run PREVIEW_CONCURRENCY at a time, each over pages of PAGE documents. A block holds
one page, the documents its answer lists (at most MAX_PREVIEW_DOCUMENTS live and as many
deleted) and one entry per decision found, cut to MAX_DECISIONS_LISTED of each kind for
the answer; the writer holds at most one insert.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, cast

from server.auth import authz
from server.auth import context as auth_context
from server.auth.jwt import AuthInfo
from server.code.app import person_rows
from server.core.background import bounded_gather
from server.core.datetimes import naive_utc_now
from server.core.errors import AuthInsufficientError, HoldsUnreadableError, ValidationError
from server.core.listed_names import quoted_name
from server.core.naming import RESERVED_REFUSED, is_reserved_name
from server.erasure.api.models_speaker import (
    CodeRowKind,
    ErasureSpeakerPreviewInput,
    ErasureSpeakerPreviewOutput,
    MatchBasis,
    SpeakerCodeRow,
    SpeakerHeld,
    SpeakerMatchedId,
    SpeakerMirrorLine,
    SpeakerNameSuggestion,
    SpeakerNamingDecision,
    SpeakerPreviewDocument,
    SpeakerPreviewNamespace,
    SpeakerQuotingDecision,
    SpeakerResolved,
    SpeakerSuggestionSource,
    SpeakerTitle,
    SpeakerUnchecked,
)
from server.erasure.app.speaker_authz import (
    OrgWideView,
    across_namespaces,
    admits_org_wide,
    org_wide_view,
)
from server.erasure.domain import keep_out
from server.erasure.domain import speaker_match as sm
from server.erasure.domain.person_hash import (
    SPEAKER_KINDS,
    label_hashes,
    person_hash,
    text_names_person,
    title_token_sequences,
)
from server.erasure.domain.scopes import (
    MAX_IDENTIFIERS,
    MAX_PREVIEW_DOCUMENTS,
    MAX_SPEAKER_NAMESPACES,
)
from server.erasure.store import speaker_items
from server.erasure.store.speaker_items import Item, dumps, key_text
from server.knowledge.app import legal_holds, person_directory
from server.knowledge.app import speaker_documents as docs
from server.knowledge.domain import kinds as source_kinds
from server.knowledge.domain.discussion import normalize_name
from server.knowledge.domain.legal_holds import HeldSet, HoldsUnreadable, hold_label
from server.knowledge.domain.sources import KnowledgeSource, json_object
from server.memory.app import speaker_decisions
from server.memory.app.speaker_decisions import FoundDecision
from server.memory.domain.lineage import MemoryKey, item_type_of
from server.operations.base import Role
from server.settings import settings

PAGE = 20  # not a setting: documents held in memory at once by one block
MAX_TITLES = 200  # not a setting: titles listed per namespace
MAX_DECISIONS_LISTED = 500  # not a setting: quoting and naming decisions listed, each
PREVIEW_CONCURRENCY = 4  # not a setting: namespace blocks at once (~25 MB each)
PREVIEW_DEADLINE_S = 20.0  # not a setting: no block starts after it
PENDING_SCAN = 2000  # not a setting: unmapped heads a names preview reads per namespace
LABEL_SCAN = 500  # not a setting: speaker labels a suggestion reads per unchecked source
# not a setting: the share of PREVIEW_DEADLINE_S the lookups of the person's ids and their
# names take; the blocks keep the rest
LOOKUP_S = 10.0
SUGGESTIONS_SAMPLED = 2 * sm.MAX_SUGGESTIONS  # not a setting: labels sampled for bots a block
_SLACK_ITEMS = ("slack_thread", "slack_channel_day")
_STORE_NAMES = {"recording": "Zoom", "slack": "Slack", "gdrive": "Google Drive"}
# What a change history read from elsewhere than the code host names its authors by.
_AUTHORED_BY = {"forgejo": "Forgejo accounts", "git": "the commits' author names"}
_ORG_TOO_LARGE = (
    "This organization has more namespaces than erasure_preview_org_max_namespaces allows in "
    "one person preview. Preview named namespaces (namespace.list lists them), 500 at a time, "
    "or ask a platform admin to raise the setting."
)
_HOLDS_UNREAD = "Loom couldn't read this namespace's legal holds; preview again in a moment."


async def handle_erasure_speaker_preview(
    input: ErasureSpeakerPreviewInput,
) -> ErasureSpeakerPreviewOutput:
    return await speaker_preview(input, caller=auth_context.current_auth())


def _needs_admin(ns: str) -> AuthInsufficientError:
    return AuthInsufficientError(f"Previewing an erasure needs admin on {quoted_name(ns)}.")


@dataclass(frozen=True, slots=True)
class _Reach:
    """The namespaces a preview may search, sorted: the named ones, or under `["*"]` those
    of S0 in the caller's view, not yet cut at MAX_SPEAKER_NAMESPACES."""

    namespaces: list[str]
    # Under ["*"]: the org-wide view a further read is filtered by, the caller's view of
    # the org (None for one admitted by its own reach), and what S0 read before the view.
    star: auth_context.OrgScopeFilter | None = None
    view: OrgWideView | None = None
    listed: tuple[str, ...] = ()

    def split(self) -> tuple[list[str], list[str]]:
        """(the namespaces searched, those of `["*"]` past MAX_SPEAKER_NAMESPACES)."""
        if self.star is None:
            return self.namespaces, []
        return self.namespaces[:MAX_SPEAKER_NAMESPACES], self.namespaces[MAX_SPEAKER_NAMESPACES:]


async def _authorized_namespaces(
    input: ErasureSpeakerPreviewInput, caller: AuthInfo | None
) -> _Reach:
    """The namespaces the caller may search. An org admin admitted by the org-wide view
    alone is refused a named restricted namespace hidden from it, a repository its reach
    does not cover, or a collection it may not read, with the text of a missing grant;
    under `["*"]` such namespaces are left out, and are not counted: S0 reads the caller's
    org-wide view, one row past `erasure_preview_org_max_namespaces`, and more rows refuse
    the preview 422 `preview_org_too_large`, naming and counting none of them."""
    org, named = input.org, sorted(set(input.namespaces))
    star = named == ["*"]
    if not star and any(is_reserved_name(ns) for ns in named):
        raise AuthInsufficientError(f"{RESERVED_REFUSED}: no speaker erasure names one")
    view_needed = False
    if caller is not None:
        if star or len(named) > 1:
            if not authz.org_wide_admin(caller, org):
                raise AuthInsufficientError(across_namespaces(org))
            view_needed = True
        elif not await authz.row_in_scope(org, named[0], Role.ADMIN):
            if not authz.org_wide_admin(caller, org):
                raise _needs_admin(named[0])
            view_needed = True
    view = await org_wide_view(caller, org) if caller is not None and view_needed else None
    if view_needed and not star:
        for ns in named:
            if view is None or not admits_org_wide(ns, view):
                raise _needs_admin(ns)
    if not star:
        return _Reach(named)
    scope = await auth_context.every_namespace_scope(org)
    if (view_needed and view is None) or not scope.accessible:
        raise AuthInsufficientError(
            f"cannot preview {quoted_name(org)}: namespace classification unavailable"
        )
    cap = settings.erasure_preview_org_max_namespaces
    found = await docs.discussion_namespaces(
        org, limit=cap + 1, where=scope.where, params=scope.params
    )
    if len(found) > cap:
        raise ValidationError(_ORG_TOO_LARGE, reason="preview_org_too_large")
    return _Reach(_in_view(found, view), scope, view, tuple(found))


def _in_view(found: Iterable[str], view: OrgWideView | None) -> list[str]:
    return [ns for ns in found if view is None or admits_org_wide(ns, view)]


async def _code_reach(
    org: str,
    reach: _Reach,
    logins: Sequence[str],
    repositories: Mapping[str, str],
    elsewhere: Mapping[str, tuple[str, str]],
) -> tuple[_Reach, dict[str, list[str]]]:
    """(the reach, under `["*"]` with each of `repositories`' namespaces in the caller's
    view whose change history holds a row by one of `logins`, and each of `elsewhere`'s,
    whose block says its history was not searched, all counted under S0's bound; each
    repository namespace the preview may search -> `logins` as its rows write them)."""
    if not logins or not (repositories or elsewhere):
        return reach, {}
    if reach.star is None:
        named = sorted(repositories.keys() & set(reach.namespaces))
        return reach, await person_rows.authors_by_namespace(org, named, logins, limit=len(named))
    cap = settings.erasure_preview_org_max_namespaces
    authors = await person_rows.authors_by_namespace(
        org,
        sorted(repositories),
        logins,
        limit=cap + 1,
        where=reach.star.where,
        params=reach.star.params,
    )
    other = await auth_context.admitted(reach.star, list(elsewhere)) if elsewhere else []
    listed = sorted({*reach.listed, *authors, *other})
    if len(listed) > cap:
        raise ValidationError(_ORG_TOO_LARGE, reason="preview_org_too_large")
    narrowed = replace(reach, namespaces=_in_view(listed, reach.view), listed=tuple(listed))
    return narrowed, authors


def _check_named(input: ErasureSpeakerPreviewInput, searched: Sequence[str]) -> None:
    named = set(input.selection) | set(input.earlier) | set(input.earlier_revisions)
    if named - set(searched):
        raise ValidationError("selection names a namespace the preview does not search")


@dataclass(frozen=True, slots=True)
class _Triage:
    full: frozenset[str]  # namespaces that get a full block
    counts: Mapping[str, Mapping[str, Mapping[str, int]]]  # S3m
    titles: Mapping[str, Sequence[docs.TitleHit]]  # S5m

    def holds_chat(self, ns: str) -> bool:
        """Whether S3m counted a chat document of the namespace, live or deleted."""
        return any(c.get("chat", 0) for c in self.counts.get(ns, {}).values())


async def _triage(
    input: ErasureSpeakerPreviewInput, namespaces: Sequence[str], person: sm.ClearPerson
) -> _Triage:
    """Three statements over every namespace: which may hold the person's turns (S1m),
    what cannot be checked (S3m), and which titles may name them (S5m)."""
    org = input.org
    matching = await docs.namespaces_matching(
        org, namespaces, person.speaker_keys(), limit=MAX_SPEAKER_NAMESPACES
    )
    counts = await docs.unchecked_counts_org(org, namespaces)
    needles = title_token_sequences(person.names, person.emails)
    titles = await docs.titles_naming_org(org, namespaces, needles, limit_by=MAX_TITLES)
    full = set(matching)
    for named in (input.selection, input.earlier, input.earlier_revisions):
        # A namespace whose map names no document compares nothing: it stays light.
        full |= {ns for ns, by_uri in named.items() if by_uri}
    if person.names:
        full |= {
            ns
            for ns, by_tag in counts.items()
            if any(c.get("no_map", 0) + c.get("no_turns", 0) for c in by_tag.values())
        }
    return _Triage(frozenset(full) & frozenset(namespaces), counts, titles)


# ============================================================
# The person's upstream ids
# ============================================================


def _uid(kind: str, ident: str) -> str:
    return f"{kind}:{ident}"


@dataclass(frozen=True, slots=True)
class _Ids:
    """The person's upstream ids as the sources answered them, before any block. The chat
    member ids key every block: an erasure built from the answer keys every namespace it
    names by each of them."""

    chat: tuple[sm.MatchedId, ...]  # by id
    stored_in: frozenset[str]  # the namespaces whose maps store one beside an email (S8)
    logins: tuple[str, ...]  # the code-host logins given, as the histories searched write them
    names: Mapping[str, str]  # chat member id -> the name its account shows now
    # ns -> its chat sources whose workspace's names were not read in full: a member id
    # with no name may have one there
    names_unread: Mapping[str, tuple[str, ...]]
    repositories: Mapping[str, str]  # a searched repository namespace -> its repository
    # The chat member ids found from an email, as a block that answers them lists them
    resolved: tuple[SpeakerResolved, ...]

    def matched(self, ns: str, *, chat: bool) -> list[sm.MatchedId]:
        """The ids the namespace's block answers: the chat member ids where the namespace
        holds a chat source or document (`chat`) or a map storing one beside an email, so
        every block whose documents they may key answers them; and in a repository
        namespace the code-host logins."""
        out = list(self.chat) if chat or ns in self.stored_in else []
        if ns in self.repositories:
            # No map stores a login beside an email: every one is given.
            out.extend(sm.MatchedId(sm.CODE_HOST_KIND, login, "supplied") for login in self.logins)
        return out

    def person(self, person: sm.ClearPerson, ns: str) -> sm.ClearPerson:
        """`person` keyed by every chat member id, and in a repository namespace by each
        login as the upstream id `<kind>:<id>`."""
        keyed = person.with_slack(m.id for m in self.chat)
        if ns not in self.repositories:
            return keyed
        return keyed.with_uids(_uid(sm.CODE_HOST_KIND, login) for login in self.logins)


def _given(values: Iterable[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(v.strip() for v in values))


def _logins(input: ErasureSpeakerPreviewInput) -> tuple[str, ...]:
    """The code-host logins given, each once."""
    given = (v.partition(":") for v in input.identifiers.upstream_ids)
    return _given(ident for kind, _, ident in given if kind == sm.CODE_HOST_KIND)


def _spelled(logins: Sequence[str], stored: Iterable[str]) -> tuple[str, ...]:
    """Each login as the change histories searched write it (`stored`), in every spelling
    they hold, a login compared case-insensitively; as given where none holds it. A keep-out
    entry and a text name the login as stored."""
    by_lower: dict[str, list[str]] = {}
    for author in sorted(set(stored)):
        by_lower.setdefault(author.lower(), []).append(author)
    return _given(a for login in logins for a in by_lower.get(login.lower(), [login]))


def _within_request(
    input: ErasureSpeakerPreviewInput,
    namespaces: Sequence[str],
    stored: Sequence[docs.StoredId],
    slack: docs.SlackResolution,
) -> tuple[list[str], frozenset[str]]:
    """(the namespaces searched, those left unsearched): each namespace in turn while the
    chat member ids given, with those its maps store beside an email (S8) and its
    workspaces' lookups found and those of the namespaces before it, number at most
    MAX_IDENTIFIERS, the most an erasure request takes. Every one keys every block and the
    request, so a namespace that would take them past it is left out whole, never searched
    by part of the person's ids. An id left out is none of them."""
    left_out = set(input.identifiers.left_out_slack_user_ids)
    by_ns: dict[str, set[str]] = {}
    for r in stored:
        by_ns.setdefault(r.namespace, set()).add(r.id)
    for ns in namespaces:
        for f in slack.of_namespace(ns)[0]:
            by_ns.setdefault(ns, set()).update(f.member_ids)
    held = set(_given(input.identifiers.slack_user_ids))
    searched: list[str] = []
    for ns in namespaces:
        more = by_ns.get(ns, set()) - held - left_out
        if len(held) + len(more) <= MAX_IDENTIFIERS:
            held |= more
            searched.append(ns)
    return searched, frozenset(namespaces) - frozenset(searched)


async def _resolve(
    input: ErasureSpeakerPreviewInput,
    emails: Sequence[str],
    stored_rows: Sequence[docs.StoredId],
    slack: docs.SlackResolution,
    searched: Collection[str],
    logins: tuple[str, ...],
    repositories: Mapping[str, str],
    *,
    deadline: float,
) -> _Ids:
    """The person's ids: the chat member ids given, every one S8 read beside an email and
    every one a workspace's lookup found in the namespaces `searched`, none the request
    leaves out. Each workspace that answered and that a namespace in `searched` reads is
    asked every id's name, side by side, by `deadline`. A chat source whose workspace did
    not answer, or whose names pass was not read in full, reads no names: a member id may
    be one of its members, so whether it has a name in that namespace is not known."""
    left_out = frozenset(input.identifiers.left_out_slack_user_ids)
    kept = [r for r in stored_rows if r.namespace in searched and r.id not in left_out]
    stored: dict[str, set[str]] = {}
    for r in kept:
        stored.setdefault(r.email, set()).add(r.id)
    lookups = [
        replace(f, member_ids=tuple(m for m in f.member_ids if m not in left_out))
        for f in slack.found_in(searched)
    ]
    looked_up: dict[str, set[str]] = {}
    for f in lookups:
        looked_up.setdefault(f.email.lower(), set()).update(f.member_ids)
    found = sm.resolve(emails, looked_up, _given(input.identifiers.slack_user_ids), stored)
    ids = sorted(found)
    # Only a workspace that a searched namespace reads is asked: one read only by namespaces
    # left unsearched would spend upstream budget and give an id a name from outside the
    # answer.
    spaces = (
        [sp for sp in slack.spaces if any(ns in searched for ns, _ in sp.sources)] if ids else []
    )
    answers = await asyncio.gather(
        *(person_directory.member_names(sp, ids, deadline=deadline) for sp in spaces)
    )
    names: dict[str, str] = {}
    names_unread: dict[str, set[str]] = {}
    for space, answer in zip(spaces, answers, strict=True):
        for ident, name in answer.names.items():
            names.setdefault(ident, name)
        if not answer.readable:
            for ns, name in space.sources:
                names_unread.setdefault(ns, set()).add(name)
    for ns, name in slack.unanswered:
        names_unread.setdefault(ns, set()).add(name)
    return _Ids(
        chat=tuple(found[i] for i in ids),
        stored_in=frozenset(r.namespace for r in kept),
        logins=logins,
        names=names,
        names_unread={ns: tuple(sorted(n)) for ns, n in names_unread.items()},
        repositories=repositories,
        resolved=_resolved(lookups, stored),
    )


def _resolved(
    lookups: Sequence[docs.SlackFound], stored: Mapping[str, set[str]]
) -> tuple[SpeakerResolved, ...]:
    """Each email's member ids: by the workspace whose lookup found them, then those only
    a map stores beside it (S8), with no workspace. A request builder that reads only
    `resolved` so keys the request by every chat member id found from an email."""
    lines = [
        SpeakerResolved(email=f.email, workspace=f.workspace, member_ids=list(f.member_ids))
        for f in lookups
        if f.member_ids
    ]
    seen = {m for f in lookups for m in f.member_ids}
    for email in sorted(stored):
        if only := sorted(stored[email] - seen):
            lines.append(SpeakerResolved(email=email, workspace="", member_ids=only))
    return tuple(lines)


@dataclass(frozen=True, slots=True)
class _Sources:
    """One namespace's sources: the kinds of all of them, and the served ones."""

    kinds: frozenset[str] = frozenset()
    served: tuple[KnowledgeSource, ...] = ()


def _by_namespace(srcs: docs.SpeakerSources) -> dict[str, _Sources]:
    """The preview's sources indexed by namespace once, so a block reads only its own."""
    kinds: dict[str, set[str]] = {}
    for (ns, _), kind in srcs.kinds.items():
        kinds.setdefault(ns, set()).add(kind)
    served: dict[str, list[KnowledgeSource]] = {}
    for s in srcs.served:
        served.setdefault(s.namespace, []).append(s)
    return {
        ns: _Sources(frozenset(kinds.get(ns, ())), tuple(served.get(ns, ())))
        for ns in kinds.keys() | served.keys()
    }


_NO_SOURCES = _Sources()


@dataclass(frozen=True, slots=True)
class _Ctx:
    """What every namespace block of one preview shares."""

    input: ErasureSpeakerPreviewInput
    person: sm.ClearPerson
    needles: frozenset[tuple[str, ...]]  # the person's title token sequences
    given: list[tuple[str, ...]]  # what a similar label is compared with
    srcs: docs.SpeakerSources
    by_namespace: Mapping[str, _Sources]
    triage: _Triage
    may_admin: Callable[[str], Awaitable[bool]]
    record: speaker_items.PreviewWriter
    ids: _Ids
    # a searched repository namespace whose history is read elsewhere -> (its repository,
    # where from): the logins given do not search it
    elsewhere: Mapping[str, tuple[str, str]]
    counts_mirrors: bool  # a platform admin: a mirror line carries the person's count there

    def sources_in(self, ns: str) -> _Sources:
        return self.by_namespace.get(ns, _NO_SOURCES)


async def speaker_preview(
    input: ErasureSpeakerPreviewInput,
    *,
    caller: AuthInfo | None,
    clock: Callable[[], float] = time.monotonic,
) -> ErasureSpeakerPreviewOutput:
    org, given = input.org, input.identifiers
    person = sm.ClearPerson.of(given.emails, given.slack_user_ids, given.speaker_names)
    emails = sorted(person.emails)
    # From the call's start, S0 included: no namespace block starts after `deadline`, and
    # the upstream lookups end by `lookups_by`, LOOKUP_S in. That one is read from
    # time.monotonic(), which the Slack calls compare it with, so a test's `clock` moves
    # the blocks' deadline alone.
    deadline = clock() + PREVIEW_DEADLINE_S
    lookups_by = time.monotonic() + LOOKUP_S
    reach = await _authorized_namespaces(input, caller)
    logins = _logins(input)
    # Only an entry whose history is read from the code host names its authors by login;
    # another's block says its history was not searched.
    repositories = person_rows.login_repositories(org) if logins else {}
    elsewhere = person_rows.histories_elsewhere(org) if logins else {}
    reach, authors = await _code_reach(org, reach, logins, repositories, elsewhere)
    namespaces, past_cap = reach.split()
    _check_named(input, namespaces)
    stored, cut = await docs.stored_ids(org, namespaces, emails) if emails else ([], frozenset())
    # A namespace whose stored ids S8 did not read in full is left unsearched, and none of
    # its ids keys another; so is one whose ids would take the request past its bound.
    searched = [ns for ns in namespaces if ns not in cut]
    preview_id = str(uuid.uuid4())
    record = speaker_items.PreviewWriter(org, preview_id)
    srcs = await docs.sources_of(org, searched)
    slack = await docs.resolve_slack_org(
        srcs, emails, names_wanted=bool(given.slack_user_ids), deadline=lookups_by
    )
    # One whose copies in its mirror were not counted (`docs.MAX_MIRRORS_COUNTED`) is left
    # unsearched too.
    searched, over = _within_request(
        input, [ns for ns in searched if ns not in srcs.uncounted], stored, slack
    )
    in_search = frozenset(searched)
    searched_repositories = {ns: r for ns, r in repositories.items() if ns in in_search}
    # A login as the histories searched spell it: nothing of another namespace shows.
    spelled = _spelled(logins, (a for ns in searched_repositories for a in authors.get(ns, ())))
    ids = await _resolve(
        input,
        emails,
        stored,
        slack,
        in_search,
        spelled,
        searched_repositories,
        deadline=lookups_by,
    )
    triage = await _triage(input, searched, person.with_slack(m.id for m in ids.chat))
    ctx = _Ctx(
        input=input,
        person=person,
        needles=title_token_sequences(person.names, person.emails),
        given=sm.given_tokens(sorted(person.names), sorted(person.emails)),
        srcs=srcs,
        by_namespace=_by_namespace(srcs),
        triage=triage,
        may_admin=_admin_check(org, searched),
        record=record,
        ids=ids,
        elsewhere={ns: h for ns, h in elsewhere.items() if ns in in_search},
        counts_mirrors=caller is None or caller.has_role(Role.PLATFORM_ADMIN),
    )

    async def one(ns: str) -> SpeakerPreviewNamespace | None:
        if clock() > deadline:
            return None
        _, missed = slack.of_namespace(ns)
        chat = sm.CHAT_KIND in ctx.sources_in(ns).kinds or triage.holds_chat(ns)
        matched = ids.matched(ns, chat=chat)
        # Every block the chat member ids key lists them all, so a builder that reads only
        # `resolved` keys its request by each.
        resolved = list(ids.resolved) if any(m.kind == sm.CHAT_KIND for m in matched) else []
        person_ns = ids.person(person, ns)
        rows: list[Item] = []
        if ns not in triage.full:
            block = await _light_block(ctx, ns, person_ns, missed, resolved, matched)
        else:
            try:
                held = await legal_holds.held_set(org, ns)
                block, rows = await _namespace_block(
                    ctx, ns, person_ns, held, missed, resolved, matched
                )
            except HoldsUnreadable as e:
                # The hold set, or a page's source tags (`held_documents`): never list a
                # held document as erasable.
                raise HoldsUnreadableError(_HOLDS_UNREAD) from e
            except docs.OwedHeadsTooMany:
                return None
        await record.add([*rows, *_ids_rows(ns, block), record.marker(ns)])
        return block

    blocks = await bounded_gather(PREVIEW_CONCURRENCY, [one(ns) for ns in searched])
    await record.close()
    answered = [b for b in blocks if b is not None]
    unchecked_ns = sorted(
        {ns for ns, b in zip(searched, blocks, strict=True) if b is None}
        | set(past_cap)
        | cut
        | srcs.uncounted
        | over
    )
    matched_any = any(b.documents or b.code_rows for b in answered)
    # A mirror whose count the caller may not see is a place the answer could not check.
    unchecked_any = bool(unchecked_ns) or any(
        b.unchecked or any(m.count is None for m in b.mirrors) for b in answered
    )
    return ErasureSpeakerPreviewOutput(
        namespaces=answered,
        preview_id=preview_id,
        preview_sha256=_preview_hash(org, answered),
        leads_with_unchecked=not matched_any and unchecked_any,
        as_of=naive_utc_now(),
        truncated=any(b.documents_more or b.code_rows_more for b in answered) or bool(unchecked_ns),
        unchecked_namespaces=unchecked_ns,
        search_forms=_search_forms(input, ids.logins, answered),
    )


def _search_forms(
    input: ErasureSpeakerPreviewInput,
    logins: Sequence[str],
    blocks: Sequence[SpeakerPreviewNamespace],
) -> list[str]:
    """Every form a text may name the person by (`keep_out.forms_of`): the emails, each
    code-host login as the histories searched write it (every upstream id given is one,
    `UPSTREAM_KINDS`), each chat member id given or matched with its display names and
    current name, and the names given."""
    given = input.identifiers
    members: dict[str, list[str]] = {i: [] for i in given.slack_user_ids}
    for b in blocks:
        for m in b.matched_ids:
            if m.kind == sm.CHAT_KIND:
                shown = members.setdefault(m.id, [])
                shown += [n for n in (*m.display_names, m.current_name) if n and n not in shown]
    identifiers = keep_out.Identifiers(
        emails=given.emails,
        upstream_ids=[_uid(sm.CODE_HOST_KIND, login) for login in logins],
        member_ids=members,
    )
    return list(keep_out.forms_of(identifiers, given.speaker_names))


def _preview_hash(org: str, blocks: Sequence[SpeakerPreviewNamespace]) -> str:
    return sm.preview_sha256(
        {
            b.namespace: sm.preview_namespace_sha256(
                {d.source_uri: label_hashes(org, d.selected_names) for d in b.documents},
                {d.source_uri: d.turn_sha256s for d in b.documents if d.selected_names},
            )
            for b in blocks
        }
    )


def _admin_check(org: str, authorized: Sequence[str]) -> Callable[[str], Awaitable[bool]]:
    """Whether the caller administers a decision's namespace: a namespace the preview
    authorized, else its gate's answer, asked once a namespace."""
    known: dict[str, bool] = dict.fromkeys(authorized, True)

    async def may(ns: str) -> bool:
        if ns not in known:
            known[ns] = await authz.row_in_scope(org, ns, Role.ADMIN, hides_answer=False)
        return known[ns]

    return may


# ============================================================
# One namespace
# ============================================================


@dataclass
class _Derived:
    """A decision the block found: its key, whether it quotes the person on any page, the
    documents it was found from, and whether its namespace is outside the caller's reach."""

    key: MemoryKey
    quoting: bool
    sources: set[str]
    outside: bool


@dataclass
class _Block:
    """One namespace block's lists as its pages fill them."""

    documents: list[SpeakerPreviewDocument] = field(default_factory=list)
    derived: dict[str, _Derived] = field(default_factory=dict)  # memory id ->
    more: int = 0
    held: list[SpeakerHeld] = field(default_factory=list)
    quoting: dict[str, SpeakerQuotingDecision] = field(default_factory=dict)
    naming: dict[str, SpeakerNamingDecision] = field(default_factory=dict)
    outside: set[str] = field(default_factory=set)
    mentions: int = 0
    labels_seen: set[str] = field(default_factory=set)  # normalized, of email or Slack matches
    change_docs: dict[str, sm.ChangeDoc] = field(default_factory=dict)
    live_listed: int = 0
    gone_listed: int = 0
    # `<kind>:<id>` -> the speaker labels the person's listed turns carry under it
    labels_by_id: dict[str, set[str]] = field(default_factory=dict)
    # source name -> the documents holding only the person's edits of others' passages,
    # which the block does not list
    unattributed: dict[str, int] = field(default_factory=dict)


async def _matching(org: str, ns: str, keys: list[str], *, deleted: bool) -> tuple[set[str], int]:
    """S1 (S1d with `deleted`) read one past MAX_PREVIEW_DOCUMENTS, and how many heads it
    holds in all: counted (S1c) only when the read is full, and never fewer than were
    read, since heads deleted between the two statements leave the count lower."""
    read = docs.deleted_candidate_uris if deleted else docs.candidate_uris
    uris = await read(org, ns, keys, limit=MAX_PREVIEW_DOCUMENTS + 1)
    if len(uris) <= MAX_PREVIEW_DOCUMENTS:
        return set(uris), len(uris)
    return set(uris), max(len(uris), await docs.candidate_count(org, ns, keys, deleted=deleted))


async def _candidates(
    ctx: _Ctx, ns: str, person: sm.ClearPerson
) -> tuple[list[str], list[str], int, bool]:
    """(live addresses, deleted addresses, matches past the cap, whether the unmapped
    heads were cut): S1 and S1d, the heads ClickHouse is still owed, and with names the
    heads no map places (S2). The heads past the cap are S1's and S1d's unread rows plus
    what the lists hold past it; an owed head is compared with the rows read."""
    org, keys = ctx.input.org, person.speaker_keys()
    owed = await docs.owed_heads(org, ns)
    live, live_total = await _matching(org, ns, keys, deleted=False)
    gone, gone_total = await _matching(org, ns, keys, deleted=True)
    unread = live_total - len(live) + gone_total - len(gone)
    for h in owed:
        if sm.key_basis(person, h.keys):
            (gone if h.deleted else live).add(h.source_uri)
            (live if h.deleted else gone).discard(h.source_uri)
    live_list, gone_list = sorted(live), sorted(gone - live)
    more = (
        unread
        + max(0, len(live_list) - MAX_PREVIEW_DOCUMENTS)
        + max(0, len(gone_list) - MAX_PREVIEW_DOCUMENTS)
    )
    live_list, gone_list = live_list[:MAX_PREVIEW_DOCUMENTS], gone_list[:MAX_PREVIEW_DOCUMENTS]
    cut = False
    if person.names:
        pending = await docs.pending_uris(org, ns, limit=PENDING_SCAN + 1)
        cut = len(pending) > PENDING_SCAN
        seen = set(live_list) | set(gone_list)
        for p in pending[:PENDING_SCAN]:
            if p.source_uri not in seen:
                (gone_list if p.deleted else live_list).append(p.source_uri)
    return live_list, gone_list, more, cut


async def _namespace_block(
    ctx: _Ctx,
    ns: str,
    person: sm.ClearPerson,
    held: HeldSet,
    missed: Sequence[docs.SlackMiss],
    resolved: list[SpeakerResolved],
    matched: Sequence[sm.MatchedId],
) -> tuple[SpeakerPreviewNamespace, list[Item]]:
    """The namespace's answer, and its rows of the preview record its pages did not write:
    the decisions found, whose state needs the whole block."""
    live, gone, more, cut = await _candidates(ctx, ns, person)
    block = _Block(more=more)
    for deleted, uris in ((False, live), (True, gone)):
        for start in range(0, len(uris), PAGE):
            await _page(ctx, ns, person, held, block, uris[start : start + PAGE], deleted=deleted)
    unchecked = _unchecked(
        ctx, ns, person, missed, matched, pending_cut=cut, unattributed=block.unattributed
    )
    suggestions = await _suggestions(ctx, ns, person, block.labels_seen, unchecked)
    quoting = sorted(block.quoting.values(), key=lambda d: (d.namespace, d.memory_key))
    naming = sorted(block.naming.values(), key=lambda d: (d.namespace, d.memory_id))
    quoting, naming = quoting[:MAX_DECISIONS_LISTED], naming[:MAX_DECISIONS_LISTED]
    titles = await _titles(ctx, ns, suggestions, {d.memory_id for d in block.quoting.values()})
    beside = await _beside(ctx, ns, person, matched, block.labels_by_id)
    answer = SpeakerPreviewNamespace(
        namespace=ns,
        documents=block.documents,
        documents_more=block.more,
        unchecked=[*unchecked, *beside.unchecked],
        resolved=resolved,
        name_suggestions=suggestions,
        titles_naming=titles,
        held=block.held,
        decisions_quoting=quoting,
        decisions_naming=naming,
        decisions_outside_scope=len(block.outside),
        mentions=block.mentions,
        changes=await _changes(ctx, ns, block.change_docs),
        matched_ids=beside.matched_ids,
        code_rows=beside.code_rows,
        code_rows_more=beside.code_rows_more,
        mirrors=beside.mirrors,
    )
    listed = {d.memory_id for d in quoting} | {d.memory_id for d in naming}
    return answer, _derived_rows(ns, block, listed)


def _derived_rows(ns: str, block: _Block, listed: set[str]) -> list[Item]:
    """One preview_derived row per decision the block found: listed, counted past its cap,
    or counted outside the caller's reach, with the documents it was found from."""
    rows: list[Item] = []
    for mid, f in sorted(block.derived.items()):
        state = "outside" if f.outside else "listed" if mid in listed else "past_cap"
        value = {
            "kind": "decision",
            "basis": "quotes" if f.quoting else "names",
            "state": state,
            "namespace": f.key[0],
            "source_keys": sorted(f.sources),
        }
        rows.append((speaker_items.PREVIEW_DERIVED, ns, key_text(f.key), dumps(value)))
    return rows


@dataclass
class _PageFacts:
    """What the decisions of one page are judged by, and the page's rows of the preview
    record, written at its end; dropped with the page."""

    rows: list[Item] = field(default_factory=list)
    runs: dict[str, set[tuple[str, ...]]] = field(default_factory=dict)
    labels: dict[str, frozenset[str]] = field(default_factory=dict)
    turn_ids: dict[str, tuple[int, frozenset[int]]] = field(default_factory=dict)


async def _page(
    ctx: _Ctx,
    ns: str,
    person: sm.ClearPerson,
    held: HeldSet,
    block: _Block,
    uris: Sequence[str],
    *,
    deleted: bool,
) -> None:
    """One page of documents: each matched one listed, then the decisions mined from
    the page that quote or name the person. Nothing of the page outlives it but the
    listed facts."""
    org = ctx.input.org
    loaded = await (docs.load_deleted if deleted else docs.load_current)(org, ns, uris)
    on_hold = (
        await legal_holds.held_documents(org, ns, list(loaded), held=held)
        if not held.empty()
        else {}
    )
    facts = _PageFacts()
    for uri, d in loaded.items():
        _take(ctx, ns, person, block, facts, d, on_hold.get(uri, ()), deleted=deleted)
    if facts.runs:
        found = await speaker_decisions.find_decisions(
            org,
            ns,
            facts.runs,
            person_labels=facts.labels,
            person_turn_ids=facts.turn_ids,
            needles=ctx.needles,
            include_naming=True,
        )
        await _keep_decisions(ctx, block, found)
    await ctx.record.add(facts.rows)


def _take(
    ctx: _Ctx,
    ns: str,
    person: sm.ClearPerson,
    block: _Block,
    facts: _PageFacts,
    d: docs.LoadedDoc,
    hold_nos: Sequence[int],
    *,
    deleted: bool,
) -> None:
    """List one loaded document when the person is in it, and keep what its decisions
    and the change lines are judged by."""
    m_all = sm.match_turn_map(person, d.turn_map, d.text, selected=None)
    if not m_all.basis:
        return
    if not m_all.turn_ids and sm.edits_unattributed(person, d.turn_map):
        # The source credits each edit to its passage's author: no unit of theirs here.
        block.unattributed[d.source_name] = block.unattributed.get(d.source_name, 0) + 1
        return
    if (block.gone_listed if deleted else block.live_listed) >= MAX_PREVIEW_DOCUMENTS:
        block.more += 1
        return
    chosen = ctx.input.selection.get(ns, {}).get(d.source_uri)
    m, names = m_all, list(m_all.labels)
    if chosen is not None:
        # The selection narrows the document to the matched labels it names; a name it
        # names that does not occur here selects nothing.
        keys = frozenset(person.selection_key(c) for c in chosen)
        m = sm.match_turn_map(person, d.turn_map, d.text, selected=keys)
        names = [n for n in m_all.labels if person.selection_key(n) in keys]
    holds = [hold_label(n) for n in hold_nos]
    block.documents.append(_document(d, m_all, m, names, holds, deleted=deleted))
    if deleted:
        block.gone_listed += 1
    else:
        block.live_listed += 1
    if holds:
        block.held.append(SpeakerHeld(source_uri=d.source_uri, hold_ids=holds))
    if m_all.basis in sm.STRONG_BASES:
        block.labels_seen.update(normalize_name(label) for label in m_all.labels)
    for ident, labels in sm.labels_by_id(d.turn_map, m_all.turn_ids).items():
        block.labels_by_id.setdefault(ident, set()).update(labels)
    bodies = {t.turn_id: sm.turn_body(d.text, t) for t in d.turn_map.turns}
    chosen_ids = set(m.turn_ids)
    said = [t for t in d.turn_map.turns if t.turn_id in chosen_ids]
    hashes = {t.turn_id: sm.turn_sha256(t.speaker, bodies[t.turn_id]) for t in said}
    org = ctx.input.org
    value = {
        "rev": d.row.revision,
        "deleted": deleted,
        "held": bool(holds),
        "matched": label_hashes(org, m_all.labels),
        # Each selected turn's hash and identity (`passage_identity`): a confirmation tells
        # a passage the source removed from one whose words changed.
        "turns": [
            {"hash": hashes[t.turn_id], "id": sm.passage_identity(d.turn_map, t)} for t in said
        ],
    }
    facts.rows.append((speaker_items.PREVIEW_DOC, ns, d.source_uri, dumps(value)))
    runs = facts.runs[d.source_uri] = sm.quote_runs([bodies[t.turn_id] for t in said])
    if runs:
        # A row of its own: a confirmation reads it only for a passage gone from its item,
        # and it outweighs the rest.
        record = sm.runs_record(org, {hashes[t.turn_id]: bodies[t.turn_id] for t in said})
        facts.rows.append((speaker_items.PREVIEW_RUNS, ns, d.source_uri, dumps(record)))
    facts.labels[d.source_uri] = frozenset(person.selection_key(n) for n in names)
    facts.turn_ids[d.source_uri] = (d.row.revision, frozenset(m.turn_ids))
    matched = frozenset(m_all.turn_ids)
    block.mentions += sm.mention_count(d.turn_map, d.text, matched, ctx.needles)
    block.change_docs[d.source_uri] = sm.ChangeDoc(
        title=d.row.title,
        kind=d.turn_map.kind,
        revision=d.row.revision,
        labels={
            sm.turn_sha256(t.speaker, bodies[t.turn_id]): normalize_name(t.speaker)
            for t in d.turn_map.turns
            if t.turn_id in matched
        },
        selected=frozenset(m.turn_hashes),
    )


def _document(
    d: docs.LoadedDoc,
    m_all: sm.DocMatch,
    m: sm.DocMatch,
    names: list[str],
    holds: list[str],
    *,
    deleted: bool,
) -> SpeakerPreviewDocument:
    return SpeakerPreviewDocument(
        source_uri=d.source_uri,
        title=d.row.title,
        item_time=d.item_time,
        item_type=d.item_type,
        source_name=d.source_name,
        revision=d.row.revision,
        matched_names=list(m_all.labels),
        selected_names=names,
        match_basis=cast(MatchBasis, m_all.basis),  # a document with no basis is never listed
        role=sm.role_of(d.turn_map, m_all.turn_ids),
        turns=len(m.turn_ids),
        turn_sha256s=list(m.turn_hashes),
        participant_only=not m_all.turn_ids,
        on_hold=bool(holds),
        hold_ids=holds,
        deleted=deleted,
        deleted_at=d.row.superseded_at if deleted else None,
    )


async def _keep_decisions(ctx: _Ctx, block: _Block, found: Sequence[FoundDecision]) -> None:
    """List the decisions in namespaces the caller administers, one that quotes the person
    on any page as quoting only; count the others."""
    for f in found:
        ns = f.key[0]
        seen = block.derived.get(f.memory_id)
        if seen is None:
            seen = block.derived[f.memory_id] = _Derived(f.key, False, set(), False)
        seen.quoting |= f.quoting
        if f.source_uri:
            seen.sources.add(f.source_uri)
        if not await ctx.may_admin(ns):
            seen.outside = True
            block.outside.add(f.memory_id)
        elif f.quoting:
            block.naming.pop(f.memory_id, None)
            block.quoting.setdefault(
                f.memory_id,
                SpeakerQuotingDecision(
                    memory_id=f.memory_id,
                    namespace=ns,
                    memory_key=f.key[4],
                    outcome=f.outcome,
                    frozen=bool(f.frozen_by),
                    frozen_by=f.frozen_by,
                    source_uri=f.source_uri,
                ),
            )
        elif f.naming and f.memory_id not in block.quoting:
            block.naming.setdefault(
                f.memory_id,
                SpeakerNamingDecision(memory_id=f.memory_id, namespace=ns, outcome=f.outcome),
            )


async def _changes(ctx: _Ctx, ns: str, now: Mapping[str, sm.ChangeDoc]) -> list[str]:
    earlier = ctx.input.earlier.get(ns, {})
    revisions = ctx.input.earlier_revisions.get(ns, {})
    if not earlier and not revisions:
        return []
    lost = sorted((set(earlier) | set(revisions)) - set(now))
    gone: dict[str, sm.GoneDoc | None] = dict.fromkeys(lost)
    for uri, h in (await docs.heads_of(ctx.input.org, ns, lost)).items():
        gone[uri] = sm.GoneDoc(h.title, h.revision, h.item_time, h.deleted)
    return sm.change_lines(earlier, revisions, now, gone)


# ============================================================
# What could not be checked
# ============================================================


def _plural(n: int, one: str, many: str) -> str:
    return f"{n:,} {one if n == 1 else many}"


def _source_label(ctx: _Ctx, ns: str, name: str) -> str:
    shown = name or "Uploads"
    store = _STORE_NAMES.get(ctx.srcs.kinds.get((ns, name), ""))
    return f"{shown} ({store})" if store else shown


def _masked(email: str) -> str:
    local, _, domain = email.partition("@")
    return f"{local[:1]}…@{domain}" if domain else "…"


def _unchecked(
    ctx: _Ctx,
    ns: str,
    person: sm.ClearPerson,
    missed: Sequence[docs.SlackMiss],
    matched: Sequence[sm.MatchedId],
    *,
    pending_cut: bool = False,
    unattributed: Mapping[str, int] | None = None,
) -> list[SpeakerUnchecked]:
    """What the identifiers given could not check in the namespace, per source, from
    S3m's counts, the names passes and the documents read; a source whose items name no
    author the preview resolves is one line with no count."""
    out: list[SpeakerUnchecked] = []
    by_tag = ctx.triage.counts.get(ns, {})
    keyed = bool(person.emails or person.slack_ids)
    for tag, c in sorted(by_tag.items()):
        name = tag.removeprefix("source:")
        label = _source_label(ctx, ns, name)
        if person.emails and (n := c.get("no_emails", 0)):
            out.append(_no_emails(ctx, ns, name, label, n))
        if (keyed or pending_cut) and (c.get("no_map", 0) + c.get("no_participants", 0)):
            out.append(_no_participants(ctx, ns, name, label, c))
        if keyed and (n := c.get("names_only", 0)):
            out.append(
                SpeakerUnchecked(
                    source_name=name,
                    documents=n,
                    reason="names_only",
                    hint=f"{label}: {_plural(n, 'Meet export carries', 'Meet exports carry')} "
                    "names only. Add the name as it appears in them to search them.",
                )
            )
    out.extend(_slack_lines(ctx, ns, person, missed))
    out.extend(_names_lines(ctx, ns, matched))
    out.extend(_no_author_lines(ctx, ns, person))
    for name, n in sorted((unattributed or {}).items()):
        held = _plural(n, "document holds", "documents hold")
        out.append(
            SpeakerUnchecked(
                source_name=name,
                documents=n,
                reason="edits_unattributed",
                hint=f"{_source_label(ctx, ns, name)}: {held} only the person's edits of "
                "passages others created. The source credits each edit to the passage's "
                "author, so the erasure leaves them.",
            )
        )
    return out


def _scope_missing(ctx: _Ctx, ns: str, name: str) -> bool:
    return (ns, name) in ctx.srcs.participants_unavailable


def _no_participants(
    ctx: _Ctx, ns: str, name: str, label: str, c: Mapping[str, int]
) -> SpeakerUnchecked:
    """A Zoom credential without the participants scope stores no participant list, so
    its transcripts land here rather than under no_participant_emails; a head with no
    map yet is waiting for its turn times."""
    n, pending = c.get("no_map", 0) + c.get("no_participants", 0), c.get("no_map", 0)
    if not _scope_missing(ctx, ns, name):
        why = "(the store no longer had it, or turn times are still being added)"
    elif pending:
        why = "(the app lacks the participants scope, or turn times are still being added)"
    else:
        why = "because the app lacks the participants scope"
    return SpeakerUnchecked(
        source_name=name,
        documents=n,
        reason="no_participants_stored",
        hint=f"{label}: {_plural(n, 'transcript has', 'transcripts have')} no participant "
        f"list {why}. Add the name as it appears in transcripts to search them.",
    )


def _no_emails(ctx: _Ctx, ns: str, name: str, label: str, n: int) -> SpeakerUnchecked:
    why = " because the app lacks the participants scope" if _scope_missing(ctx, ns, name) else ""
    return SpeakerUnchecked(
        source_name=name,
        documents=n,
        reason="no_participant_emails",
        hint=f"{label}: {_plural(n, 'transcript has', 'transcripts have')} no attendee emails"
        f"{why}. Add the name as it appears in transcripts, or pick one Loom suggests, to "
        "search them.",
    )


def _slack_lines(
    ctx: _Ctx, ns: str, person: sm.ClearPerson, missed: Sequence[docs.SlackMiss]
) -> list[SpeakerUnchecked]:
    out: list[SpeakerUnchecked] = []
    by_tag = ctx.triage.counts.get(ns, {})
    first = _masked(min(person.emails)) if person.emails else "the email"
    for miss in missed:
        n = by_tag.get(f"source:{miss.source_name}", {}).get("chat", 0)
        if not n:
            continue
        label = f"{miss.source_name} (Slack)"
        if miss.reason == "slack_email_scope_missing":
            hint = (
                f"{label}: the Slack app may not read emails (users:read.email), so {first} was "
                "not resolved to a member. Add the Slack member id, or the name as Slack shows it."
            )
        else:
            hint = (
                f"{label}: Slack did not answer the email lookup. Preview again, or add the "
                "Slack member id."
            )
        out.append(
            SpeakerUnchecked(
                source_name=miss.source_name, documents=n, reason=miss.reason, hint=hint
            )
        )
    return out


def _names_lines(ctx: _Ctx, ns: str, matched: Sequence[sm.MatchedId]) -> list[SpeakerUnchecked]:
    """Each chat source of the namespace whose workspace's names were not read in full,
    where the block matched a member id with no name, which it may therefore have."""
    if not any(m.kind == sm.CHAT_KIND and m.id not in ctx.ids.names for m in matched):
        return []
    return [
        SpeakerUnchecked(
            source_name=name,
            documents=None,
            reason="directory_unreadable",
            hint=f"{_source_label(ctx, ns, name)}: Loom couldn't read the workspace's member "
            "names, so a member id may show no current name. Preview again, or add the name "
            "others mention them by as a name.",
        )
        for name in ctx.ids.names_unread.get(ns, ())
    ]


def _no_author_lines(ctx: _Ctx, ns: str, person: sm.ClearPerson) -> list[SpeakerUnchecked]:
    """A source whose items name their authors by an account no map keys yet: an email or
    an upstream id finds none of the person's items there."""
    if not (person.emails or ctx.input.identifiers.upstream_ids):
        return []
    return [
        SpeakerUnchecked(
            source_name=s.name,
            documents=None,
            reason="no_author_ids",
            hint=f"{_source_label(ctx, ns, s.name)}: its items name their authors by an "
            "account Loom does not resolve, so the emails and ids given do not find the "
            "person's items there. Add the name as it appears there, or pick one Loom "
            "suggests, to search them.",
        )
        for s in ctx.sources_in(ns).served
        if (spec := source_kinds.spec(s.kind)) is not None and spec.authors_unkeyed
    ]


# ============================================================
# What the block answers beside the documents
# ============================================================


@dataclass(frozen=True, slots=True)
class _Beside:
    """What a namespace block answers beside its documents."""

    matched_ids: list[SpeakerMatchedId]
    code_rows: list[SpeakerCodeRow]
    code_rows_more: int
    mirrors: list[SpeakerMirrorLine]
    unchecked: list[SpeakerUnchecked]  # a change history the logins given do not search


async def _beside(
    ctx: _Ctx,
    ns: str,
    person: sm.ClearPerson,
    matched: Sequence[sm.MatchedId],
    labels: Mapping[str, set[str]],
) -> _Beside:
    """The block's matched ids, its change-history rows by the code-host logins or the line
    saying its history was not searched, and its mirror lines."""
    org = ctx.input.org
    rows: list[SpeakerCodeRow] = []
    more = 0
    elsewhere = ctx.elsewhere.get(ns)
    unchecked = [_elsewhere_line(*elsewhere)] if elsewhere else []
    if repository := ctx.ids.repositories.get(ns):
        found, more = await person_rows.rows_of(
            org, ns, ctx.ids.logins, limit=MAX_PREVIEW_DOCUMENTS
        )
        rows = [
            SpeakerCodeRow(
                repository=repository,
                number=int(r["number"]),
                row_kind=cast(CodeRowKind, r["row_kind"]),
                time=r["time"],
            )
            for r in found
        ]
    return _Beside(
        _matched_ids(ctx, ns, matched, labels),
        rows,
        more,
        await _mirror_lines(ctx, ns, person),
        unchecked,
    )


def _elsewhere_line(repository: str, host: str) -> SpeakerUnchecked:
    """A repository's change history read from elsewhere than the code host: its rows name
    their authors by something no code-host login given is, so it was not searched."""
    by = _AUTHORED_BY.get(host, f"{host} accounts")
    return SpeakerUnchecked(
        source_name=repository,
        documents=None,
        reason="no_author_ids",
        hint=f"{repository} change history: its rows name their authors by {by}, not GitHub "
        "logins, so the person's rows there were not searched.",
    )


def _ids_rows(ns: str, block: SpeakerPreviewNamespace) -> list[Item]:
    """The record's row of the upstream ids a block matched, each as its hash with its kind
    and step: what the erasure's receipt lists, never an id in clear."""
    if not block.matched_ids:
        return []
    ids = [{"kind": m.kind, "id_sha256": m.id_sha256, "step": m.step} for m in block.matched_ids]
    return [(speaker_items.PREVIEW_IDS, ns, "", dumps({"ids": ids}))]


def _matched_ids(
    ctx: _Ctx, ns: str, matched: Sequence[sm.MatchedId], labels: Mapping[str, set[str]]
) -> list[SpeakerMatchedId]:
    # Whether a member id with no name has none is known only where every chat source of
    # the namespace had its workspace's names read in full.
    names_read = ns not in ctx.ids.names_unread
    out: list[SpeakerMatchedId] = []
    for m in matched:
        uid = _uid(m.kind, m.id)
        shown = sorted(labels.get(uid, ()))
        chat = m.kind == sm.CHAT_KIND
        current = ctx.ids.names.get(m.id, "") if chat else ""
        out.append(
            SpeakerMatchedId(
                kind=m.kind,
                id=m.id,
                id_sha256=person_hash(ctx.input.org, "uid", uid),
                step=m.step,
                display_names=shown,
                current_name=current,
                no_display_name=chat and not shown and not current and names_read,
            )
        )
    return sorted(out, key=lambda m: (m.kind, m.id))


async def _mirror_lines(ctx: _Ctx, ns: str, person: sm.ClearPerson) -> list[SpeakerMirrorLine]:
    """One line per mirror of the namespace's per-item sources, whether or not the person
    has items there: the person's count there for a platform admin only, so the line
    itself tells nobody else anything."""
    out: list[SpeakerMirrorLine] = []
    for code, names in sorted(ctx.srcs.mirrors.get(ns, {}).items()):
        count = None
        if ctx.counts_mirrors:
            count = await docs.candidate_count(
                ctx.input.org, code, person.speaker_keys(), deleted=False
            )
        retiring = [name for name in names if (ns, name) in ctx.srcs.retiring]
        out.append(
            SpeakerMirrorLine(code=code, sources=list(names), retiring=retiring, count=count)
        )
    return out


# ============================================================
# Names the person may appear under, and titles that name them
# ============================================================


async def _suggestions(
    ctx: _Ctx,
    ns: str,
    person: sm.ClearPerson,
    labels_seen: set[str],
    unchecked: Sequence[SpeakerUnchecked],
) -> list[SpeakerNameSuggestion]:
    """Labels the person's email or Slack matches carry that the names given lack, and
    labels of unchecked sources that resemble the person; each with its item count per
    source and a sample turn, never a bot's or an app's. A suggestion matches nothing
    until it is added as a name."""
    org = ctx.input.org
    candidates = {k for k in labels_seen if k not in person.names}
    # The sources with documents not checked, and those whose items no email or id finds.
    names = sorted({u.source_name for u in unchecked if u.documents or u.reason == "no_author_ids"})
    if names:
        for key in await docs.top_labels(org, ns, source_names=names, per_source=LABEL_SCAN):
            label = key.removeprefix("name:")
            if label not in person.names and sm.resembles(label, ctx.given):
                candidates.add(label)
    if not candidates:
        return []
    counted = await docs.label_counts(org, ns, sorted(f"name:{c}" for c in candidates))
    by_label: dict[str, list[docs.LabelCount]] = {}
    for row in counted:
        by_label.setdefault(row.label.removeprefix("name:"), []).append(row)
    ranked = sorted(by_label.items(), key=lambda kv: (-sum(r.items for r in kv[1]), kv[0]))
    # Sampled past the bound and cut after the bots are dropped, so a bot among the top
    # labels does not shorten the list.
    ranked = ranked[:SUGGESTIONS_SAMPLED]
    samples, bots = await _samples(ctx, ns, {label: rows[0] for label, rows in ranked})
    ranked = [(label, rows) for label, rows in ranked if label not in bots][: sm.MAX_SUGGESTIONS]
    return [
        SpeakerNameSuggestion(
            label=samples.get(label, (label, ""))[0],
            sources=[
                SpeakerSuggestionSource(name=r.source_tag.removeprefix("source:"), items=r.items)
                for r in sorted(rows, key=lambda r: (-r.items, r.source_tag))
            ],
            sample_turn=samples.get(label, ("", ""))[1],
        )
        for label, rows in ranked
    ]


async def _samples(
    ctx: _Ctx, ns: str, picked: Mapping[str, docs.LabelCount]
) -> tuple[dict[str, tuple[str, str]], set[str]]:
    """(normalized label -> (the label as a turn writes it, that turn's first words), from
    one sampled document a label, or where the label only attends there its spelling on
    the participant list and no words; the labels whose sampled participant its map marks
    as a bot or an app, as a chat sync does from the workspace's member directory)."""
    uris = sorted({r.sample_uri for r in picked.values()})
    loaded = await docs.load_current(ctx.input.org, ns, uris)
    out: dict[str, tuple[str, str]] = {}
    bots: set[str] = set()
    for label, row in picked.items():
        d = loaded.get(row.sample_uri)
        if d is None:
            continue
        people = d.turn_map.participants
        turn = next((t for t in d.turn_map.turns if normalize_name(t.speaker) == label), None)
        p = next((p for p in people if normalize_name(p.name) == label), None)
        if turn is not None:
            out[label] = (turn.speaker, sm.turn_body(d.text, turn)[: sm.SAMPLE_CHARS])
            p = people[turn.speaker_ref] if 0 <= turn.speaker_ref < len(people) else p
        elif p is not None:
            out[label] = (p.name, "")
        if p is not None and p.non_human:
            bots.add(label)
    return out, bots


async def _titles(
    ctx: _Ctx, ns: str, suggestions: Sequence[SpeakerNameSuggestion], quoting: set[str]
) -> list[SpeakerTitle]:
    """The live titles that name the person by a name given, a suggested label or an
    email's local part (S5m, and S5 for the suggestions)."""
    org = ctx.input.org
    hits = {h.source_uri: h for h in ctx.triage.titles.get(ns, ())}
    labels = [s.label for s in suggestions]
    if labels:
        suggested = title_token_sequences(labels, [])
        for h in await docs.titles_naming(org, ns, suggested, limit=MAX_TITLES):
            hits.setdefault(h.source_uri, h)
    needles = title_token_sequences([*ctx.person.names, *labels], sorted(ctx.person.emails))
    named: list[tuple[docs.TitleHit, str]] = []
    for uri in sorted(hits):
        h = hits[uri]
        found = text_names_person(h.title, needles) or text_names_person(h.topic, needles)
        if found:
            named.append((h, found))
    named = named[:MAX_TITLES]
    citing = await speaker_decisions.citing_counts(
        org, ns, [h.source_uri for h, _ in named], excluding=quoting
    )
    return [
        SpeakerTitle(
            source_uri=h.source_uri,
            title=h.title,
            matched_text=found,
            can_retitle=_item_type(h) not in _SLACK_ITEMS,
            decisions_citing=citing.get(h.source_uri, 0),
        )
        for h, found in named
    ]


def _item_type(hit: docs.TitleHit) -> str:
    return item_type_of(json_object(hit.metadata))


async def _light_block(
    ctx: _Ctx,
    ns: str,
    person: sm.ClearPerson,
    missed: Sequence[docs.SlackMiss],
    resolved: list[SpeakerResolved],
    matched: Sequence[sm.MatchedId],
) -> SpeakerPreviewNamespace:
    """A namespace no turn map of which names the person: what could not be checked,
    suggestions when something could not, the titles that may name them, and what the
    block answers beside documents."""
    unchecked = _unchecked(ctx, ns, ctx.person, missed, matched)
    suggestions = await _suggestions(ctx, ns, ctx.person, set(), unchecked) if unchecked else []
    beside = await _beside(ctx, ns, person, matched, {})
    return SpeakerPreviewNamespace(
        namespace=ns,
        documents=[],
        unchecked=[*unchecked, *beside.unchecked],
        resolved=resolved,
        name_suggestions=suggestions,
        titles_naming=await _titles(ctx, ns, suggestions, set()),
        held=[],
        decisions_quoting=[],
        decisions_naming=[],
        mentions=0,
        changes=[],
        matched_ids=beside.matched_ids,
        code_rows=beside.code_rows,
        code_rows_more=beside.code_rows_more,
        mirrors=beside.mirrors,
    )


# ============================================================
# Audit
# ============================================================


def _response_value(response: Any, key: str) -> Any:
    if isinstance(response, Mapping):
        return response.get(key)
    return getattr(response, key, None)


def preview_audit_subject(input: ErasureSpeakerPreviewInput, response: Any) -> dict[str, Any]:
    """What the audit row keeps: counts and salted hashes, never a clear identifier."""
    ids = input.identifiers
    given = {"email": ids.emails, "slack_id": ids.slack_user_ids, "name": ids.speaker_names}
    # The input model refuses a blank identifier, so each one hashes.
    hashes = sorted(
        {person_hash(input.org, kind, v) for kind in SPEAKER_KINDS for v in given[kind]}
        | {person_hash(input.org, "uid", v) for v in ids.upstream_ids}
    )
    blocks = _response_value(response, "namespaces") or []
    listed = sum(len(_response_value(b, "documents") or []) for b in blocks)
    return {
        "namespaces": list(input.namespaces),
        "identifiers": {
            "emails": len(ids.emails),
            "slack_user_ids": len(ids.slack_user_ids),
            "speaker_names": len(ids.speaker_names),
            "upstream_ids": len(ids.upstream_ids),
        },
        "person_sha256": hashes,
        "documents": listed,
        "preview_sha256": _response_value(response, "preview_sha256") or "",
    }


def preview_audit_namespace(input: ErasureSpeakerPreviewInput, response: Any) -> str:
    """The one namespace previewed, else '-'."""
    named = sorted(set(input.namespaces))
    return named[0] if len(named) == 1 and named != ["*"] else "-"


__all__ = [
    "MAX_PREVIEW_DOCUMENTS",
    "PAGE",
    "PREVIEW_CONCURRENCY",
    "PREVIEW_DEADLINE_S",
    "handle_erasure_speaker_preview",
    "preview_audit_namespace",
    "preview_audit_subject",
    "speaker_preview",
]
