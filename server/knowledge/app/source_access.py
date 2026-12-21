"""Explicit checked mirror legs; ordinary stores do not widen their reads."""

from __future__ import annotations

import asyncio
import copy
from collections.abc import Sequence
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Literal

from server.auth.aliases import canonical_subject
from server.auth.answer_tokens import is_answer_token
from server.auth.authz import check_authorized
from server.auth.context import current_auth
from server.auth.jwt import AuthInfo
from server.auth.reader_identity import ReaderIdentity, reader_subject, resolve_reader
from server.core import per_item_scope, pg, request_work
from server.core.ch import decision_reads, sequential_reads, set_query_tag
from server.core.diagnostics import private_work
from server.core.naming import is_mirror_name, is_reserved_name
from server.knowledge.app import coverage_tally
from server.knowledge.domain import access_list
from server.knowledge.domain.access_list import UNREAD, AccessList, allows, from_json
from server.knowledge.domain.assigned_source import assigned_bound_s, decode_assigned_source
from server.knowledge.domain.document_access import fresh, source_id
from server.knowledge.domain.serving import Serving
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource, is_worker_source
from server.knowledge.store import mirrors as mirrors_repo
from server.knowledge.store import source_access as store
from server.observability import degradations
from server.operations.base import Role
from server.settings import settings


def now() -> datetime:
    return datetime.now(UTC)


# One access list of a mirrored source's copies: (mirror, source id, the stored list).
AccessSet = tuple[str, str, str]


@dataclass(frozen=True)
class Admitted:
    namespace: str
    candidate: dict[str, Any]
    document: dict[str, Any]
    access: AccessList = UNREAD
    canonical_owner: str = ""
    groups: tuple[tuple[str, datetime], ...] = ()
    reader_emails: frozenset[str] = frozenset()
    serving: Serving | None = None


@dataclass(frozen=True)
class AccessEvidence:
    namespace: str
    source_id: str
    access: AccessList
    canonical_owner: str
    groups: tuple[tuple[str, datetime], ...]
    reader_emails: frozenset[str]

    @classmethod
    def from_admitted(cls, item: Admitted) -> AccessEvidence:
        doc = item.document
        return cls(
            doc["namespace"],
            source_id(doc["source_uri"], doc["tags"]),
            item.access,
            item.canonical_owner,
            item.groups,
            item.reader_emails,
        )


@dataclass
class ReadPlan:
    org: str
    # The (mirror, source id) of each source a listing names, or that a worker assigned
    # mirrored uploads to, to its namespace; when that listing started.
    sources: dict[tuple[str, str], str] = field(default_factory=dict)
    listing_starts: dict[tuple[str, str], datetime] = field(default_factory=dict)
    # The (mirror, source id) of each source assigned to a worker subject the plan admits,
    # to the seconds a copy's list is trusted after its `checked_at`: each copy is judged
    # by its own list's age, and no listing is read.
    document_bounds: dict[tuple[str, str], int] = field(default_factory=dict)
    reader: ReaderIdentity | None = None
    # For a read that counts the copies a stale list holds back (`acl_stale`): a group
    # read past the bound is kept with its time, and a source whose listing is past it
    # goes to `stale_sources`. `current` refuses their copies, and the reader is told of
    # those its access list admits. Off, both are left out when read.
    keeps_stale: bool = False
    # Under `keeps_stale`, the sources whose listing is past the bound, as `sources`. Out
    # of the discovery scope: their copies are served to no one, and `count_stale`
    # counts them from one bounded read beside each discovery statement.
    stale_sources: dict[tuple[str, str], str] = field(default_factory=dict)
    # For a read that counts what the request's per-item scope leaves out when it serves
    # no item (`prepare`'s `counts_left_out`), the sources the plan would serve, as
    # `sources`. Out of the discovery scope: their copies are served to no one, and
    # `count_left_out` counts those the reader's access admits from one bounded read
    # beside each discovery statement.
    left_out_sources: dict[tuple[str, str], str] = field(default_factory=dict)
    # Prepared for a read that counts what the request's per-item scope leaves out
    # (`prepare`'s `counts_left_out`): only its reads mark the request counted (`counting`).
    counts_left_out: bool = False
    # The (mirror, source id) of each bound source that sets `discover_org_wide`, whose
    # admitted copies search and listing show whatever their class (`discoverable`).
    opted_in: frozenset[tuple[str, str]] = frozenset()
    # The (mirror, source id) of each bound source whose writer classes its lists, a
    # worker's: an `anyone` entry stored with no class is read as shared by link.
    classified: frozenset[tuple[str, str]] = frozenset()
    marked: bool = False
    unread: bool = False
    failed: bool = False
    _bindings: tuple[tuple[str, str, str], ...] = field(default=(), repr=False)
    _reader_subject: str = field(default="", repr=False)
    discovery_reader: ReaderIdentity | None = field(default=None, repr=False)
    _checking: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)
    _auth: AuthInfo | None = field(default=None, repr=False)
    _scope_frozen: bool = field(default=False, repr=False)
    _connected_pins: dict[tuple[str, str], KnowledgeSource] = field(
        default_factory=dict, repr=False
    )

    _crawl_pins: dict[tuple[str, str], KnowledgeSource] = field(default_factory=dict, repr=False)
    _worker_pins: dict[tuple[str, str], KnowledgeSource] = field(default_factory=dict, repr=False)
    _assigned_pins: dict[tuple[str, str], KnowledgeSource] = field(default_factory=dict, repr=False)
    # The reader's own sign-in subject for its worker rows, read once by `prepare` and once
    # by each `check` batch's plan; "" when the reader has none, so it owns no worker source.
    _own_subject: str | None = field(default=None, repr=False)

    @property
    def discovery_sources(self) -> dict[tuple[str, str], str]:
        """The request's fixed discovery scope, unaffected by conditional checks."""
        return {(mirror, source): original for mirror, source, original in self._bindings}

    @property
    def searched_sources(self) -> dict[tuple[str, str], str]:
        """The sources whose mirror the request reads: the discovery scope, and the
        sources whose copies it counts for a stale listing (`stale_sources`)."""
        return self.discovery_sources | self.stale_sources

    def serves(self, namespace: str, source: str) -> bool:
        """Whether the plan holds a current listing for the source registered on
        `namespace`: the namespace a caller names, never its mirror."""
        return any(
            held == source and original == namespace
            for (_mirror, held), original in self.sources.items()
        )

    def listing_current(self, namespace: str, source: str, *, at: datetime | None = None) -> bool:
        if (namespace, source) in self.document_bounds:
            return True  # each copy's own list is judged (`current_evidence`)
        return fresh(
            self.listing_starts.get((namespace, source)),
            at or now(),
            settings.knowledge_source_acl_stale_seconds,
        )

    def current(self, item: Admitted) -> bool:
        """Recheck retained time bounds without discarding independent permission arms."""
        return self.current_evidence(AccessEvidence.from_admitted(item))

    def current_evidence(self, item: AccessEvidence) -> bool:
        """Evaluate retained permission evidence against the latest shared reader view. A
        copy a worker uploaded is current while its own list was read within its source's
        bound."""
        at = now()
        if not self.listing_current(item.namespace, item.source_id, at=at):
            return False
        bound = self.document_bounds.get((item.namespace, item.source_id))
        if bound is not None and not access_list.fresh(item.access, bound_s=bound, now=at):
            return False
        return self._admits(item, at=at)

    def discoverable(self, item: Admitted) -> bool:
        """Whether search and listing may show `item`, a copy `check` admitted
        (`access_list.discoverable`): unless its source opts in, an org-wide or link-shared
        copy is shown only to a reader its list names by owner, email or group. A fetch by
        address does not ask, so it serves the copy to every reader the list admits."""
        return self._discoverable(AccessEvidence.from_admitted(item), at=now())

    def _discoverable(self, item: AccessEvidence, *, at: datetime | None) -> bool:
        """`discoverable` of a copy's evidence, counting the groups read within the bound
        at `at`, or every group read with `at` None, as `_admits` does."""
        key = (item.namespace, item.source_id)
        return access_list.discoverable(
            item.access,
            opted_in=key in self.opted_in,
            classified=key in self.classified,
            admits=lambda named: self._admits(replace(item, access=named), at=at),
        )

    def stale_counted(self, item: Admitted) -> bool:
        """Whether a copy `current` refuses is counted withheld for a stale list
        (`acl_stale`): its list admits the reader with no time bound, its listing and its
        group reads taken as current however old, and search and listing would show it
        (`discoverable`), so a count discloses no copy the reader cannot read and none
        that search leaves out."""
        evidence = AccessEvidence.from_admitted(item)
        return self._admits(evidence, at=None) and self._discoverable(evidence, at=None)

    def _admits(self, item: AccessEvidence, *, at: datetime | None) -> bool:
        """Whether `item`'s access list admits the reader, counting the groups read
        within the bound at `at`, or every group read with `at` None."""
        reader = self.reader
        return allows(
            item.access,
            subject=reader.subject if reader else "",
            canonical_owner=item.canonical_owner,
            emails=reader.emails if reader else frozenset(),
            domains=reader.domains if reader else frozenset(),
            groups=frozenset(
                name
                for name, read_at in item.groups
                if reader
                and item.reader_emails == reader.emails
                and (at is None or fresh(read_at, at, settings.knowledge_source_acl_stale_seconds))
            ),
        )

    async def check(
        self, candidates: list[dict[str, Any]], *, chunks: bool = False
    ) -> list[Admitted]:
        """Check a bounded batch; any candidate read failure invalidates the whole plan."""
        async with self._checking:
            # Serialize shared evidence so an older refresh cannot overwrite a newer check.
            if self.failed or self.unread or not self.sources or not candidates:
                return []
            set_query_tag("knowledge.mirror.check")
            try:
                # Decision statements: a wrong read admits a row to a reader.
                with sequential_reads(), private_work(), decision_reads():
                    return await self._check(candidates, chunks=chunks)
            except Exception:  # noqa: BLE001 — a failed candidate read must disclose no partial leg
                self.failed = True
                return []

    async def admits(self, sets: Sequence[AccessSet]) -> frozenset[AccessSet]:
        """The access sets whose list admits the plan's reader now: a set of a source the
        plan binds with a current listing, its list's owner as their canonical subject and
        its groups read fresh for the reader, judged as `current_evidence` judges a copy,
        and that search and listing would show the reader (`discoverable`), so no count
        moves with a copy they leave out. Every copy a set stands for carries its one list
        from its one source, so admission to the set, and its class, is each copy's. A
        failed read fails the whole plan and admits nothing, as one of `check` does."""
        async with self._checking:
            if self.failed or self.unread or not self.sources or not sets:
                return frozenset()
            set_query_tag("knowledge.mirror.check")
            try:
                # Decision statements: a wrong read admits a count to a reader.
                with sequential_reads(), private_work(), decision_reads():
                    await self._refresh_scope()
                    return await self._admitted_sets(sets)
            except Exception:  # noqa: BLE001 — a failed evidence read must disclose no partial answer
                self.failed = True
                return frozenset()

    async def _admitted_sets(self, sets: Sequence[AccessSet]) -> frozenset[AccessSet]:
        reader = self.reader
        bound = [s for s in dict.fromkeys(sets) if (s[0], s[1]) in self.sources]
        lists = {s: from_json(s[2]) for s in bound}
        wanted = sorted({(ns, sid, g) for (ns, sid, _), a in lists.items() for g in a.groups})
        groups = await self._fresh_groups(wanted, reader) if reader and reader.emails else {}
        owners: dict[str, str] = {}
        out: set[AccessSet] = set()
        for (ns, sid, raw), access in lists.items():
            evidence = AccessEvidence(
                ns,
                sid,
                access,
                await self._owner_subject(access, owners),
                tuple(groups.get((ns, sid), {}).items()),
                reader.emails if reader else frozenset(),
            )
            if self.current_evidence(evidence) and self._discoverable(evidence, at=now()):
                out.add((ns, sid, raw))
        return frozenset(out)

    def counting(self) -> AbstractContextManager[None]:
        """Around a read under the plan. A plan prepared to count what the request's
        per-item scope leaves out counts from the read's start (`per_item_scope.counting`).
        Any other plan marks nothing counted, and under a scope that serves no item, whose
        left-out copies it does not count, the answer names no count
        (`per_item_scope.note_uncounted`)."""
        if self.counts_left_out:
            return per_item_scope.counting()
        if per_item_scope.current().items is per_item_scope.Items.NONE:
            per_item_scope.note_uncounted()
        return nullcontext()

    async def count_stale(self, candidates: list[dict[str, Any]], *, chunks: bool = False) -> None:
        """Count as `acl_stale` the copies among a bounded batch, read from the mirrors of
        `stale_sources`, that `stale_counted` counts. None is served. A failed read
        invalidates the whole plan, as one of `check` does."""
        items = await self._counted(
            candidates, "stale_sources", "knowledge.mirror.count_stale", chunks=chunks
        )
        coverage_tally.add_withheld(
            "acl_stale", [_address(i) for i in items if self.stale_counted(i)]
        )

    async def count_left_out(
        self, candidates: list[dict[str, Any]], *, chunks: bool = False
    ) -> None:
        """Count as left out by the request's per-item scope the copies among a bounded
        batch, read from the mirrors of `left_out_sources`, that the reader's access admits
        now and that search would show (`current`, `discoverable`), so the count names no
        copy the reader could not read. None is served. A failed read invalidates the whole
        plan, as one of `check` does, and the answer names no count
        (`per_item_scope.note_uncounted`)."""
        items = await self._counted(
            candidates, "left_out_sources", "knowledge.mirror.count_left_out", chunks=chunks
        )
        if self.failed:
            per_item_scope.note_uncounted()
            return
        per_item_scope.note_left_out(
            _address(i) for i in items if self.current(i) and self.discoverable(i)
        )

    async def _counted(
        self,
        candidates: list[dict[str, Any]],
        held: Literal["stale_sources", "left_out_sources"],
        tag: str,
        *,
        chunks: bool,
    ) -> list[Admitted]:
        """The items among a bounded batch of candidates of the sources the plan's `held`
        mapping names once the scope is refreshed, for a count that serves none of them;
        none when the plan failed or holds no such source. A failed read fails the whole
        plan and counts nothing."""
        async with self._checking:
            if self.failed or self.unread or not getattr(self, held) or not candidates:
                return []
            set_query_tag(tag)
            try:
                # Decision statements: a wrong read discloses a copy in a count.
                with sequential_reads(), private_work(), decision_reads():
                    await self._refresh_scope()
                    # Read by name: the refresh replaces the mapping.
                    return await self._items(candidates, getattr(self, held), chunks=chunks)
            except Exception:  # noqa: BLE001 — a failed candidate read must disclose no partial count
                self.failed = True
                return []

    async def _refresh_scope(self) -> None:
        """Refresh conditional evidence without adding a discovery leg to this request:
        a source leaves the scope it was first read in, and never joins it."""
        initial = self.discovery_sources
        sources = await store.active_sources(
            self.org,
            sorted(
                {
                    *initial.values(),
                    *self.stale_sources.values(),
                    *self.left_out_sources.values(),
                }
            ),
            workers=_worker_copies(),
        )
        snapshot = ReadPlan(self.org, keeps_stale=self.keeps_stale)
        snapshot._auth = self._auth
        snapshot._scope_frozen = True
        snapshot._connected_pins = self._connected_pins
        snapshot._crawl_pins = self._crawl_pins
        snapshot._worker_pins = self._worker_pins
        snapshot._assigned_pins = self._assigned_pins
        await _prepare(snapshot, sources, self._reader_subject)
        self.sources = {
            key: original
            for key, original in snapshot.sources.items()
            if initial.get(key) == original
        }
        self.left_out_sources = {
            key: original
            for key, original in snapshot.sources.items()
            if self.left_out_sources.get(key) == original
        }
        held = self.sources.keys() | self.left_out_sources.keys()
        self.listing_starts = {
            key: started for key, started in snapshot.listing_starts.items() if key in held
        }
        self.document_bounds = {
            key: bound for key, bound in snapshot.document_bounds.items() if key in held
        }
        self.stale_sources = {
            key: original
            for key, original in snapshot.stale_sources.items()
            if self.stale_sources.get(key) == original
        }
        self.opted_in, self.classified = snapshot.opted_in, snapshot.classified
        self.reader = snapshot.reader

    async def _check(self, candidates: list[dict[str, Any]], *, chunks: bool) -> list[Admitted]:
        await self._refresh_scope()
        out = []
        for item in await self._items(candidates, self.sources, chunks=chunks):
            if self.current(item):
                out.append(item)
            elif self.keeps_stale and self.stale_counted(item):
                # Refused only for a group read's age, its listing's or its own list's.
                coverage_tally.add_withheld("acl_stale", [_address(item)])
        return out

    async def _items(
        self, candidates: list[dict[str, Any]], sources: dict[tuple[str, str], str], *, chunks: bool
    ) -> list[Admitted]:
        """The candidates of `sources` whose document still serves them, each with the
        evidence `current` and `stale_counted` judge: its access list, its owner, and the
        reader's groups that list names with when each was read."""
        if not sources:
            return []
        reader = self.reader
        pairs = sorted({(r["namespace"], r["source_uri"]) for r in candidates})
        heads = await store.heads(self.org, pairs) if pg.enabled() else {}
        rows = (
            [h.row for h in heads.values()]
            if pg.enabled()
            else await store.metadata(self.org, pairs)
        )
        docs = {
            (r["namespace"], r["source_uri"]): r
            for r in rows
            if r.get("org") == self.org and (r["namespace"], r["source_uri"]) in pairs
        }
        permissions = {p: from_json(r.get("access_json") or "") for p, r in docs.items()}
        groups = await self._groups(docs, permissions, reader, sources)
        out = []
        owners: dict[str, str] = {}
        for candidate in candidates:
            pair = (candidate["namespace"], candidate["source_uri"])
            doc = docs.get(pair)
            if doc is None or doc.get("superseded_at") is not None:
                continue
            sid = source_id(doc["source_uri"], doc["tags"])
            key = (doc["namespace"], sid)
            original = sources.get(key)
            if not original or (pg.enabled() and not _head_serves(heads[pair], candidate, chunks)):
                continue
            if chunks and not pg.enabled() and int(candidate["revision"]) != doc["revision"]:
                continue
            access = permissions[pair]
            out.append(
                Admitted(
                    original,
                    candidate,
                    doc,
                    access,
                    await self._owner_subject(access, owners),
                    tuple(groups.get(key, {}).items()),
                    reader.emails if reader else frozenset(),
                    heads[pair].serving if pg.enabled() else None,
                )
            )
        return out

    async def _owner_subject(self, access: AccessList, owners: dict[str, str]) -> str:
        """The canonical subject of the list's owner, read once per owner into `owners`;
        '' for a list with no owner or a plan with no reader."""
        if not access.owner or not self.reader:
            return ""
        if access.owner not in owners:
            owners[access.owner] = await canonical_subject(self.org, access.owner)
        return owners[access.owner]

    async def _groups(
        self,
        docs: dict[tuple[str, str], dict[str, Any]],
        permissions: dict[tuple[str, str], AccessList],
        reader: ReaderIdentity | None,
        sources: dict[tuple[str, str], str],
    ) -> dict[tuple[str, str], dict[str, datetime]]:
        if reader is None or not reader.emails:
            return {}
        wanted = [
            (ns, source_id(uri, docs[(ns, uri)]["tags"]), group)
            for (ns, uri), access in permissions.items()
            for group in access.groups
            if (ns, source_id(uri, docs[(ns, uri)]["tags"])) in sources
        ]
        return await self._fresh_groups(wanted, reader)

    async def _fresh_groups(
        self, wanted: list[tuple[str, str, str]], reader: ReaderIdentity
    ) -> dict[tuple[str, str], dict[str, datetime]]:
        """Of the `wanted` (mirror, source id, group) triples, the groups that hold one of the
        reader's emails, by (mirror, source id), each with when it was read: only a read
        within the bound, or under `keeps_stale` any read. A source assigned to a worker
        subject reads no membership (`document_bounds`), so its groups admit nobody."""
        wanted = [w for w in wanted if (w[0], w[1]) not in self.document_bounds]
        rows = await store.group_members(self.org, wanted) if wanted else []
        found: dict[tuple[str, str], dict[str, datetime]] = {}
        requested, at = set(wanted), now()
        # A group read past the bound is kept with its time under `keeps_stale`:
        # `current` leaves it out and `stale_counted` counts it.
        for row in rows:
            if member_evidence(row, requested, reader.emails, at, keep_stale=self.keeps_stale):
                key = (row["namespace"], row["source_id"])
                found.setdefault(key, {})[row["group"]] = row["read_at"]
        return found


def _address(item: Admitted) -> tuple[str, str]:
    """The copy's own address: its mirror and its source URI."""
    return item.candidate["namespace"], item.candidate["source_uri"]


def member_evidence(
    row: dict[str, Any],
    requested: set[tuple[str, str, str]],
    emails: frozenset[str],
    at: datetime,
    *,
    keep_stale: bool = False,
) -> bool:
    """Whether a `group_members` row proves a reader with `emails` is in its group: a
    (namespace, source_id, group) asked for, not deleted, read within
    `knowledge_source_acl_stale_seconds` of `at` (or at any time with `keep_stale`), and
    listing one of `emails`."""
    return (
        (row["namespace"], row["source_id"], row["group"]) in requested
        and not row["deleted"]
        and (keep_stale or fresh(row["read_at"], at, settings.knowledge_source_acl_stale_seconds))
        and not emails.isdisjoint(email.strip().lower() for email in row["members"])
    )


async def current_access_admits(
    org: str, copy_namespace: str, source_id: str, access: AccessList, *, reader: str
) -> bool:
    """Whether `reader` passes `access`, an item's list as its upstream reads it now, as a
    mirror read admits a copy: by the reader's verified identity, the list's canonical
    owner and the source's group evidence read within `knowledge_source_acl_stale_seconds`.
    An empty reader, or one with no verified identity, passes only a list open to anyone.
    An unread list or any failure to read the evidence answers False."""
    if access.unread:
        return False
    try:
        # Decision statements: a wrong read admits an item to a reader.
        with sequential_reads(), private_work(), decision_reads():
            identity = await resolve_reader(org, reader) if reader else None
            if identity is None:
                return allows(access, subject="")
            owner = await canonical_subject(org, access.owner) if access.owner else ""
            groups: frozenset[str] = frozenset()
            if access.groups and identity.emails:
                wanted = {(copy_namespace, source_id, group) for group in access.groups}
                at = now()
                groups = frozenset(
                    row["group"]
                    for row in await store.group_members(org, sorted(wanted))
                    if member_evidence(row, wanted, identity.emails, at)
                )
    except Exception:  # noqa: BLE001 — unreadable access evidence admits nobody
        return False
    return allows(
        access,
        subject=identity.subject,
        canonical_owner=owner,
        emails=identity.emails,
        domains=identity.domains,
        groups=groups,
    )


def _head_serves(head: store.ReadHead, candidate: dict[str, Any], chunks: bool) -> bool:
    state = head.serving
    if state.deleted or head.row.get("revision") != state.revision:
        return False
    if not chunks:
        return True
    return (
        state.chunks_revision is not None
        and state.chunks_version is not None
        and state.chunks_revision == state.revision
        and int(candidate["revision"]) == state.revision
        and int(candidate["doc_version"]) == state.chunks_version
    )


def opts_in(row: dict[str, Any]) -> bool:
    """Whether an `active_sources` row sets `discover_org_wide`: search and listing show
    its admitted copies whatever their class."""
    return bool(row.get("discover_org_wide"))


def classifies(row: dict[str, Any]) -> bool:
    """Whether an `active_sources` row's writer classes its lists, a source worker's: an
    `anyone` entry it stored with no class was shared by link."""
    return row.get("credential_mode") == "worker"


def _worker_copies() -> bool:
    """Whether worker rows join the mirror's registrations: only while copies are on."""
    return settings.knowledge_source_worker_copies_enabled


def admin_reads_listing(auth: AuthInfo | None, src: KnowledgeSource) -> bool:
    """Whether an administrator of `src`'s namespace may be shown what its mirror's listing
    says of it (docs/architecture/document-sources.md, exception 3): only on a deployment
    that requires sign-in and on a call that carries a principal, since with sign-in off
    the grant check passes any role, and never for a worker source. The caller checks the
    admin grant itself."""
    return settings.auth_actually_required() and auth is not None and not is_worker_source(src)


async def has_active_mirrored_sources(org: str, namespace: str) -> bool:
    """Read public registration presence after the caller authorizes the namespace."""
    return bool(await store.active_sources(org, [namespace], workers=_worker_copies()))


async def prepare(
    org: str, namespaces: list[str], *, keeps_stale: bool = False, counts_left_out: bool = False
) -> ReadPlan:
    """Read public registrations first, then bind one marked, fail-closed mirror plan.
    `keeps_stale` for a read that counts what it holds back (`ReadPlan.keeps_stale`),
    `counts_left_out` for one that counts what the request's per-item scope leaves out (a
    search, a pack's knowledge), which the plan's reads then mark (`ReadPlan.counting`).

    The plan follows the items of the request's per-item scope (`per_item_scope.current`).
    Under `Items.NONE` it serves no mirrored copy: it reads nothing, or, for a read that
    counts when the scope counts, binds the sources it would serve to `left_out_sources`
    without marking the request, which it serves nothing from. A failed read then binds
    none, and the answer names no count."""
    scope = per_item_scope.current()
    serves = scope.items is per_item_scope.Items.ADMITTED
    plan = ReadPlan(org, keeps_stale=keeps_stale and serves, counts_left_out=counts_left_out)
    auth = current_auth()
    plan._auth = auth
    if (
        not (serves or (counts_left_out and scope.counts))
        or auth is None
        or not settings.auth_actually_required()
        or any(is_reserved_name(ns) for ns in namespaces)
        or (is_answer_token(auth) and not (auth.session_protection and auth.answer_mirrors))
    ):
        return plan
    # The request's query tag stays: a tag set here would outlive this step and take the
    # request id off every later read of the request.
    try:
        with sequential_reads():
            for namespace in sorted(set(namespaces)):
                await check_authorized(auth, Role.VIEWER, org, namespace)
            sources = await store.active_sources(org, namespaces, workers=_worker_copies())
            if not sources:
                return plan
            if serves:
                if not request_work.mark_mirrored():
                    plan.failed = True  # an unbound direct helper cannot serve a mirror
                    return plan
                plan.marked = True
            with private_work():
                plan._reader_subject = reader_subject(auth)
                await _prepare(plan, sources, plan._reader_subject)
                plan.discovery_reader = plan.reader
                if not serves:
                    plan.left_out_sources, plan.sources = plan.sources, {}
                plan._bindings = tuple(
                    sorted(
                        (mirror, source, original)
                        for (mirror, source), original in plan.sources.items()
                    )
                )
    except Exception:  # noqa: BLE001 — unreadable unconditional evidence must fail closed uniformly
        if not serves:
            # Nothing was to be served, so the plan binds no source and no mirror goes
            # unread; the answer names no count of what the scope left out.
            per_item_scope.note_uncounted()
            return ReadPlan(org, counts_left_out=counts_left_out)
        degradations.partial("knowledge", "mirror_unread")
        plan.marked = plan.unread = True
        request_work.mark_mirrored()
    return plan


async def _eligible_sources(
    plan: ReadPlan,
    sources: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[tuple[str, str], str], dict[tuple[str, str], int]]:
    """The rows whose copies the plan may read, each crawl's generation, and the bound of
    each source assigned to a worker subject, all by (namespace, source id)."""
    from server.knowledge.app import crawl_authority
    from server.knowledge.store import sources as source_store

    eligible = []
    crawl_generations: dict[tuple[str, str], str] = {}
    bounds: dict[tuple[str, str], int] = {}
    for row in sources:
        key = row["namespace"], row["source_id"]
        mode = row.get("credential_mode", "shared")
        if mode == "shared":
            if (
                key not in plan._connected_pins
                and key not in plan._crawl_pins
                and key not in plan._worker_pins
                and key not in plan._assigned_pins
            ):
                eligible.append(row)
            continue
        if mode == "worker":
            # An assignment names its worker; a copied worker registration names none.
            if row.get("worker_subject"):
                if await _assigned_mirror_eligible(plan, row, bounds):
                    eligible.append(row)
            elif await _worker_copy_eligible(plan, row):
                eligible.append(row)
            continue
        if mode == "crawl":
            if plan._scope_frozen and key not in plan._crawl_pins:
                continue
            try:
                source = await source_store.latest_source(plan.org, row["namespace"], row["name"])
                if (
                    source is None
                    or source.source_id != row["source_id"]
                    or plan._auth is None
                    or current_auth() is not plan._auth
                ):
                    continue
                pinned = plan._crawl_pins.get(key)
                if pinned is not None and (
                    crawl_authority.scope(source) != crawl_authority.scope(pinned)
                    or source.approval_enc != pinned.approval_enc
                    or source.registrant_subject != pinned.registrant_subject
                    or source.secret_enc != pinned.secret_enc
                ):
                    continue
                await check_authorized(plan._auth, Role.VIEWER, plan.org, row["namespace"])
                await crawl_authority.validate_indexed(source)
                crawl_generations[key] = source.crawl_generation
                eligible.append(row)
                if not plan._scope_frozen:
                    plan._crawl_pins[key] = copy.deepcopy(source)
            except Exception:  # noqa: BLE001 — unverifiable crawl authority admits no mirror leg
                continue
            continue
        if mode == "connected" and await _connected_eligible(plan, row):
            eligible.append(row)
    return eligible, crawl_generations, bounds


async def _connected_eligible(plan: ReadPlan, row: dict[str, Any]) -> bool:
    """A connected source admits its mirror copies while its connection, owner, kind,
    items and config are those this request first read, and its index is valid for the
    caller."""
    from server.knowledge.app.connected_accounts import validate_indexed
    from server.knowledge.store import sources as source_store

    key = row["namespace"], row["source_id"]
    if plan._scope_frozen and key not in plan._connected_pins:
        return False
    try:
        source = await source_store.latest_source(plan.org, row["namespace"], row["name"])
        if source is None or source.source_id != row["source_id"]:
            return False
        pinned = plan._connected_pins.get(key)
        if pinned is not None and (
            source.connection_id != pinned.connection_id
            or source.owner_subject != pinned.owner_subject
            or source.kind != pinned.kind
            or source.items != pinned.items
            or source.config != pinned.config
        ):
            return False
        await validate_indexed(source, plan._auth)
        if not plan._scope_frozen:
            plan._connected_pins[key] = copy.deepcopy(source)
        return True
    except Exception:  # noqa: BLE001 — one unverifiable connection admits no private leg
        return False


async def _assigned_mirror_eligible(
    plan: ReadPlan, row: dict[str, Any], bounds: dict[tuple[str, str], int]
) -> bool:
    """A source assigned to a worker subject admits its mirror copies while the
    registration this request first read is still the latest, mirrored and decodes, and
    the caller reads its namespace. Its bound goes to `bounds`."""
    from server.knowledge.store import sources as source_store

    key = row["namespace"], row["source_id"]
    if plan._scope_frozen and key not in plan._assigned_pins:
        return False
    try:
        auth = plan._auth
        if auth is None or current_auth() is not auth:
            return False
        source = await source_store.latest_source(plan.org, row["namespace"], row["name"])
        if (
            source is None
            or source.source_id != row["source_id"]
            or source.access != MIRRORED_ACCESS
        ):
            return False
        config, _items = decode_assigned_source(source)
        pinned = plan._assigned_pins.get(key)
        if pinned is not None and pinned.version != source.version:
            return False
        await check_authorized(auth, Role.VIEWER, plan.org, row["namespace"])
        bounds[key] = assigned_bound_s(config)
        if not plan._scope_frozen:
            plan._assigned_pins[key] = copy.deepcopy(source)
        return True
    except Exception:  # noqa: BLE001 — an unverifiable assignment admits no mirror leg
        return False


async def _reader_own_subject(plan: ReadPlan, auth: AuthInfo) -> str:
    """The reader's own sign-in subject in the plan's org, read once for this plan."""
    from server.knowledge.app import connected_accounts

    if plan._own_subject is None:
        try:
            owner_org, subject = await connected_accounts.own_subject(auth)
        except Exception:  # noqa: BLE001 — a reader without standing owns no worker source
            owner_org, subject = "", ""
        plan._own_subject = subject if owner_org == plan.org else ""
    return plan._own_subject


async def _worker_copy_eligible(plan: ReadPlan, row: dict[str, Any]) -> bool:
    """A worker row's copies are read only by their owner, while the registration this
    request first read stays the latest, keeps copies, and its approval and the owner's
    worker account are current."""
    from server.knowledge.app import source_sync_worker
    from server.knowledge.app.mcp_worker_runtime import current_directory
    from server.knowledge.domain.mcp_worker_source import worker_copied
    from server.knowledge.store import sources as source_store

    key = row["namespace"], row["source_id"]
    if plan._scope_frozen and key not in plan._worker_pins:
        return False
    try:
        auth, directory = plan._auth, current_directory()
        if auth is None or current_auth() is not auth or directory is None:
            return False
        # A row the reader does not own costs no registry read.
        subject = await _reader_own_subject(plan, auth)
        if not subject or row.get("owner_subject") != subject:
            return False
        source = await source_store.latest_source(plan.org, row["namespace"], row["name"])
        if source is None or source.source_id != row["source_id"] or not worker_copied(source):
            return False
        pinned = plan._worker_pins.get(key)
        if pinned is not None and (
            source.connection_id != pinned.connection_id
            or source.owner_subject != pinned.owner_subject
            or source.worker_history != pinned.worker_history
        ):
            return False
        await check_authorized(auth, Role.VIEWER, plan.org, row["namespace"])
        # The pre-filter read the listed row; the registration read since must name the
        # same owner, so a listed row that disagrees with it admits nothing.
        if (plan.org, subject) != (source.org, source.owner_subject):
            return False
        if not await source_sync_worker.account_current(source, directory):
            return False
        if current_auth() is not auth:
            return False
        if not plan._scope_frozen:
            plan._worker_pins[key] = copy.deepcopy(source)
        return True
    except Exception:  # noqa: BLE001 — unverifiable worker authority admits no mirror leg
        return False


async def _prepare(plan: ReadPlan, sources: list[dict[str, Any]], subject: str) -> None:
    sources, crawl_generations, bounds = await _eligible_sources(plan, sources)
    names = sorted({s["namespace"] for s in sources})
    mirrors = await mirrors_repo.mirrors_of(plan.org, names, live_only=True)
    by_original: dict[str, list[str]] = {}
    for mirror, original in mirrors.items():
        if is_mirror_name(mirror):
            by_original.setdefault(original, []).append(mirror)
    rows_of = {
        (by_original[s["namespace"]][0], s["source_id"]): s
        for s in sources
        if len(by_original.get(s["namespace"], [])) == 1
    }
    pairs = {pair: s["namespace"] for pair, s in rows_of.items()}
    plan.opted_in = frozenset(pair for pair, s in rows_of.items() if opts_in(s))
    plan.classified = frozenset(pair for pair, s in rows_of.items() if classifies(s))
    # An assigned source's copies carry their own list's time: no listing is read.
    assigned = {pair for pair, original in pairs.items() if (original, pair[1]) in bounds}
    rows = await store.listings(plan.org, [pair for pair in pairs if pair not in assigned])
    plan.reader = await resolve_reader(plan.org, subject) if subject else None

    def admits_listing(r: dict[str, Any]) -> bool:
        # A listing of a paired source; a crawl's must be of its current generation.
        key = (r["namespace"], r["source_id"])
        if key not in pairs:
            return False
        generation = crawl_generations.get((pairs[key], r["source_id"]))
        return generation is None or r.get("crawl_generation") == generation

    listed = {(r["namespace"], r["source_id"]): r["started_at"] for r in rows if admits_listing(r)}
    at = now()
    plan.listing_starts = {
        key: started
        for key, started in listed.items()
        if fresh(started, at, settings.knowledge_source_acl_stale_seconds)
    }
    plan.document_bounds = {pair: bounds[(pairs[pair], pair[1])] for pair in assigned}
    plan.sources = {key: pairs[key] for key in (*plan.listing_starts, *plan.document_bounds)}
    if plan.keeps_stale:
        plan.stale_sources = {key: pairs[key] for key in listed.keys() - plan.listing_starts.keys()}
