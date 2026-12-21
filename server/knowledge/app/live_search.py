"""Request-owned native search over the asker's connected registrations.

Each source searched is one live leg run by the broker (`server.live.app.broker`): the
legs start together, each under its own deadline, breaker and in-flight share, and each
reports its own outcome, so one slow or failing source cuts only its own hits. The hits
are renewed per source before the reply, and a source whose renewal fails loses only
its own.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Literal, overload

from server.auth.answer_tokens import is_answer_token
from server.auth.context import current_auth
from server.auth.gateway import personal_namespace
from server.auth.session_protection import protected_for
from server.clients._checked_access import CheckedAccess
from server.core import request_tail, request_work
from server.core.background import bounded_gather, gather_or_cancel, retrieve_task
from server.core.ch import set_query_tag
from server.core.diagnostics import private_work
from server.core.errors import BackendUnavailableError, ValidationError
from server.core.read_envelope import SERVED_STATES, LegState
from server.knowledge.app import (
    connected_accounts,
    live_provider_search,
    session_admission,
    source_draw,
)
from server.knowledge.domain.sources import MIRRORED_ACCESS, is_worker_source
from server.knowledge.store import sources as source_store
from server.live.app import broker
from server.live.domain import outcomes as leg_outcomes
from server.live.domain.model import (
    EngineAnswer,
    Leg,
    LegContext,
    LegFailure,
    LegResult,
    LiveItem,
    Registration,
    Runner,
)
from server.observability import degradations
from server.settings import settings

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo
    from server.knowledge.domain.sources import KnowledgeSource


# Why a refused gate searched none of a request's named sources; '' when none refused.
Refusal = Literal["", "not_declared", "not_served"]


@dataclass(frozen=True, repr=False)
class Contribution:
    authority: connected_accounts.SourceAuthority
    hits: tuple[live_provider_search.LiveProviderHit, ...]
    # The `(namespace, name)` the request named the source by; None when it named none.
    named: tuple[str, str] | None = None
    # The live leg that searched the source.
    leg_id: str = ""
    # Whom the leg drew its upstream budget as, which the renewal of its hits draws as.
    principal: str = field(kw_only=True)


@dataclass(frozen=True)
class Outcome:
    """What happened to one source a request named, under the names it wrote."""

    namespace: str
    name: str
    status: str
    hits: int = 0
    reason: str = ""


# Hits of one contribution renewed at once.
# not a setting: bounds one source's renewal calls, alike on every deployment
_REVALIDATE_CONCURRENCY = 4


@dataclass(repr=False)
class LiveResult:
    contributions: tuple[Contribution, ...]
    deadline: float
    # One per named source, in the request's order; None when the request named none.
    outcomes: tuple[Outcome, ...] | None = None
    reason: Refusal = ""
    # One per source the search reached for, in its order: what its live leg did.
    legs: tuple[LegResult, ...] = ()
    _checked: bool = False

    @property
    def hits(self) -> tuple[live_provider_search.LiveProviderHit, ...]:
        return tuple(hit for part in self.contributions for hit in part.hits)

    async def _renew(self, part: Contribution) -> bool:
        """True when the account still stands and every hit of `part` is still in its
        source; False when the provider says one is not. The first renewal to raise
        cancels the others. Its calls draw on the budget its leg drew on."""
        source = part.authority.source
        credential_id, upstream = source_draw.key_parts(source)

        async def verify(access: CheckedAccess) -> bool:
            with broker.budget_scope(
                _registration(source),
                principal=part.principal,
                deadline=self.deadline,
                credential_id=credential_id,
                upstream=upstream,
                declared=source_draw.declared_of(source),
            ):
                renewed = await bounded_gather(
                    _REVALIDATE_CONCURRENCY,
                    (
                        live_provider_search.revalidate(source, access, hit, deadline=self.deadline)
                        for hit in part.hits
                    ),
                )
            return all(renewed)

        # A wait on the provider extends the request's latency budget, as the leg's does,
        # so a slow renewal is dropped alone rather than cutting the search's section.
        with request_work.provider_wait():
            return await part.authority.run(verify)

    async def check(self) -> None:
        """Renew every contribution at once, for half the time left: the reply's own
        recheck and delivery keep the rest, since a hit is served only before the
        deadline (`fresh`). One that answers False, raises or is not renewed in time is
        dropped alone, with its leg and its named outcome; the others keep their hits."""
        self._checked = False
        with private_work():
            tasks = {asyncio.create_task(self._renew(part)): part for part in self.contributions}
            done: set[asyncio.Task[bool]] = set()
            try:
                if tasks:
                    now = time.monotonic()
                    done, _ = await asyncio.wait(tasks, timeout=max(0.0, (self.deadline - now) / 2))
            finally:
                # A renewal past its time, or one the caller's cancellation left running.
                for task in tasks:
                    task.cancel()
                    task.add_done_callback(retrieve_task)
            kept: list[Contribution] = []
            lost: dict[str, tuple[LegState, str | None]] = {}
            for task, part in tasks.items():
                if task not in done:
                    lost[part.leg_id] = ("cut_off", "deadline")
                elif task.exception() is None and task.result():
                    kept.append(part)
                else:
                    lost[part.leg_id] = ("unavailable", None)
            if lost:
                degradations.partial("knowledge", "live_results_dropped")
                self._lose(tasks.values(), lost)
            self.contributions = tuple(kept)
            self._checked = True

    def _lose(
        self, parts: Iterable[Contribution], lost: dict[str, tuple[LegState, str | None]]
    ) -> None:
        """Mark the legs of the contributions `lost` names, and their named outcomes."""
        self.legs = tuple(_unserved(r, *lost[r.id]) if r.id in lost else r for r in self.legs)
        words = {
            part.named: leg_outcomes.knowledge_outcome(*lost[part.leg_id])
            for part in parts
            if part.leg_id in lost and part.named is not None
        }
        if self.outcomes is not None and words:
            self.outcomes = tuple(
                _lost_outcome(o, *words[(o.namespace, o.name)])
                if (o.namespace, o.name) in words
                else o
                for o in self.outcomes
            )

    async def recheck(self) -> None:
        """The publication tail's renewal of the kept contributions, all at once: the
        reply already holds their hits, so any failure raises, and cancels the others."""
        renewed = await gather_or_cancel(*(self._renew(part) for part in self.contributions))
        if not all(renewed):
            raise RuntimeError("Live search unavailable")

    def fresh(self) -> bool:
        return self._checked and time.monotonic() < self.deadline

    def drop(self, *, late: bool) -> None:
        """Serve no hit. `late` (the deadline passed): every source that answered or was
        left unasked reads `cut_off` with `time`, and every leg that served `cut_off`.
        Otherwise every source that answered reads `unavailable`, as does every leg that
        served. Any other outcome keeps its word."""
        self.contributions = ()
        state: LegState = "cut_off" if late else "unavailable"
        self.legs = tuple(
            _unserved(r, state, "deadline" if late else None) if r.state in SERVED_STATES else r
            for r in self.legs
        )
        if self.outcomes is None:
            return
        self.outcomes = tuple(
            Outcome(o.namespace, o.name, "cut_off", reason="time")
            if late and o.status in ("searched", "cut_off")
            else Outcome(o.namespace, o.name, "unavailable")
            if not late and o.status == "searched"
            else o
            for o in self.outcomes
        )


def _lost_outcome(outcome: Outcome, status: str, reason: str) -> Outcome:
    return Outcome(outcome.namespace, outcome.name, status, reason=reason)


def _unserved(leg: LegResult, state: LegState, reason: str | None) -> LegResult:
    """`leg` with none of its hits served."""
    return replace(leg, state=state, reason=reason, rows=0, bytes=0, items=(), locators=())


def _hit_bytes(hits: Sequence[live_provider_search.LiveProviderHit]) -> int:
    """The bytes a leg counts for `hits`: their titles and texts."""
    return sum(len(hit.title) + len(hit.content) for hit in hits)


@dataclass
class _Named:
    """The sources a request named and the outcomes settled so far, by position."""

    names: Sequence[tuple[str, str]]
    settled: dict[int, Outcome] = field(default_factory=dict)

    def settle(self, at: int, status: str, *, hits: int = 0, reason: str = "") -> None:
        namespace, name = self.names[at]
        self.settled[at] = Outcome(namespace, name, status, hits, reason)

    def outcomes(self, rest: str, reason: str = "") -> tuple[Outcome, ...]:
        """Every name's outcome in the request's order, an unsettled one as `rest`."""
        return tuple(
            self.settled.get(at) or Outcome(namespace, name, rest, reason=reason)
            for at, (namespace, name) in enumerate(self.names)
        )


def _expired(deadline: float) -> bool:
    return time.monotonic() >= deadline


def _refusal(auth: AuthInfo | None, org: str, query: str) -> Refusal:
    """Why this request gets no live search: `not_served` when the deployment, the token
    or the request cannot carry one, `not_declared` when only the client's session
    protection declaration is missing, '' when nothing refuses."""
    if (
        auth is None
        or auth.org != org
        or not settings.auth_actually_required()
        or not settings.knowledge_mirrored_sources_enabled
        or (is_answer_token(auth) and not auth.answer_mirrors)
        or not request_tail.required_active()
        or len(query) > 1000
    ):
        return "not_served"
    if protected_for(auth):
        return ""
    # A request with no bag to mark is not served, declared or not.
    return "not_declared" if request_work.bound() else "not_served"


def _skip(source: KnowledgeSource, subject: str) -> str:
    """Why the caller's live search leaves `source` out; '' for one it searches."""
    if not source.active or source.credential_mode != "connected":
        return "inactive"
    if source.owner_subject != subject:
        return "owner"
    if source.access != MIRRORED_ACCESS or not (
        source.kind in ("gdrive", "notion")
        or (source.kind == "linear" and live_provider_search.linear_projects(source))
    ):
        return "kind"
    return ""


def _registration(source: KnowledgeSource) -> Registration:
    return Registration(
        org=source.org,
        namespace=source.namespace,
        source_name=source.name,
        source_id=source.source_id,
        engine="native",
        credential_mode="connected",
        generation=source.version,
        owner=source.owner_subject,
    )


def _leg_id(source: KnowledgeSource) -> str:
    return f"live:{source.namespace}/{source.name}"


def _item(source: KnowledgeSource, hit: live_provider_search.LiveProviderHit) -> LiveItem:
    return LiveItem(
        id=hit.id,
        title=hit.title,
        url=hit.url,
        kind=source.kind,
        content=hit.content,
        locator=f"{source.namespace}/{source.name}/{hit.id}",
    )


@dataclass(frozen=True)
class _Ask:
    """One source to search: at most `top_k` hits, under the names the request gave it."""

    source: KnowledgeSource
    top_k: int
    named: tuple[str, str] | None = None

    @property
    def leg_id(self) -> str:
        return _leg_id(self.source)


def _connected_runner(
    org: str, ask: _Ask, deadline: float, parts: dict[str, Contribution]
) -> Runner:
    """The runner of `ask`'s leg: the source's native answer through the asker's own
    account, kept in `parts` for the renewal before the reply. The account is resolved
    until the search's `deadline`, which its renewal shares; the native call stops at
    the leg's and draws on the budget scope the broker opened for the leg."""
    source = ask.source

    async def run(leg: Leg, ctx: LegContext) -> EngineAnswer:
        try:
            authority = await connected_accounts.resolve(
                org,
                source.namespace,
                source.name,
                deadline=deadline,
                expected_source_id=source.source_id,
            )
        except ValidationError:  # the account or its standing, not the provider
            raise LegFailure("unavailable", None, breaker=False) from None
        if authority.source != source:
            # A changed registration cannot widen the discovered corpus.
            raise LegFailure("unavailable", None, breaker=False)

        async def native(access: CheckedAccess) -> live_provider_search.ProviderPage:
            return await live_provider_search.search(
                authority.source,
                access,
                leg.query or "",
                top_k=ask.top_k,
                deadline=ctx.deadline,
            )

        try:
            page = await authority.run(native)
        except ValidationError:  # the account's standing changed during the search
            raise LegFailure("unavailable", None, breaker=False) from None
        hits = tuple(page.hits[: ask.top_k])
        parts[leg.id] = Contribution(authority, hits, ask.named, leg.id, principal=ctx.principal)
        return EngineAnswer(
            items=tuple(_item(source, hit) for hit in hits),
            bytes=_hit_bytes(hits),
            unplaceable=page.unplaceable,
        )

    return run


def _leg(ask: _Ask, query: str, runner: Runner) -> Leg:
    """`ask`'s leg, which draws on the budget its source's sync turns draw on, at the rate
    its admin declared."""
    credential_id, upstream = source_draw.key_parts(ask.source)
    return Leg(
        id=ask.leg_id,
        registration=_registration(ask.source),
        kind="search",
        runner=runner,
        query=query,
        named=ask.named is not None,
        credential_id=credential_id,
        upstream=upstream,
        declared=source_draw.declared_of(ask.source),
    )


async def _run_legs(
    org: str,
    auth: AuthInfo,
    query: str,
    asked: Sequence[_Ask],
    deadline: float,
    *,
    limit: int | None = None,
) -> tuple[list[LegResult], dict[str, Contribution]]:
    """One live leg per source in `asked`, all at once, but for the sources past the
    first `limit`, which are not asked and read `skipped` with `source_limit`. The legs
    stop halfway to `deadline`, which leaves the rest of it to renew their hits."""
    parts: dict[str, Contribution] = {}
    legs = [_leg(ask, query, _connected_runner(org, ask, deadline, parts)) for ask in asked]
    limit = len(legs) if limit is None else limit
    search_deadline = (time.monotonic() + deadline) / 2
    results = await broker.run(legs[:limit], search_deadline, broker.request_reach(auth))
    if any(_dropped(r) for r in results):
        degradations.partial("knowledge", "live_results_dropped")
    results.extend(broker.not_run(leg, "skipped", "source_limit") for leg in legs[limit:])
    return results, parts


def _dropped(leg: LegResult) -> bool:
    """A leg that reached for its source and served nothing from it."""
    return leg.state in ("cut_off", "rate_limited", "unavailable") or (
        leg.state == "skipped" and leg.reason == "budget"
    )


def _fill(
    results: Sequence[LegResult], parts: dict[str, Contribution], budget: int, *, named: bool
) -> tuple[list[Contribution], list[LegResult]]:
    """The hits served, `budget` at most, taken leg by leg in order, and each leg as
    served: it keeps its state with the hits served and their bytes, none when earlier
    legs filled the budget. A named source whose hits were all displaced reads `cut_off`
    with `hits`; an unnamed one was searched as asked, since its quota only shares out
    the budget."""
    kept: list[Contribution] = []
    legs: list[LegResult] = []
    left = budget
    for r in results:
        part = parts.get(r.id)
        if r.state in SERVED_STATES and part is not None and part.hits:
            take = part.hits[:left]
            left -= len(take)
            if take:
                kept.append(replace(part, hits=take))
            if take or not named:
                n = len(take)
                r = replace(
                    r, rows=n, bytes=_hit_bytes(take), items=r.items[:n], locators=r.locators[:n]
                )
            else:
                r = _unserved(r, "cut_off", "hits")
        legs.append(r)
    return kept, legs


async def search(
    org: str,
    namespaces: list[str],
    query: str,
    *,
    top_k: int,
    selection: Sequence[tuple[str, str]] | None = None,
    deadline_s: float | None = None,
) -> LiveResult | None:
    """The asker's connected sources in `namespaces`, each searched natively as its own
    live leg, all at once, within `deadline_s` (default
    `knowledge_live_search_timeout_s`). No error detail of an account or a provider is
    exposed.

    A refused request answers a result with no hits that names the refusal (`reason`),
    which is not published. With no `selection` the answer is None when the caller has
    no connected source there to search; otherwise it holds the hits of the legs that
    answered and every leg's outcome (`legs`): one leg's failure or deadline cuts only
    its own hits. The sources past `knowledge_live_search_max_sources` read `skipped`
    with `source_limit` and are not asked. A failure to list the sources raises
    `BackendUnavailableError`, or `TimeoutError` at the deadline. With a `selection` of
    `(namespace, name)` the sources searched are the ones it names, in its order, and
    the answer is never None: it carries one outcome per name."""
    auth = current_auth()
    refusal = _refusal(auth, org, query)
    if not refusal and not request_work.mark_mirrored():
        refusal = "not_served"
    window = settings.knowledge_live_search_timeout_s if deadline_s is None else deadline_s
    deadline = time.monotonic() + window
    if selection is not None:
        named = _Named(selection)
        if refusal or auth is None:  # narrows `auth`: `_refusal` refuses None
            return LiveResult((), deadline, named.outcomes("unavailable"), refusal)
        set_query_tag("knowledge.search.live")
        with private_work():
            return await _search_named(auth, org, namespaces, query, top_k, named, deadline)
    if refusal or auth is None:  # narrows `auth`: `_refusal` refuses None
        return LiveResult((), deadline, reason=refusal)
    set_query_tag("search.query.live")
    with private_work():
        try:
            async with asyncio.timeout_at(deadline):
                actual_org, subject = await connected_accounts.own_subject(auth)
                if actual_org != org:
                    return None
                sources = await source_store.connected_sources(org, subject)
                selected = [
                    source
                    for source in sources
                    if source.namespace in namespaces and not _skip(source, subject)
                ]
                if not selected:
                    return None
                # Real opt-in work activates the same durable protection as mirrored sources.
                await session_admission.require(auth)
        except TimeoutError:
            raise TimeoutError from None  # its own deadline, without a provider's text
        except Exception:  # noqa: BLE001 — optional private search never exposes account/provider detail
            raise BackendUnavailableError("the live sources could not be searched") from None
        limit = settings.knowledge_live_search_max_sources
        budget = min(top_k, settings.knowledge_live_search_max_hits)
        quota = math.ceil(budget / min(len(selected), limit))
        asked = [_Ask(source, quota) for source in selected]
        results, parts = await _run_legs(org, auth, query, asked, deadline, limit=limit)
        if any(r.state == "rate_limited" for r in results):
            # No outcome names a source here: the note says a rate limit cut the hits.
            degradations.partial("knowledge", "live_rate_limited")
        contributions, legs = _fill(results, parts, budget, named=False)
        return LiveResult(tuple(contributions), deadline, legs=tuple(legs))


async def _own_sources(auth: AuthInfo, org: str) -> tuple[str, list[KnowledgeSource]] | None:
    """The caller's canonical subject and connected registrations, once the session is
    admitted; None for a subject of another org."""
    actual_org, subject = await connected_accounts.own_subject(auth)
    if actual_org != org:
        return None
    sources = await source_store.connected_sources(org, subject)
    # Real opt-in work activates the same durable protection as mirrored sources.
    await session_admission.require(auth)
    return subject, sources


async def _search_named(
    auth: AuthInfo,
    org: str,
    namespaces: list[str],
    query: str,
    top_k: int,
    named: _Named,
    deadline: float,
) -> LiveResult:
    """The named sources' answers under one hit budget, each source its own live leg,
    all at once. Hits fill the budget in the request's order; a source whose leg failed
    or missed its deadline reads so alone."""
    try:
        async with asyncio.timeout_at(deadline):
            try:
                own = await _own_sources(auth, org)
            except Exception:  # noqa: BLE001 — a failed shared read exposes no account detail
                if _expired(deadline):
                    raise TimeoutError from None
                degradations.partial("knowledge", "live_results_dropped")
                own = None
            if own is None:
                return LiveResult((), deadline, named.outcomes("unavailable"))
            positions = await _classify(named, auth, namespaces, own, deadline)
    except TimeoutError:
        degradations.partial("knowledge", "live_results_dropped")
        return LiveResult((), deadline, named.outcomes("cut_off", "time"))
    budget = min(top_k, settings.knowledge_live_search_max_hits)
    asked = [_Ask(source, budget, named.names[at]) for at, source in positions]
    results, parts = await _run_legs(org, auth, query, asked, deadline)
    contributions, legs = _fill(results, parts, budget, named=True)
    for (at, _), leg in zip(positions, legs, strict=True):
        status, reason = leg_outcomes.knowledge_outcome(leg.state, leg.reason)
        named.settle(at, status, hits=leg.rows if status == "searched" else 0, reason=reason)
    return LiveResult(
        tuple(contributions), deadline, named.outcomes("unavailable"), legs=tuple(legs)
    )


async def _classify(
    named: _Named,
    auth: AuthInfo,
    namespaces: list[str],
    own: tuple[str, list[KnowledgeSource]],
    deadline: float,
) -> list[tuple[int, KnowledgeSource]]:
    """Settle every name the caller's search leaves out, before any provider is asked,
    and return the rest with their positions, in the request's order. A name in a
    namespace the request does not read is `not_found`, as a name no source has. The
    names that are not among the caller's connected registrations are looked up in one
    read, however many a source filter selected."""
    subject, sources = own
    mine = {(source.namespace, source.name): source for source in sources}
    asked: list[tuple[int, KnowledgeSource]] = []
    unlisted: list[tuple[int, tuple[str, str]]] = []
    for at, (written, name) in enumerate(named.names):
        try:
            namespace = personal_namespace(auth, auth.org, written)
        except ValueError:
            namespace = ""  # a name no request reads
        if namespace not in namespaces:
            named.settle(at, "not_found")
            continue
        source = mine.get((namespace, name))
        if source is None:
            unlisted.append((at, (namespace, name)))
            continue
        reason = _skip(source, subject)
        if not reason and len(asked) >= settings.knowledge_live_search_max_sources:
            reason = "limit"
        if reason:
            named.settle(at, "skipped", reason=reason)
        else:
            asked.append((at, source))
    outcomes = await _unlisted(auth.org, [key for _, key in unlisted], subject, deadline)
    for (at, _), (status, reason) in zip(unlisted, outcomes, strict=True):
        named.settle(at, status, reason=reason)
    return asked


async def _unlisted(
    org: str, names: list[tuple[str, str]], subject: str, deadline: float
) -> list[tuple[str, str]]:
    """The status and reason of each `(namespace, name)` of `names`, none among the
    caller's connected registrations and each in a namespace the request reads, from one
    read of the active sources of their namespaces: no active source is `not_found`,
    another person's connection is skipped with `owner`, any other source with `kind`."""
    if not names:
        return []
    try:
        active = await source_store.active_sources_in(org, sorted({ns for ns, _ in names}))
    except Exception:  # noqa: BLE001 — a failed registry read exposes no detail and stops none of the caller's own sources
        if _expired(deadline):
            raise TimeoutError from None
        degradations.partial("knowledge", "live_results_dropped")
        return [("unavailable", "")] * len(names)
    found = {(source.namespace, source.name): source for source in active}
    return [_unlisted_outcome(found.get(key), subject) for key in names]


def _unlisted_outcome(source: KnowledgeSource | None, subject: str) -> tuple[str, str]:
    if source is None:
        return "not_found", ""
    if is_worker_source(source) or source.credential_mode != "connected":
        return "skipped", "kind"
    if source.owner_subject != subject:
        return "skipped", "owner"
    return "unavailable", ""  # the caller's own, registered after the registry was read


@overload
async def publish(result: LiveResult) -> LiveResult: ...
@overload
async def publish(result: None) -> None: ...
async def publish(result: LiveResult | None) -> LiveResult | None:
    """Only selected, current contributions retain a final-response obligation. A result
    with no hits is returned as it is. Each contribution is renewed on its own: one that
    cannot be confirmed is dropped with its leg, and the others are served. When the
    renewed hits cannot be kept to the reply, none is served (`drop`)."""
    if result is None or not result.contributions:
        return result
    with private_work():
        try:
            await result.check()
            kept = not result.contributions or (
                result.fresh()
                and request_tail.retain_publication(result, result.recheck, result.fresh)
            )
        except Exception:  # noqa: BLE001 — expired or revoked live results leave indexed search intact
            degradations.partial("knowledge", "live_results_dropped")
            kept = False
        if not kept:
            result.drop(late=_expired(result.deadline))
        return result
