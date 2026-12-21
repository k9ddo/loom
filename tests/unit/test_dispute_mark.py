"""A definition memory.search serves says whether another live definition of its
namespace holds one of its names with different text, and carries those claims."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import pytest

from server.core import ch as core_ch
from server.core.hashing import served_content_sha256
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory import store as memory_repo
from server.memory.api.models_brief import MemoryBriefInput, MemoryBriefOutput
from server.memory.api.models_context import ContextPackInput, ContextPackOutput
from server.memory.api.models_search import MemorySearchInput, _MemorySearchHit
from server.memory.app import definition_disputes as disputes
from server.memory.app import read_receipts, search_pages
from server.memory.app.context_pack import _PackState, _render_checked_pack
from server.memory.app.search import dispute_mark, guidance
from server.memory.domain.read_receipts import MEMORY, Item, Notes
from server.memory.domain.search_types import SHARED_AGENT
from server.memory.domain.use_guidance import guidance_for_row, with_dispute
from server.memory.store import MemoryRow
from server.observability import degradations
from server.settings import settings
from tests.unit.test_definition_disputes import (
    HEAD_COLUMNS,
    NINETY,
    NOW,
    THIRTY,
    _head,
    _located,
    named,
)

_INPUT = MemorySearchInput(org="o", namespace="n", query="active user")
_DIGEST = "a" * 64
A, B = "definition/a", "definition/b"


@pytest.fixture
def namespace(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A namespace's namespace-wide heads by key. `order` names each statement the mark
    ran and `limits` the execution limit each ran under; `located` replaces the rows the
    locate's two statements answer (`located`, the heads on key columns, and `names`,
    their names), `names` has no row for a key in `unnamed`, and `allowlist` holds the
    live allowed pairs. `hold` and `hold_names` are events the two wait on. A hit's
    guidance head is the same head. No names are kept from another test."""
    state: dict[str, Any] = {"heads": {}, "located": None, "order": [], "limits": []}
    state.update(allowlist=[], asked=[], hold=None, hold_names=None, unnamed=set())

    def ran(name: str) -> None:
        state["order"].append(name)
        state["limits"].append(core_ch.statement_timeout_var.get())

    def rows() -> list[dict[str, Any]]:
        found = state["located"]
        if found is None:
            found = [_located(h) for h in state["heads"].values() if h.status == "active"]
        return sorted(found, key=lambda r: r["memory_key"])

    async def located(org: str, ns: str, *, scope: Any, limit: int) -> list[dict[str, Any]]:
        assert (org, ns, scope) == ("o", "n", WHOLE_NAMESPACE)
        assert not core_ch.sequential_reads_var.get(), "the mark reads no sequential state"
        ran("located")
        if state["hold"] is not None:
            await state["hold"].wait()
        return [{k: r[k] for k in HEAD_COLUMNS} for r in rows()[:limit]]

    async def names(
        org: str, ns: str, *, scope: Any, heads: list[tuple[str, int]], names_max: int
    ) -> list[dict[str, Any]]:
        assert (org, ns, scope) == ("o", "n", WHOLE_NAMESPACE)
        assert not core_ch.sequential_reads_var.get(), "the mark reads no sequential state"
        ran("names")
        if state["hold_names"] is not None:
            await state["hold_names"].wait()
        found = [r for r in rows() if (str(r["memory_id"]), int(r["version"])) in heads]
        return [named(r) for r in found if r["memory_key"] not in state["unnamed"]]

    async def heads(
        identity: Any, keys: list[str], *, scope: Any, strong: bool, exclude_high_sensitivity: bool
    ) -> list[MemoryRow]:
        assert (identity.agent, identity.user_id, identity.session_id) == ("-", "-", "-")
        assert scope == WHOLE_NAMESPACE and not strong and exclude_high_sensitivity
        if not keys:
            return []
        ran("heads")
        state["asked"].append(sorted(keys))
        found = [state["heads"][k] for k in keys if k in state["heads"]]
        return [h for h in found if h.sensitivity != "high"]

    async def exceptions(org: str, ns: str, keys: list[str]) -> list[dict[str, Any]]:
        if len(keys) < 2:
            return []
        ran("exceptions")
        held = set(keys)
        return [
            r for r in state["allowlist"] if r["memory_key_a"] in held and r["memory_key_b"] in held
        ]

    async def guidance_heads(keys: list[tuple[str, ...]]) -> dict[tuple[str, ...], dict[str, Any]]:
        out = {}
        for key in keys:
            head = state["heads"].get(key[-1])
            if head is not None:
                out[key] = {
                    "version": head.version,
                    "status": head.status,
                    "source_class": "asserted",
                    "source_trace": "",
                    "source_resource_id": "",
                    "requires_review": 0,
                    "verified_by": "",
                    "content_sha256": _DIGEST,
                    "tags": [],
                    "files": [],
                }
        return out

    monkeypatch.setattr(disputes, "definition_heads", located)
    monkeypatch.setattr(disputes, "definition_claims", names)
    disputes._kept.clear()
    monkeypatch.setattr(disputes, "definition_exceptions", exceptions)
    monkeypatch.setattr(memory_repo, "get_many_by_keys", heads)
    monkeypatch.setattr(disputes, "naive_utc_now", lambda: NOW)
    monkeypatch.setattr(guidance, "guidance_heads", guidance_heads)
    degradations.begin()
    return state


def _put(namespace: dict[str, Any], *pairs: tuple[str, Any], **over: Any) -> None:
    for key, value in pairs:
        namespace["heads"][key] = _head(key, value, **{"actor": f"agent:{key[-1]}", **over})


def _hit(key: str, *, version: int = 1, memory_type: str = "definition") -> _MemorySearchHit:
    """A row saved for the whole namespace, as a search leg read it."""
    hit = _MemorySearchHit(
        memory_key=key,
        memory_type=memory_type,  # type: ignore[arg-type]
        content_excerpt="served text",
        distance=0,
        similarity=1,
        version=version,
        status="active",
    )
    hit._row_identity = ("-", "-", "-")
    hit._row_content_sha256 = _DIGEST
    return hit


def _governed(key: str, value: Any) -> _MemorySearchHit:
    """A governed definition as the term leg serves it: the shared copy of `value`."""
    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="definition",
        content_excerpt=json.dumps(value),
        distance=1,
        similarity=0,
        namespace="n",
        governed=True,
    )
    hit._row_identity = (SHARED_AGENT, "-", "-")
    hit._row_version = 7
    hit._claim_sha256 = served_content_sha256(value)
    return hit


async def _attach(*hits: _MemorySearchHit, **kwargs: Any) -> list[_MemorySearchHit]:
    return await guidance.attach_search_guidance(kwargs.pop("input", _INPUT), list(hits), **kwargs)


def _allow(namespace: dict[str, Any], a: Any, b: Any, *, decision: str = "allow") -> None:
    """Record for the pair that both apply, or with `confirm` that the two disagree: the
    two hashes in the columns of that decision, and '' in the other two."""
    hashes = (served_content_sha256(a), served_content_sha256(b))
    content, confirmed = (hashes, ("", "")) if decision == "allow" else (("", ""), hashes)
    namespace["allowlist"].append(
        {
            "memory_key_a": A,
            "memory_key_b": B,
            "content_sha256_a": content[0],
            "content_sha256_b": content[1],
            "confirmed_sha256_a": confirmed[0],
            "confirmed_sha256_b": confirmed[1],
            "allowed_at": NOW,
            "allowed_by": "human:admin",
            "reason": "both apply",
        }
    )


# ---- the object


async def test_a_served_definition_with_a_differing_claim_reads_unresolved_and_carries_it(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY))
    _put(namespace, (B, NINETY), version=3)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert (hit.use_guidance.dispute, hit.use_guidance.next_step) == (
        "unresolved",
        "clarify_dispute",
    )
    detail = hit.use_guidance.definition_dispute
    assert detail is not None
    assert (detail.state, detail.names, detail.applies_to) == ("suspected", ["active user"], {})
    assert not detail.incomplete
    [other] = detail.others
    assert other.model_dump() == {
        "memory_key": B,
        "memory_id": namespace["heads"][B].memory_id,
        "version": 3,
        "content_sha256": served_content_sha256(NINETY),
        "actor": "agent:b",
        "term": "active  USER",
        "applies_to": {},
        "body": NINETY["body"],
    }
    assert namespace["order"] == ["located", "names", "heads", "exceptions"]
    assert hit.model_dump()["use_guidance"]["definition_dispute"]["others"][0]["memory_key"] == B


async def test_declared_scopes_read_none_and_carry_both_scopes(namespace: dict[str, Any]) -> None:
    _put(
        namespace,
        (A, {**THIRTY, "applies_to": {"team": "Growth"}}),
        (B, {**NINETY, "applies_to": {"team": "Finance"}}),
    )
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    detail = hit.use_guidance.definition_dispute
    assert detail is not None
    assert (hit.use_guidance.dispute, detail.state) == ("none", "alternatives")
    assert detail.applies_to == {"team": "Growth"}
    assert [o.applies_to for o in detail.others] == [{"team": "Finance"}]
    assert "dispute_unresolved" not in hit.use_guidance.reasons


async def test_an_allowed_pair_reads_none_until_either_text_changes(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    _allow(namespace, THIRTY, NINETY)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert (hit.use_guidance.dispute, hit.use_guidance.definition_dispute.state) == (
        "none",
        "allowed",
    )
    _put(namespace, (B, {**NINETY, "body": "Signed in during the last 60 days."}), version=2)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert (hit.use_guidance.dispute, hit.use_guidance.definition_dispute.state) == (
        "unresolved",
        "suspected",
    )


async def test_a_confirmed_pair_reads_unresolved_and_carries_its_state(
    namespace: dict[str, Any],
) -> None:
    """Fails when a confirmed disagreement, which lets neither definition stand, marks a
    hit as it marks an allowed pair, or when the hit does not carry the state."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    _allow(namespace, THIRTY, NINETY, decision="confirm")
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert (hit.use_guidance.dispute, hit.use_guidance.definition_dispute.state) == (
        "unresolved",
        "confirmed",
    )
    assert hit.use_guidance.next_step == "clarify_dispute"


async def test_a_definition_no_other_claim_shares_reads_none_and_has_no_object(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, {"term": "Churn", "body": "Left."}))
    _put(namespace, ("definition/a2", dict(THIRTY)))  # the same text: no dispute
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "none" and hit.use_guidance.definition_dispute is None
    assert "dispute_unknown" not in hit.use_guidance.reasons
    assert "definition_dispute" not in hit.model_dump()["use_guidance"]


# ---- which hits are marked


async def test_a_search_with_no_definition_hit_runs_no_dispute_statement(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    _put(namespace, ("notes/a", "a note"), memory_type="semantic")
    private = _hit(A)
    private._row_identity = ("agent-1", "-", "-")  # saved for one agent: not compared
    [note, mine] = await _attach(_hit("notes/a", memory_type="semantic"), private)
    assert namespace["order"] == []
    for hit in (note, mine):
        assert hit.use_guidance is not None and hit.use_guidance.dispute == "unknown"


async def test_a_hit_of_another_namespace_reads_unknown_and_runs_no_statement(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    other = _governed(A, THIRTY)
    other.namespace = "elsewhere"
    [hit] = await _attach(other)
    assert namespace["order"] == []
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unknown"
    assert hit.use_guidance.definition_dispute is None


async def test_a_narrowed_token_gets_the_hit_and_no_other_claim(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    one_user = ReadFilters(scope="user", user_id="u", session_id=None)
    monkeypatch.setattr(dispute_mark, "request_scope", lambda: one_user)
    monkeypatch.setattr(guidance, "request_scope", lambda: one_user)
    [hit] = await _attach(_governed(A, THIRTY))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "unknown" and hit.use_guidance.definition_dispute is None
    assert namespace["order"] == [] and degradations.current() == []


async def test_a_high_claim_is_never_in_a_detail(namespace: dict[str, Any]) -> None:
    _put(namespace, (A, THIRTY))
    _put(namespace, (B, NINETY), sensitivity="high")
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "none" and hit.use_guidance.definition_dispute is None
    assert namespace["asked"] == [[A]], "a row labelled high is not read as a claim"


@pytest.mark.parametrize("gone", ["erased", "redacted"])
async def test_an_erased_or_redacted_claim_is_never_in_a_detail(
    namespace: dict[str, Any], gone: str
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["located"] = [_located(h) for h in namespace["heads"].values()]
    if gone == "erased":
        del namespace["heads"][B]  # erased between the locate and the claims read
    else:
        _put(namespace, (B, "[REDACTED]"), version=2)  # the placeholder holds no names
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "none" and hit.use_guidance.definition_dispute is None


async def test_a_body_past_the_budget_is_cut_and_marked_incomplete(
    namespace: dict[str, Any],
) -> None:
    long = {"term": "Active user", "body": "x" * 601}
    _put(namespace, (A, THIRTY), (B, long))
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    detail = hit.use_guidance.definition_dispute
    assert detail.incomplete and detail.others[0].body == "x" * 600

    # A fourth other claim is left out, by key.
    for n in range(2, 5):
        _put(namespace, (f"definition/b{n}", {**NINETY, "body": f"{n} days."}))
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    detail = hit.use_guidance.definition_dispute
    assert detail.incomplete
    assert [o.memory_key for o in detail.others] == [B, "definition/b2", "definition/b3"]


async def test_a_twenty_first_body_in_one_response_is_left_out(namespace: dict[str, Any]) -> None:
    """Seven served names with three other claims each: twenty bodies, then none."""
    hits = []
    for n in range(7):
        name = f"term {n}"
        _put(namespace, (f"definition/s{n}", {"term": name, "body": "served"}))
        for m in range(3):
            _put(namespace, (f"definition/s{n}-other{m}", {"term": name, "body": f"other {m}"}))
        hits.append(_hit(f"definition/s{n}"))
    marked = await _attach(*hits)
    details = [h.use_guidance.definition_dispute for h in marked if h.use_guidance is not None]
    bodies = [o.body for d in details if d is not None for o in d.others]
    assert len(bodies) == 21 and bodies[:20] == ["other 0", "other 1", "other 2"] * 6 + [
        "other 0",
        "other 1",
    ]
    assert bodies[20] is None
    assert [d.incomplete for d in details if d is not None] == [False] * 6 + [True]


# ---- the revision served


async def test_a_governed_copy_is_marked_through_its_source_key(namespace: dict[str, Any]) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    [hit] = await _attach(_governed(A, THIRTY))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert hit.use_guidance.dispute == "unresolved"
    assert [o.memory_key for o in hit.use_guidance.definition_dispute.others] == [B]

    # The source was edited after the promotion: the copy is no longer its claim.
    _put(namespace, (A, {**THIRTY, "body": "Signed in this week."}), version=2)
    [hit] = await _attach(_governed(A, THIRTY))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "unknown" and hit.use_guidance.definition_dispute is None


async def test_two_governed_copies_of_one_name_serve_the_latest_with_the_other_attached(
    namespace: dict[str, Any],
) -> None:
    """Both sources are claims of the name, so the copy the term leg serves carries the
    other whichever it is."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    for served, other in ((A, B), (B, A)):
        value = THIRTY if served == A else NINETY
        [hit] = await _attach(_governed(served, value))
        assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
        assert [o.memory_key for o in hit.use_guidance.definition_dispute.others] == [other]


async def test_a_shared_copy_is_its_claim_only_at_the_claims_hash(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))

    async def shared_heads(org: str, keys: list[tuple[str, str]]) -> dict[Any, dict[str, Any]]:
        return {("n", A): {"version": 2, "content_sha256": served_content_sha256(THIRTY)}}

    monkeypatch.setattr(guidance, "shared_guidance_heads", shared_heads)
    shared = _hit(A, version=2)
    shared._row_identity = (SHARED_AGENT, "-", "-")
    shared._row_content_sha256 = served_content_sha256(THIRTY)
    [hit] = await _attach(shared)
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unresolved"

    stale = _hit(A, version=2)
    stale._row_identity = (SHARED_AGENT, "-", "-")
    marks = await dispute_mark.read_marks(_INPUT, [stale], {}, timeout_s=0.2)
    assert marks == {}, "a copy with no confirmed hash is no claim"


async def test_a_served_key_the_locate_did_not_find_reads_unknown_never_none(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["located"] = [_located(namespace["heads"][B])]
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "unknown" and hit.use_guidance.definition_dispute is None
    assert "dispute_unknown" in hit.use_guidance.reasons


async def test_a_hit_whose_head_moved_on_reads_unknown(namespace: dict[str, Any]) -> None:
    """The claims read holds a later version than the head the hit's body was judged on."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    marks = await dispute_mark.read_marks(_INPUT, [_hit(A)], {0: 1}, timeout_s=0.2)
    assert marks[0].dispute == "unresolved"
    _put(namespace, (A, THIRTY), version=2)
    assert await dispute_mark.read_marks(_INPUT, [_hit(A)], {0: 1}, timeout_s=0.2) == {}
    # a hit whose head was not read has no served version, and runs no statement
    namespace["order"].clear()
    assert await dispute_mark.read_marks(_INPUT, [_hit(A)], {}, timeout_s=0.2) == {}
    assert namespace["order"] == []


async def test_a_capped_locate_never_reads_none(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(namespace, (A, THIRTY), (B, {"term": "Churn", "body": "Left."}))
    _put(namespace, ("definition/c", {"term": "Seat", "body": "A licence."}))
    monkeypatch.setattr(settings, "memory_shared_definitions_max", 2)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "unknown" and hit.use_guidance.definition_dispute is None

    # A dispute found under a capped locate is served, and says it may be partial.
    _put(namespace, (B, NINETY), version=2)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert hit.use_guidance.dispute == "unresolved"
    assert hit.use_guidance.definition_dispute.incomplete


async def test_a_key_in_two_disputes_carries_both_and_the_worse_state(
    namespace: dict[str, Any],
) -> None:
    served = {**THIRTY, "aliases": ["AU"], "applies_to": {"team": "Growth"}}
    _put(namespace, (A, served))
    _put(namespace, (B, {**NINETY, "applies_to": {"team": "Finance"}}))  # alternatives
    _put(namespace, ("definition/c", {"term": "au", "body": "Gold."}))  # suspected
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    detail = hit.use_guidance.definition_dispute
    assert (hit.use_guidance.dispute, detail.state) == ("unresolved", "suspected")
    assert detail.names == ["active user", "au"]
    assert [o.memory_key for o in detail.others] == [B, "definition/c"]


def test_the_object_serves_the_worst_state_of_its_disputes() -> None:
    assert dispute_mark._state(["alternatives", "allowed"]) == "allowed"
    assert dispute_mark._state(["alternatives", "alternatives"]) == "alternatives"
    assert dispute_mark._state(["allowed", "suspected", "alternatives"]) == "suspected"
    later: Any = "confirmed"  # a state the dispute read may add is served, not dropped
    assert dispute_mark._state(["allowed", later]) == later


async def test_a_located_claim_gone_at_its_head_marks_the_dispute_incomplete(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    _put(namespace, ("definition/c", {**NINETY, "body": "Signed in this year."}))
    namespace["located"] = [_located(h) for h in namespace["heads"].values()]
    del namespace["heads"]["definition/c"]
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    detail = hit.use_guidance.definition_dispute
    assert detail.incomplete and [o.memory_key for o in detail.others] == [B]


async def test_a_group_past_the_work_bound_reads_unknown(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    monkeypatch.setattr(disputes, "DEFINITION_WORK_CHARS", 200)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "unknown" and hit.use_guidance.definition_dispute is None
    assert namespace["order"] == ["located", "names"], "a group is read whole or not at all"


# ---- pages, bodies, receipts


async def test_a_later_page_marks_a_disputed_definition_and_parks_no_detail(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    [tail] = await _attach(_hit(A), snapshot_only=True)
    assert namespace["order"] == [], "the tail of a page is parked unmarked"
    stored = search_pages.parked_row(tail)
    assert "use_guidance" not in stored and "definition_dispute" not in json.dumps(stored)
    page = search_pages.unparked(stored)
    assert page is not None
    [hit] = await _attach(page, parked=True)
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert hit.use_guidance.dispute == "unresolved"
    assert [o.memory_key for o in hit.use_guidance.definition_dispute.others] == [B]


async def test_a_hit_served_with_source_bodies_has_no_mark(namespace: dict[str, Any]) -> None:
    """A hit served another body than the one its guidance was built on has no guidance
    (the body expansion clears it, after the guidance is attached): the mark leaves with
    it, and the other claim is no item of the answer."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    notes: Notes = {}
    token = read_receipts._notes.set(read_receipts._Bag(notes))
    try:
        [hit] = await _attach(_hit(A))
    finally:
        read_receipts._notes.reset(token)
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    hit.use_guidance = None  # what the body expansion does to a hit served another body
    assert "use_guidance" not in hit.model_dump()
    assert [(i.key, i.version) for i in read_receipts._hit_items([hit], "n")] == [(A, 1)]


async def test_the_other_claims_of_a_mark_are_noted_as_served(namespace: dict[str, Any]) -> None:
    _put(namespace, (A, THIRTY))
    _put(namespace, (B, NINETY), version=3)
    notes: Notes = {}
    token = read_receipts._notes.set(read_receipts._Bag(notes))
    try:
        hits = await _attach(_hit(A))
    finally:
        read_receipts._notes.reset(token)
    assert list(notes) == [(MEMORY, "n", B)]
    assert list(notes[(MEMORY, "n", B)]) == [3]
    # The answer's receipt names the hit and the claim its mark carries, at its version.
    answer = MemorySearchInput(org="o", namespace="n", agent="bot", query="q")
    items = read_receipts._hit_items(hits, answer.namespace)
    assert [(i.kind, i.namespace, i.key, i.version) for i in items][1:] == [(MEMORY, "n", B, 3)]
    assert len(items) == 2


def _pack_of(hit: _MemorySearchHit, citation: str, budget: int) -> ContextPackOutput:
    """A pack whose `memories` section printed an unmarked line and then `hit` under
    `citation`, rendered inside `budget` tokens."""
    state = _PackState(
        ContextPackInput(org="o", namespace="n", agent="bot", token_budget=budget),
        {"memories": 2000},
    )
    state.put(
        "memories",
        f"- [memory:n/on-call] the shift starts on Monday\n- [{citation}] thirty days",
        citations=["memory:n/on-call", citation],
        rows=[("n", "on-call"), ("n", A)],
        receipts=[Item(MEMORY, "n", "on-call", 5), read_receipts.hit_item(hit, "n")],
        guidance=[guidance_for_row({"status": "active"}), hit.use_guidance],
    )
    return _render_checked_pack(state, None, None)


async def test_a_pack_has_the_other_claims_of_the_guidance_it_lists_as_items(
    namespace: dict[str, Any],
) -> None:
    """`context.pack` lists the guidance of each line it printed, and a mark in it holds
    the other definitions' text: each is an item of the pack, in the line's namespace
    and at the version the mark names."""
    _put(namespace, (A, THIRTY))
    _put(namespace, (B, NINETY), version=3)
    [hit] = await _attach(_hit(A))
    out = _pack_of(hit, f"memory:n/{A}", 2000)
    [_, listed] = out.use_guidance
    assert listed.use_guidance.definition_dispute is not None
    assert [o.body for o in listed.use_guidance.definition_dispute.others] == [NINETY["body"]]
    asked = ContextPackInput(org="o", namespace="n", agent="bot")
    items = read_receipts.pack_items(asked, out)
    assert [(i.kind, i.namespace, i.key, i.version) for i in items] == [
        (MEMORY, "n", "on-call", 5),
        (MEMORY, "n", A, 1),
        (MEMORY, "n", B, 3),
    ]


async def test_a_pack_line_cut_inside_its_citation_adds_no_other_claim(
    namespace: dict[str, Any],
) -> None:
    """The budget cut the marked line before its citation closed, so the pack lists no
    guidance for it and serves no other definition's text: the row stays an item, the
    other claim is none."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    out = _pack_of(hit, f"memory:n/{A}-" + "x" * 1200, 256)
    assert out.truncated and [g.citation for g in out.use_guidance] == ["memory:n/on-call"]
    asked = ContextPackInput(org="o", namespace="n", agent="bot")
    items = read_receipts.pack_items(asked, out)
    assert [(i.key, i.version) for i in items] == [("on-call", 5), (A, 1)]


async def test_a_brief_has_the_hit_as_its_item_and_no_other_claim(
    namespace: dict[str, Any],
) -> None:
    """`memory.brief` serves an evidence entry per hit and no dispute mark, so the other
    claims of a hit's mark are no item of its answer."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    hits = await _attach(_hit(A))
    assert hits[0].use_guidance is not None and hits[0].use_guidance.definition_dispute
    brief = MemoryBriefOutput(query="q")
    brief._evidence_hits = hits
    asked = MemoryBriefInput(org="o", namespace="n", agent="bot", query="q")
    items = read_receipts.brief_items(asked, brief)
    assert [(i.kind, i.namespace, i.key, i.version) for i in items] == [(MEMORY, "n", A, 1)]


# ---- the deadline


async def test_the_mark_statements_carry_the_deadline_as_their_execution_limit(
    namespace: dict[str, Any],
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    await _attach(_hit(A), timeout_s=0.2)
    assert namespace["order"] == ["located", "names", "heads", "exceptions"]
    located, names, heads, exceptions = namespace["limits"]
    assert 0 < exceptions <= heads <= names <= located <= 0.2
    assert core_ch.statement_timeout_var.get() == 0.0


async def test_a_slow_mark_reads_unknown_within_the_deadline(namespace: dict[str, Any]) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["hold"] = asyncio.Event()  # never set: the locate does not answer
    loop = asyncio.get_running_loop()
    started = loop.time()
    [hit] = await _attach(_hit(A), timeout_s=0.2)
    assert loop.time() - started < 2
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "unknown" and hit.use_guidance.definition_dispute is None
    assert degradations.current() == ["use_guidance: dispute_mark_unread (TimeoutError)"]


async def test_a_failed_mark_statement_reads_unknown_and_is_named(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _put(namespace, (A, THIRTY), (B, NINETY))

    async def down(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        raise OSError("store unreachable")

    monkeypatch.setattr(disputes, "definition_exceptions", down)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unknown"
    assert degradations.current() == ["use_guidance: dispute_mark_unread (OSError)"]


# ---- one locate for the marks that ask at once


async def _both_wait() -> None:
    """Turns of the loop until two marks started together each wait on the locate."""
    for _ in range(50):
        await asyncio.sleep(0)


async def test_marks_that_ask_while_a_locate_runs_take_its_answer(
    namespace: dict[str, Any],
) -> None:
    """Fails when each search of a namespace at once runs its own locate, or when a
    mark that took another's locate reads anything but what its own would."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["hold"] = asyncio.Event()
    first = asyncio.create_task(_attach(_hit(A)))
    second = asyncio.create_task(_attach(_hit(B)))
    await _both_wait()
    assert namespace["order"] == ["located"]
    namespace["hold"].set()
    [[hit], [other]] = await asyncio.gather(first, second)
    assert namespace["order"].count("located") == 1 and namespace["order"].count("names") == 1
    assert sorted(namespace["asked"]) == [[A, B], [A, B]], "each mark reads its own heads"
    for served, carried in ((hit, B), (other, A)):
        assert served.use_guidance is not None and served.use_guidance.dispute == "unresolved"
        detail = served.use_guidance.definition_dispute
        assert detail is not None and [o.memory_key for o in detail.others] == [carried]
    assert disputes._locating == {}, "no locate is in flight once it ends"


async def test_a_mark_after_a_locate_ended_runs_its_own(namespace: dict[str, Any]) -> None:
    """Fails when a locate's answer outlives it with no look at the heads: a definition
    written since would be missed by every later search."""
    _put(namespace, (A, THIRTY))
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "none"
    _put(namespace, (B, NINETY))
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unresolved"
    assert namespace["order"].count("located") == 2 and namespace["order"].count("names") == 2


async def test_a_locate_that_fails_fails_each_mark_that_took_it(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a mark that shared a failed locate reads `none`, or is not named."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    hold = asyncio.Event()
    calls: list[str] = []

    async def down(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        calls.append("locate")
        await hold.wait()
        raise OSError("store unreachable")

    monkeypatch.setattr(disputes, "definition_heads", down)

    async def marked(key: str) -> tuple[str, list[str]]:
        degradations.begin()
        [hit] = await _attach(_hit(key))
        assert hit.use_guidance is not None
        return hit.use_guidance.dispute, degradations.current()

    first = asyncio.create_task(marked(A))
    second = asyncio.create_task(marked(B))
    await _both_wait()
    assert calls == ["locate"]
    hold.set()
    unread = ("unknown", ["use_guidance: dispute_mark_unread (OSError)"])
    assert await asyncio.gather(first, second) == [unread, unread]
    assert calls == ["locate"] and disputes._locating == {}


async def test_a_locate_ends_at_its_deadline_though_no_mark_waits_for_it(
    namespace: dict[str, Any],
) -> None:
    """Fails when a locate that does not answer stays in flight past the deadline of
    the mark that started it: every later mark of the namespace would wait on it."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["hold"] = asyncio.Event()  # never set
    [hit] = await _attach(_hit(A), timeout_s=0.05)
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unknown"
    for _ in range(5):
        await asyncio.sleep(0)
    assert disputes._locating == {}
    namespace["hold"] = None
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unresolved"


# ---- the names kept while the heads have not changed

CHURN = {"term": "Churn", "body": "Left."}


async def _dispute_of(key: str, **kwargs: Any) -> str:
    [hit] = await _attach(_hit(key, **kwargs))
    assert hit.use_guidance is not None
    return hit.use_guidance.dispute


async def test_a_second_mark_with_unchanged_heads_reads_neither_the_names_nor_the_claims(
    namespace: dict[str, Any],
) -> None:
    """Fails when a mark reads every definition's names again, or the claims the last
    mark read, though no definition of the namespace changed since. The allowed pairs
    change with no memory write and are read at every mark."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    assert await _dispute_of(A) == "unresolved"
    assert await _dispute_of(A) == "unresolved"
    first = ["located", "names", "heads", "exceptions"]
    assert namespace["order"] == [*first, "located", "exceptions"]
    _allow(namespace, THIRTY, NINETY)
    assert await _dispute_of(A) == "none"
    assert namespace["order"][-2:] == ["located", "exceptions"]


async def test_a_claim_ahead_of_its_located_head_is_read_at_every_mark(
    namespace: dict[str, Any],
) -> None:
    """The memory authority holds a later revision of a definition than the located
    rows, which trail it. Fails when a claim read at another version than the located
    one is kept: the next mark would serve it after the authority moved again."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["located"] = [_located(h) for h in namespace["heads"].values()]
    for version in (2, 2, 3):
        _put(namespace, (B, {**NINETY, "body": f"Revision {version}."}), version=version)
        [hit] = await _attach(_hit(A))
        assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
        (other,) = hit.use_guidance.definition_dispute.others
        assert (other.version, other.body) == (version, f"Revision {version}.")
    assert namespace["asked"] == [[A, B], [B], [B]], "the claim at its located head is kept"
    assert namespace["order"].count("names") == 1


async def test_under_the_postgres_authority_the_claims_are_read_at_every_mark(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The located rows are ClickHouse's and can trail the heads Postgres holds. Fails
    when a claim is kept there: a revision ClickHouse does not hold yet would not reach
    a mark."""
    monkeypatch.setattr(disputes.pg, "enabled", lambda: True)
    _put(namespace, (A, THIRTY), (B, NINETY))
    assert await _dispute_of(A) == "unresolved"
    assert await _dispute_of(A) == "unresolved"
    assert namespace["asked"] == [[A, B], [A, B]]
    assert namespace["order"].count("names") == 1, "the names are kept under either authority"


async def test_claims_past_the_work_bound_are_read_at_every_mark(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the process keeps more stored text of a namespace's claims than the
    locate's work bound: here the bound pays for one dispute's two claims, not both's."""
    c, d = "definition/c", "definition/d"
    filler = "x" * 1000
    _put(
        namespace,
        (A, {**THIRTY, "body": f"30 days {filler}"}),
        (B, {**NINETY, "body": f"90 days {filler}"}),
        (c, {"term": "Churn", "body": f"Left {filler}"}),
        (d, {"term": "churn", "body": f"Gone {filler}"}),
    )
    rows = [_located(h) for h in namespace["heads"].values()]
    names = sum(32 + len(r["term"]) + len(r["aliases_raw"]) for r in rows)
    two = rows[0]["value_len"] + rows[1]["value_len"]
    # The names, one dispute's text and its pair check; a third claim's text does not fit.
    monkeypatch.setattr(disputes, "DEFINITION_WORK_CHARS", names + two + 100)
    for key in (A, c, c, A):
        assert await _dispute_of(key) == "unresolved"
    assert namespace["asked"] == [[A, B], [c, d], [c, d]]


@pytest.mark.parametrize("change", ["new_version", "new_definition", "deleted", "relabelled"])
async def test_a_changed_head_is_read_again_and_the_mark_reflects_it(
    namespace: dict[str, Any], change: str
) -> None:
    """Fails when the names kept for a namespace answer a mark after one of its
    definitions was written: a second claim of a name would read a stale `none`."""
    _put(namespace, (A, THIRTY))
    if change in ("deleted", "relabelled"):
        _put(namespace, (B, NINETY))
    elif change == "new_version":
        _put(namespace, (B, CHURN))
    was = "unresolved" if change in ("deleted", "relabelled") else "none"
    assert await _dispute_of(A) == was

    if change == "deleted":
        del namespace["heads"][B]
    elif change == "relabelled":
        _put(namespace, (B, NINETY), version=2, sensitivity="high")
    else:
        _put(namespace, (B, NINETY), version=2 if change == "new_version" else 1)
    assert await _dispute_of(A) == ("unresolved" if was == "none" else "none")
    assert namespace["order"].count("names") == 2
    # The other definition is read as a claim only while it shares the name.
    assert namespace["asked"][-1] == ([A, B] if was == "none" else [A])


async def test_a_head_redacted_at_its_own_version_is_read_again_and_leaves_the_mark(
    namespace: dict[str, Any],
) -> None:
    """A restore that lands during a redaction is scrubbed where it is, so the head
    keeps its id and version. Fails when the names and the claim kept for that pair
    answer a mark after the scrub: the redacted body would be served."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert [o.body for o in hit.use_guidance.definition_dispute.others] == [NINETY["body"]]

    _put(namespace, (B, "[REDACTED]"), redacted_at=NOW)
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None
    assert hit.use_guidance.dispute == "none" and hit.use_guidance.definition_dispute is None
    assert namespace["order"].count("names") == 2
    assert namespace["asked"] == [[A, B], [A]], "the redacted head is read as no claim"


async def test_a_head_located_redacted_holds_no_names_whatever_the_names_read_answers(
    namespace: dict[str, Any],
) -> None:
    """The heads read lands on a replica that ran the scrub and the names and claims
    reads on one that has not yet. Fails when the names of a head located redacted are
    kept: every later mark would find the heads unchanged and serve its text."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    unscrubbed = _located(namespace["heads"][B])
    namespace["located"] = [_located(namespace["heads"][A]), {**unscrubbed, "redacted": True}]
    for _ in range(2):
        [hit] = await _attach(_hit(A))
        assert hit.use_guidance is not None
        assert hit.use_guidance.dispute == "none" and hit.use_guidance.definition_dispute is None
    assert namespace["asked"] == [[A]], "a head located redacted is read as no claim"


async def test_a_located_head_with_no_names_row_reads_unknown_and_keeps_nothing(
    namespace: dict[str, Any],
) -> None:
    """The locate's two statements can read different replicas, and a merge can drop a
    superseded row between them, so the names read can miss a head the first located.
    Fails when the mark reads `none` with a definition not compared, or when the entry
    is kept without it: the `none` would last until the next definition write."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["unnamed"] = {B}
    assert await _dispute_of(A) == "unknown"
    assert len(disputes._kept) == 0
    namespace["unnamed"] = set()
    assert await _dispute_of(A) == "unresolved"
    assert namespace["order"].count("names") == 2 and len(disputes._kept) == 1


async def test_a_definition_that_expires_between_two_marks_leaves_its_group_with_no_names_read(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A definition lapses with no write, so its head does not change. Fails when the
    kept names still group it once it expired, when its lapse costs a names read, or
    when a mark at an earlier time finds the kept names changed by the later one."""
    _put(namespace, (A, THIRTY))
    _put(namespace, (B, NINETY), expires_at=NOW + timedelta(hours=1))
    assert await _dispute_of(A) == "unresolved"
    monkeypatch.setattr(disputes, "naive_utc_now", lambda: NOW + timedelta(hours=2))
    assert await _dispute_of(A) == "none", "the expired definition is no claim of the name"
    monkeypatch.setattr(disputes, "naive_utc_now", lambda: NOW)
    assert await _dispute_of(A) == "unresolved"
    assert namespace["order"].count("names") == 1 and namespace["order"].count("located") == 3
    assert namespace["asked"] == [[A, B]], "the claims of the first mark answer the others"


async def test_two_read_scopes_of_one_namespace_keep_separate_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the names located under one read scope answer a locate under
    another: here the second scope locates no head."""
    one_user = ReadFilters(scope="user", user_id="u", session_id=None)
    rows = [_located(_head(A, THIRTY)), _located(_head(B, NINETY))]
    ran: list[tuple[str, ReadFilters]] = []

    async def located(org: str, ns: str, *, scope: ReadFilters, limit: int) -> list[dict[str, Any]]:
        ran.append(("located", scope))
        return [{k: r[k] for k in HEAD_COLUMNS} for r in rows] if scope == WHOLE_NAMESPACE else []

    async def names(
        org: str, ns: str, *, scope: ReadFilters, heads: list[tuple[str, int]], **_: Any
    ) -> list[dict[str, Any]]:
        ran.append(("names", scope))
        return [named(r) for r in rows if (str(r["memory_id"]), int(r["version"])) in heads]

    monkeypatch.setattr(disputes, "definition_heads", located)
    monkeypatch.setattr(disputes, "definition_claims", names)
    disputes._kept.clear()
    for scope in (WHOLE_NAMESPACE, one_user, WHOLE_NAMESPACE, one_user):
        monkeypatch.setattr(disputes, "request_scope", lambda scope=scope: scope)
        found = await disputes._locate_once("o", "n", NOW, 1.0)
        assert set(found.held) == ({A, B} if scope == WHOLE_NAMESPACE else set())
    assert [s for name, s in ran if name == "names"] == [WHOLE_NAMESPACE, one_user]
    assert len(disputes._kept) == 2
    assert ("o", "n", WHOLE_NAMESPACE) in disputes._kept and ("o", "n", one_user) in disputes._kept


async def test_the_kept_names_evict_the_least_recently_used_past_their_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the process keeps the names of more namespaces than its bound, or
    drops a namespace a mark just read while an older one stays."""
    read: list[str] = []

    async def located(org: str, ns: str, *, scope: Any, limit: int) -> list[dict[str, Any]]:
        head = _located(_head(A, THIRTY))
        return [{k: head[k] for k in HEAD_COLUMNS}]

    async def names(org: str, ns: str, **_: Any) -> list[dict[str, Any]]:
        read.append(ns)
        return [named(_located(_head(A, THIRTY)))]

    monkeypatch.setattr(disputes, "definition_heads", located)
    monkeypatch.setattr(disputes, "definition_claims", names)
    disputes._kept.clear()
    monkeypatch.setattr(disputes._kept, "_maxsize", 2)
    for ns in ("one", "two", "one", "three", "one", "two"):
        await disputes._locate_once("o", ns, NOW, 1.0)
    # `one` was read again before `three` came, so `two` left and is read once more.
    assert read == ["one", "two", "three", "two"]
    scope = disputes.request_scope()
    assert [("o", ns, scope) in disputes._kept for ns in ("one", "two", "three")] == [
        True,
        True,
        False,
    ]


async def test_a_names_read_past_the_deadline_keeps_nothing_and_the_mark_reads_unknown(
    namespace: dict[str, Any],
) -> None:
    """Fails when a names read the deadline ended leaves names behind for the next
    mark, or when its mark reads anything but `unknown`."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["hold_names"] = asyncio.Event()  # never set: the names read does not answer
    [hit] = await _attach(_hit(A), timeout_s=0.05)
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unknown"
    assert degradations.current() == ["use_guidance: dispute_mark_unread (TimeoutError)"]
    for _ in range(5):
        await asyncio.sleep(0)
    assert len(disputes._kept) == 0 and disputes._locating == {}
    namespace["hold_names"] = None
    assert await _dispute_of(A) == "unresolved"
    assert namespace["order"].count("names") == 2


async def test_a_locate_whose_task_starts_late_ends_at_the_deadline_of_its_mark(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a locate's deadline runs from the task's first step, not from the mark
    that started it: a loop busy when the task is made would keep it in flight past
    the mark, for the next marks of the namespace to wait on."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    namespace["hold_names"] = asyncio.Event()  # never set: the names read does not answer
    bounded = disputes._bounded_locate

    async def late(*args: Any) -> Any:
        await asyncio.sleep(0.03)  # the locate's first step comes this much after the mark's
        return await bounded(*args)

    monkeypatch.setattr(disputes, "_bounded_locate", late)
    [hit] = await _attach(_hit(A), timeout_s=0.05)
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unknown"
    for _ in range(5):
        await asyncio.sleep(0)
    assert disputes._locating == {}


async def test_a_locate_whose_task_first_runs_past_the_deadline_sends_no_statement(
    namespace: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a locate whose task first runs after the deadline of the mark that
    started it still sends its statements: a deadline already past would give them no
    limit of their own."""
    _put(namespace, (A, THIRTY), (B, NINETY))
    bounded = disputes._bounded_locate
    tasks: list[asyncio.Task[Any]] = []

    async def past(*args: Any) -> Any:
        tasks.append(asyncio.current_task())  # type: ignore[arg-type]
        await asyncio.sleep(0.06)  # the mark's deadline is 0.05 s
        return await bounded(*args)

    monkeypatch.setattr(disputes, "_bounded_locate", past)
    [hit] = await _attach(_hit(A), timeout_s=0.05)
    assert hit.use_guidance is not None and hit.use_guidance.dispute == "unknown"
    await asyncio.wait(tasks)
    assert namespace["order"] == [] and disputes._locating == {}


# ---- the pure rule


def test_with_dispute_keeps_a_conflicted_row_unresolved() -> None:
    conflicted = guidance_for_row({"status": "conflicted", "source_class": "asserted"})
    assert conflicted.dispute == "unresolved"
    assert with_dispute(conflicted, "none", None).dispute == "unresolved"
    active = guidance_for_row({"status": "active", "source_class": "asserted"})
    assert active.dispute == "unknown" and "dispute_unknown" in active.reasons
    settled = with_dispute(active, "none", None)
    assert settled.dispute == "none" and "dispute_unknown" not in settled.reasons
    assert with_dispute(active, "unresolved", None).next_step == "clarify_dispute"
    assert "definition_dispute" not in settled.model_dump()


# ---- the review rule on other claims


def _reviewed_input() -> MemorySearchInput:
    return MemorySearchInput(org="o", namespace="n", query="active user", reviewed_only=True)


def _claim_value(days: int) -> dict[str, str]:
    return {"term": "Active user", "body": f"Signed in during the last {days} days."}


def _attested(namespace: dict[str, Any], key: str, days: int, writer: str, by: str) -> None:
    """A claim written by `writer` whose current content `by` attested ('' for none)."""
    digest = served_content_sha256(_claim_value(days))
    _put(
        namespace,
        (key, _claim_value(days)),
        actor=writer,
        content_sha256=digest,
        verified_by=by,
        verified_sha256=digest if by else "",
    )


async def test_a_reviewed_only_read_serves_no_unreviewed_claim_body(
    namespace: dict[str, Any],
) -> None:
    """Fails when a search that keeps reviewed rows only serves the text of a claim its
    writer attested, a process attested or nobody attested, when such a claim is not
    listed, when the object does not read `incomplete`, or when a claim another person
    attested loses its body. Fails too when a later page of such a search, whose own
    call need not repeat the field, serves an unreviewed body."""
    _put(namespace, (A, THIRTY))
    _attested(namespace, B, 60, "human:b", "human:b")
    _attested(namespace, "definition/c", 90, "agent:c", "process:nightly")
    _attested(namespace, "definition/d", 120, "agent:d", "")
    [hit] = await _attach(_hit(A), input=_reviewed_input())
    assert hit.use_guidance is not None
    detail = hit.use_guidance.definition_dispute
    assert detail is not None and detail.incomplete
    assert [(o.memory_key, o.body) for o in detail.others] == [
        (B, None),
        ("definition/c", None),
        ("definition/d", None),
    ]
    assert hit.use_guidance.dispute == "unresolved"
    # The same read without the field carries each text.
    [hit] = await _attach(_hit(A))
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert [o.body for o in hit.use_guidance.definition_dispute.others] == [
        _claim_value(60)["body"],
        _claim_value(90)["body"],
        _claim_value(120)["body"],
    ]

    for key in (B, "definition/c", "definition/d"):
        del namespace["heads"][key]
    _attested(namespace, B, 60, "agent:b", "human:reviewer")
    [hit] = await _attach(_hit(A), input=_reviewed_input())
    assert hit.use_guidance is not None
    detail = hit.use_guidance.definition_dispute
    assert detail is not None and not detail.incomplete
    assert [(o.memory_key, o.body) for o in detail.others] == [(B, _claim_value(60)["body"])]
    # An attestation bound to an earlier text is no review of this one.
    _put(
        namespace,
        (B, _claim_value(45)),
        version=2,
        content_sha256=served_content_sha256(_claim_value(45)),
        verified_by="human:reviewer",
        verified_sha256=served_content_sha256(_claim_value(60)),
    )
    [hit] = await _attach(_hit(A), input=_reviewed_input())
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert [o.body for o in hit.use_guidance.definition_dispute.others] == [None]
    # A later page of a filtered search: the page decides, whatever its call sends.
    [hit] = await _attach(_hit(A), reviewed_only=True)
    assert hit.use_guidance is not None and hit.use_guidance.definition_dispute is not None
    assert [o.body for o in hit.use_guidance.definition_dispute.others] == [None]
    assert hit.use_guidance.definition_dispute.incomplete
