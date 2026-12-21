"""memory.link keeps each author's row of an edge against a running server: two authors'
links of one edge export as one edge and show both authors in provenance; each author's
tombstone retracts that author's row alone and answers how many others still hold the
edge, which stays exported until the last one goes. An export with `own` lists the links
the caller holds a live row of, with that row's fields, and says so. A link from a key to
itself answers 422 SELF_LINK and stores no row.

Runs against LOOM_BASE_URL, with or without required auth: a bearer present is verified
either way, and its subject is the edge's author.
"""

from __future__ import annotations

import uuid
from typing import Any

import httpx
import pytest

from tests.integration._eventually import wait_until
from tests.integration._resources import unique_org

K1, K2, K3 = "runbook:failover", "assumption:replica-lag", "assumption:zone-count"


def _post(base: str, token: str, op: str, payload: dict[str, Any]) -> httpx.Response:
    with httpx.Client(base_url=base, timeout=30.0) as c:
        return c.post(f"/v1/{op}", json=payload, headers={"Authorization": f"Bearer {token}"})


@pytest.fixture
def scope(control_plane_url: str, mint_test_token: Any) -> dict[str, Any]:
    org, ns = unique_org("link-authors"), f"links-{uuid.uuid4().hex[:8]}"
    tokens = {
        who: mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject=who)
        for who in ("alice", "bo")
    }
    for key, value in ((K1, "Fail over once replica lag passes the alert."), (K2, "Lag is low.")):
        body = {"org": org, "namespace": ns, "agent": "a", "memory_key": key, "value": value}
        wrote = _post(control_plane_url, tokens["alice"], "memory.set", body)
        assert wrote.status_code == 200, wrote.text
    return {"org": org, "ns": ns, "tokens": tokens}


def _link(base: str, scope: dict[str, Any], who: str, **over: Any) -> httpx.Response:
    body = {
        "org": scope["org"],
        "namespace": scope["ns"],
        "from_key": K1,
        "to_key": K2,
        "relation": "supports",
        "explanation": f"{who} checked it",
    } | over
    return _post(base, scope["tokens"][who], "memory.link", body)


def _exported(base: str, scope: dict[str, Any]) -> list[tuple[str, str, str]]:
    body = {"org": scope["org"], "namespace": scope["ns"], "kind": "edges"}
    r = _post(base, scope["tokens"]["alice"], "memory.export_evidence", body)
    assert r.status_code == 200, r.text
    return [(e["from_key"], e["to_key"], e["relation"]) for e in r.json()["edges"]]


def test_each_authors_row_is_kept_and_a_tombstone_retracts_only_its_own(
    control_plane_url: str, scope: dict[str, Any]
) -> None:
    base = control_plane_url
    for who in ("alice", "bo"):
        linked = _link(base, scope, who)
        assert linked.status_code == 200, linked.text
        assert linked.json()["linked"] is True and linked.json()["other_authors"] == 0
    assert _exported(base, scope) == [(K1, K2, "supports")]

    body = {"org": scope["org"], "namespace": scope["ns"], "agent": "a", "memory_key": K1}
    prov = _post(base, scope["tokens"]["alice"], "memory.provenance", body)
    assert prov.status_code == 200, prov.text
    links = [x for x in prov.json()["links"] if x["memory_key"] == K2]
    assert sorted(x["author"] for x in links) == ["alice", "bo"]
    assert sorted(x["explanation"] for x in links) == ["alice checked it", "bo checked it"]

    gone = _link(base, scope, "bo", tombstone=True)
    assert gone.status_code == 200, gone.text
    assert (gone.json()["linked"], gone.json()["other_authors"]) == (False, 1)
    assert _exported(base, scope) == [(K1, K2, "supports")]

    last = _link(base, scope, "alice", tombstone=True)
    assert last.status_code == 200, last.text
    assert (last.json()["linked"], last.json()["other_authors"]) == (False, 0)
    wait_until(
        lambda: _exported(base, scope) == [],
        max_wait=15,
        description="the edge to leave the export once no author holds it",
    )


def _own(base: str, scope: dict[str, Any], who: str, **page: Any) -> dict[str, Any]:
    body = {"org": scope["org"], "namespace": scope["ns"], "kind": "edges", "own": True} | page
    r = _post(base, scope["tokens"][who], "memory.export_evidence", body)
    assert r.status_code == 200, r.text
    answer = dict(r.json())
    assert answer["own"] is True
    return answer


def _held(answer: dict[str, Any]) -> list[tuple[str, str]]:
    return [(e["to_key"], e["explanation"]) for e in answer["edges"]]


def test_own_lists_the_links_the_caller_holds_live_with_the_callers_fields(
    control_plane_url: str, scope: dict[str, Any]
) -> None:
    base = control_plane_url
    for who, to_key in (("alice", K2), ("bo", K2), ("bo", K3)):
        linked = _link(base, scope, who, to_key=to_key)
        assert linked.status_code == 200, linked.text
    # Two authors hold the first link: each reads its own row of it, not the newest.
    assert _held(_own(base, scope, "alice")) == [(K2, "alice checked it")]
    assert _held(_own(base, scope, "bo")) == [(K2, "bo checked it"), (K3, "bo checked it")]
    first = _own(base, scope, "bo", limit=1)
    assert _held(first) == [(K2, "bo checked it")] and first["has_more"] is True
    rest = _own(base, scope, "bo", limit=1, cursor=first["next_cursor"])
    assert _held(rest) == [(K3, "bo checked it")] and rest["has_more"] is False
    # Without `own` each live link is listed once, and the answer does not say `own`.
    body = {"org": scope["org"], "namespace": scope["ns"], "kind": "edges"}
    every = _post(base, scope["tokens"]["alice"], "memory.export_evidence", body).json()
    assert [e["to_key"] for e in every["edges"]] == [K2, K3] and every["own"] is False

    gone = _link(base, scope, "bo", tombstone=True)
    assert gone.status_code == 200, gone.text
    wait_until(
        lambda: _held(_own(base, scope, "bo")) == [(K3, "bo checked it")],
        max_wait=15,
        description="the link bo removed to leave bo's own listing",
    )
    assert _held(_own(base, scope, "alice")) == [(K2, "alice checked it")]

    refused = _post(
        base,
        scope["tokens"]["alice"],
        "memory.export_evidence",
        body | {"kind": "chunks", "own": True},
    )
    assert refused.status_code == 422, refused.text
    assert "send it with kind edges" in refused.text


def test_a_link_from_a_key_to_itself_is_refused_and_stores_nothing(
    control_plane_url: str, scope: dict[str, Any], ch_client: Any
) -> None:
    refused = _link(control_plane_url, scope, "alice", to_key=K1)
    assert refused.status_code == 422, refused.text
    detail = refused.json()["detail"]
    assert detail["code"] == "SELF_LINK" and detail["field"] == "to_key", detail
    stored = ch_client.query(
        "SELECT count() FROM loom.operator_edges WHERE org = {o:String} "
        "AND namespace = {n:String} AND from_key = to_key",
        parameters={"o": scope["org"], "n": scope["ns"]},
    ).result_rows[0][0]
    assert stored == 0
    # Its tombstone is accepted: a self link stored before the refusal can be retracted.
    retracted = _link(control_plane_url, scope, "alice", to_key=K1, tombstone=True)
    assert retracted.status_code == 200, retracted.text
