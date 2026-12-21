"""Ranking preferences and the rewrite leg against a running server and its ClickHouse:
`prefer` reorders the hits the legs ranked and never removes one, a search ordered by
date keeps its date order and names `prefer` served as none, and `rewrite: "on"` under
`search_rewrite_enabled` off is served off and named in `applied`, on `knowledge.search`
and on `search.query` alike.

Each test writes its documents fresh in its own org, so they sit in a part that still
has its text index."""

from __future__ import annotations

import secrets
import string
from typing import Any

import httpx
import pytest

from tests.integration._resources import past_rate_limit, unique_org

pytestmark = pytest.mark.usefixtures("ch_target_required")

NS = "docs"


async def _post(c: httpx.AsyncClient, op: str, body: dict[str, Any]) -> dict[str, Any]:
    """The answer of `op`, sent again after a rate limit."""
    r = await past_rate_limit(lambda: c.post(f"/v1/{op}", json=body))
    assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
    answer = dict(r.json())
    assert "ignored_args" not in answer, answer["ignored_args"]
    return answer


async def _write(c: httpx.AsyncClient, org: str, docs: dict[str, str]) -> None:
    entries = [{"source_uri": uri, "content": text} for uri, text in docs.items()]
    await _post(c, "knowledge.bulk_add", {"org": org, "namespace": NS, "entries": entries})


async def _search(c: httpx.AsyncClient, org: str, word: str, **body: Any) -> dict[str, Any]:
    """A lexical `knowledge.search` of the test's namespace for `word`."""
    request = {
        "org": org,
        "namespace": NS,
        "query": word,
        "search_mode": "lexical",
        "namespace_scope": "this",
        "collapse_sections": False,
        "top_k": 10,
        **body,
    }
    return await _post(c, "knowledge.search", request)


def _uris(answer: dict[str, Any]) -> list[str]:
    return [hit["source_uri"] for hit in answer["results"]]


def _applied(answer: dict[str, Any], field: str) -> list[dict[str, Any]]:
    return [a for a in answer.get("applied", []) if a["field"] == field]


def _word() -> str:
    """A word of letters alone, which no other document of the run holds."""
    return "zq" + "".join(secrets.choice(string.ascii_lowercase) for _ in range(10))


def _docs(word: str) -> dict[str, str]:
    return {
        "lamps.md": f"The {word} lamp is trimmed at dusk by the keeper.",
        "tides.md": f"The {word} sluice opens two hours before the tide, {word} or not.",
        "bells.md": f"The {word} bell rings at noon.",
    }


@pytest.mark.asyncio
async def test_a_preference_reorders_the_hits_and_removes_none(control_plane_url: str) -> None:
    """Fails when `prefer` leaves a hit out, adds one, or names itself served otherwise
    in a search ranked by relevance."""
    org, word = unique_org("prefer-keeps"), _word()
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(c, org, _docs(word))
        plain = await _search(c, org, word)
        assert sorted(_uris(plain)) == ["bells.md", "lamps.md", "tides.md"]
        for prefer in (["recent"], ["current"], ["authoritative"], ["recent", "current"]):
            preferred = await _search(c, org, word, prefer=prefer)
            assert sorted(_uris(preferred)) == sorted(_uris(plain)), prefer
            assert _applied(preferred, "prefer") == [], prefer
        assert _uris(await _search(c, org, word, prefer=[])) == _uris(plain)


@pytest.mark.asyncio
async def test_a_search_ordered_by_date_keeps_its_order_and_names_prefer(
    control_plane_url: str,
) -> None:
    """Fails when `prefer` moves a hit of a search ordered by date, or that search does
    not say it served no preference."""
    org, word = unique_org("prefer-recent"), _word()
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(c, org, _docs(word))
        dated = await _search(c, org, word, order="recent")
        preferred = await _search(c, org, word, order="recent", prefer=["recent"])
        assert _uris(preferred) == _uris(dated)
        (entry,) = _applied(preferred, "prefer")
        assert (entry["requested"], entry["served"], entry["reason"]) == (
            ["recent"],
            [],
            "order_recent",
        )


@pytest.mark.asyncio
async def test_a_rewrite_the_deployment_turned_off_is_served_off(control_plane_url: str) -> None:
    """Fails when `rewrite: "on"`, with `search_rewrite_enabled` off, changes the hits or
    reads as served, on `knowledge.search` or `search.query`."""
    org, word = unique_org("rewrite-off"), _word()
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        await _write(c, org, _docs(word))
        plain = await _search(c, org, word)
        rewritten = await _search(c, org, word, rewrite="on")
        assert _uris(rewritten) == _uris(plain)
        (entry,) = _applied(rewritten, "rewrite")
        assert (entry["requested"], entry["served"], entry["setting"]) == (
            "on",
            "off",
            "search_rewrite_enabled",
        )
        assert _applied(plain, "rewrite") == []
        unified = await _post(
            c,
            "search.query",
            {
                "org": org,
                "namespace": NS,
                "query": word,
                "namespace_scope": "this",
                "min_similarity": 0,
                "sections": ["knowledge"],
                "rewrite": "on",
            },
        )
        (entry,) = _applied(unified, "rewrite")
        assert (entry["served"], entry["setting"]) == ("off", "search_rewrite_enabled")
