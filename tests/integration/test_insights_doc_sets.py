"""`insights.query` over named document sets against a running server: a set holds the
documents a `knowledge.search` ordered by date lists with the same filters, paged to its
end, and no text; a statement and its sets must name each other; and two calls that send
a set of the same name each read only their own members.

Skipped under Loom Lite, where no analyst user runs a statement."""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
import pytest

from tests.fixtures.read_surface import WHOLE_ID_DECOY, WHOLE_ID_MATCH, WHOLE_ID_NEEDLE
from tests.integration._resources import past_rate_limit_sync, unique_org

pytestmark = pytest.mark.lite_differs(
    "insights.query answers 503 ANALYSIS_UNAVAILABLE: SQL access runs as the analyst user, "
    "which chDB does not have"
)

NS = "docs"
COLUMNS = ["source_uri", "title", "tags", "source_link", "dated_at", "created_at"]
MATCH = {f"match-{n}" for n in range(len(WHOLE_ID_MATCH))}
DECOY = {f"decoy-{n}" for n in range(len(WHOLE_ID_DECOY))}
OOM = "the worker ran out of memory at noon"


def _post(base: str, token: str, op: str, body: dict[str, Any]) -> httpx.Response:
    """One call, sent again after a rate limit: these tests are about what a call reads."""
    return past_rate_limit_sync(
        lambda: httpx.post(
            f"{base}/v1/{op}", json=body, headers={"Authorization": f"Bearer {token}"}, timeout=60
        )
    )


def _write(base: str, token: str, org: str, docs: dict[str, tuple[str, list[str]]]) -> None:
    """One document per entry of `docs`, its address the key, its text and tags the value."""
    entries = [
        {"source_uri": uri, "title": uri, "content": text, "tags": tags}
        for uri, (text, tags) in docs.items()
    ]
    body = {"org": org, "namespace": NS, "entries": entries, "replace": True}
    r = _post(base, token, "knowledge.bulk_add", body)
    assert r.status_code == 200, r.text


def _query(
    base: str, token: str, org: str, sql: str, sets: dict[str, Any] | None
) -> httpx.Response:
    """A call of `sql` with `sets`, waiting out the replica's first probe of the form a
    set takes (OVERLOADED with a retry)."""
    body = {"org": org, "namespace": NS, "sql": sql, "doc_sets": sets}
    for _ in range(30):
        r = _post(base, token, "insights.query", body)
        if r.status_code != 503 or r.json()["detail"]["code"] != "OVERLOADED":
            return r
        time.sleep(float(r.json()["detail"].get("retry_after_s") or 1))
    return r


def _answer(base: str, token: str, org: str, sql: str, sets: dict[str, Any]) -> dict[str, Any]:
    r = _query(base, token, org, sql, sets)
    assert r.status_code == 200, r.text
    answer = r.json()
    assert "ignored_args" not in answer, answer["ignored_args"]
    return dict(answer)


def _listed(base: str, token: str, org: str, filters: dict[str, Any]) -> list[str]:
    """The addresses a `knowledge.search` ordered by date lists with `filters`, two a page,
    followed by its cursor to the end."""
    body = {
        "org": org,
        "namespace": NS,
        "namespace_scope": "this",
        "query": "",
        "search_mode": "lexical",
        "order": "recent",
        "top_k": 2,
        **filters,
    }
    seen: list[str] = []
    cursor = None
    while True:
        r = _post(base, token, "knowledge.search", body | ({"cursor": cursor} if cursor else {}))
        assert r.status_code == 200, r.text
        page = r.json()
        seen += [hit["source_uri"] for hit in page["results"]]
        if not (cursor := page.get("next_cursor")):
            return list(dict.fromkeys(seen))


_MEMBERS = "SELECT arraySort(groupArray(source_uri)) FROM docs_ids"


def test_a_set_holds_what_the_search_by_date_lists_paged_to_its_end(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    # Fails when a set keeps a document the same search leaves out or leaves out one it
    # lists past its first page, when a whole-identifier set keeps a longer identifier, or
    # when the statement and its digest leave the set out.
    org = unique_org("insights-sets")
    token = mint_test_token(org=org, namespaces=[NS])
    _write(
        control_plane_url,
        token,
        org,
        {
            **{f"match-{n}": (text, ["ids"]) for n, text in enumerate(WHOLE_ID_MATCH)},
            **{f"decoy-{n}": (text, ["ids"]) for n, text in enumerate(WHOLE_ID_DECOY)},
            "other": ("ref no identifier here", ["ids"]),
        },
    )
    for filters, expected in (
        ({"contains": WHOLE_ID_NEEDLE, "contains_whole": True}, MATCH),
        ({"contains": WHOLE_ID_NEEDLE}, MATCH | DECOY),
        ({"tags": ["ids"]}, MATCH | DECOY | {"other"}),
    ):
        listed = _listed(control_plane_url, token, org, filters)
        assert sorted(listed) == sorted(expected), filters
        answer = _answer(control_plane_url, token, org, _MEMBERS, {"ids": filters})
        assert answer["rows"] == [[sorted(expected)]], filters
        (report,) = answer["doc_sets"]
        assert (report["name"], report["documents"], report["from_mirrors"]) == (
            "ids",
            len(expected),
            0,
        )
        assert report["form"] in ("external", "parameter") and not report["truncated"]
        assert answer["coverage"]["complete"] is True
        statement = answer["statement"]
        assert statement.startswith("-- doc_set ids: {") and statement.endswith("\n" + _MEMBERS)
        digest = hashlib.sha256(statement.encode()).hexdigest()[:16]
        assert answer["sql_digest"] == f"sha256:{digest}/{len(statement)}"


def test_a_set_has_six_columns_and_no_text(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    org = unique_org("insights-sets-columns")
    token = mint_test_token(org=org, namespaces=[NS])
    _write(control_plane_url, token, org, {"oom": (OOM, ["incident"])})
    answer = _answer(control_plane_url, token, org, "SELECT * FROM docs_oom", {"oom": {}})
    assert [c["name"] for c in answer["columns"]] == COLUMNS
    ((uri, title, tags, *_),) = answer["rows"]
    assert (uri, title) == ("oom", "oom") and "incident" in tags
    assert "ran out of memory" not in str(answer)


def test_a_statement_and_its_sets_must_name_each_other(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    org = unique_org("insights-sets-names")
    token = mint_test_token(org=org, namespaces=[NS], roles=["viewer"])
    for sql, sets, reason, name in (
        ("SELECT count() FROM docs_b", {"a": {}}, "doc_set_unsupplied", "b"),
        ("SELECT 1", {"a": {}}, "doc_set_unreferenced", "a"),
    ):
        r = _query(control_plane_url, token, org, sql, sets)
        assert r.status_code == 422, r.text
        detail = r.json()["detail"]
        assert (detail["code"], detail["reason"], detail["name"]) == (
            "VALIDATION_FAILED",
            reason,
            name,
        )
    # Without sets, a name that merely looks like one is judged as before.
    ran = _query(
        control_plane_url, token, org, "SELECT count() AS docs_n FROM loom.documents", None
    )
    assert ran.status_code == 200, ran.text
    assert ran.json()["doc_sets"] == [] and ran.json()["statement"] == ""


def test_two_calls_with_a_set_of_one_name_read_their_own_members(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    # Fails when one call's set reaches another call's statement, or a set takes in a
    # document of another org.
    callers = []
    for label, count in (("insights-sets-one", 2), ("insights-sets-two", 3)):
        org = unique_org(label)
        token = mint_test_token(org=org, namespaces=[NS])
        _write(control_plane_url, token, org, {f"oom-{n}": (OOM, []) for n in range(count)})
        callers.append((org, token, count))
    sql = "SELECT count() FROM docs_a"
    sets = {"a": {"contains": "out of memory"}}
    with ThreadPoolExecutor(max_workers=2) as pool:
        answers = list(
            pool.map(lambda c: _answer(control_plane_url, c[1], c[0], sql, sets), callers)
        )
    for (_, _, count), answer in zip(callers, answers, strict=True):
        assert answer["rows"] == [[count]]
        assert answer["doc_sets"][0]["documents"] == count
