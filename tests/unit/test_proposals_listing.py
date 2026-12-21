"""`memory.proposals` locates the pending rows with no value and reads a preview only for
the rows it returns: the fetch names the page, a `high` row is never fetched, the graded
counts bind their keys in slices, and the answer is the one-statement listing's. Each
returned row names the other keys whose pending proposal holds the same stored hash. A
cursor reads the page after a located row and reads back only in the request it was
issued for."""

from __future__ import annotations

import base64
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from server.core import ch_params
from server.core.errors import ValidationError as Refused
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.api.models_proposals import (
    MemoryProposalsInput,
    MemoryProposalsOutput,
    ProposalCitationCheck,
)
from server.memory.app import capture_review, proposals, proposals_ops
from server.memory.domain import served_label
from server.memory.domain.proposal_advice import REASON_TITLES
from server.memory.domain.proposal_policy import ProposalPolicy
from server.memory.store import proposals as store
from server.observability import degradations
from server.settings import settings
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl, run
from tests.unit.session_reach_fakes import every_session

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

_DEPLOY, _SECRET, _TEA, _LONG, _MINE, _THEIRS, _GONE, _ELSEWHERE, _REJECTED, _ACCEPTED = (
    f"00000000-0000-0000-0000-0000000000{i:02d}" for i in range(1, 11)
)
_HASH = "ab" * 32
# What only the locate statement holds, and what only the same-text statement holds.
_LOCATE, _SAME_TEXT = "LIMIT {cap:UInt32}", "groupArraySorted"
_OWN_USER = ReadFilters(scope="own_user", user_id="u", session_id=None)
_OWN_SESSION = ReadFilters(scope="own_session", user_id="u", session_id="s1")
_POLICY = ProposalPolicy(mode="auto", min_passes=2, max_fails=0, reject_after_fails=2)
# When the listing is read: every fixture row has waited more than 14 days.
_NOW = datetime(2026, 2, 1)
# 600 bytes of two-byte characters, then enough to pass the stored preview's 2,048 bytes.
_LONG_VALUE = "é" * 300 + "x" * 2000


def _sha(mid: str) -> str:
    """The stored hash of a fixture row: one a memory id, as each holds its own text."""
    return mid[-2:] * 32


def _memory_row(
    mid: str,
    key: str,
    value: str,
    *,
    ns: str = "n",
    agent: str = "a",
    user: str = "-",
    session: str = "-",
    kind: str = "lesson",
    status: str = "proposed",
    sensitivity: str = "",
    actor: str = "human:alice",
    tags: tuple[str, ...] = (),
    conflict_with: tuple[str, ...] = (),
    created: str = "2026-01-01 00:00:00",
    version: int = 1,
    tombstoned: bool = False,
    sha: str = "",
) -> str:
    gone = f"'{created}'" if tombstoned else "NULL"
    return (
        f"('o', '{ns}', '{agent}', '{user}', '{session}', '{mid}', '{key}', '{kind}', "
        f"'{value}', '{status}', '{sensitivity}', '{actor}', '{sha or _sha(mid)}', {list(tags)}, "
        f"{list(conflict_with)}, '{created}', '{created}', {version}, {gone})"
    )


_INSERT_MEMORY = (
    "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_id, "
    "memory_key, memory_type, value, status, sensitivity, actor, content_sha256, tags, "
    "conflict_with, created_at, updated_at, version, tombstoned_at) VALUES "
)
# The namespace `n`: four pending proposals, and beside them every row a listing leaves
# out. `lesson_deploy` holds an older version with another value, so a fetch that read
# the key and not the located version would answer the wrong text.
_MEMORY = _INSERT_MEMORY + ", ".join(
    [
        _memory_row(
            _DEPLOY,
            "lesson_deploy",
            "an earlier draft",
            user="u",
            session="s1",
            created="2026-01-05 00:00:00",
            version=2,
        ),
        _memory_row(
            _DEPLOY,
            "lesson_deploy",
            "deploy on Tuesday",
            user="u",
            session="s1",
            tags=("deploy", "ops"),
            conflict_with=(_MINE, _THEIRS),
            created="2026-01-05 00:00:00",
            version=3,
        ),
        _memory_row(
            _SECRET,
            "lesson_secret",
            "door code 4412",
            sensitivity="high",
            actor="process:session_contrast",
            created="2026-01-04 00:00:00",
        ),
        _memory_row(
            _TEA,
            "fact_tea",
            '"likes tea"',
            agent="b",
            user="v",
            session="s9",
            kind="fact",
            actor="human:bob",
            created="2026-01-03 00:00:00",
        ),
        _memory_row(_LONG, "lesson_long", _LONG_VALUE, created="2026-01-02 00:00:00"),
        _memory_row(_MINE, "mine", "decided", user="u", session="s1", status="active"),
        _memory_row(_THEIRS, "theirs", "decided", user="v", session="s9", status="active"),
        _memory_row(_GONE, "lesson_gone", "deleted", tombstoned=True),
        _memory_row(_ELSEWHERE, "lesson_elsewhere", "another namespace", ns="n2"),
        _memory_row(_REJECTED, "lesson_rejected", "turned down", status="rejected"),
        _memory_row(_ACCEPTED, "lesson_accepted", "on trial"),
        _memory_row(_ACCEPTED, "lesson_accepted", "accepted", status="active", version=2),
    ]
)


def _run_row(run_id: str, user: str, session: str, used: list[str], grade: str) -> str:
    return (
        f"('o', 'n', 'a', '{user}', '{session}', '{run_id}', 'completed', {used}, "
        f"'{grade}', '2026-01-06 03:04:05.000', 1)"
    )


# `lesson_deploy` passed twice for user `u`; `fact_tea` failed twice; `lesson_long` passed once.
_RUNS = (
    "INSERT INTO loom.agent_runs (org, namespace, agent, user_id, session_id, run_id, "
    "status, memories_used, grade, graded_at, version) VALUES "
    + ", ".join(
        [
            _run_row("r1", "u", "s1", ["lesson_deploy", "lesson_long"], "pass"),
            _run_row("r2", "u", "s2", ["lesson_deploy"], "pass"),
            _run_row("r3", "v", "s9", ["fact_tea"], "fail"),
            _run_row("r4", "-", "-", ["fact_tea"], "fail"),
        ]
    )
)
_USAGE = (
    "INSERT INTO loom.memory_usage_totals (memory_id, org, namespace, evidence_count, "
    "recall_count, used_count, harm_count, last_recalled_at, bumped_at) VALUES "
    f"('{_DEPLOY}', 'o', 'n', 0, 0, 2, 1, '2026-01-06 00:00:00', '2026-01-06 00:00:00'), "
    f"('{_DEPLOY}', 'o', 'n', 0, 0, 1, 0, '2026-01-06 00:00:00', '2026-01-06 00:00:00'), "
    f"('{_TEA}', 'o', 'n', 0, 0, 1, 0, '2026-01-06 00:00:00', '2026-01-06 00:00:00')"
)
# Not folded on insert: a key's older version is stored beside its newer one, as it is
# until a merge.
_SETUP = (
    "SET optimize_on_insert = 0",
    ddl("memory"),
    ddl("memory_versions"),
    ddl("agent_runs"),
    ddl("memory_usage_totals"),
    # The namespace holds no regression suite: no proposal lists checks.
    ddl("knowledge_suites"),
    _MEMORY,
    _RUNS,
    _USAGE,
)

# The listing as one statement, which reads a value under FINAL for every row it scans:
# the reference the locate and the fetch are compared with.
_ONE_STATEMENT = """
    SELECT memory_key, toString(memory_id) AS mid, content_sha256, agent, user_id, session_id,
           actor, memory_type,
           if(sensitivity = 'high', '', substring(value, 1, 400)) AS preview, sensitivity,
           tags, toString(created_at) AS created, conflict_with,
           cross_promoted_from_namespace AS copied_from, source_trace, source_class,
           toUnixTimestamp(updated_at) AS updated, pinned, verified_by, verified_sha256
    FROM loom.memory FINAL
    WHERE org = {org:String} AND namespace = {ns:String}
      AND tombstoned_at IS NULL AND status = 'proposed'
    ORDER BY created_at DESC, memory_id DESC
    LIMIT {cap:UInt32}
"""


# The capture review fields of an answer that is not a count of `mine`, nor a `mine` page,
# and the legend of a page whose proposals carry no label.
_NOT_MINE = {"expiring_3d": 0, "corrected_7d": 0, "capture_ttl_days": 0, "legend": ""}


def _reasons(*codes: str) -> list[dict[str, str]]:
    return [{"code": code, "title": REASON_TITLES[code]} for code in codes]


def _answer(
    mid: str,
    key: str,
    preview: str,
    created: str,
    *,
    graded: tuple[int, int] = (0, 0),
    used: tuple[int, int] = (0, 0),
    ready: str = "",
    advice: str = "",
    reasons: tuple[str, ...] = ("untested", "stale"),
    **fields: Any,
) -> dict[str, Any]:
    """One proposal as the one-statement listing answers it, with the advice on it."""
    answer = {
        "memory_key": key,
        "memory_id": mid,
        "content_sha256": _sha(mid),
        "agent": "a",
        "actor": "human:alice",
        "memory_type": "lesson",
        "value_preview": preview,
        "sensitivity": "",
        "tags": [],
        "created_at": created,
        "graded_passes": graded[0],
        "graded_fails": graded[1],
        "last_graded_at": "2026-01-06 03:04:05.000" if any(graded) else "",
        "graded_set_aside": 0,
        "used_count": used[0],
        "harm_count": used[1],
        # No row of the fixture was written again with the same text.
        "seen_count": 1,
        "ready": ready,
        "conflict_with": [],
        "advice": advice,
        "advice_reasons": _reasons(*reasons),
        "checks": None,
        "copied_from": "",
        "copy_rule": "",
        # No row of the fixture cites a document.
        "citation_check": None,
        # No row of the fixture carries a trace or a stamped class.
        "source": {"source_class": "", "kind": "manual", "refs": [], "state": "not_recorded"},
        # No two rows of the fixture hold one text.
        "same_text_keys": [],
        "same_text_total": 0,
        # Only a `mine` listing serves the tags a keep writes, and what expires.
        "kept_tags": [],
        "expiring": False,
        # No row of the fixture is a capture: an accept flags every peer it names.
        "replaces": [],
        "replaces_total": 0,
        # No row of the fixture carries a speaker tag, a coding source or a decision.
        "said_by": "",
        "stage": "",
        "label": "",
    } | fields
    return answer | {"flagged_total": len(answer["conflict_with"])}


# The one-statement listing's answer for the namespace `n`, read by the whole namespace
# and recorded from it over `_SETUP`: newest first.
_ANSWERS = {
    "lesson_deploy": _answer(
        _DEPLOY,
        "lesson_deploy",
        "deploy on Tuesday",
        "2026-01-05 00:00:00",
        graded=(2, 0),
        used=(3, 1),
        ready="accept",
        # At the pass threshold, and blocked twice.
        reasons=("policy_ready", "contradicts_fact", "harm_reported"),
        tags=["deploy", "ops"],
        conflict_with=[_MINE, _THEIRS],
    ),
    "lesson_secret": _answer(
        _SECRET,
        "lesson_secret",
        "",
        "2026-01-04 00:00:00",
        content_sha256="",
        actor="process:session_contrast",
        sensitivity="high",
        reasons=("sensitive", "untested", "stale"),
    ),
    "fact_tea": _answer(
        _TEA,
        "fact_tea",
        '"likes tea"',
        "2026-01-03 00:00:00",
        graded=(0, 2),
        used=(1, 0),
        ready="reject",
        advice="reject",
        reasons=("policy_reject",),
        agent="b",
        actor="human:bob",
        memory_type="fact",
    ),
    # 400 bytes of the value: 200 of its two-byte characters.
    "lesson_long": _answer(
        _LONG,
        "lesson_long",
        "é" * 200,
        "2026-01-02 00:00:00",
        graded=(1, 0),
        reasons=("policy_unmet", "stale"),
    ),
}
# A row of another user is not named to a caller bound to user `u`, and a run in the
# caller's other session is not counted under `own_session`.
_OWN_USER_DEPLOY = _ANSWERS["lesson_deploy"] | {"conflict_with": [_MINE], "flagged_total": 1}
_OWN_SESSION_DEPLOY = _OWN_USER_DEPLOY | {
    "graded_passes": 1,
    "ready": "",
    "advice_reasons": _reasons("contradicts_fact", "harm_reported", "policy_unmet"),
}
_EVERY = list(_ANSWERS.values())
# The cases whose answer leaves rows it could have returned: each carries a cursor.
_CUT = {"a page", "a ready page"}
_UNCHANGED: list[tuple[str, ReadFilters, dict[str, Any], list[dict[str, Any]], int]] = [
    ("every proposal", WHOLE_NAMESPACE, {}, _EVERY, 4),
    ("a page", WHOLE_NAMESPACE, {"limit": 2}, _EVERY[:2], 4),
    ("ready", WHOLE_NAMESPACE, {"only": "ready"}, [_EVERY[0], _EVERY[2]], 4),
    ("a ready page", WHOLE_NAMESPACE, {"only": "ready", "limit": 1}, _EVERY[:1], 4),
    ("prefix and tags", WHOLE_NAMESPACE, {"prefix": "lesson_", "tags": ["deploy"]}, _EVERY[:1], 1),
    (
        "named keys",
        WHOLE_NAMESPACE,
        {"memory_keys": ["fact_tea", "lesson_long", "mine"]},
        _EVERY[2:],
        2,
    ),
    ("own_user", _OWN_USER, {}, [_OWN_USER_DEPLOY], 1),
    ("own_session", _OWN_SESSION, {}, [_OWN_SESSION_DEPLOY], 1),
    ("a count", WHOLE_NAMESPACE, {"count_only": True}, [], 4),
    ("a narrowed count", _OWN_USER, {"count_only": True, "prefix": "lesson_"}, [], 1),
]
_PAIRS = "{pairs:Array(Tuple(UUID, UInt64))}"
# The history read of the located rows, which gives each key its floor.
_HISTORY = "FROM loom.memory_versions"


@pytest.fixture
def listing(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Runs the handler on `ch` under `scope` and the fixture's policy, at `_NOW`, in a
    namespace that is the caller's own, so every capture is listed. `graded` answers the
    graded counts in place of their statement; the usage counters read empty unless
    `usage` leaves them to their statement."""

    async def _policy(*_a: Any, **_k: Any) -> ProposalPolicy:
        return _POLICY

    async def _own(*_a: Any) -> None:
        return None

    async def _no_usage(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(proposals, "policy_for", _policy)
    monkeypatch.setattr(capture_review, "visible_to", _own)
    monkeypatch.setattr(proposals_ops, "_now", lambda: _NOW)

    async def read(
        ch: Any,
        scope: ReadFilters = WHOLE_NAMESPACE,
        *,
        graded: dict[str, proposals.GradedCounts] | None = None,
        usage: bool = False,
        **asked: Any,
    ) -> MemoryProposalsOutput:
        async def _graded(*_a: Any, **_k: Any) -> dict[str, proposals.GradedCounts]:
            return graded or {}

        if graded is not None:
            monkeypatch.setattr(proposals, "graded_counts", _graded)
        if not usage:
            monkeypatch.setattr(proposals_ops, "_usage_counts", _no_usage)
        monkeypatch.setattr(proposals_ops, "get_client", lambda: ch)
        monkeypatch.setattr(proposals_ops, "request_scope", lambda: scope)
        return await proposals_ops.handle_memory_proposals(
            MemoryProposalsInput(**{"org": "o", "namespace": "n"} | asked)
        )

    return read


def _located(mid: str, key: str, version: int, *, sensitivity: str = "") -> dict[str, Any]:
    """A row as the locate statement answers it."""
    return {
        "memory_key": key,
        "mid": mid,
        "version": version,
        "content_sha256": _HASH,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "actor": "human:alice",
        "memory_type": "lesson",
        "sensitivity": sensitivity,
        "tags": [],
        "created": "2026-01-01 00:00:00",
        "conflict_with": [],
    }


def _text_of(mid: str, version: int) -> str:
    return f"text of {mid} at {version}"


def _pending(*rows: dict[str, Any]) -> RecordingCH:
    """A client whose locate answers `rows` and whose fetch answers a text for every
    pair it is asked for, so a pair bound by mistake would be served. The namespace
    holds no regression suite, and no two of its keys hold one text."""
    return (
        RecordingCH()
        .on("FROM loom.knowledge_suites ", [])
        # No key held other text before: every graded run of a key counts.
        .on(_HISTORY, [])
        .on(_SAME_TEXT, [])
        .on("FROM loom.memory FINAL", list(rows))
        .on(
            _PAIRS,
            lambda _sql, params: [
                {"mid": mid, "version": version, "preview": _text_of(mid, version)}
                for mid, version in params["pairs"]
            ],
        )
    )


_FIVE = [
    _located(mid, key, version)
    for mid, key, version in (
        (_DEPLOY, "one", 11),
        (_SECRET, "two", 12),
        (_TEA, "three", 13),
        (_LONG, "four", 14),
        (_MINE, "five", 15),
    )
]


async def test_the_fetch_names_only_the_returned_rows(listing: Any) -> None:
    """Fails when the fetch binds more (memory_id, version) pairs than the page holds, or
    reads a row `only` dropped."""
    ch = _pending(*_FIVE)
    out = await listing(ch, graded={}, limit=2)
    [fetch] = ch.statements(_PAIRS)
    assert fetch.params["pairs"] == [(_DEPLOY, 11), (_SECRET, 12)]
    assert out.total == 5
    assert [(p.memory_key, p.value_preview) for p in out.proposals] == [
        ("one", _text_of(_DEPLOY, 11)),
        ("two", _text_of(_SECRET, 12)),
    ]

    # `only` drops rows before the page is cut: the fetch names what the answer keeps.
    passed = proposals.GradedCounts(passes=2)
    ch = _pending(*_FIVE)
    out = await listing(ch, graded={"three": passed, "five": passed}, only="ready", limit=1)
    [fetch] = ch.statements(_PAIRS)
    assert fetch.params["pairs"] == [(_TEA, 13)]
    assert [(p.memory_key, p.value_preview) for p in out.proposals] == [
        ("three", _text_of(_TEA, 13))
    ]

    # No pending row, or none the answer keeps: no fetch at all.
    for rows, asked in (([], {}), (_FIVE, {"only": "ready"})):
        ch = _pending(*rows)
        assert (await listing(ch, graded={}, **asked)).proposals == []
        assert ch.statements(_PAIRS) == []

    # The largest page is one statement: its pairs fit one parameter.
    with pytest.raises(ValidationError):
        MemoryProposalsInput(org="o", namespace="n", limit=501)
    assert ch_params.fits([(_DEPLOY, 2**64 - 1)] * 500)


async def test_a_high_row_is_located_and_never_fetched(listing: Any) -> None:
    """Fails when the locate reads a value, or the fetch names a `high` row."""
    ch = _pending(_located(_DEPLOY, "plain", 7), _located(_SECRET, "secret", 8, sensitivity="high"))
    out = await listing(ch, graded={})
    [locate] = ch.statements(_LOCATE)
    assert "value" not in locate.sql
    [fetch] = ch.statements(_PAIRS)
    assert fetch.params["pairs"] == [(_DEPLOY, 7)]
    assert "sensitivity != 'high'" in fetch.sql and "FINAL" not in fetch.sql
    assert {
        p.memory_key: (p.sensitivity, p.value_preview, p.content_sha256) for p in out.proposals
    } == {"plain": ("", _text_of(_DEPLOY, 7), _HASH), "secret": ("high", "", "")}

    # A page of high rows alone sends no fetch.
    ch = _pending(_located(_SECRET, "secret", 8, sensitivity="high"))
    out = await listing(ch, graded={})
    assert [(p.memory_key, p.value_preview) for p in out.proposals] == [("secret", "")]
    assert ch.statements(_PAIRS) == []


async def test_a_located_row_the_fetch_does_not_answer_reads_unavailable(listing: Any) -> None:
    """Fails when a located row that is not `high` and whose text the fetch did not
    answer is served as a proposal that cites nothing: `citation_check` null and no
    degradation."""
    read, unread = _located(_DEPLOY, "read", 7), _located(_TEA, "unread", 9)
    secret = _located(_SECRET, "secret", 8, sensitivity="high")
    ch = (
        RecordingCH()
        .on("FROM loom.knowledge_suites ", [])
        # No key held other text before: every graded run of a key counts.
        .on(_HISTORY, [])
        .on(_SAME_TEXT, [])
        .on("FROM loom.memory FINAL", [read, unread, secret])
        # The version located for `unread` is not among the rows the fetch reads.
        .on(_PAIRS, [{"mid": _DEPLOY, "version": 7, "preview": _text_of(_DEPLOY, 7)}])
    )
    degradations.begin()
    out = await listing(ch, graded={})
    [fetch] = ch.statements(_PAIRS)
    assert fetch.params["pairs"] == [(_DEPLOY, 7), (_TEA, 9)]
    assert {p.memory_key: (p.value_preview, p.citation_check) for p in out.proposals} == {
        # Read, and it cites nothing.
        "read": (_text_of(_DEPLOY, 7), None),
        "unread": ("", ProposalCitationCheck(checked=False, reason="unavailable")),
        # A `high` row is never fetched: no text and no check, by contract.
        "secret": ("", None),
    }
    assert [note for note in degradations.current() if "citations_unread" in note] == [
        "memory.proposals: citations_unread (1 listed proposal's text was not read)"
    ]

    # Every located row read: no degradation.
    degradations.begin()
    await listing(_pending(read, unread, secret), graded={})
    assert not any("citations_unread" in note for note in degradations.current())


async def test_both_statements_stay_inside_the_callers_scope(listing: Any) -> None:
    """Fails when the locate, the fetch or the same-text read drops the org, the namespace
    or the read scope."""
    ch = _pending(*_FIVE[:1])
    await listing(ch, _OWN_SESSION, graded={})
    [locate] = ch.statements(_LOCATE)
    [fetch] = ch.statements(_PAIRS)
    [same] = ch.statements(_SAME_TEXT)
    for statement in (locate, fetch, same):
        for predicate in (
            "org = {org:String}",
            "namespace = {ns:String}",
            "user_id = {scope_uid:String}",
            "session_id = {scope_sid:String}",
        ):
            assert predicate in statement.sql
        assert {k: statement.params[k] for k in ("org", "ns", "scope_uid", "scope_sid")} == {
            "org": "o",
            "ns": "n",
            "scope_uid": "u",
            "scope_sid": "s1",
        }


async def test_long_keys_are_bound_in_chunks() -> None:
    """Fails when one statement carries every key of a full listing, which ClickHouse
    refuses past its field limit, or when a slice's counts are lost."""
    keys = [f"{i:04d}" + "k" * 400 for i in range(2000)]
    assert not ch_params.fits(keys)

    def _first_key_passed(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"key": params["pairs"][0][0], "passes": 1, "fails": 0, "last_graded_at": ""}]

    ch = RecordingCH().on("FROM loom.agent_runs FINAL", _first_key_passed)
    counts = await proposals.graded_counts(ch, "o", "n", keys, WHOLE_NAMESPACE)
    bound = [s.params["pairs"] for s in ch.statements("FROM loom.agent_runs FINAL")]
    assert len(bound) > 1 and all(ch_params.fits(part) for part in bound)
    # Every key is asked once, with no floor, and each slice's answer reaches the result.
    assert [pair for part in bound for pair in part] == [(key, 0) for key in keys]
    assert counts == {part[0][0]: proposals.GradedCounts(passes=1) for part in bound}


@needs_clickhouse
async def test_the_answer_is_unchanged_for_the_fixture_namespace(listing: Any) -> None:
    """Fails when the listing answers the fixture namespace differently from the
    one-statement listing: another row, order, total, preview, count or contradiction."""
    ch = LocalCH(*_SETUP)
    for name, scope, asked, expected, total in _UNCHANGED:
        out = await listing(ch, scope, usage=True, **asked)
        assert out.model_dump(mode="json", exclude={"next_cursor"}) == {
            "proposals": expected,
            "total": total,
            "policy": _POLICY.model_dump(mode="json"),
            **_NOT_MINE,
        }, name
        assert bool(out.next_cursor) == (name in _CUT), name


@needs_clickhouse
async def test_order_oldest_lists_the_longest_waiting_first(
    listing: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `order="oldest"` sorts the other way, or when the page or the scan cap
    is cut from the newest end and then turned around."""
    ch = LocalCH(*_SETUP)
    out = await listing(ch, usage=True, order="oldest")
    assert out.model_dump(mode="json") == {
        "proposals": _EVERY[::-1],
        "total": 4,
        "policy": _POLICY.model_dump(mode="json"),
        "next_cursor": "",
        **_NOT_MINE,
    }
    page = await listing(ch, usage=True, order="oldest", limit=2)
    assert [p.memory_key for p in page.proposals] == ["lesson_long", "fact_tea"]
    assert page.total == 4
    # `only` drops rows before the page is cut, from the oldest end too.
    ready = await listing(ch, usage=True, order="oldest", only="ready", limit=1)
    assert [p.memory_key for p in ready.proposals] == ["fact_tea"]

    # A queue past the scan cap: each order reads its own end of it.
    monkeypatch.setattr(settings, "memory_proposals_scan_cap", 2)
    capped = await listing(ch, usage=True, order="oldest")
    assert [p.memory_key for p in capped.proposals] == ["lesson_long", "fact_tea"]
    assert capped.total == 2
    newest = await listing(ch, usage=True)
    assert [p.memory_key for p in newest.proposals] == ["lesson_deploy", "lesson_secret"]


# The namespace `ties`: five proposals of one `created_at` second, stored in another
# order than their ids, with versions that follow neither.
_TIE_IDS = {
    "a": "00000000-0000-0000-0000-000000000101",
    "b": "00000000-0000-0000-0000-000000000102",
    "c": "00000000-0000-0000-0000-000000000103",
    "e": "00000000-0000-0000-0000-000000000104",
    "d": "00000000-0000-0000-0000-000000000105",
}
_TIES = _INSERT_MEMORY + ", ".join(
    _memory_row(_TIE_IDS[key], key, "a tie", ns="ties", created="2026-01-07 00:00:00", version=v)
    for key, v in (("c", 3), ("a", 2), ("d", 4), ("b", 1), ("e", 4))
)


async def _paged(listing: Any, ch: Any, **asked: Any) -> list[list[str]]:
    """The keys of each page of a listing, read until an answer carries no cursor."""
    pages: list[list[str]] = []
    cursor = ""
    for _ in range(50):
        out = await listing(ch, cursor=cursor, **asked)
        pages.append([p.memory_key for p in out.proposals])
        cursor = out.next_cursor
        if not cursor:
            return pages
    raise AssertionError("the listing never ended")


@needs_clickhouse
async def test_rows_of_one_second_page_in_id_order(listing: Any) -> None:
    """Fails when the proposals of one `created_at` second are not paged by id from the
    end `order` names: a row is listed twice, or never, or the pages come in the order
    the rows are stored."""
    ch = LocalCH(*_SETUP, _TIES)
    oldest = await _paged(listing, ch, graded={}, namespace="ties", order="oldest", limit=2)
    assert oldest == [["a", "b"], ["c", "e"], ["d"]]
    newest = await _paged(listing, ch, graded={}, namespace="ties", order="newest", limit=2)
    assert newest == [["d", "e"], ["c", "b"], ["a"]]


async def test_count_only_reads_no_source(listing: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a count locates a row, reads a source or answers a `source`."""
    ch = RecordingCH().on("SELECT count() AS n", [{"n": 1}])
    elsewhere = RecordingCH().install(monkeypatch)
    out = await listing(ch, count_only=True)
    assert out.total == 1 and out.proposals == []
    [count] = ch.calls
    assert "source_trace" not in count.sql and elsewhere.calls == []


async def test_a_listed_row_carries_the_source_its_trace_states(
    listing: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a listed row has no `source`, serves a class other than the one its
    row holds, a reference for a source the caller cannot read, or no
    `source_unavailable` reason for it; and when a page with no trace reads a source."""
    rows = [
        _located(_DEPLOY, "kept", 11)
        | {"source_trace": "conversation:t-kept", "source_class": "extracted"},
        _located(_TEA, "gone", 12)
        | {"source_trace": "conversation:t-gone", "source_class": "extracted"},
        _located(_SECRET, "secret", 13, sensitivity="high")
        | {"source_trace": "copy_rule:r1@3", "source_class": "imported"},
        _located(_LONG, "typed", 14) | {"source_class": "asserted"},
    ]
    ch = _pending(*rows)
    threads = RecordingCH().on("FROM loom.conversations", [{"thread_id": "t-kept"}])
    threads.install(monkeypatch)
    monkeypatch.setattr("server.knowledge.app.conversations.session_reach", every_session)
    out = await listing(ch, graded={})
    assert {p.memory_key: p.source.model_dump() for p in out.proposals if p.source} == {
        "kept": {
            "source_class": "extracted",
            "kind": "conversation",
            "refs": ["t-kept"],
            "state": "readable",
        },
        "gone": {
            "source_class": "extracted",
            "kind": "conversation",
            "refs": [],
            "state": "unavailable",
        },
        # A copy rule's marker is no source Loom can look up; a `high` row lists it too.
        "secret": {"source_class": "imported", "kind": "other", "refs": [], "state": "none"},
        "typed": {
            "source_class": "asserted",
            "kind": "manual",
            "refs": [],
            "state": "not_recorded",
        },
    }
    [read] = threads.calls
    assert read.params["tids"] == ["t-kept", "t-gone"]
    reasons = {p.memory_key: [r.code for r in p.advice_reasons] for p in out.proposals}
    assert [key for key, codes in reasons.items() if "source_unavailable" in codes] == ["gone"]

    # A page whose rows carry no trace reads no source.
    idle = RecordingCH().install(monkeypatch)
    out = await listing(_pending(*_FIVE), graded={})
    assert {p.source.state for p in out.proposals if p.source} == {"not_recorded"}
    assert idle.calls == []


async def test_count_only_ignores_order(listing: Any) -> None:
    """Fails when a count sent with an `order` is refused, locates a row, or counts with
    another statement than the same count without one."""
    counted = []
    for asked in ({}, {"order": "newest"}, {"order": "oldest"}):
        ch = RecordingCH().on("SELECT count() AS n", [{"n": 7}])
        out = await listing(ch, count_only=True, prefix="lesson_", **asked)
        # One read of the table, the count: no row is located and none is sorted.
        [count] = ch.statements("FROM loom.memory")
        assert "ORDER BY" not in count.sql
        counted.append((out.model_dump(mode="json"), count.sql, count.params))
    assert counted[0][0]["total"] == 7 and counted[0][0]["proposals"] == []
    assert counted[1] == counted[0] and counted[2] == counted[0]

    with pytest.raises(ValidationError):
        MemoryProposalsInput(org="o", namespace="n", order="key")


@needs_clickhouse
async def test_the_locate_and_the_fetch_return_the_single_statements_rows() -> None:
    """Fails when the two statements, run against one table, return other rows than the
    one statement: the located version's text, cut at the same byte, none for a `high`
    row. Fails too when the fetch answers a version other than the one a pair names."""
    ch = LocalCH(*_SETUP)
    old = run(list(_SETUP), _ONE_STATEMENT, {"org": "o", "ns": "n", "cap": 2000})
    located = await store.locate_pending(
        ch, "o", "n", prefix="", tags=[], keys=[], scope=WHOLE_NAMESPACE, cap=2000
    )
    pairs = [(r["mid"], int(r["version"])) for r in located]
    # Every located row is named, the high one too: the statement itself withholds it.
    previews = await store.fetch_previews(ch, "o", "n", pairs, WHOLE_NAMESPACE)
    assert (_SECRET, 1) in pairs and (_SECRET, 1) not in previews
    new = [
        {k: v for k, v in r.items() if k != "version"}
        | {
            "preview": previews[at].text
            if (at := (r["mid"], int(r["version"]))) in previews
            else ""
        }
        for r in located
    ]
    assert [r["memory_key"] for r in old] == list(_ANSWERS)
    assert new == old
    # The table holds the draft beside the located version, and a pair reads its own text.
    draft = await store.fetch_previews(ch, "o", "n", [(_DEPLOY, 2)], WHOLE_NAMESPACE)
    # With the text come the two columns that hold a citing proposal's references.
    assert draft == {(_DEPLOY, 2): store.Preview("an earlier draft", "", "")}


def _same(n: int, key: str, ns: str, sha: str = _HASH, **row: Any) -> str:
    """A pending row of the namespace `ns` that holds the hash `sha` under `key`."""
    mid = f"00000000-0000-0000-0000-0000000002{n:02d}"
    return _memory_row(mid, key, "one text", ns=ns, sha=sha, **row)


async def _marks(
    listing: Any, ns: str, rows: list[str], scope: ReadFilters = WHOLE_NAMESPACE, **asked: Any
) -> dict[str, tuple[list[str], int, bool]]:
    """What a listing of the namespace `ns`, which holds `rows`, says of each returned
    row, by its key and agent: the other keys it names, their total, and whether it
    carries the reason."""
    ch = LocalCH(*_SETUP, _INSERT_MEMORY + ", ".join(rows))
    out = await listing(ch, scope, namespace=ns, **asked)
    return {
        f"{p.memory_key}@{p.agent}": (
            p.same_text_keys,
            p.same_text_total,
            "same_text_pending" in [r.code for r in p.advice_reasons],
        )
        for p in out.proposals
    }


_UNMARKED: tuple[list[str], int, bool] = ([], 0, False)


@needs_clickhouse
async def test_two_keys_with_one_hash_name_each_other(listing: Any) -> None:
    """Fails when either row of a pair lacks the other's key, a total of 1 or the reason,
    or when a key with another hash is marked."""
    # One second holds the three, so the listing goes by id: a row of the pair comes first.
    rows = [_same(2, "a", "pair"), _same(3, "b", "pair"), _same(1, "c", "pair", sha="cd" * 32)]
    assert await _marks(listing, "pair", rows) == {
        "a@a": (["b"], 1, True),
        "b@a": (["a"], 1, True),
        "c@a": _UNMARKED,
    }
    # The mark is the same when the listing is narrowed to one key of the pair, and
    # when the page holds one row of it.
    assert await _marks(listing, "pair", rows, memory_keys=["a"]) == {"a@a": (["b"], 1, True)}
    assert await _marks(listing, "pair", rows, prefix="b") == {"b@a": (["a"], 1, True)}
    [mark] = (await _marks(listing, "pair", rows, limit=1)).values()
    assert mark[1:] == (1, True)


@needs_clickhouse
async def test_a_high_row_is_never_marked_or_named(listing: Any) -> None:
    """Fails when a `high` row that shares a hash with a plain row carries a key or a
    total, or the plain row names it or counts it."""
    rows = [_same(1, "plain", "high"), _same(2, "secret", "high", sensitivity="high")]
    assert await _marks(listing, "high", rows) == {"plain@a": _UNMARKED, "secret@a": _UNMARKED}


@needs_clickhouse
async def test_a_row_outside_the_scope_is_not_named(listing: Any) -> None:
    """Fails when a caller bound to one user is named, or counted, a row of another user
    that holds the same hash. A reader of the whole namespace is named both."""
    rows = [_same(1, "mine", "scoped", user="u"), _same(2, "theirs", "scoped", user="v")]
    assert await _marks(listing, "scoped", rows, _OWN_USER) == {"mine@a": _UNMARKED}
    assert await _marks(listing, "scoped", rows) == {
        "mine@a": (["theirs"], 1, True),
        "theirs@a": (["mine"], 1, True),
    }


@needs_clickhouse
async def test_two_rows_under_one_key_with_one_hash_are_not_marked(listing: Any) -> None:
    """Fails when two writers' pending rows of one key, which hold one hash, are counted
    as two keys."""
    rows = [_same(1, "k", "twice"), _same(2, "k", "twice", agent="b")]
    assert await _marks(listing, "twice", rows) == {"k@a": _UNMARKED, "k@b": _UNMARKED}


@needs_clickhouse
async def test_seven_keys_list_five_others_in_key_order_and_count_six(listing: Any) -> None:
    """Fails when a row lists more than five keys, its own key, an unsorted sample, or
    a total that stops at the keys listed."""
    stored = ["k4", "k1", "k7", "k3", "k6", "k2", "k5"]
    rows = [_same(n, key, "seven") for n, key in enumerate(stored, start=1)]
    marks = await _marks(listing, "seven", rows)
    assert marks == {
        f"{key}@a": ([k for k in sorted(stored) if k != key][:5], 6, True) for key in stored
    }
    # The last key in key order is not among the six read, and is still counted out.
    assert marks["k7@a"][0] == ["k1", "k2", "k3", "k4", "k5"]


@needs_clickhouse
async def test_an_unset_hash_is_never_compared(listing: Any) -> None:
    """Fails when two rows with the column default for a hash name each other."""
    rows = [_same(1, "a", "unset", sha="0"), _same(2, "b", "unset", sha="0")]
    assert await _marks(listing, "unset", rows) == {"a@a": _UNMARKED, "b@a": _UNMARKED}


async def test_a_page_of_unset_hashes_sends_no_comparison(listing: Any) -> None:
    """FixedString padding can reach the listing on text as well as bytes."""

    def _every_hash(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [{"hash": h, "n": 2, "first_keys": ["a", "b"]} for h in params["hashes"]]

    located = [
        _located(_DEPLOY, "a", 1) | {"content_sha256": "0"},
        _located(_TEA, "b", 1) | {"content_sha256": ""},
        _located(_SECRET, "c", 1, sensitivity="high"),
        _located(_LONG, "d", 1) | {"content_sha256": "0".ljust(64, "\x00")},
        _located(_MINE, "e", 1) | {"content_sha256": "\x00" * 64},
    ]
    ch = (
        RecordingCH()
        .on("FROM loom.knowledge_suites ", [])
        # No key held other text before: every graded run of a key counts.
        .on(_HISTORY, [])
        .on(_SAME_TEXT, _every_hash)
        .on("FROM loom.memory FINAL", located)
        .on(_PAIRS, [])
    )
    out = await listing(ch, graded={})
    assert ch.statements(_SAME_TEXT) == []
    assert [(p.same_text_keys, p.same_text_total) for p in out.proposals] == [([], 0)] * 5


def _one_group(*keys: str) -> RecordingCH:
    """A client whose locate answers the first of `keys` and whose same-text read answers
    that every one of `keys` holds its hash."""
    group = [{"hash": _HASH, "n": len(keys), "first_keys": list(keys)}]
    return (
        RecordingCH()
        .on("FROM loom.knowledge_suites ", [])
        # No key held other text before: every graded run of a key counts.
        .on(_HISTORY, [])
        .on(_SAME_TEXT, group)
        .on("FROM loom.memory FINAL", [_located(_DEPLOY, keys[0], 11)])
        .on(_PAIRS, [])
    )


async def test_the_reason_blocks_no_advice(listing: Any) -> None:
    """Fails when a row ready to accept loses `accept` to the mark, or lists
    `same_text_pending` anywhere but last."""
    ch = _one_group("one", "two")
    [p] = (await listing(ch, graded={"one": proposals.GradedCounts(passes=2)})).proposals
    [same] = ch.statements(_SAME_TEXT)
    assert same.params["hashes"] == [_HASH] and "value" not in same.sql
    assert (p.ready, p.advice) == ("accept", "accept")
    assert (p.same_text_keys, p.same_text_total) == (["two"], 1)
    assert [r.code for r in p.advice_reasons] == ["policy_ready", "stale", "same_text_pending"]
    assert p.advice_reasons[-1].title == "Same text also proposed"


async def test_an_unread_comparison_is_degraded_and_marks_nothing(listing: Any) -> None:
    """Fails when a comparison that raises fails the listing, marks a row, gives the
    reason, or leaves `degraded` without `same_text_unread`."""

    def _down(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        raise RuntimeError("the comparison did not answer")

    ch = (
        RecordingCH()
        .on("FROM loom.knowledge_suites ", [])
        # No key held other text before: every graded run of a key counts.
        .on(_HISTORY, [])
        .on(_SAME_TEXT, _down)
        .on("FROM loom.memory FINAL", _FIVE)
        .on(_PAIRS, [])
    )
    degradations.begin()
    out = await listing(ch, graded={})
    assert len(out.proposals) == 5 and len(ch.statements(_SAME_TEXT)) == 1
    for p in out.proposals:
        assert (p.same_text_keys, p.same_text_total) == ([], 0)
        assert "same_text_pending" not in [r.code for r in p.advice_reasons]
    assert [note for note in degradations.current() if "same_text_unread" in note] == [
        "memory.proposals: same_text_unread (RuntimeError)"
    ]

    # A comparison that answers leaves no such note.
    degradations.begin()
    await listing(_one_group("one", "two"), graded={})
    assert not any("same_text_unread" in note for note in degradations.current())


async def test_count_only_makes_no_same_text_read(listing: Any) -> None:
    """Fails when a count compares a hash."""
    ch = RecordingCH().on("SELECT count() AS n", [{"n": 3}]).on(_SAME_TEXT, [])
    out = await listing(ch, count_only=True)
    assert out.total == 3 and out.proposals == []
    assert ch.statements(_SAME_TEXT) == [] and len(ch.calls) == 1


# ---------------------------------------------------------------- the cursor


_GRADED = "FROM loom.agent_runs FINAL"


def _queue(n: int) -> list[dict[str, Any]]:
    """`n` located rows, newest first: one a second, `k000` the newest."""
    return [
        _located(f"00000000-0000-0000-0000-{i:012d}", f"k{i:03d}", 1)
        | {"created": f"2026-01-01 00:{59 - i // 60:02d}:{59 - i % 60:02d}"}
        for i in range(n)
    ]


def _counted(statement: Any) -> list[str]:
    """The keys a graded-count statement binds, each beside its floor."""
    return [key for key, _floor in statement.params["pairs"]]


def _keyset(rows: list[dict[str, Any]], graded: Any = (), history: Any = ()) -> RecordingCH:
    """A client whose locate answers the rows of `rows`, which are newest first, that
    follow the position a statement binds, up to the cap it binds. Its graded-count
    statement answers `graded`: no graded run unless given. Its history statement
    answers `history`: no key held other text before unless given."""

    def locate(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        after = (params["at"], params["mid"]) if "at" in params else None
        left = [
            r
            for r in rows
            if after is None or (datetime.fromisoformat(r["created"]), r["mid"]) < after
        ]
        return left[: params["cap"]]

    return (
        RecordingCH()
        .on("FROM loom.knowledge_suites ", [])
        .on(_HISTORY, history if callable(history) else list(history))
        .on(_SAME_TEXT, [])
        .on(_GRADED, graded if callable(graded) else list(graded))
        .on("FROM loom.memory FINAL", locate)
        .on(_PAIRS, [])
    )


async def test_the_cursor_is_bound_to_scope_order_and_filters(listing: Any) -> None:
    """Fails when a cursor issued under one order, `only`, prefix, tag list, key list or
    read scope reads a page under another, or is refused under the request it was issued
    for, with the tags and keys in another order and another `limit`."""
    rows = _queue(6)
    passed = {r["memory_key"]: proposals.GradedCounts(passes=2) for r in rows}
    asked: dict[str, Any] = {
        "order": "newest",
        "only": "ready",
        "prefix": "k",
        "tags": ["x", "y"],
        "memory_keys": ["k000", "k001", "k002", "k003"],
    }
    first = await listing(_keyset(rows), _OWN_USER, graded=passed, limit=2, **asked)
    assert first.next_cursor
    for other in (
        {"order": "oldest"},
        {"only": ""},
        {"prefix": "k0"},
        {"tags": ["x"]},
        {"memory_keys": ["k000", "k001", "k002"]},
    ):
        ch = _keyset(rows)
        with pytest.raises(Refused, match="cursor is not one this op issued for this request"):
            await listing(ch, _OWN_USER, graded=passed, cursor=first.next_cursor, **asked | other)
        # Refused before any read of proposals.
        assert ch.calls == [], other
    other_user = ReadFilters(scope="own_user", user_id="v", session_id=None)
    for scope in (WHOLE_NAMESPACE, _OWN_SESSION, other_user):
        with pytest.raises(Refused):
            await listing(_keyset(rows), scope, graded=passed, cursor=first.next_cursor, **asked)
    # An edited cursor, which names another row under the first one's MAC, and two that
    # no deployment issued.
    raw = base64.urlsafe_b64decode(first.next_cursor).decode()
    assert rows[1]["mid"] in raw
    edited = base64.urlsafe_b64encode(raw.replace(rows[1]["mid"], rows[3]["mid"]).encode())
    for forged in (edited.decode(), "bm90IGEgY3Vyc29y", "?"):
        with pytest.raises(Refused):
            await listing(_keyset(rows), _OWN_USER, graded=passed, cursor=forged, **asked)

    same = asked | {"tags": ["y", "x", "x"], "memory_keys": ["k003", "k002", "k001", "k000"]}
    ch = _keyset(rows)
    page = await listing(ch, _OWN_USER, graded=passed, limit=1, cursor=first.next_cursor, **same)
    [locate] = ch.statements(_LOCATE)
    assert "(created_at, memory_id) < ({at:DateTime}, {mid:UUID})" in locate.sql
    assert (locate.params["at"], locate.params["mid"]) == (
        datetime.fromisoformat(rows[1]["created"]),
        rows[1]["mid"],
    )
    assert [p.memory_key for p in page.proposals] == ["k002"]


async def test_a_full_page_below_the_scan_cap_skips_no_row(listing: Any) -> None:
    """Fails when the cursor of a full page stands at the last located row, not the last
    returned one: the second page of 120 pending rows would be empty."""
    rows = _queue(120)
    ch = _keyset(rows)
    pages = await _paged(listing, ch, limit=50)
    assert [len(page) for page in pages] == [50, 50, 20]
    assert [key for page in pages for key in page] == [r["memory_key"] for r in rows]
    # `total` counts from the cursor's position on.
    second = (await listing(ch, limit=50)).next_cursor
    assert (await listing(ch, limit=50, cursor=second)).total == 70
    # The oldest order reads on with the other comparison.
    old = _keyset(rows)
    first = await listing(old, order="oldest", limit=50)
    await listing(old, order="oldest", limit=50, cursor=first.next_cursor)
    locate = old.statements(_LOCATE)[-1]
    assert "(created_at, memory_id) > ({at:DateTime}, {mid:UUID})" in locate.sql
    assert "ORDER BY created_at ASC, memory_id ASC" in locate.sql


async def test_a_filter_that_empties_a_page_still_answers_a_cursor(
    listing: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an answer whose `only` kept none of the rows a locate at the scan cap
    read carries no cursor: the ready row past the cap would never be listed."""
    monkeypatch.setattr(settings, "memory_proposals_scan_cap", 4)
    rows = _queue(6)
    ready = {"k005": proposals.GradedCounts(passes=2)}
    ch = _keyset(rows)
    first = await listing(ch, graded=ready, only="ready")
    assert first.proposals == [] and first.total == 4 and first.next_cursor
    second = await listing(ch, graded=ready, only="ready", cursor=first.next_cursor)
    assert [p.memory_key for p in second.proposals] == ["k005"]
    # Two rows located, under the cap: the queue ended.
    assert second.total == 2 and second.next_cursor == ""


async def test_a_cursor_of_another_namespace_is_refused(listing: Any) -> None:
    """Fails when a cursor issued for one namespace or organization reads a page of
    another."""
    rows = _queue(3)
    first = await listing(_keyset(rows), limit=1)
    for other in ({"namespace": "n2"}, {"org": "o2"}):
        ch = _keyset(rows)
        with pytest.raises(Refused, match="cursor is not one this op issued for this request"):
            await listing(ch, limit=1, cursor=first.next_cursor, **other)
        assert ch.calls == []
    assert (await listing(_keyset(rows), limit=1, cursor=first.next_cursor)).proposals


async def test_without_only_the_counts_are_read_for_the_page(
    listing: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the graded-count statement binds a key that is not on the returned
    page, or the usage counters are asked for a row that is not."""
    rows = _queue(120)
    ch = _keyset(rows)
    asked: list[list[str]] = []

    async def _usage(_ch: Any, _org: str, _ns: str, ids: list[str]) -> dict[str, Any]:
        asked.append(ids)
        return {}

    out = await listing(ch, limit=50)
    [counts] = ch.statements(_GRADED)
    assert _counted(counts) == sorted(p.memory_key for p in out.proposals)
    # The second page, with the usage read recorded in place of the fixture's stand-in.
    monkeypatch.setattr(proposals_ops, "_usage_counts", _usage)
    out = await proposals_ops.handle_memory_proposals(
        MemoryProposalsInput(org="o", namespace="n", limit=50, cursor=out.next_cursor)
    )
    assert asked == [[p.memory_id for p in out.proposals]] and len(asked[0]) == 50
    assert _counted(ch.statements(_GRADED)[-1]) == sorted(p.memory_key for p in out.proposals)


async def test_with_only_the_counts_are_read_for_every_located_row(listing: Any) -> None:
    """Fails when `only: "ready"` reads the graded counts of the first `limit` located
    rows alone: a ready row past them would not be found."""
    rows = _queue(120)

    def _last_passed(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        return [
            {"key": key, "passes": 2, "fails": 0, "last_graded_at": ""}
            for key, _floor in params["pairs"]
            if key == "k119"
        ]

    ch = _keyset(rows, _last_passed)
    out = await listing(ch, only="ready", limit=50)
    [counts] = ch.statements(_GRADED)
    assert _counted(counts) == [r["memory_key"] for r in rows]
    assert [p.memory_key for p in out.proposals] == ["k119"]
    assert out.total == 120 and out.next_cursor == ""


def _identities(statement: Any) -> list[str]:
    """The keys of the identities a history statement binds."""
    return [key for _agent, _user, _session, key, _sha in statement.params["idents"]]


async def test_the_history_is_read_for_the_page_without_only_and_for_every_located_row_with_it(
    listing: Any,
) -> None:
    """Fails when the history statement binds an identity that is not on the returned
    page, when `only: "ready"` reads the history of the first `limit` rows alone, or when
    a floor the history answers does not reach the graded-count statement."""
    rows = _queue(120)
    ch = _keyset(rows, history=[{"memory_key": "k003", "floor": 1_700_000_000}])
    out = await listing(ch, limit=50)
    [history] = ch.statements(_HISTORY)
    assert _identities(history) == sorted(p.memory_key for p in out.proposals)
    # Each identity is the located row's own, with the hash the row holds.
    assert history.params["idents"][0] == ("a", "-", "-", "k000", _HASH)
    [counts] = ch.statements(_GRADED)
    assert dict(counts.params["pairs"]) == {
        p.memory_key: 1_700_000_000 if p.memory_key == "k003" else 0 for p in out.proposals
    }
    await listing(ch, only="ready", limit=50)
    assert _identities(ch.statements(_HISTORY)[-1]) == [r["memory_key"] for r in rows]
    assert dict(ch.statements(_GRADED)[-1].params["pairs"])["k003"] == 1_700_000_000


async def test_a_failed_history_read_fails_the_listing(listing: Any) -> None:
    """Fails when a listing whose history read raised is answered: its counts would be of
    text nobody knows the runs relied on."""

    def _down(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        raise ConnectionError("the history did not answer")

    ch = _keyset(_queue(3), history=_down)
    degradations.begin()
    with pytest.raises(ConnectionError, match="the history did not answer"):
        await listing(ch)
    assert ch.statements(_GRADED) == [] and degradations.current() == []


async def test_count_only_reads_no_history(listing: Any) -> None:
    """Fails when a count reads a history or a graded count."""
    ch = RecordingCH().on("SELECT count() AS n", [{"n": 3}])
    out = await listing(ch, count_only=True)
    assert out.total == 3 and out.proposals == []
    assert ch.statements(_HISTORY) == [] and ch.statements(_GRADED) == [] and len(ch.calls) == 1


async def test_count_only_with_a_cursor_is_refused(listing: Any) -> None:
    """Fails when a count sent with a cursor is answered: it would count the whole queue
    for a caller who asked for the rest of one."""
    rows = _queue(3)
    first = await listing(_keyset(rows), limit=1)
    ch = _keyset(rows)
    with pytest.raises(Refused, match="count_only counts every pending proposal; send no cursor"):
        await listing(ch, count_only=True, cursor=first.next_cursor)
    assert ch.calls == []


def test_the_rolling_upgrades_page_states_the_cursor_rule() -> None:
    """Fails when the rule on the proposals cursor leaves the rolling-upgrades page, stops
    naming the field and where an older build reports it, or carries a rule number in
    its text."""
    root = Path(__file__).resolve().parents[2]
    page = (root / "docs/architecture/rolling-upgrades.md").read_text()
    rule = re.search(
        r"^\d+\. \*\*The cursor of `memory\.proposals`\*\*(.*?)(?=^\d+\. \*\*|^## )",
        page,
        re.S | re.M,
    )
    assert rule is not None
    text = " ".join(rule.group(1).split())
    assert "`cursor`" in text and "`ignored_args`" in text and "`next_cursor`" in text
    assert "no migration" in text
    assert not re.search(r"\brule \d+", text)


async def test_a_mine_page_marks_the_rows_its_count_calls_expiring(
    listing: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a `mine` page marks other rows `expiring` than its `count_only` answer
    counts as `expiring_3d`, at the cutoff and on either side of it, when either answer
    omits `capture_ttl_days`, or when `corrected_7d` is read without `corrected`."""
    from datetime import timedelta

    from server.memory.domain.capture_review import epoch_seconds, expiring_before
    from server.memory.domain.provenance import pipeline_actor

    async def every_capture(*_a: Any) -> str:
        return ""

    monkeypatch.setattr(capture_review, "captures_of", every_capture)
    ttl = settings.memory_capture_proposal_ttl_days
    offer = _NOW - timedelta(days=1)
    cut = expiring_before(epoch_seconds(offer), now=epoch_seconds(_NOW), ttl_days=ttl)
    rows = [
        {**_located(mid, key, 1), "session_id": "s1", "updated": at}
        for mid, key, at in (
            (_DEPLOY, "one", cut - 1),
            (_SECRET, "two", cut),
            (_TEA, "three", cut + 1),
        )
    ]

    def counted(_sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        expiring = sum(1 for r in rows if r["updated"] < params["expiring_before"])
        return [{"waiting": len(rows), "expiring": expiring}]

    with pipeline_actor("process:sa:agent"):
        page = await listing(_pending(*rows), graded={}, mine=True, offered_before=offer)
        ch = RecordingCH().on("AS expiring", counted).on("tombstoned_at >=", [{"n": 2}])
        count = await listing(ch, mine=True, count_only=True, offered_before=offer)
        both = await listing(ch, mine=True, count_only=True, corrected=True)

    assert [(p.memory_key, p.expiring) for p in page.proposals] == [
        ("one", True),
        ("two", False),
        ("three", False),
    ]
    assert (count.total, count.expiring_3d, count.corrected_7d) == (3, 1, 0)
    assert (both.expiring_3d, both.corrected_7d) == (0, 2)
    assert page.capture_ttl_days == count.capture_ttl_days == ttl
    assert len(ch.statements("tombstoned_at >=")) == 1


async def test_each_proposal_says_who_said_it_and_the_page_explains_its_labels(
    listing: Any,
) -> None:
    """Fails when a listed proposal's `said_by`, `stage` or `label` is not what
    `memory_stage` and `served_label` read from its row (a pin or a person's attestation
    decides an assistant's rule), or when the answer's `legend` explains other labels
    than the page carries."""
    assistant = ["source:claude-code", "source_role:assistant"]
    floated = ["source:codex", "source_role:user", "decision:proposed"]
    attested = {"verified_by": "human:alice", "verified_sha256": _HASH}

    def row(mid: str, key: str, memory_type: str, tags: list[str], **cols: Any) -> dict[str, Any]:
        return {**_located(mid, key, 1), "memory_type": memory_type, "tags": tags, **cols}

    rows = [
        row(_DEPLOY, "idea", "preference", assistant),
        row(_SECRET, "pinned", "preference", assistant, pinned=1),
        row(_TEA, "attested", "preference", assistant, **attested),
        row(_LONG, "floated", "semantic", floated),
        row(_MINE, "adopted", "preference", [*assistant, "source_role:user"]),
        row(_THEIRS, "plain", "lesson", []),
    ]
    out = await listing(_pending(*rows), graded={})

    assert [(p.memory_key, p.said_by, p.stage, p.label) for p in out.proposals] == [
        ("idea", "assistant", "undecided", "(undecided, said=assistant)"),
        ("pinned", "assistant", "decided", ""),
        ("attested", "assistant", "decided", ""),
        ("floated", "user", "undecided", "(undecided)"),
        ("adopted", "mixed", "decided", ""),
        ("plain", "", "", ""),
    ]
    assert out.legend == (
        "undecided: put forward, never decided; said=assistant: said by the assistant, "
        "adopted by no user turn; lines marked undecided are not rules: ask the user before "
        "acting on one."
    )
    # Only the labels a page carries are explained: one `(undecided)` names no speaker.
    alone = await listing(_pending(rows[3]), graded={})
    assert alone.legend == served_label.legend(["(undecided)"])
    assert "said=assistant" not in alone.legend


async def test_a_capture_whose_keep_only_replaces_its_writers_row_records_no_conflict(
    listing: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a session memory whose keep replaces its writer's older row and flags
    nothing beside it carries `contradicts_fact`, or when one whose keep also flags
    another writer's row, or a proposal that is not a session memory, loses it."""
    from types import SimpleNamespace

    writer, other = "process:sa:agent", "process:sa:other"

    def live(mid: str, actor: str) -> SimpleNamespace:
        """A live row under the base key `deploy_day`, as `peer_heads` reads it."""
        return SimpleNamespace(
            memory_id=mid,
            memory_key="deploy_day",
            actor=actor,
            status="active",
            superseded_by="",
            pinned=False,
            lock_mode="",
            memory_type="semantic",
            agent="a",
            user_id="-",
            session_id="s1",
            sensitivity="",
            value=f"text of {mid}",
            content_sha256=_sha(mid),
            tags=[],
        )

    heads = {_MINE: live(_MINE, writer), _THEIRS: live(_THEIRS, other)}

    async def peer_heads(*_a: Any, **_k: Any) -> dict[str, Any]:
        return heads

    monkeypatch.setattr(capture_review, "peer_heads", peer_heads)

    def located(mid: str, key: str, *peers: str, capture: bool = True) -> dict[str, Any]:
        """The writer's proposal under `key` that contradicted `peers` on trial: a
        session memory captured in session `s2`, or a proposal of no session."""
        session = {"source_class": "extracted", "session_id": "s2"} if capture else {}
        return {**_located(mid, key, 1), "actor": writer, "conflict_with": list(peers), **session}

    rows = [
        located(_DEPLOY, "deploy_day_r0a1b2c", _MINE),
        located(_TEA, "deploy_day_r3d4e5f", _MINE, _THEIRS),
        located(_LONG, "deploy_day_plain", _MINE, capture=False),
    ]
    out = await listing(_pending(*rows), graded={})

    served = {
        p.memory_key: (
            [r.memory_id for r in p.replaces],
            p.flagged_total,
            [r.code for r in p.advice_reasons],
        )
        for p in out.proposals
    }
    assert served == {
        "deploy_day_r0a1b2c": ([_MINE], 0, ["untested", "stale"]),
        "deploy_day_r3d4e5f": ([_MINE], 1, ["contradicts_fact", "untested", "stale"]),
        "deploy_day_plain": ([], 1, ["contradicts_fact", "untested", "stale"]),
    }
