"""agent_events.args projection: identifiers verbatim, free
text digested, everything else dropped, identity never duplicated, bounded,
never raises."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from server.core import request_work as rw
from server.observability.event_args import (
    IDENTIFIER_KEYS,
    IDENTITY_KEYS,
    TEXT_KEYS,
    coverage_columns,
    project_args,
    project_result,
    request_work_columns,
)


def _sha16(payload: str) -> str:
    return hashlib.sha256(payload.encode()).hexdigest()[:16]


def test_identifiers_are_kept_verbatim_and_identity_is_not_duplicated():
    out = project_args(
        {
            "org": "acme",
            "namespace": "team",
            "agent": "bot",
            "user_id": "u",
            "session_id": "s",
            "run_id": "r",
            "memory_key": "prefs.editor",
            "memory_type": "preference",
            "top_k": 5,
            "pinned": True,
        }
    )
    assert out["memory_key"] == "prefs.editor"
    assert out["memory_type"] == "preference"
    assert out["top_k"] == "5"
    assert out["pinned"] == "true"
    assert not (set(out) & IDENTITY_KEYS), out
    assert "_sha256" in out


def test_free_text_is_digested_never_stored():
    value = "The user prefers vim keybindings and dark mode."
    out = project_args({"memory_key": "k", "value": value, "query": "vim"})
    assert out["value"] == f"sha256:{_sha16(value)}/{len(value)}"
    assert out["query"] == f"sha256:{_sha16('vim')}/3"
    joined = json.dumps(out)
    assert "prefers vim" not in joined
    assert "dark mode" not in joined


def test_same_arguments_same_digest_regardless_of_key_order():
    a = project_args({"memory_key": "k", "value": "v", "org": "o"})
    b = project_args({"org": "o", "value": "v", "memory_key": "k"})
    assert a == b
    assert a["_sha256"] == b["_sha256"]
    # identity fields do not participate in the whole-call digest
    c = project_args({"memory_key": "k", "value": "v", "org": "other"})
    assert c["_sha256"] == a["_sha256"]


def test_unknown_keys_and_nested_structures_are_dropped():
    out = project_args(
        {
            "memory_key": "k",
            "metadata": {"a": 1},
            "some_future_field": "x",
            "namespace_scope": {"mode": "all"},
        }
    )
    assert set(out) == {"_sha256", "memory_key"}


def test_lists_of_scalars_join_and_truncate():
    out = project_args({"tags": ["a", "b", "c"], "memory_ids": list(range(25))})
    assert out["tags"] == "a,b,c"
    assert out["memory_ids"].endswith(",+5")
    assert out["memory_ids"].startswith("0,1,2,")


def test_long_identifier_is_clipped_and_digest_carries_text_length():
    long_key = "k" * 1000
    out = project_args({"memory_key": long_key, "content": long_key})
    assert len(out["memory_key"]) == 200
    assert out["memory_key"].endswith("…")
    assert out["content"].endswith("/1000")


def test_dates_render_iso_and_messages_digest_as_json():
    when = datetime(2026, 9, 11, 20, 0, tzinfo=UTC)
    msgs = [{"role": "user", "content": "secret plans"}]
    out = project_args({"valid_at": when, "messages": msgs})
    assert out["valid_at"] == when.isoformat()
    canon = json.dumps(msgs, sort_keys=True, separators=(",", ":"))
    assert out["messages"] == f"sha256:{_sha16(canon)}/{len(canon)}"
    assert "secret" not in json.dumps(out)


def test_a_capture_held_for_review_is_projected():
    """Fails when the ledger cannot tell a capture held for its writer's review from one
    served at once: the share of held captures is read from `args['proposed']`."""
    held = project_args({"session_id": "s1", "proposed": True, "messages": [{"content": "x"}]})
    served = project_args({"session_id": "s1", "proposed": False})
    assert (held["proposed"], served["proposed"]) == ("true", "false")


def test_garbage_input_never_raises():
    assert project_args(None) == {}
    assert project_args("not a dict") == {}
    assert project_args({}) == {}

    class Weird:
        def __str__(self):
            raise RuntimeError("boom")

    out = project_args({"memory_key": Weird(), "value": Weird()})
    assert isinstance(out, dict)


def test_a_source_filter_is_stored_as_its_count_and_the_order_verbatim():
    """A search's sources and kinds are stored as how many it sent, never the names, and
    its order and date basis as sent: fails when a source name reaches the ledger."""
    out = project_args(
        {
            "query": "deploy",
            "sources": ["team-wiki", "runbooks"],
            "kinds": ["web"],
            "order": "recent",
            "date": "created",
        }
    )
    assert (out["sources"], out["kinds"]) == ("2", "1")
    assert (out["order"], out["date"]) == ("recent", "created")
    assert "team-wiki" not in json.dumps(out)
    assert "sources" not in project_args({"sources": "team-wiki"})


def test_refs_to_exclude_are_stored_as_their_count_and_the_fold_switches_verbatim():
    """Fails when a memory key a search leaves out reaches the ledger, or whether copies
    fold is not recorded."""
    sent = {"exclude": ["prefs/editor", "doc:x"], "dedupe": False, "collapse_documents": True}
    out = project_args({"query": "deploy", **sent})
    assert (out["exclude"], out["dedupe"], out["collapse_documents"]) == ("2", "false", "true")
    assert "prefs/editor" not in json.dumps(out)


def test_the_ranking_preferences_and_the_rewrite_switch_are_stored_as_sent():
    """Fails when a search's preferences or its rewrite switch, closed enums, are not
    recorded verbatim."""
    out = project_args({"query": "deploy", "prefer": ["recent", "current"], "rewrite": "on"})
    assert (out["prefer"], out["rewrite"]) == ("recent,current", "on")


def test_the_copies_a_search_folded_are_counted_once():
    """Fails when the folds are not summed, or a search that folded none records a zero."""
    folded = {"same_text": 2, "replaced": 1}
    knowledge = project_result(
        {"results": [], "dedupe_collapsed": folded}, op_name="knowledge.search"
    )
    search = project_result(
        {"knowledge": {"results": [], "dedupe_collapsed": folded}}, op_name="search.query"
    )
    assert knowledge["out_dedupe_collapsed"] == search["out_dedupe_collapsed"] == "3"
    none = project_result({"knowledge": {"results": []}}, op_name="search.query")
    assert "out_dedupe_collapsed" not in none


def test_bounded_entry_count():
    raw = {k: "x" for k in sorted(IDENTIFIER_KEYS)}
    raw.update({k: "y" for k in sorted(TEXT_KEYS)})
    out = project_args(raw)
    assert len(out) <= 32


def test_agent_event_row_carries_kind_and_args():
    from server.observability.events import AgentEvent

    e = AgentEvent(
        ts=datetime.now(UTC),
        org="o",
        namespace="n",
        agent="a",
        user_id="u",
        session_id="s",
        operation="memory.set",
        request_id="r",
        latency_ms=1,
        success=True,
        kind="request",
        args={"memory_key": "k"},
    )
    row = e.to_row()
    assert row["kind"] == "request"
    assert row["args"] == {"memory_key": "k"}
    # a worker row defaults to no args and must declare itself
    w = AgentEvent(
        ts=datetime.now(UTC),
        org="o",
        namespace="n",
        agent="-",
        user_id="-",
        session_id="-",
        operation="worker.x",
        request_id="",
        latency_ms=1,
        success=True,
        kind="worker",
    )
    assert w.to_row()["args"] == {}
    assert w.to_row()["kind"] == "worker"


def test_retrieval_outcome_fields_project_as_out_identifiers():
    """The search outcome (abstain, its code, fallback legs,
    calibrated risk) lands on agent_events so the wild abstain rate is a
    GROUP BY, not a log grep."""
    from server.observability.event_args import project_result

    out = project_result(
        {
            "results": [{"memory_key": "m1"}],
            "abstain": True,
            "abstain_code": "below_threshold",
            "fallback_rounds_used": 1,
            "retrieval_risk": "abstain",
            "retrieval_confidence": 0.1234,
            "route_agreement": 0.5,
            "summary_hits": 2,
            "abstain_reason": "free text never stored",
        }
    )
    assert out["out_abstain"] == "true"
    assert out["out_abstain_code"] == "below_threshold"
    assert out["out_fallback_rounds_used"] == "1"
    assert out["out_retrieval_risk"] == "abstain"
    assert out["out_retrieval_confidence"] == "0.1234"
    assert out["out_summary_hits"] == "2"
    assert "out_abstain_reason" not in out
    assert "out_results" not in out


def test_ask_consistency_verdict_is_projected_onto_the_ledger() -> None:
    """The answer-vs-citation verdict rides agent_events.args as
    out_consistency / out_consistency_score; the note (free text) does not."""
    from server.observability.event_args import project_result

    out = project_result(
        {
            "consistency": "contradicted",
            "consistency_score": 0.12,
            "consistency_note": "contradicts [m1]: blue",
            "answer": "long text",
        }
    )
    assert out["out_consistency"] == "contradicted"
    assert out["out_consistency_score"] == "0.12"
    assert "out_consistency_note" not in out and "out_answer" not in out


def test_every_memory_ask_identifier_key_reaches_the_row() -> None:
    """The result budget must hold every identifier key memory.ask returns; a
    shared cap below the key count would silently drop `out_source`,
    `out_summary_hits` and `out_timeline_rows`."""
    from server.memory.api.models_ask import MemoryAskOutput
    from server.observability.event_args import (
        _MAX_RESULT_ENTRIES,
        IDENTIFIER_KEYS,
        IDENTITY_KEYS,
        project_result,
    )

    keys = [
        k for k in MemoryAskOutput.model_fields if k in IDENTIFIER_KEYS and k not in IDENTITY_KEYS
    ]
    assert len(keys) <= _MAX_RESULT_ENTRIES - 8, "leave headroom for the next decision's key"
    out = MemoryAskOutput(answer="a", source="synthesized", route_reason="weak_top_hit")
    projected = project_result(out)
    assert (
        projected["out_source"] == "synthesized" and projected["out_route_reason"] == "weak_top_hit"
    )
    assert "out_timeline_rows" in projected and "out_summary_hits" in projected


def test_a_sectioned_search_records_its_hits_across_sections() -> None:
    from server.memory.api.models_loom_search import SearchOutput
    from server.observability.event_args import project_result
    from tests.unit._search_plan import SEARCHED

    answered = SearchOutput(
        memory={"results": [{"memory_key": "a"}, {"memory_key": "b"}]},
        knowledge={"results": [{"source_uri": "doc.md"}]},
        conversations={"error": "timeout", "results": []},
        coverage=SEARCHED,
    )
    assert project_result(answered)["out_section_hits"] == "3"
    empty = SearchOutput(memory={"results": []}, coverage=SEARCHED)
    assert project_result(empty)["out_section_hits"] == "0"
    # An abstaining memory section keeps its hits as evidence, not as an answer; the
    # profile section answers nearly any query by meaning, so it is not counted.
    abstained = SearchOutput(
        memory={"abstain": True, "results": [{"memory_key": "a"}]},
        profile={"results": [{"label": "role"}]},
        tracker={"verdict": "duplicate", "results": [{"number": 7}]},
        coverage=SEARCHED,
    )
    # The duplicate-check verdict answers whether a defect is filed, not a recall.
    assert project_result(abstained)["out_section_hits"] == "0"
    # A result with no sections records nothing.
    assert "out_section_hits" not in project_result({"results": [1, 2]})


def test_an_assistant_op_records_how_many_rows_it_found() -> None:
    from server.observability.event_args import project_result

    hits = {"results": [{"memory_key": "a"}, {"memory_key": "b"}]}
    assert project_result(hits, op_name="memory.search")["out_hits"] == "2"
    assert project_result({"entries": []}, op_name="memory.list")["out_hits"] == "0"
    # An abstention found nothing, whatever weak hits it keeps.
    abstained = {"abstain": True, "results": [{"memory_key": "a"}]}
    assert project_result(abstained, op_name="memory.ask")["out_hits"] == "0"
    # Other ops, and a call with no op name, carry none.
    assert "out_hits" not in project_result(hits, op_name="memory.bulk_get")
    assert "out_hits" not in project_result(hits)
    # An inspection finds the subject's own and read rows, nested in their views.
    inspected = {"own": {"newest": [{"memory_key": "a"}], "total": 4}, "others": {"newest": []}}
    assert project_result(inspected, op_name="memory.inspect")["out_hits"] == "1"
    empty = {"own": {"newest": [], "total": 0}, "others": {"newest": []}}
    assert project_result(empty, op_name="memory.inspect")["out_hits"] == "0"
    # A presence answer finds only where the symbol is present.
    absent = {"definitions": [], "presence": [{"verdict": "absent"}, {"verdict": "unknown"}]}
    assert project_result(absent, op_name="code.symbol")["out_hits"] == "0"
    present = {"definitions": [], "presence": [{"verdict": "present"}, {"verdict": "absent"}]}
    assert project_result(present, op_name="code.symbol")["out_hits"] == "1"
    # Only the presence answer is read by verdict: another list counts every row.
    findings = {"findings": [{"verdict": "absent"}, {"verdict": "ok"}]}
    assert project_result(findings, op_name="namespace.audit")["out_hits"] == "2"
    # A get's miss is its found flag, kept as it was.
    miss = project_result({"found": False, "tags": []}, op_name="memory.get")
    assert miss["out_found"] == "false" and "out_hits" not in miss


def test_a_worklist_answer_is_a_find_only_when_a_kind_holds_a_waiting_thing() -> None:
    from server.observability.event_args import project_result

    def hits(totals: list[int], **more: object) -> str:
        kinds = [{"kind": f"k{n}", "total": total} for n, total in enumerate(totals)]
        answer = {"kinds": kinds, "items": [], "entries": [], **more}
        return project_result(answer, op_name="namespace.worklist")["out_hits"]

    # A call that names no kind lists no row: the totals say whether anything waits.
    assert hits([3, 0, 1]) == "2"
    assert hits([0, 0, 0]) == "0"
    # A kind that was not read has no total and is no find.
    withheld = [{"kind": "review", "cause": "role", "listing_role": "admin", "code": ""}]
    assert hits([0, 0], not_listed=withheld) == "0"
    # A kind's row that carries no total is no find.
    answer = {"kinds": [{"kind": "conflict"}, {"kind": "proposal", "total": 0}]}
    assert project_result(answer, op_name="namespace.worklist")["out_hits"] == "0"


def test_an_outcome_records_whether_its_label_landed() -> None:
    from server.memory.api.models_temporal import MemoryOutcomeOutput
    from server.observability.event_args import project_result

    landed = MemoryOutcomeOutput(recorded=True, evidence_count_after=1)
    missed = MemoryOutcomeOutput(recorded=False, evidence_count_after=0)
    assert project_result(landed)["out_recorded"] == "true"
    assert project_result(missed)["out_recorded"] == "false"


def _citation_check_args(quote: str = "keeps every pinned row") -> dict:
    return {
        "org": "acme",
        "namespace": "kb",
        "citations": [{"ref": {"key": "runbooks/retention.md", "version": 3}, "quote": quote}],
    }


def test_a_citation_check_records_its_verdict_and_reason_counts() -> None:
    """The verdict mix of a deployment is a query on the ledger: both maps are on the
    row as `name=count` pairs, largest first, and an empty one is left off."""
    from server.knowledge.api.models_citations import CitationAnswer, KnowledgeCitationsCheckOutput
    from server.observability.event_args import project_result

    out = KnowledgeCitationsCheckOutput(
        citations=[
            CitationAnswer(verdict="found", recheck="0:12:" + "a" * 64, text_sha256="b" * 64),
            CitationAnswer(verdict="unchecked", reason="superseded"),
            CitationAnswer(verdict="unchecked", reason="missing"),
            CitationAnswer(verdict="unchecked", reason="superseded"),
        ],
        verdict_counts={"found": 1, "not_in_cited_revision": 0, "unchecked": 3},
        reason_counts={"superseded": 2, "missing": 1},
        note="n",
    )
    assert project_result(out, op_name="knowledge.citations.check") == {
        "out_verdict_counts": "unchecked=3,found=1,not_in_cited_revision=0",
        "out_reason_counts": "superseded=2,missing=1",
    }
    all_found = out.model_copy(update={"reason_counts": {}})
    assert "out_reason_counts" not in project_result(all_found)


def test_instructions_plan_offer_args_kept() -> None:
    """A plan's ledger row says whether it only counted rules and when the plugin last
    printed the offer, so offer → plan conversion is one query; the files, the remote
    URL and the target stay off the row."""
    out = project_args(
        {
            "org": "o",
            "count_only": True,
            "offer_shown_at": 1765500000,
            "files": [{"path": "AGENTS.md", "text": "PGPASSWORD=x"}],
            "repo": "https://u:t@github.com/o/r.git",
            "target_path": "AGENTS.md",
            "limit": 10,
        }
    )
    assert out["count_only"] == "true"
    assert out["offer_shown_at"] == "1765500000"
    assert not {"files", "repo", "target_path", "org"} & set(out), out


def test_a_citation_checks_quotes_are_digested_never_stored() -> None:
    raw = _citation_check_args()
    row = project_args(raw)
    payload = json.dumps(raw["citations"], sort_keys=True, separators=(",", ":"))
    assert row["citations"] == f"sha256:{_sha16(payload)}/{len(payload)}"
    assert "pinned" not in json.dumps(row)


def test_a_restricted_namespace_drops_the_citations_before_the_digest() -> None:
    """In a restricted namespace the quotes are removed before the row's digest is
    taken, so neither a `citations` entry nor `_sha256` covers them."""
    import server.identity.app.namespace_classification as nc
    from server.observability.event_args import redact_args

    nc.reset()
    nc._cache["acme"] = (1e12, frozenset({"kb"}))
    try:
        rows = [
            project_args(redact_args(_citation_check_args(quote), "acme", "kb"))
            for quote in ("keeps every pinned row", "another quote entirely")
        ]
    finally:
        nc.reset()
    assert all("citations" not in row for row in rows)
    assert rows[0]["_sha256"] == rows[1]["_sha256"]
    assert rows[0]["_sha256"] != project_args(_citation_check_args())["_sha256"]


# --- the size of a context pack on its event row ---------------------------------------


def _pack(tokens: int, sizes: dict[str, int]) -> Any:
    from server.memory.api.models_context import ContextBlock, ContextPackOutput

    blocks = [
        ContextBlock(
            label=f"recall.{name}",
            section=name,
            rendered="the section body",
            tokens_estimate=size,
            citations=[f"memory:home/{name}"],
        )
        for name, size in sizes.items()
    ]
    return ContextPackOutput(
        rendered="the section body",
        sections=dict.fromkeys(sizes, "the section body"),
        blocks=blocks,
        section_count=len(blocks),
        token_budget=1200,
        tokens_estimate=tokens,
    )


def test_a_pack_result_projects_its_tokens_and_sections() -> None:
    """Fails when `out_pack_tokens` differs from the answer's `tokens_estimate`, when a
    section's own estimate is missing from `out_pack_sections`, or when the row holds a
    section's text or citation."""
    from server.observability.event_args import project_result

    out = project_result(
        _pack(910, {"memories": 310, "other_namespaces": 400, "decisions": 200}),
        op_name="context.pack",
    )
    assert out["out_pack_tokens"] == "910"
    assert out["out_pack_sections"] == "other_namespaces=400,memories=310,decisions=200"
    stored = json.dumps(out)
    assert "the section body" not in stored and "memory:home" not in stored


def test_sections_are_packed_largest_first_and_bounded() -> None:
    """Fails when the sections are not ordered by size and then by name, or the packed
    text of sixteen sections of five digits each passes 400 characters."""
    from server.memory.domain.context_layout import _DEFAULT_SECTION_ORDER
    from server.observability.event_args import project_result

    sizes = {name: 10_000 + (n % 3) for n, name in enumerate(_DEFAULT_SECTION_ORDER)}
    assert len(sizes) == 16
    packed = project_result(_pack(99_999, sizes), op_name="context.pack")["out_pack_sections"]
    assert len(packed) <= 400
    ordered = sorted(sizes.items(), key=lambda kv: (-kv[1], kv[0]))
    assert packed == ",".join(f"{name}={size}" for name, size in ordered)


def test_a_marked_row_keeps_neither_key() -> None:
    """Fails when a row marked private keeps the pack's size or its section names."""
    from server.observability.event_args import marked_request_args

    args = {"out_pack_tokens": "910", "out_pack_sections": "memories=310", "out_ch_statements": "4"}
    assert marked_request_args(args) == {"out_ch_statements": "4"}


def test_another_ops_result_is_unchanged() -> None:
    """Fails when the result of another op that answers a `tokens_estimate` gains a key."""
    from server.observability.event_args import project_result

    pack = _pack(910, {"memories": 310})
    for op_name in ("memory.for_file", "code.context_pack", ""):
        out = project_result(pack, op_name=op_name)
        assert "out_pack_tokens" not in out and "out_pack_sections" not in out, op_name


def test_a_result_with_no_sections_still_records_the_event() -> None:
    """Fails when a pack whose `blocks` is empty, absent or of another shape raises in
    the projection, loses `out_pack_tokens` or the rest of the row, or writes a sections
    key; and when a size that is no count is written."""
    from server.observability.event_args import project_result

    base = _pack(42, {}).model_dump()
    absent = {k: v for k, v in base.items() if k != "blocks"}
    odd = [{**base, "blocks": "memories"}, {**base, "blocks": [7, {"section": 3}, None]}]
    for result in (base, absent, *odd):
        out = project_result(result, op_name="context.pack")
        assert out["out_pack_tokens"] == "42", result.get("blocks")
        assert "out_pack_sections" not in out
        assert out["out_token_budget"] == "1200"
    for size in (True, -1, "910", None):
        result = {**_pack(0, {"memories": 310}).model_dump(), "tokens_estimate": size}
        out = project_result(result, op_name="context.pack")
        assert "out_pack_tokens" not in out, size
        assert out["out_pack_sections"] == "memories=310"


def test_write_guard_is_projected() -> None:
    """Fails when a knowledge write's ledger row loses its guard or what it did: the share
    of guarded writes and of their conflicts is read from these keys."""
    from server.knowledge.api.models_knowledge import KnowledgeUpsertOutput
    from server.knowledge.domain.write_outcome import DocumentCurrent
    from server.observability.event_args import project_result

    args = project_args({"source_uri": "docs/a.md", "expected_revision": 6, "content": "x"})
    assert (args["source_uri"], args["expected_revision"]) == ("docs/a.md", "6")
    current = DocumentCurrent(revision=7, content_sha256="s", actor="human:dana", written_at=None)
    answer = KnowledgeUpsertOutput(
        doc_id="d",
        chunks_created=0,
        chunks_superseded=0,
        embedding_model="m",
        embedding_dim=4,
        outcome="conflict",
        revision=7,
        written=False,
        conflict=True,
        current=current,
        note="Not written.",
    )
    out = project_result(answer)
    assert (out["out_outcome"], out["out_written"], out["out_conflict"]) == (
        "conflict",
        "false",
        "true",
    )


def _lowered(uri: str, section_key: str | None, chunk: int = 0) -> tuple[str, str, int]:
    """Note a render's hit of `uri` in `docs`, lowered for a mark on `section_key`."""
    served = ("docs", uri, chunk)
    rw.note_lowered_hit(served, ("docs", uri), section_key)
    return served


def test_marked_sections_reach_the_ledger() -> None:
    """The knowledge hits a reply served lower for an open mark are named on its row,
    each once and at most ten; a comma in an address splits no entry and a long address
    keeps its section key."""
    bag = rw.begin()
    served = [_lowered("doc://a,b.md", "k"), _lowered("doc://" + "x" * 300, "kx")]
    served += [_lowered(f"doc://guide-{i}.md", f"k{i}") for i in range(12)]
    rw.note_served_hits([*served, _lowered("doc://guide-0.md", "k0", chunk=1)])
    marked = json.loads(request_work_columns(bag)["out_marked_sections"])
    assert marked == [
        "docs|doc://a,b.md#k",
        "docs|doc://" + "x" * 154 + "#kx",
        *(f"docs|doc://guide-{i}.md#k{i}" for i in range(8)),
    ]


def test_only_the_hits_a_reply_serves_reach_the_ledger() -> None:
    """Fails when a render's lowered hit is named though the reply dropped it, or though
    the render that served it ranked it as fresh."""
    bag = rw.begin()
    kept = _lowered("doc://kept.md", "k")
    _lowered("doc://dropped.md", "k")  # trimmed from the reply
    renewed = _lowered("doc://renewed.md", "k")
    _lowered("doc://renewed.md", None)  # the render the reply serves found no open mark
    rw.note_served_hits([kept, renewed])
    assert json.loads(request_work_columns(bag)["out_marked_sections"]) == ["docs|doc://kept.md#k"]
    bag = rw.begin()
    _lowered("doc://unserved.md", "k")
    assert "out_marked_sections" not in request_work_columns(bag)


def test_the_ledger_names_how_an_idempotency_key_answered_the_call() -> None:
    from server.core import idempotency

    bag = rw.begin()
    assert "out_idempotent_replay" not in request_work_columns(bag)
    idempotency.note("memory.update", "conflict")  # counted, not an answer the row names
    assert "out_idempotent_replay" not in request_work_columns(bag)
    idempotency.note("memory.update", "committed")
    assert request_work_columns(bag)["out_idempotent_replay"] == "committed"


def test_a_search_answer_puts_its_coverage_on_the_ledger() -> None:
    answer = {
        "coverage": {
            "complete": False,
            "legs": [
                {"leg": "memory", "state": "searched"},
                {"leg": "knowledge", "state": "partial", "reason": "fanout_limit"},
                {"leg": "live:private-wiki", "state": "cut_off", "reason": "deadline"},
            ],
        }
    }
    out = project_result(answer, op_name="search.query")
    assert out["out_coverage_complete"] == "false"
    assert out["out_coverage_legs"] == (
        "memory=searched,knowledge=partial:fanout_limit,live=cut_off:deadline"
    )
    assert "private-wiki" not in json.dumps(out)
    assert "out_coverage_legs" not in project_result(answer, op_name="memory.get")


def test_the_coverage_legs_stay_within_the_bound_and_count_what_was_cut() -> None:
    legs = [{"leg": f"leg{i:03d}", "state": "searched"} for i in range(100)]
    out = coverage_columns({"coverage": {"complete": True, "legs": legs}})
    text = out["out_coverage_legs"]
    assert len(text) <= 400 and out["out_coverage_complete"] == "true"
    kept = text.split(",")[:-1]
    assert text.endswith(f",+{100 - len(kept)}") and kept[0] == "leg000=searched"


def test_an_answer_without_coverage_adds_no_column() -> None:
    assert coverage_columns({"results": []}) == {}
    assert coverage_columns({"coverage": None}) == {}
