"""The model client's request hook holds a restricted scope's call to a plain-HTTP or
keyless endpoint before any byte leaves: the transport never sees it, the error names
the endpoint's setting (its host only to a platform admin) and the allowance, and the
hold is logged once a minute per host and scope. A rerank, an answer, a synthesis, a
judge or an assistant turn is judged by the namespaces of the text it hands its model."""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace

import httpx
import pytest

from server.core import ttl_cache
from server.core.errors import CLASS_BY_CODE, ModelCallRefused, ModelEndpointInsecure
from server.llm import customer
from server.llm import endpoint_posture as ep
from server.settings import settings
from tests.unit.clock_fake import ManualClock
from tests.unit.posture_world import (
    EMBED_URL,
    MIRROR,
    ORG,
    WireLLM,
    code_unit,
    knowledge_hit,
    memory_hit,
    wire_client,
)
from tests.unit.posture_world import ask as ask  # the fixture
from tests.unit.posture_world import assistant as assistant  # the fixture
from tests.unit.posture_world import reranker as reranker  # the fixture
from tests.unit.posture_world import sent as sent  # the fixture
from tests.unit.principals import acting_as, principal


async def _post(seen: list[httpx.Request], url: str = EMBED_URL, **kwargs) -> httpx.Response:
    async with wire_client(seen) as client:
        return await client.post(url, json={"input": ["restricted text"]}, **kwargs)


async def test_a_held_call_sends_nothing(sent) -> None:
    with customer.for_org(ORG, namespace="secret"), pytest.raises(ModelEndpointInsecure) as e:
        await _post(sent)
    assert sent == []
    assert isinstance(e.value, ModelCallRefused)  # a job holds the group, no attempt spent
    assert (e.value.code, e.value.status_code, e.value.hold_s) == (
        "MODEL_ENDPOINT_INSECURE",
        503,
        ep.HOLD_S,
    )
    assert CLASS_BY_CODE["MODEL_ENDPOINT_INSECURE"] == ("configuration", False)
    assert ep.observed() == {"emb.internal": "plain_http"}


async def test_an_unrestricted_call_goes(sent) -> None:
    with customer.for_org(ORG, namespace="open"):
        await _post(sent)
    assert len(sent) == 1


async def test_a_system_call_is_judged_by_the_org_it_runs_for(sent) -> None:
    # A corpus calibration embeds a namespace's text under `system` inside its org's call.
    with customer.for_org(ORG, namespace="secret"), customer.system():
        with pytest.raises(ModelEndpointInsecure):
            await _post(sent)
    with customer.system():  # the deployment's own call names no org
        await _post(sent)
    assert len(sent) == 1


@pytest.mark.parametrize(
    ("headers", "goes"),
    [
        ({"Authorization": "Bearer k"}, True),
        ({"x-api-key": "k"}, True),
        ({"x-goog-api-key": "k"}, True),
        ({"Authorization": "Bearer "}, False),  # a scheme with no credential is no key
        ({}, False),
    ],
)
async def test_a_key_header_makes_an_https_call_keyed(sent, headers, goes: bool) -> None:
    url = "https://emb.internal/v1/embeddings"
    with customer.for_org(ORG, namespace="secret"):
        if goes:
            await _post(sent, url, headers=headers)
        else:
            with pytest.raises(ModelEndpointInsecure, match="was called with no key"):
                await _post(sent, url, headers=headers)
    assert len(sent) == int(goes)
    assert ep.observed().get("emb.internal") == (None if goes else "keyless")


async def test_a_request_marked_no_content_goes(sent) -> None:
    with customer.for_org(ORG, namespace="secret"):
        await _post(sent, extensions={"loom_posture": "no_content"})
    assert len(sent) == 1


async def test_the_refusal_names_the_setting_and_the_host_only_to_a_platform_admin(sent) -> None:
    with customer.for_org(ORG, namespace="secret"):
        with acting_as(principal("writer", namespaces=("secret",))):
            with pytest.raises(ModelEndpointInsecure) as member:
                await _post(sent)
        with acting_as(principal("platform_admin")):
            with pytest.raises(ModelEndpointInsecure) as admin:
                await _post(sent)
    for e in (member.value, admin.value):
        text = str(e)
        assert "embedding_base_url" in text and "model_endpoint_insecure_allowed" in text
        assert "is plain HTTP" in text and "/v1" not in text
    assert "emb.internal" not in str(member.value)
    assert "(emb.internal)" in str(admin.value)


async def test_an_endpoint_no_setting_names_is_a_model_endpoint(sent) -> None:
    with customer.for_org(ORG, namespace="secret"), pytest.raises(ModelEndpointInsecure) as e:
        await _post(sent, "http://other.internal/v1/rerank")
    assert str(e.value).startswith("A model endpoint is plain HTTP")


async def test_an_allowed_host_takes_the_call(sent, monkeypatch) -> None:
    monkeypatch.setattr(
        settings, "model_endpoint_insecure_allowed", '{"emb.internal": "lab model server"}'
    )
    with customer.for_org(ORG, namespace="secret"):
        await _post(sent)
    assert len(sent) == 1


async def test_a_hold_is_logged_once_a_minute_per_host_and_scope(sent, monkeypatch, caplog) -> None:
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(ttl_cache, "time", clock)

    async def held(namespace: str = "secret") -> None:
        with customer.for_org(ORG, namespace=namespace), pytest.raises(ModelEndpointInsecure):
            await _post(sent)

    with caplog.at_level(logging.WARNING, logger=ep.__name__):
        await held()
        await held()
        await held(ep.naming.new_mirror_name())  # another scope
        clock.advance(59)
        await held()
        clock.advance(1)
        await held()
    lines = [r.getMessage() for r in caplog.records if r.name == ep.__name__]
    assert len(lines) == 3
    assert all("emb.internal" in line and "/v1" not in line for line in lines)
    assert "restricted text" not in caplog.text


async def test_a_hold_logs_the_carried_scope_that_held_it(sent, caplog) -> None:
    with caplog.at_level(logging.WARNING, logger=ep.__name__):
        with customer.for_org(ORG, namespace="open"), ep.carrying(["secret"]):
            with pytest.raises(ModelEndpointInsecure):
                await _post(sent)
    assert f"a call for {ORG}/open carrying text of {ORG}/secret " in caplog.text


async def test_a_knowledge_rerank_is_judged_by_the_namespace_storing_each_hit(reranker) -> None:
    """The mirror leg's hits are served under the home namespace and stored in the
    mirror: the call carries the mirror's text, so it is held and the fused order kept."""
    from server.knowledge.app.knowledge_search import _rerank

    mirrored = [knowledge_hit("open"), knowledge_hit("open", stored_in=ep.naming.new_mirror_name())]
    with customer.for_org(ORG, namespace="open"):
        assert await _rerank("lab", "q", mirrored, 2) == (mirrored, 0)
        assert reranker == []
        await _rerank("lab", "q", [knowledge_hit("open"), knowledge_hit("open")], 2)
    assert len(reranker) == 1  # only the request's own namespace's text went


async def test_a_memory_search_rerank_is_judged_by_the_namespace_of_each_hit(reranker) -> None:
    from server.memory.app.search import ranking

    def ctx(hits: list[object]) -> SimpleNamespace:
        return SimpleNamespace(
            input=SimpleNamespace(org=ORG, query="q", namespace="open", search_mode="semantic"),
            endpoint="lab",
            prompt_template="",
            all_hits=hits,
            chronological_intent=None,
            actual_work={},
        )

    across = ctx([memory_hit("k0"), memory_hit("k1", "secret")])
    order = list(across.all_hits)
    with customer.for_org(ORG, namespace="open"):
        await ranking._run_external_rerank(across)
        assert reranker == [] and across.all_hits == order  # held unsent: the order is kept
        await ranking._run_external_rerank(ctx([memory_hit("k0"), memory_hit("k1")]))
    assert len(reranker) == 1


async def test_a_memory_search_judge_is_judged_by_the_namespace_of_each_excerpt(
    sent, monkeypatch
) -> None:
    import server.llm.client as llm_client
    from server.memory.app.search import fallbacks

    class _Budget:
        def fallback_affordable(self, **kwargs: object) -> bool:
            return True

        def try_spend_llm(self, n: int) -> bool:
            return True

        def note_llm_call(self, n: int) -> None:
            pass

        def try_spend_fallback(self, **kwargs: object) -> bool:
            return False

    def ctx(hits: list[object]) -> SimpleNamespace:
        return SimpleNamespace(
            input=SimpleNamespace(
                org=ORG, recipe="quality", query="q", namespace="open", _pass_depth=0
            ),
            final_hits=hits,
            chronological_intent=None,
            llm_free=False,
            search_budget=_Budget(),
            namespaces=["open"],
            actual_work={},
        )

    monkeypatch.setattr(llm_client, "get_llm_client_for_model", lambda m: WireLLM(sent, "{}"))
    across = [memory_hit("k0", distance=0.5), memory_hit("k1", "secret", distance=0.5)]
    with customer.for_org(ORG, namespace="open"):
        await fallbacks._maybe_iterative_retry(ctx(across))
        assert sent == []  # a held judge counts as answered: the hits stand
        await fallbacks._maybe_iterative_retry(ctx([memory_hit("k0", distance=0.5)]))
    assert len(sent) == 1


async def test_a_code_search_rerank_is_judged_by_the_namespace_of_each_unit(reranker) -> None:
    from server.code.app.search.rerank import _rerank_stage

    def result() -> SimpleNamespace:
        return SimpleNamespace(budget=None, pick_confidence="", score_explanation_extra="")

    units = [code_unit("a", "open"), code_unit("b", "secret")]
    with customer.for_org(ORG, namespace="open"):
        ranked, ordered = await _rerank_stage(("lab", 50, 300, None), "q", units, {}, result())
        assert (ranked, ordered) == (units, frozenset()) and reranker == []
        mine = [code_unit("a"), code_unit("b")]
        await _rerank_stage(("lab", 50, 300, None), "q", mine, {}, result())
    assert len(reranker) == 1


async def test_a_code_search_pick_is_judged_by_the_namespace_of_each_unit_it_sends(sent) -> None:
    """The pick reads the first `_PICK_POOL` distinct units: a chunk and a symbol unit
    over the same lines take one place, so the pool reaches a unit past the head."""
    from server.code.app.search import rerank

    def result() -> SimpleNamespace:
        return SimpleNamespace(budget=None, pick_confidence="", score_explanation_extra="")

    head = [code_unit(f"u{i}") for i in range(rerank._PICK_POOL - 1)]
    same_lines = head[0].model_copy(update={"unit_id": "u0-symbol"})
    plan = ("builtin:pick", rerank._PICK_POOL, 0, WireLLM(sent, '{"confidence": "low"}'))
    with customer.for_org(ORG, namespace="open"):
        units = [*head, same_lines, code_unit("last", "secret")]
        ranked, ordered = await rerank._rerank_stage(plan, "a crash report", units, {}, result())
        assert (ranked, ordered, sent) == (units, frozenset(), [])  # held unsent: order kept
        units = [*head, same_lines, code_unit("last")]
        await rerank._rerank_stage(plan, "a crash report", units, {}, result())
    assert len(sent) == 1


async def test_a_code_search_cause_is_judged_by_the_namespace_of_each_pick(sent) -> None:
    from server.code.app.search.rerank import _cause_stage

    def state(units: list[object]) -> SimpleNamespace:
        found = SimpleNamespace(
            pick_confidence="high", abstain=False, units=units, budget=None, pick_cause=""
        )
        reranked = {u.unit_id for u in units}
        return SimpleNamespace(result=found, reranked=reranked, picker=WireLLM(sent), work={})

    held = state([code_unit("a", "secret")])
    with customer.for_org(ORG, namespace="open"):
        await _cause_stage("a crash report", held.result.units, held)
        assert sent == [] and held.work == {"cause_failed": 1}  # the picks go on without it
        mine = state([code_unit("a")])
        await _cause_stage("a crash report", mine.result.units, mine)
    assert len(sent) == 1


async def test_a_code_answer_is_judged_by_its_units_and_its_memory_excerpts(
    sent, monkeypatch
) -> None:
    from server.code.app import answers

    async def no_memory(question: str, asking_org: str) -> answers.MemoryContext:
        return answers.MemoryContext()

    async def bound_memory(question: str, asking_org: str) -> answers.MemoryContext:
        excerpt = answers.MemoryExcerpt("why", "the reason", "why")
        return answers.MemoryContext(org=ORG, namespace="secret", items=(excerpt,))

    async def answer(units: list[object]) -> object:
        ctx = SimpleNamespace(repo=None, org="beta", ns="open", question="q", model="m")
        retrieval = SimpleNamespace(units=units, history={}, history_as_caller=False)
        return await answers._grounded_answer(ctx, WireLLM(sent), retrieval, [])

    monkeypatch.setattr(answers, "_inject_memory_context", no_memory)
    # The code org is beta: `secret` is restricted only in acme, the bound memory's org.
    with customer.for_org("beta", namespace="open"):
        with pytest.raises(ModelEndpointInsecure):
            await answer([code_unit("a"), code_unit("b", MIRROR)])
        monkeypatch.setattr(answers, "_inject_memory_context", bound_memory)
        with pytest.raises(ModelEndpointInsecure):
            await answer([code_unit("a")])
        assert sent == []
        monkeypatch.setattr(answers, "_inject_memory_context", no_memory)
        await answer([code_unit("a"), code_unit("b", "secret")])
    assert len(sent) == 1


async def test_a_memory_ask_is_judged_by_each_window_rows_and_passages_namespace(ask, sent) -> None:
    ask.found = [memory_hit("k0", "secret"), memory_hit("k1")]
    with pytest.raises(ModelEndpointInsecure):  # a row of another namespace
        await ask.run(namespace_scope="all_mine")
    ask.found = [memory_hit("k0"), memory_hit("k1")]
    ask.passages = [knowledge_hit("open", stored_in=MIRROR)]
    with pytest.raises(ModelEndpointInsecure):  # a passage of a mirrored copy
        await ask.run()
    assert sent == []
    ask.passages = [knowledge_hit("open")]
    await ask.run()
    assert sent


async def test_a_memory_ask_deep_pass_is_judged_by_the_pool_it_selects_from(
    ask, sent, monkeypatch
) -> None:
    """A row ranked past the window reaches the model only through a deep pass, which
    selects from the ranked pool."""
    monkeypatch.setattr(settings, "memory_ask_context_memories", 1)
    ask.found = [memory_hit("k0"), memory_hit("k1", "secret", distance=0.4)]
    await ask.run(depth="excerpt")
    assert sent
    sent.clear()
    with pytest.raises(ModelEndpointInsecure):
        await ask.run(depth="raw")
    assert sent == []


async def test_a_memory_ask_is_judged_by_the_code_index_its_grounding_rows_come_from(
    ask, sent, monkeypatch
) -> None:
    from server.memory.api.models_search import _MemorySearchHit
    from server.memory.app import code_grounding

    async def grounded(query: str, search_input: object, pool: list, config: object) -> list:
        row = _MemorySearchHit(
            memory_key="code:a.py:1",
            memory_type="code",
            content_excerpt="[code index @ main] a.py:1 — a",
            distance=0.0,
            similarity=1.0,
            rank_score=1.0,
            source="code_index",
        )
        return [*pool, row]

    monkeypatch.setattr(code_grounding, "apply_code_grounding", grounded)
    monkeypatch.setattr(settings, "memory_ask_code_org", ORG)
    monkeypatch.setattr(settings, "memory_ask_code_namespace", "secret")
    ask.found = [memory_hit("k0"), memory_hit("k1")]
    with pytest.raises(ModelEndpointInsecure):
        await ask.run(depth="excerpt")
    assert sent == []
    monkeypatch.setattr(settings, "memory_ask_code_namespace", "code-open")
    await ask.run(depth="excerpt")
    assert sent


def _ask_run(*hits: object) -> object:
    """A memory.ask whose settled window holds `hits`."""
    from server.memory.app.ask.pool import _AskRun

    search = SimpleNamespace(org=ORG, namespace="open")
    run = _AskRun(search, "q", settings, target_k=2, window=2, recency_weight=0.0)
    run.memories, run.query_text = list(hits), "q"
    return run


async def test_a_memory_ask_premise_check_is_judged_by_the_window(sent, monkeypatch) -> None:
    from server.memory.app.answer_consistency import TrustedRow
    from server.memory.app.ask import reader

    async def pinned(search_input: object, memories: list[object]) -> list[TrustedRow]:
        return [TrustedRow("k0", pinned=True)]

    monkeypatch.setattr(settings, "memory_ask_premise_check", True)
    monkeypatch.setattr(reader, "_trusted_in_pool", pinned)
    llm = WireLLM(sent, "{}")
    with customer.for_org(ORG, namespace="open"):
        await reader._check_premise(_ask_run(memory_hit("k0", "secret")), llm=llm, llm_cheap=None)
        assert sent == []  # fails open: the answer is written without the check
        await reader._check_premise(_ask_run(memory_hit("k0")), llm=llm, llm_cheap=None)
    assert len(sent) == 1


async def test_a_deferred_consistency_judge_carries_the_answers_namespaces(
    sent, monkeypatch
) -> None:
    """The judge runs after the response, outside the answer's block: it carries the
    namespaces the answer was written from itself."""
    from server.memory.app.answer_consistency import PremiseVerdict
    from server.memory.app.ask import cascade

    async def judge_for(carried: set[str]) -> object:
        ans = cascade._AskAnswer("strong", "", None, answer="An answer [k0].", cited=["k0"])
        *_, judge = await cascade._audit_answer(
            _ask_run(memory_hit("k0")),
            ans,
            llm=WireLLM(sent, "{}"),
            llm_cheap=None,
            consistency_mode="deferred",
            premise=PremiseVerdict(),
            precedent_key="",
            precedent_shape="",
            carried=carried,
        )
        return judge

    monkeypatch.setattr(settings, "memory_ask_consistency_check", True)
    with customer.for_org(ORG, namespace="open"):
        held, goes = await judge_for({"secret"}), await judge_for(set())
        await held()
        assert sent == []
        await goes()
    assert len(sent) == 1


async def test_a_knowledge_synthesis_is_judged_by_the_namespace_storing_each_chunk(
    sent, monkeypatch
) -> None:
    import server.llm.client as llm_client
    from server.knowledge.api.models_knowledge import KnowledgeSynthesizeInput
    from server.knowledge.app import source_access
    from server.knowledge.app import synthesize as app
    from server.memory.domain.corpus_synthesis import CorpusChunk

    chunks: list[CorpusChunk] = []

    async def prepare(org: str, namespaces: list[str]) -> object:
        return SimpleNamespace(marked=False)

    async def corpus(input: object) -> tuple[list[CorpusChunk], int, int]:
        return chunks, 1, 0

    async def marked(org: str, namespace: str, read: list[CorpusChunk]) -> tuple:
        return read, {}

    async def under_cap(org: str, namespace: str, *, user_id: str = "") -> bool:
        return False

    monkeypatch.setattr(source_access, "prepare", prepare)
    monkeypatch.setattr(app, "_corpus_chunks", corpus)
    monkeypatch.setattr(app, "_marked", marked)
    monkeypatch.setattr("server.observability.budget.namespace_over_cap", under_cap)
    monkeypatch.setattr(llm_client, "get_llm_client", lambda: WireLLM(sent))
    monkeypatch.setattr(settings, "memory_ask_synth_model", "")

    async def synthesize(namespace: str, *stored_at: tuple[str, str]) -> object:
        chunks[:] = [CorpusChunk("doc", i, "text", stored_at=at) for i, at in enumerate(stored_at)]
        request = KnowledgeSynthesizeInput(
            org=ORG, namespace=namespace, source_uris=["doc"], task="sum up"
        )
        return await app.handle_knowledge_synthesize(request)

    with customer.for_org(ORG, namespace="open"):
        with pytest.raises(ModelEndpointInsecure):  # a mirrored copy's chunk
            await synthesize("open", None, (MIRROR, "stored"))
        with pytest.raises(ModelEndpointInsecure):  # another collection memory.ask routed to
            await synthesize("secret", None)
        assert sent == []
        await synthesize("open", None)
    assert sent


async def test_a_retrieval_judge_is_judged_by_the_namespace_of_each_excerpt(
    sent, monkeypatch
) -> None:
    import server.llm.client as llm_client
    from server.observability import langfuse_scores, retrieval_judge
    from server.workers import cost_event

    monkeypatch.setattr(retrieval_judge.settings, "retrieval_judge_model", "")
    monkeypatch.setattr(llm_client, "get_llm_client", lambda: WireLLM(sent, "{}"))
    monkeypatch.setattr(langfuse_scores, "post_score", lambda **kw: None)
    monkeypatch.setattr(cost_event, "emit_worker_cost_event_for", lambda **kw: None)
    item = {"trace_id": "0" * 32, "org": ORG, "namespace": "open", "query": "q", "excerpts": ["e"]}
    await retrieval_judge._judge_one({**item, "carried": ["secret"]})  # a sample: dropped
    assert sent == []
    await retrieval_judge._judge_one({**item, "carried": []})
    assert len(sent) == 1


def test_a_retrieval_judge_sample_carries_the_namespace_storing_each_excerpt(
    monkeypatch,
) -> None:
    from server.observability import retrieval_judge

    queue: asyncio.Queue[dict[str, object]] = asyncio.Queue()
    monkeypatch.setattr(retrieval_judge, "enabled", lambda: True)
    monkeypatch.setattr(retrieval_judge, "_sampled", lambda trace_id: True)
    monkeypatch.setattr(retrieval_judge, "_q", SimpleNamespace(ensure=lambda: queue))
    hits = [memory_hit("k0", "secret"), knowledge_hit("open", stored_in=MIRROR), code_unit("a")]
    assert retrieval_judge.submit(trace_id="t", query="q", hits=hits, org=ORG, namespace="open")
    assert queue.get_nowait()["carried"] == sorted({"secret", MIRROR, ""})


def test_the_retrieval_judge_is_handed_the_whole_namespace(monkeypatch) -> None:
    """The judge's call is consented, judged and metered by the namespace searched, never by
    the cut label a trace score names it by."""
    from server.observability import langfuse_scores, metrics, retrieval_judge

    handed: list[str] = []
    monkeypatch.setattr(langfuse_scores, "_current_trace_id", lambda: "0" * 32)
    monkeypatch.setattr(retrieval_judge, "submit", lambda **kw: handed.append(kw["namespace"]))
    namespace = "team-" + "n" * 100
    result = {"results": [{"content_excerpt": "e", "distance": 0.2, "source": "fact"}]}
    metrics.record_search_quality(
        "memory.search", namespace=namespace, result=result, query="q", org=ORG
    )
    assert handed == [namespace]


async def test_a_held_tracker_rerank_leaves_the_answer_as_it_was(sent) -> None:
    """The duplicate check's rerank is judged by its candidates' namespaces, and a hold
    keeps the answer without picks instead of failing the request."""
    from server.tracker.app import dup_rerank

    def candidates(namespace: str) -> list[dict[str, object]]:
        return [{"number": 1, "title": "t", "body": "b", "namespace": namespace}]

    llm = WireLLM(sent)
    with customer.for_org(ORG, namespace="open"):
        out = await dup_rerank.rerank(llm, "draft", "body", candidates("secret"), body_chars=100)
        assert (out.ran, out.picks, out.error != "", sent) == (False, [], True, [])
        await dup_rerank.rerank(llm, "draft", "body", candidates("open"), body_chars=100)
    assert len(sent) == 1


async def test_a_held_tracker_judge_leaves_the_fit_verdict(sent, monkeypatch) -> None:
    """The duplicate judge reads the target tracker's candidates, which a code namespace's
    binding makes another namespace than the request's: an open caller whose tracker is
    restricted sends nothing, and the fit's verdict stands."""
    import server.llm.client as llm_client
    from server.tracker.api.models import TrackerDuplicateCheckOutput
    from server.tracker.app import dupcheck_answer

    monkeypatch.setattr(settings, "tracker_dupcheck_judge_enabled", True)
    monkeypatch.setattr(dupcheck_answer, "no_llm_call", lambda: False)
    monkeypatch.setattr(llm_client, "get_llm_client_for_model", lambda m: WireLLM(sent, "{}"))

    class _Tracker:
        async def embed_items_by_number(
            self, org: str, namespace: str, **kwargs: object
        ) -> list[dict[str, object]]:
            return [{"number": 3, "title": "t", "body": f"text of {namespace}"}]

    async def judged(tracker: str) -> dict[str, object]:
        out = TrackerDuplicateCheckOutput(verdict="related", items=[{"number": 3}])
        target = SimpleNamespace(org=ORG, namespace=tracker, title="draft", body="b", top_k=5)
        run = {"unserved": [], "q": SimpleNamespace(text="")}
        return (await dupcheck_answer.judge_uncertain(_Tracker(), target, run, out, {})).judge

    with customer.for_org(ORG, namespace="open"):
        held = await judged("secret")
        assert (held["ran"], "error" in held, sent) == (False, True, [])
        await judged("open")
    assert len(sent) == 1


async def test_an_assistant_turn_is_judged_by_the_code_and_the_mirrors_it_carries(
    assistant, sent, monkeypatch
) -> None:
    """A code read's result is the code namespace's text; the tools of an answer whose
    token reads mirrors serve a mirror's documents under its namespace, whichever mirror
    holds them."""
    from server.code.domain.index import repos

    symbol = "Who calls `authorize_request`?"  # the host reads it with code.symbol
    monkeypatch.setattr(settings, "code_namespace", "secret")
    with pytest.raises(ModelEndpointInsecure):
        await assistant(symbol)
    with pytest.raises(ModelEndpointInsecure):
        await assistant("our deployment policy", reads_mirrors=True)
    monkeypatch.setattr(settings, "code_namespace", "open")
    monkeypatch.setattr(repos, "_registry_loaded", False)  # the default not known yet
    with pytest.raises(ModelEndpointInsecure):
        await assistant(symbol)
    assert sent == []
    monkeypatch.setattr(repos, "_registry_loaded", True)
    await assistant(symbol)
    await assistant("our deployment policy")
    assert len(sent) == 2
