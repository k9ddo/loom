"""Each fallback the degraded scan and its review found, and no other test drives, names
itself in `degraded`: one row per note site, driven by the failure the note describes, so a
note that is removed fails here."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.observability import degradations

Driver = Callable[[pytest.MonkeyPatch], Awaitable[Any]]


async def _boom(*_a: Any, **_k: Any) -> Any:
    raise RuntimeError("read failed")


def _src(*names: str, **attrs: Any) -> SimpleNamespace:
    """An object whose `names` methods raise, as a store that is down does."""
    return SimpleNamespace(**{n: _boom for n in names}, **attrs)


# ---- knowledge -----------------------------------------------------------------------


async def _lexical_stats(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import bm25

    mp.setattr(bm25, "corpus_stats", _boom)
    return await bm25.lexical_stats(
        None,  # type: ignore[arg-type]
        org="o",
        namespaces=["n"],
        embedding_model="m",
        tokens=["t"],
    )


async def _connection(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import connected_accounts as ca

    mp.setattr(ca, "client", lambda _kind: None)
    mp.setattr(ca, "_standing", _boom)
    account = SimpleNamespace(
        active=True, credential_enc=b"x", kind="gdrive", connected_at=None, org="o", subject="s"
    )
    return await ca.available(account)  # type: ignore[arg-type]


async def _extractor_formats(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import extractors

    async def _slow(_url: str) -> Any:
        raise TimeoutError

    mp.setattr(extractors, "capabilities", _slow)
    return await extractors._formats_within("http://extractor", 1.0)


def _inspect() -> Any:
    from server.knowledge.api.models_inspect import KnowledgeInspectInput
    from server.knowledge.app import inspect

    return inspect._Inspect(KnowledgeInspectInput(org="o", namespace="n"))


async def _inspect_section(mp: pytest.MonkeyPatch) -> Any:
    return await _inspect().guarded("counts", _boom, 0)


async def _inspect_jobs(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import inspect

    mp.setattr(inspect.pg, "enabled", lambda: True)
    mp.setattr(inspect.ingest_jobs, "unprojected", _boom)
    return await _inspect().unprojected_jobs()


async def _inspect_heads(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import inspect

    mp.setattr(inspect.pg, "enabled", lambda: True)
    mp.setattr(inspect.documents_repo, "get_many_by_uris", _boom)
    return await _inspect().served([{"source_uri": "u", "version": 1}])


async def _rerank(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import knowledge_search as ks
    from server.memory.app import rerank

    async def _slow(**_k: Any) -> Any:
        await asyncio.sleep(5)

    mp.setattr(rerank, "rerank", _slow)
    mp.setattr(ks.settings, "knowledge_search_rerank_timeout_s", 0.01)
    hit = SimpleNamespace(
        _context="", _stored_at=None, namespace="", source_uri="u", content="text", similarity=0.5
    )
    return await ks._rerank("http://rerank", "q", [hit, hit], 2)  # type: ignore[list-item]


async def _spans(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import knowledge_search as ks
    from server.memory.app import spans

    mp.setattr(spans, "best_spans", _boom)
    # A hit's text is judged by where it is stored (`hit_documents.stored_at`).
    hit = SimpleNamespace(content="x", namespace="team", source_uri="doc://x", _stored_at=None)
    return await ks._narrow_spans(SimpleNamespace(), [0.1], [hit])  # type: ignore[arg-type, list-item]


async def _live_publish(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import live_search as ls

    # A search of named sources keeps its outcomes and serves none of its hits; an
    # unnamed one raises, and its leg says why.
    held = SimpleNamespace(
        check=_boom,
        outcomes=(),
        contributions=(object(),),
        deadline=float("inf"),
        drop=lambda *, late: None,
    )
    return await ls.publish(held)  # type: ignore[call-overload]


async def _repo_docs_renewal(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import repo_docs

    extra = SimpleNamespace(
        proofs=None, lost=False, ordinary=_boom, current=_boom, discard=lambda: None
    )
    # under a plan that reads mirrors too: only a timeout goes unnamed there
    base = SimpleNamespace(marked=True)
    search = repo_docs.RepoSearch(SimpleNamespace(), base, extra)  # type: ignore[arg-type]
    return await search._renew_extra()


async def _repo_docs_scope(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.api.models_knowledge import KnowledgeSearchInput
    from server.knowledge.app import knowledge_search, repo_docs

    calls: list[str] = []

    async def _resolve(inp: Any, *, scope: Any = None) -> Any:
        calls.append(inp.namespace)
        if len(calls) > 1:
            raise RuntimeError("scope unreadable")
        return SimpleNamespace(namespaces=[inp.namespace])

    mp.setattr(knowledge_search, "resolve_search", _resolve)
    inp = KnowledgeSearchInput(org="o", namespace="n", query="q")
    return await repo_docs.resolve_repo_search(inp, repo_namespace="docs")


async def _repo_docs_search(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import repo_docs
    from server.knowledge.app.source_access import ReadPlan

    past = SimpleNamespace(extra=object(), extra_deadline=-1.0)  # its budget already spent
    return await repo_docs.search_repo_docs(past, ReadPlan("o"))  # type: ignore[arg-type]


async def _repo_docs_listing(mp: pytest.MonkeyPatch) -> Any:
    from server.code.app import repo_scope
    from server.knowledge.app import document_reads, repo_docs

    async def _docs(_org: str, _ns: str) -> str:
        return "docs"

    mp.setattr(repo_scope, "readable_repo_namespace", _docs)
    mp.setattr(document_reads, "resolve_list", _boom)
    return await repo_docs.list_repo_docs("o", "code")


async def _tune_artifacts(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import tune

    mp.setattr(tune.blobs, "locate", _boom)
    row = {
        "source_uri": "u",
        "revision": 1,
        "title": "t",
        "description": "",
        "metadata": "{}",
        "blob_content_type": "application/pdf",
        "original_filename": "u.pdf",
        "artifact_sha256": "a" * 64,
        "chars": 0,
        "text": "",
        "doc_format": "pdf",
    }
    return await tune._load("o", "n", [row])


# ---- tracker -------------------------------------------------------------------------


def _dupcheck_output(**kw: Any) -> Any:
    from server.tracker.api.models import TrackerDuplicateCheckOutput

    return TrackerDuplicateCheckOutput(**kw)


async def _record_route(mp: pytest.MonkeyPatch) -> Any:
    from server.memory.app import code_grounding
    from server.tracker.app import ask_route

    mp.setattr(ask_route, "classify", lambda _q: ("flaky", "test_x"))
    mp.setattr(
        code_grounding, "_resolve_code_target", lambda *_a: (_ for _ in ()).throw(RuntimeError())
    )
    return await ask_route.qa_route_answer("is test_x flaky", None, None, [], "m")


async def _binding_overrides(mp: pytest.MonkeyPatch) -> Any:
    from server.code.app import reads
    from server.core import ch
    from server.tracker.app import binding

    mp.setattr(ch, "get_client", lambda: SimpleNamespace(_client=object()))
    mp.setattr(reads, "code_index", lambda: _src("state_values_for_keys"))
    return await binding.refresh_overrides(force=True)


async def _contract_table(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import contract

    async def _query(sql: str, _params: Any) -> list[dict[str, Any]]:
        if "system.columns" in sql:
            return []  # the catalogue is hidden: each table is described
        raise RuntimeError("Code: 210. DB::NetException: Connection refused (NETWORK_ERROR)")

    return await contract.describe("c", "db", query=_query)


async def _related_prs_skipped(mp: pytest.MonkeyPatch) -> Any:
    from server.code.app import pr_check
    from server.tracker.app import dupcheck

    mp.setattr(pr_check, "handle_code_pr_check", _boom)
    return await dupcheck._start_pr_check("o", "code", "title", "body")


async def _fix_links_cut(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck

    mp.setattr(dupcheck, "_links_and_releases", _boom)
    out = _dupcheck_output(verdict="related", items=[{"number": 1}])
    return await dupcheck._with_links(out, "o", "n", None)


async def _related_prs_cut(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck

    failed: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
    failed.set_exception(RuntimeError("search failed"))
    return await dupcheck._with_links(_dupcheck_output(verdict="none"), "o", "n", failed)


async def _fix_releases(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck, dupcheck_links

    async def _none(*_a: Any, **_k: Any) -> None:
        return None

    mp.setattr(dupcheck, "_attach_links", _none)
    mp.setattr(dupcheck_links, "release_of_merges", _boom)
    return await dupcheck._links_and_releases([{"number": 1}], "o", "n", None, "code")


async def _fix_links(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck

    src = _src("fix_prs_of_issues", known=True, repos=lambda: ["r"])
    mp.setattr(dupcheck.tsource, "tracker_source", lambda _o, _n: src)
    return await dupcheck._attach_links([{"number": 1}], "o", "n")


async def _fanout_namespace(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.api.models import TrackerDuplicateCheckInput
    from server.tracker.app import dupcheck

    async def _one(inp: Any, _wall: Any, *, pool_ready: Any) -> Any:
        if inp.namespace == "b":
            raise RuntimeError("tracker b down")
        pool_ready.set_result([])
        return _dupcheck_output(verdict="none")

    mp.setattr(dupcheck, "_check_one", _one)
    inputs = [
        TrackerDuplicateCheckInput(org="o", namespace=ns, title="t", rerank=False)
        for ns in ("a", "b")
    ]
    return await dupcheck._checked(inputs, None, 5)


def _rerank_input() -> SimpleNamespace:
    return SimpleNamespace(org="o", namespace="n", rerank=True, title="t", body="b")


async def _rerank_text(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck

    mp.setattr(dupcheck.settings, "tracker_dupcheck_rerank_enabled", True)
    run = {"q": SimpleNamespace(number=1, error_code=0), "leg_heads": {"lexical": [5]}}
    return await dupcheck._rerank_pool(_src("embed_items_by_number"), _rerank_input(), run, None)


async def _rerank_call(mp: pytest.MonkeyPatch) -> Any:
    from server.llm import client
    from server.tracker.app import dup_rerank, dupcheck

    async def _slow(*_a: Any, **_k: Any) -> Any:
        await asyncio.sleep(5)

    mp.setattr(dupcheck, "reads_llm_free", lambda: False)
    mp.setattr(dupcheck.settings, "tracker_dupcheck_rerank_timeout_s", 0.01)
    mp.setattr(dup_rerank, "rerank", _slow)
    mp.setattr(client, "get_llm_client_for_model", lambda _m: None)
    return await dupcheck._rerank_call(_rerank_input(), [{"number": 1}])


async def _rerank_pool(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck

    async def _judged(_s: Any, _i: Any, _r: Any, o: Any, _f: Any) -> Any:
        return o

    async def _canonical(_s: Any, _i: Any, o: Any) -> Any:
        return o

    async def _none(*_a: Any, **_k: Any) -> Any:
        return None

    out = _dupcheck_output(verdict="none")
    mp.setattr(dupcheck.tsource, "tracker_source", lambda *_a: None)
    mp.setattr(dupcheck, "candidates", _none)
    mp.setattr(dupcheck, "_rerank_pool", _boom)
    mp.setattr(dupcheck, "_draft_text", lambda *_a: ("t", "b"))
    mp.setattr(dupcheck, "cached_fit", _none)
    mp.setattr(dupcheck, "answer", lambda *_a, **_k: out)
    mp.setattr(dupcheck, "judge_uncertain", _judged)
    mp.setattr(dupcheck, "with_closest", lambda o, *_a: o)
    mp.setattr(dupcheck, "with_canonical", _canonical)
    ready = asyncio.get_running_loop().create_future()
    await dupcheck._check_one(SimpleNamespace(org="o", namespace="n", top_k=5), None, ready)
    return await ready


async def _duplicate_map(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck_answer

    out = _dupcheck_output(items=[{"number": 1}])
    inp = SimpleNamespace(org="o", namespace="n", as_of="")
    return await dupcheck_answer.with_canonical(_src("duplicate_gold"), inp, out)


async def _canonical_rows(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck_answer

    async def _gold(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return [{"number": 1, "targets": [2]}]

    out = _dupcheck_output(items=[{"number": 1}])
    inp = SimpleNamespace(org="o", namespace="n", as_of="")
    src = _src("items_by_number", duplicate_gold=_gold)
    return await dupcheck_answer.with_canonical(src, inp, out)


async def _judge_text(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck_answer

    mp.setattr(dupcheck_answer.settings, "tracker_dupcheck_judge_enabled", True)
    mp.setattr(dupcheck_answer, "reads_llm_free", lambda: False)
    out = _dupcheck_output(verdict="related", items=[{"number": 3, "kind": "issue"}])
    run = {"unserved": [], "q": SimpleNamespace(text="")}
    src = _src("embed_items_by_number")
    return await dupcheck_answer.judge_uncertain(src, _rerank_input(), run, out, object())


async def _error_names(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck_candidates

    inp = SimpleNamespace(org="o", namespace="n", title="(SIZES_OF_COLUMNS_DOESNT_MATCH)", body="")
    q = SimpleNamespace(error_code=0)
    return await dupcheck_candidates._resolve_error_name(_src("error_name_codes"), inp, q, {})


async def _fingerprint(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck_candidates

    mp.setattr(dupcheck_candidates.settings, "tracker_dupcheck_rerank_enabled", True)
    q = SimpleNamespace(error_code=241, number=0)
    src = _src("fingerprint_issues")
    return await dupcheck_candidates._fingerprint_leg(src, _rerank_input(), q, None, {})


async def _stored_fit(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import dupcheck_fit

    return await dupcheck_fit.stored_fit(_src("get_state"), "o", "n")


async def _item_facts(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import facts, source

    mp.setattr(source, "tracker_source", lambda _o, _n: _src("items_by_number"))
    return await facts.tracker_facts_for_numbers("o", "t", [5])


async def _fixed_by_files(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import handlers

    items = [{"tracker": {"fixed_by": [5]}}]
    return await handlers._attach_fixed_by_files(_src("pr_files"), "o", "n", items)


async def _linked_answer(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import handlers, router

    mp.setattr(router, "answer", _boom)
    return await handlers._answer_elsewhere("q", ["other"], {})


async def _fix_candidate(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import links

    return await links.fix_candidate("o", "t", 5, repo=_src("candidates_for_issue"))


async def _patch_history_timeout(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import patch_history

    class _Hung:
        returncode: int | None = None

        async def communicate(self) -> tuple[bytes, bytes]:
            await asyncio.sleep(5)
            return b"", b""

        def kill(self) -> None:
            self.returncode = -9

        async def wait(self) -> int:
            return -9

    async def _spawn(*_a: Any, **_k: Any) -> _Hung:
        return _Hung()

    mp.setattr(patch_history.asyncio, "create_subprocess_exec", _spawn)
    return await patch_history._git_rc("/m.git", "log", timeout_s=0.01)


async def _patch_history_tip(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import patch_history

    return patch_history._unread(RuntimeError("tip unreadable"))


async def _patch_history_line(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import patch_history

    return patch_history._unread_line("a.py", "x = 1", RuntimeError("probe failed"))


async def _sources_registry(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import registry_sources

    mp.setattr(registry_sources.settings, "tracker_self_service_enabled", True)
    mp.setattr(registry_sources, "_read_rows", _boom)
    return await registry_sources.refresh_db_sources(force=True, ch=object())


async def _vector_catch_up(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import embed_index, similar

    mp.setattr(embed_index, "cursor_state", lambda: (_ for _ in ()).throw(RuntimeError()))
    return await similar._vector_catch_up(None, None, "o", "n", kinds=["issue"])


async def _contract_unchecked(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import sources

    mp.setattr(sources.contract_reports, "cached", lambda _name: None)
    mp.setattr(sources.contract, "enforced", lambda: True)
    mp.setattr(sources.contract, "check", _boom)
    return await sources._contract_view("qa", "qa", "db", True)


async def _freshness(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import source, sources

    async def _unpublished(*_a: Any) -> None:
        return None

    mp.setattr(sources, "_published", _unpublished)
    mp.setattr(source, "tracker_source", lambda _o, _n: _src("item_counts"))
    return await sources._freshness("o", "n")


async def _feed_unread(mp: pytest.MonkeyPatch) -> Any:
    from server.code.app import reads
    from server.tracker.app import sources

    mp.setattr(reads, "code_index", lambda: _src("all_state_many"))
    return await sources._feed_views("o", ["qa"])


async def _authorized(_org: str, _ns: str) -> tuple[str, str, str]:
    return "o", "code", ""


async def _churn_ledger(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import test_signal

    mp.setattr(test_signal, "_code_namespace_authorized", _authorized)
    mp.setattr(test_signal.ts, "home_of", lambda _name: (["test_x"], ""))
    mp.setattr(test_signal, "_code_repo", lambda: _src("paths_by_stem"))
    return await test_signal.churn_leg("o", "code", "test_x", days=30)


async def _smell_chunks(mp: pytest.MonkeyPatch) -> Any:
    from server.embedding import embedder
    from server.tracker.app import test_signal

    mp.setattr(test_signal, "_code_namespace_authorized", _authorized)
    mp.setattr(test_signal, "_home_for_smells", lambda _name, _churn: ["tests/test_x.py"])
    mp.setattr(embedder, "get_embedder", lambda: SimpleNamespace(model_name="m"))
    mp.setattr(test_signal, "_code_repo", lambda: _src("chunks_for_paths"))
    return await test_signal.smell_leg("o", "code", "test_x", {})


async def _test_candidates(mp: pytest.MonkeyPatch) -> Any:
    from server.tracker.app import test_signal

    mp.setattr(test_signal, "_daily_repo", lambda: _src("test_names_like"))
    until = datetime(2026, 1, 8, tzinfo=UTC)  # only the read's window; no clock is read
    return await test_signal._name_candidates("o", "n", "test_x", until - timedelta(days=7), until)


# ---- identity, mentor, code lessons --------------------------------------------------


async def _inherited_rows(mp: pytest.MonkeyPatch) -> Any:
    from server.auth import aliases, service_accounts
    from server.identity.app import namespace_membership

    async def _creator(*_a: Any, **_k: Any) -> str:
        return "creator"

    mp.setattr(service_accounts, "inheriting_creator", _creator)
    mp.setattr(aliases, "subject_aliases", _boom)
    return await namespace_membership._inherited_rows(None, "o", "sa:c", set())


async def _inherited_restricted(mp: pytest.MonkeyPatch) -> Any:
    from server.auth import aliases, service_accounts
    from server.identity.app import namespace_classification, namespace_membership

    async def _creator(*_a: Any, **_k: Any) -> str:
        return "creator"

    async def _spellings(*_a: Any, **_k: Any) -> list[str]:
        return ["creator"]

    async def _rows(*_a: Any) -> list[dict[str, Any]]:
        return [{"namespace": "team", "status": "active"}]

    mp.setattr(service_accounts, "inheriting_creator", _creator)
    mp.setattr(aliases, "subject_aliases", _spellings)
    mp.setattr(namespace_membership, "_membership_rows", _rows)
    mp.setattr(namespace_classification, "restricted_set", _boom)
    return await namespace_membership._inherited_rows(None, "o", "sa:c", set())


async def _namespace_meta(mp: pytest.MonkeyPatch) -> Any:
    from server.identity.app import namespace_membership

    return await namespace_membership._namespace_meta(_src("query_all"), "o", ["n"])


async def _writers(mp: pytest.MonkeyPatch) -> Any:
    from server.insights.app import mentor_brief

    mp.setattr(mentor_brief, "get_client", lambda: None)
    mp.setattr(mentor_brief.mentor_store, "top_writers", _boom)
    return await mentor_brief._top_writers("o", "n", 3600)


def _profile() -> Any:
    return SimpleNamespace(org="o", namespace="n", agent="a", window_seconds=3600, hints=[])


async def _adoption_shown(mp: pytest.MonkeyPatch) -> Any:
    from server.insights.app import mentor_brief

    mp.setattr(mentor_brief, "get_client", lambda: None)
    mp.setattr(mentor_brief.mentor_store, "hints_shown", _boom)
    return await mentor_brief._adoption(_profile())


async def _adoption_followed(mp: pytest.MonkeyPatch) -> Any:
    from server.insights.app import mentor_brief

    async def _shown(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return [{"session_id": "s1", "code": "c", "first_ts": 0}]

    mp.setattr(mentor_brief, "get_client", lambda: None)
    mp.setattr(mentor_brief.mentor_store, "hints_shown", _shown)
    mp.setattr(mentor_brief.mentor_store, "last_calls", _boom)
    return await mentor_brief._adoption(_profile())


async def _term_leg_wait(mp: pytest.MonkeyPatch) -> Any:
    from server.memory.app.search import term_leg

    async def _slow() -> Any:
        await asyncio.sleep(5)

    return await term_leg.outcome(asyncio.ensure_future(_slow()), 0.01)


async def _glossary_wait(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import glossary_search

    async def _slow() -> Any:
        await asyncio.sleep(5)

    task = asyncio.ensure_future(_slow())
    await asyncio.sleep(0)
    return glossary_search._outcome(task)


async def _glossary_read(mp: pytest.MonkeyPatch) -> Any:
    from server.knowledge.app import glossary_search

    async def _broken() -> Any:
        raise RuntimeError("shared read failed")

    task = asyncio.ensure_future(_broken())
    await asyncio.sleep(0)
    return glossary_search._outcome(task)


async def _term_leg_work(mp: pytest.MonkeyPatch) -> Any:
    from server.memory.app.search import term_leg

    async def _over(*_a: Any, **_k: Any) -> Any:
        raise TimeoutError  # what `_Work.charge` raises past its bound

    mp.setattr(term_leg, "_read_bounded", _over)
    return await term_leg._read("o", "n", "q", set(), None, "")


async def _branch_code_state(mp: pytest.MonkeyPatch) -> Any:
    from server.code.app import memory_links
    from server.code.app.index import gitrepo
    from server.memory.app import code_plane_reads

    async def _unreadable(_read: Any) -> Any:
        raise gitrepo.GitError("bad object")

    mp.setattr(memory_links, "parsed_link_path", lambda *_a, **_k: None)
    mp.setattr(code_plane_reads, "_parse_link_source", _unreadable)
    return await code_plane_reads._definitions_at("o", "code", "abc", ["a.py"], "pkg.f")


_CASES: list[tuple[Driver, str]] = [
    (_lexical_stats, "knowledge: lexical_leg_dropped (RuntimeError)"),
    (_connection, "knowledge: connection_unchecked (RuntimeError)"),
    (_extractor_formats, "knowledge: extractor_formats_unread (TimeoutError)"),
    (_inspect_section, "knowledge: inspect_section_skipped (counts: RuntimeError)"),
    (_inspect_jobs, "knowledge: ingestion_jobs_uncompared (RuntimeError)"),
    (_inspect_heads, "knowledge: listed_heads_unchecked (RuntimeError)"),
    (_rerank, "rerank: input_order_kept (TimeoutError)"),
    (_spans, "knowledge: spans_unnarrowed (RuntimeError)"),
    (_live_publish, "knowledge: live_results_dropped"),
    (_repo_docs_renewal, "knowledge: repo_docs_dropped"),
    (_repo_docs_scope, "knowledge: repo_docs_dropped"),
    (_repo_docs_search, "knowledge: repo_docs_dropped"),
    (_repo_docs_listing, "knowledge: repo_docs_unlisted"),
    (_tune_artifacts, "knowledge: tune_artifacts_unread (RuntimeError)"),
    (_record_route, "memory.ask: record_route_dropped (RuntimeError)"),
    (_binding_overrides, "tracker: binding_overrides_unread (RuntimeError)"),
    (_contract_table, "tracker: contract_table_undescribed (RuntimeError)"),
    (_related_prs_skipped, "code_index: related_prs_skipped (RuntimeError)"),
    (_fix_links_cut, "tracker: fix_links_cut (RuntimeError)"),
    (_related_prs_cut, "code_index: related_prs_cut (RuntimeError)"),
    (_fix_releases, "git_mirror: fix_releases_unread (RuntimeError)"),
    (_fix_links, "tracker: fix_links_unread (RuntimeError)"),
    (_fanout_namespace, "tracker: fanout_namespace_unread (RuntimeError)"),
    (_rerank_text, "tracker: rerank_text_unread (RuntimeError)"),
    (_rerank_call, "llm: dupcheck_rerank_skipped (TimeoutError)"),
    (_rerank_pool, "tracker: rerank_pool_dropped (RuntimeError)"),
    (_duplicate_map, "tracker: duplicate_map_unread (RuntimeError)"),
    (_canonical_rows, "tracker: canonical_rows_unread (RuntimeError)"),
    (_judge_text, "tracker: judge_text_unread (RuntimeError)"),
    (_error_names, "tracker: error_names_unread (RuntimeError)"),
    (_fingerprint, "tracker: fingerprint_leg_dropped (RuntimeError)"),
    (_stored_fit, "tracker: dupcheck_fit_unread (RuntimeError)"),
    (_item_facts, "tracker: item_facts_unread (RuntimeError)"),
    (_fixed_by_files, "tracker: fixed_by_files_unread (RuntimeError)"),
    (_linked_answer, "tracker: linked_tracker_unread (RuntimeError)"),
    (_fix_candidate, "tracker: fix_candidate_unread (RuntimeError)"),
    (_patch_history_timeout, "git_mirror: patch_history_timed_out (TimeoutError)"),
    (_patch_history_tip, "git_mirror: patch_history_unread (RuntimeError)"),
    (_patch_history_line, "git_mirror: patch_history_line_unread (RuntimeError)"),
    (_sources_registry, "tracker: sources_registry_unread (RuntimeError)"),
    (_vector_catch_up, "tracker: vector_fresh_dropped (RuntimeError)"),
    (_contract_unchecked, "tracker: contract_unchecked (RuntimeError)"),
    (_freshness, "tracker: freshness_unread (RuntimeError)"),
    (_feed_unread, "tracker: feed_unread (RuntimeError)"),
    (_churn_ledger, "code_index: churn_ledger_unread (RuntimeError)"),
    (_smell_chunks, "code_index: smell_chunks_unread (RuntimeError)"),
    (_test_candidates, "tracker: test_candidates_dropped (RuntimeError)"),
    (_inherited_rows, "namespace.list_mine: inherited_rows_unread (RuntimeError)"),
    (_inherited_restricted, "namespace.list_mine: inherited_rows_unread (RuntimeError)"),
    (_namespace_meta, "namespace.list_mine: metadata_defaulted (RuntimeError)"),
    (_writers, "mentor.brief: writers_unread (RuntimeError)"),
    (_adoption_shown, "mentor.brief: adoption_unread (RuntimeError)"),
    (_adoption_followed, "mentor.brief: adoption_unread (RuntimeError)"),
    (_term_leg_wait, "memory.search: term_definitions_withheld (TimeoutError)"),
    (_term_leg_work, "memory.search: term_definitions_withheld (TimeoutError)"),
    (_glossary_wait, "knowledge.search: glossary_withheld (TimeoutError)"),
    (_glossary_read, "knowledge.search: glossary_withheld (RuntimeError)"),
    (_branch_code_state, "code_lessons: branch_code_state_unread (GitError)"),
]


@pytest.mark.parametrize(
    ("driver", "note"), _CASES, ids=[d.__name__.lstrip("_") for d, _ in _CASES]
)
async def test_each_fallback_names_itself_in_degraded(
    monkeypatch: pytest.MonkeyPatch, driver: Driver, note: str
) -> None:
    degradations.begin()
    await driver(monkeypatch)
    assert note in degradations.current()


async def test_an_absent_table_is_the_contracts_answer_not_a_fallback() -> None:
    """A required table the source lacks is `missing` in the contract: no note."""
    from server.tracker.app import contract

    async def _query(sql: str, _params: Any) -> list[dict[str, Any]]:
        if "system.columns" in sql:
            return []
        raise RuntimeError("Code: 60. DB::Exception: Table db.t does not exist. (UNKNOWN_TABLE)")

    degradations.begin()
    assert await contract.describe("c", "db", query=_query) == ({}, [], [])
    assert degradations.current() == []


async def test_a_refused_connection_is_an_answer_not_a_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lost standing answers `connected: false` with no note; only a read that failed
    is noted."""
    from server.knowledge.app import connected_accounts as ca

    async def _lost(*_a: Any, **_k: Any) -> None:
        raise ca.OwnerUnavailable()

    monkeypatch.setattr(ca, "client", lambda _kind: None)
    monkeypatch.setattr(ca, "_standing", _lost)
    account = SimpleNamespace(
        active=True, credential_enc=b"x", kind="gdrive", connected_at=None, org="o", subject="s"
    )
    degradations.begin()
    assert await ca.available(account) is False  # type: ignore[arg-type]
    assert degradations.current() == []


@pytest.mark.parametrize("failure", [TimeoutError(), RuntimeError("store down")])
async def test_a_mirror_reading_docs_leg_names_no_timeout(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    """Under a plan that reads mirrors, the docs search and listing run their candidate
    checks inside the bound, so a timeout names nothing; any other failure is named."""
    from server.code.app import repo_scope
    from server.knowledge.app import document_reads, knowledge_search, repo_docs, source_access
    from server.knowledge.app.source_access import ReadPlan

    async def _fail(*_a: Any, **_k: Any) -> Any:
        raise failure

    async def _docs(_org: str, _ns: str) -> str:
        return "docs"

    async def _marked(org: str, _namespaces: list[str]) -> ReadPlan:
        return ReadPlan(org, marked=True)

    async def _request(_input: Any) -> Any:
        return SimpleNamespace(namespaces=("docs",))

    monkeypatch.setattr(knowledge_search, "run_checked_search", _fail)
    monkeypatch.setattr(repo_scope, "readable_repo_namespace", _docs)
    monkeypatch.setattr(document_reads, "resolve_list", _request)
    monkeypatch.setattr(source_access, "prepare", _marked)
    monkeypatch.setattr(document_reads, "run_checked_list", _fail)
    request = SimpleNamespace(extra=object(), extra_deadline=float("inf"))
    degradations.begin()
    assert await repo_docs.search_repo_docs(request, ReadPlan("o", marked=True)) is None  # type: ignore[arg-type]
    assert (await repo_docs.list_repo_docs("o", "code")).docs == []
    named = [] if isinstance(failure, TimeoutError) else ["repo_docs_dropped", "repo_docs_unlisted"]
    assert degradations.current() == [f"knowledge: {effect}" for effect in named]
