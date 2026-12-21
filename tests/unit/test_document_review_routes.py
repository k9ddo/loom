"""The route table of document writes: every knowledge op that is not read-only is
classified once, and new text on a repository's document is refused to anyone but the
repository mirror.

A defect these fail on: a new knowledge write op that stores text on a mirrored document
without a verdict, an op in two routes, a metadata edit or a delete refused as if it
were new text, the mirror and the sync writer refused on the documents they own, or an
internal writer that names a route the table does not hold."""

from __future__ import annotations

import ast
from datetime import datetime
from pathlib import Path

import pytest

from server.knowledge.domain import document_review as dr
from server.knowledge.domain.sources import REPO_DOCUMENTS_ACTOR, SYNC_WORKER_ACTOR
from server.operations.registry import ALL_OPERATIONS

ROUTED = [op for r in dr.ROUTES for op in r.ops]
_OPS = {op.name: op for op in ALL_OPERATIONS}


# Ops outside knowledge.* that change what document review holds.
_REVIEW_OPS = frozenset({"collection.document_rules_set"})


def test_every_knowledge_write_op_is_classified_once() -> None:
    writing = {
        n
        for n, op in _OPS.items()
        if (n.startswith("knowledge.") or n in _REVIEW_OPS) and not op.read_only
    }
    classified = {op for op in ROUTED if op.startswith("knowledge.") or op in _REVIEW_OPS}
    classified |= set(dr.NO_DOCUMENT_CHANGE)
    assert sorted(writing - classified) == [], (
        "name each in document_review.ROUTES with what it answers on a repository's "
        "document, or in NO_DOCUMENT_CHANGE with why it changes no document"
    )
    assert sorted(ROUTED) == sorted(set(ROUTED)), "an op is in two routes"
    assert set(ROUTED) & set(dr.NO_DOCUMENT_CHANGE) == set()


def test_every_entry_is_a_registered_op_or_an_internal_writer() -> None:
    for name in [*ROUTED, *dr.NO_DOCUMENT_CHANGE]:
        assert name.startswith("internal:") or name in _OPS, name
    # an op the table says writes is one the registry does not call read-only
    assert [n for n in ROUTED if n in _OPS and _OPS[n].read_only] == []


def test_every_review_route_a_writer_passes_is_routed() -> None:
    server = Path(__file__).resolve().parents[2] / "server"
    passed = {
        (str(path.relative_to(server)), kw.value.value)
        for path in server.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text()))
        if isinstance(node, ast.Call)
        for kw in node.keywords
        if kw.arg == "review_route" and isinstance(kw.value, ast.Constant)
    }
    assert passed, "no writer passes a review route"
    assert [(f, name) for f, name in sorted(passed) if name not in ROUTED] == []


@pytest.mark.parametrize(
    "name", ["knowledge.upsert", "knowledge.add", "knowledge.bulk_add", "internal:code_draft"]
)
def test_text_outcomes_on_repository_documents_are_mirrored(name: str) -> None:
    assert dr.decide(name, actor="process:ci-bot", owner_kind="repository").decision == "mirrored"
    assert dr.decide(name, actor="human:dana", owner_kind="repository").decision == "mirrored"
    stored = "draft" if dr.route(name).outcome == "always_draft" else "publish"
    for kind in ("loom", "source", "file"):
        assert dr.decide(name, actor="process:ci-bot", owner_kind=kind).decision == stored


def test_an_ingest_onto_a_repository_document_is_mirrored() -> None:
    verdict = dr.decide("knowledge.ingest", actor="human:dana", owner_kind="repository")
    assert verdict.decision == "mirrored"


@pytest.mark.parametrize("actor", [REPO_DOCUMENTS_ACTOR, SYNC_WORKER_ACTOR])
def test_mirror_and_sync_actors_pass(actor: str) -> None:
    for name in ("knowledge.upsert", "knowledge.bulk_add", "knowledge.ingest"):
        assert dr.decide(name, actor=actor, owner_kind="repository").decision == "publish"


@pytest.mark.parametrize(
    "name",
    [
        "internal:repo-documents",
        "internal:live-schema-cards",
        "internal:reindex",
        "internal:rechunk",
        "instance.import",
    ],
)
def test_exempt_routes_publish_on_a_repository_document(name: str) -> None:
    assert dr.decide(name, actor="process:ops", owner_kind="repository").decision == "publish"


@pytest.mark.parametrize(
    "name",
    [
        "knowledge.update_metadata",
        "knowledge.delete",
        "knowledge.bulk_delete",
        "knowledge.move",
        "knowledge.restore",
    ],
)
def test_metadata_and_delete_routes_are_not_mirrored(name: str) -> None:
    assert dr.decide(name, actor="process:ci-bot", owner_kind="repository").decision == "publish"


def test_an_unknown_route_raises() -> None:
    with pytest.raises(KeyError):
        dr.decide("knowledge.nothing", actor="process:ci-bot", owner_kind="repository")


_PREFIX = dr.ProtectedPrefix("code-doc:", "human:bob", datetime(2026, 1, 2))


@pytest.mark.parametrize(
    ("actor", "rules", "exists"),
    [
        ("human:alice", dr.NO_RULES, False),  # a person's write, Agent drafts off
        ("human:alice", dr.ReviewRules(document_review="agent_drafts"), True),
        ("process:bot", dr.NO_RULES, False),  # an agent's new document, Agent drafts off
        ("process:bot", dr.NO_RULES, True),
        # a person drafts under a protected prefix: protection refuses agents only
        ("human:alice", dr.ReviewRules(protected_prefixes=(_PREFIX,)), False),
    ],
)
def test_the_code_draft_route_holds_every_write_as_a_draft(
    actor: str, rules: dr.ReviewRules, exists: bool
) -> None:
    """Every document drafted from code waits for a person, whoever asks and whatever the
    policy; fails when a person's write or an agent's new document publishes."""
    verdict = dr.decide(
        "internal:code_draft",
        actor=actor,
        owner_kind="loom",
        uri="code-doc:src",
        exists=exists,
        rules=rules,
    )
    assert verdict.decision == "draft"


def test_the_code_draft_route_lets_a_person_draft_a_protected_document() -> None:
    verdict = dr.decide(
        "internal:code_draft",
        actor="human:alice",
        owner_kind="loom",
        uri="code-doc:src",
        exists=True,
        protected_by="human:bob",
    )
    assert verdict.decision == "draft"


def test_the_code_draft_route_refuses_an_agent_on_a_protected_address() -> None:
    """A protection refuses an agent's code draft as it does any agent's write."""
    under = dr.decide(
        "internal:code_draft",
        actor="process:bot",
        owner_kind="loom",
        uri="code-doc:src",
        rules=dr.ReviewRules(protected_prefixes=(_PREFIX,)),
    )
    assert (under.decision, under.protected_by, under.prefix) == (
        "locked",
        "human:bob",
        "code-doc:",
    )
    one = dr.decide(
        "internal:code_draft",
        actor="process:bot",
        owner_kind="loom",
        uri="code-doc:src",
        exists=True,
        protected_by="human:bob",
    )
    assert one.decision == "locked"
