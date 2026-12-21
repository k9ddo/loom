"""An upstream that answers that its admin turned the API off (`upstream_disabled`): the
turn stops at that answer with no retry and charges no item, the sync pass skips the source
until an admin updates it, asks for a sync or a check passes, and the check and the add,
update and rotate probes name the API rather than a refused credential."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.clients import _vendor
from server.core.errors import ValidationError
from server.knowledge.api.models_sources import (
    KnowledgeSourceCheckInput,
    KnowledgeSourceRotateInput,
    KnowledgeSourceUpdateInput,
)
from server.knowledge.app import source_probes, source_sync
from server.knowledge.app import sources as source_ops
from server.knowledge.domain import sources as domain
from server.knowledge.domain.sync_health import disabled_released
from tests.unit.source_claims_fake import claims as claims  # the fixture
from tests.unit.test_knowledge_source_sync import DOCS, NS, ORG, OTHER, _detail, _file, _World
from tests.unit.test_knowledge_source_sync import world as world  # the fixture
from tests.unit.test_knowledge_source_sync_mirror import READERS, _mirrored
from tests.unit.test_knowledge_source_sync_mirror import mirror as mirror  # the fixture
from tests.unit.test_knowledge_sources import SECRET, _add, _Store
from tests.unit.test_knowledge_sources import fake as fake  # the fixture
from tests.unit.test_knowledge_sources import fleet as fleet  # the fixture

OFF = "the upstream API is turned off (accessnotconfigured)"


def _refusal(reason: str) -> httpx.Response:
    """A 403 whose error body names `reason`, as the folder store answers it."""
    body = {"error": {"status": "PERMISSION_DENIED", "errors": [{"reason": reason}]}}
    return httpx.Response(403, json=body)


def _disabled(_request: httpx.Request) -> httpx.Response:
    return _refusal("accessNotConfigured")


def _item_requests(world: _World) -> int:
    return sum("/files/doc" in r.url.path for r in world.requests)


def _turned_off(world: _World) -> dict[str, Any]:
    """Two documents whose fetch the upstream answers with its API turned off; the
    pass's turn over them, and the sync state it left."""
    world.files = [
        _file("doc1", DOCS, "2026-01-02T00:00:00.000Z"),
        _file("doc2", DOCS, "2026-01-01T00:00:00.000Z"),
    ]
    world.file_answers["doc1"] = world.file_answers["doc2"] = _disabled
    asyncio.run(source_sync.run_sync())
    return _detail(world)


def _upstream_back(world: _World) -> None:
    world.file_answers.clear()


def _skipped(world: _World) -> bool:
    sent = len(world.requests)
    asyncio.run(source_sync.run_sync())
    return len(world.requests) == sent


def test_a_disabled_answer_ends_the_turn_at_once_and_charges_no_item(world: _World) -> None:
    """Fails when the turn fetches another item after the disabled answer, records a wait
    for either, or words the stop as a refused credential."""
    detail = _turned_off(world)
    assert _item_requests(world) == 1, "no retry loop: one item request after the listing"
    assert (detail["status"], detail["error"]) == ("upstream_disabled", OFF)
    off = detail["disabled"]
    assert (off["reason"], off["action"]) == ("accessnotconfigured", _vendor.DEFAULT_ACTION)
    assert datetime.fromisoformat(off["at"]) <= datetime.now(UTC)
    assert not detail.get("file_waits"), "no item charged"
    assert "last_ok_at" not in detail


def test_a_disabled_listing_replaces_the_refused_credential(world: _World) -> None:
    """Fails when a listing the upstream refuses with its API turned off reads as a
    credential to rotate."""
    world.file_answers["files"] = _disabled
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert (detail["status"], detail["error"]) == ("upstream_disabled", OFF)


def test_a_plain_403_keeps_its_old_meaning(world: _World) -> None:
    """Fails when a 403 that names no disabled API stops the source as turned off: on the
    listing it is a refused credential, on an item that item's own refusal."""
    world.files = [_file("doc1", DOCS, "2026-01-01T00:00:00.000Z")]
    world.file_answers["doc1"] = _refusal("forbidden")
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["status"] == "ok" and "disabled" not in detail
    assert "doc1" in detail["file_waits"]
    world.file_answers["files"] = _refusal("forbidden")
    world.sources = [dataclasses.replace(world.sources[0], updated_at=datetime.now(UTC))]
    asyncio.run(source_sync.run_sync())
    detail = _detail(world)
    assert detail["status"] == "credential_invalid" and "disabled" not in detail


def test_a_disabled_source_gets_no_turn_until_an_admin_updates_it(world: _World) -> None:
    """Fails when the scheduler retries a disabled source on its own, or still skips it
    once an admin wrote a new version of its registration."""
    _turned_off(world)
    assert _skipped(world)
    _upstream_back(world)
    src = world.sources[0]
    world.sources = [dataclasses.replace(src, updated_at=datetime.now(UTC) + timedelta(seconds=1))]
    assert not _skipped(world)
    detail = _detail(world)
    assert detail["status"] == "ok" and "disabled" not in detail
    assert detail["last_ok_at"] == detail["last_synced_at"]


def test_a_sync_request_releases_it_even_over_a_full_request_waiting(world: _World) -> None:
    """Fails when a person's sync request over the full request the disabled turn kept
    leaves its old stamp, so the source stays skipped, or narrows that request."""
    detail = _detail(world) if "decks" in world.states else {}
    detail.update(source_ops._asked(full=True))
    world.states["decks"] = {"state_value": "", "detail": json.dumps(detail)}
    held = _turned_off(world)
    assert held["status"] == "upstream_disabled" and held["full"] is True
    assert _skipped(world)
    asyncio.run(source_ops.ask_turn(world.sources[0]))
    asked = _detail(world)
    assert asked["requested_at"] > held["requested_at"] and asked["full"] is True
    _upstream_back(world)
    assert not _skipped(world)
    assert _detail(world)["status"] == "ok"


def test_a_mirrored_source_waits_for_an_admin_too(world: _World, mirror: Any) -> None:
    """Fails when a mirrored source's namespace row, the one the scheduler reads, loses
    the disabled record, so the pass retries the source every time."""
    world.sources = [_mirrored()]
    world.files = [_file("doc1", DOCS, "2026-01-01T00:00:00.000Z", permissions=READERS)]
    world.file_answers["doc1"] = _disabled
    asyncio.run(source_sync.run_sync())
    shown = _detail(world)
    assert shown["status"] == "upstream_disabled"
    assert shown["disabled"]["reason"] == "accessnotconfigured"
    assert _skipped(world)
    _upstream_back(world)
    world.sources = [dataclasses.replace(_mirrored(), updated_at=datetime.now(UTC))]
    assert not _skipped(world)
    shown = _detail(world)
    assert shown["status"] == "ok" and "disabled" not in shown


def _probe_answers(monkeypatch: pytest.MonkeyPatch, answer: httpx.Response | None) -> None:
    """The kind's probe meets `answer` from its listing, or none (it passes)."""

    async def probe(kind: str, config: Any, credential: Any, *, items: Any) -> Any:
        if answer is not None:
            try:
                _vendor.raise_for_status(answer, "files.list")
            except _vendor.CredentialRefused as e:
                raise source_probes.CredentialRefused(str(e)) from None
        return source_probes.Probe(documents=2, sample=["Design"], items=items or [])

    monkeypatch.setattr(source_probes, "probe", probe)


def _check(src: domain.KnowledgeSource) -> Any:
    body = KnowledgeSourceCheckInput(org=ORG, namespace=NS, name=src.name)
    return asyncio.run(source_ops._check(src, body))


def test_a_passing_check_releases_it_with_a_plain_request_in_one_write(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a passing check leaves the disabled words, records no probe or request,
    or takes more than one write; or when the next pass still skips the source."""
    held = _turned_off(world)
    assert "requested_at" not in held
    writes: list[dict[str, Any]] = []
    real = world.write_state

    async def counted(*args: Any, **kw: Any) -> None:
        writes.append(kw["detail"])
        await real(*args, **kw)

    monkeypatch.setattr(source_sync.store, "write_state", counted)
    _probe_answers(monkeypatch, None)
    out = _check(world.sources[0])
    assert out.reachable and len(writes) == 1
    released = _detail(world)
    assert (released["status"], released["error"]) == ("", "")
    assert "disabled" not in released
    assert released["probe"] == {"status": "ok", "at": out.checked_at, "failures": 0, "reason": ""}
    assert released["requested_at"] and released["full"] is False
    _upstream_back(world)
    assert not _skipped(world)
    assert _detail(world)["status"] == "ok"


def test_a_check_that_meets_the_api_still_off_writes_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a check that draws the disabled answer again says credential refused,
    writes the state, or lets the next pass run the source."""
    _turned_off(world)
    before = dict(world.states["decks"])
    _probe_answers(monkeypatch, _refusal("accessNotConfigured"))
    out = _check(world.sources[0])
    assert not out.reachable
    assert out.summary == f"upstream_disabled: {OFF}. {_vendor.DEFAULT_ACTION}"
    assert world.states["decks"] == before
    assert _skipped(world)


def test_a_check_of_a_source_that_is_not_disabled_writes_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a passing check of a healthy source records a probe or a request."""
    asyncio.run(source_sync.run_sync())
    before = dict(world.states["decks"])
    _probe_answers(monkeypatch, None)
    assert _check(world.sources[0]).reachable
    assert world.states["decks"] == before


def test_release_keeps_waiting_request() -> None:
    """Fails when a release narrows or restamps the request already waiting (a full
    request with its retry classes), rather than clearing only an empty turn's hold."""
    stamp = "2026-01-01T00:00:00.000001+00:00"
    detail: dict[str, Any] = {
        "status": "upstream_disabled",
        "error": OFF,
        "disabled": {"reason": "accessnotconfigured", "action": "x", "at": stamp},
        "requested_at": stamp,
        "full": True,
        "retry_classes": ["dependency"],
        "retry_for": stamp,
        "request_idle_at": "2026-01-01T00:01:00+00:00",
    }
    assert domain.clear_disabled(detail)
    detail.update(source_ops.release_request(detail))
    assert (detail["requested_at"], detail["full"], detail["retry_classes"]) == (
        stamp,
        True,
        ["dependency"],
    )
    assert detail["request_idle_at"] == "" and detail["retry_for"] == stamp
    plain = source_ops.release_request({})
    assert plain["requested_at"] and plain["full"] is False


def test_clear_disabled() -> None:
    """Fails when leaving `upstream_disabled` keeps its words or touches another key, or
    when another status is changed."""
    detail = {"status": "upstream_disabled", "error": OFF, "disabled": {"at": "t"}, "cursor": 3}
    assert domain.clear_disabled(detail)
    assert detail == {"status": "", "error": "", "cursor": 3}
    for status in ("failed", ""):
        other = {"status": status, "error": "e", "disabled": {"at": "t"}}
        assert not domain.clear_disabled(other)
        assert other == {"status": status, "error": "e", "disabled": {"at": "t"}}


def test_only_an_admin_act_after_the_answer_releases_a_disabled_source() -> None:
    """Fails when a probe record alone, an act older than the answer or a corrupt field
    decides wrongly whether a disabled source turns again."""
    at = datetime(2026, 1, 1, tzinfo=UTC)
    off = {"status": "upstream_disabled", "disabled": {"at": at.isoformat()}}
    later, earlier = at + timedelta(minutes=1), at - timedelta(minutes=1)
    assert not disabled_released(off, None)
    assert not disabled_released(off, earlier)
    probed = {**off, "probe": {"status": "ok", "at": later.isoformat()}}
    assert not disabled_released(probed, earlier), "only clear_disabled releases on a probe"
    assert disabled_released(off, later)
    assert disabled_released({**off, "requested_at": later.isoformat()}, None)
    assert not disabled_released({**off, "requested_at": earlier.isoformat()}, None)
    # An unreadable time releases: a corrupt field never stops a source for good.
    assert disabled_released({"status": "upstream_disabled", "disabled": {"at": "?"}}, None)
    assert disabled_released({"status": "failed"}, None)


# ---- the probes of add, update and rotate ------------------------------------------


@pytest.mark.parametrize("op", ["add", "update", "rotate"])
def test_a_request_s_probe_names_a_disabled_api_not_the_credential(
    fake: _Store, fleet: Any, monkeypatch: pytest.MonkeyPatch, op: str
) -> None:
    """Fails when add, update or rotate sends an admin to replace a working credential
    because the upstream's API is off, or a plain 403 stops naming the credential."""
    if op != "add":
        asyncio.run(source_ops.handle_knowledge_source_add(_add()))
    calls = {
        "add": lambda: source_ops.handle_knowledge_source_add(_add()),
        "update": lambda: source_ops.handle_knowledge_source_update(
            KnowledgeSourceUpdateInput(
                org=ORG,
                namespace=NS,
                name="design-decks",
                add_items=[{"type": "folder", "id": OTHER}],
            )
        ),
        "rotate": lambda: source_ops.handle_knowledge_source_rotate(
            KnowledgeSourceRotateInput(
                org=ORG, namespace=NS, name="design-decks", credential=SECRET
            )
        ),
    }
    _probe_answers(monkeypatch, _refusal("accessNotConfigured"))
    with pytest.raises(ValidationError) as refused:
        asyncio.run(calls[op]())
    detail = refused.value.to_detail()
    assert (refused.value.status_code, detail["code"]) == (422, "SOURCE_UNREACHABLE")
    assert detail["reason"] == "upstream_disabled"
    assert str(refused.value).startswith(OFF)
    _probe_answers(monkeypatch, _refusal("forbidden"))
    with pytest.raises(ValidationError) as plain:
        asyncio.run(calls[op]())
    assert plain.value.to_detail()["code"] == "CREDENTIAL_REFUSED"


def test_the_check_op_answers_the_api_turned_off(
    fake: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when knowledge.source.check words a disabled API as a refused credential."""
    asyncio.run(source_ops.handle_knowledge_source_add(_add()))
    _probe_answers(monkeypatch, _refusal("accessNotConfigured"))
    out = asyncio.run(
        source_ops.handle_knowledge_source_check(
            KnowledgeSourceCheckInput(org=ORG, namespace=NS, name="design-decks")
        )
    )
    assert not out.reachable and out.summary.startswith(f"upstream_disabled: {OFF}")


def test_a_disabled_answer_outside_a_watched_scope_is_noted_nowhere() -> None:
    """Fails when a disabled answer leaks into a scope that did not watch for it, or a
    scope's note outlives it."""
    with pytest.raises(_vendor.CredentialRefused):
        _vendor.raise_for_status(_refusal("SERVICE_DISABLED"), "x")
    assert _vendor.disabled() is None
    with _vendor.watching():
        with pytest.raises(_vendor.CredentialRefused):
            _vendor.raise_for_status(_refusal("SERVICE_DISABLED"), "x")
        assert _vendor.disabled() == _vendor.Disabled("service_disabled", _vendor.DEFAULT_ACTION)
    assert _vendor.disabled() is None
    # A rate limit stays a rate limit.
    with _vendor.watching():
        with pytest.raises(_vendor.RateLimited):
            _vendor.raise_for_status(_refusal("rateLimitExceeded"), "x")
        assert _vendor.disabled() is None
