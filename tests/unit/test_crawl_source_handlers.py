"""Crawl source handlers: remove and sync_now ask the operator check, a removed or retired
crawl row keeps no selection, approval or registrant, a listing shows crawl options only
to an operator, a provider outage answers retryably, an update proves the operator before
it compares items, an add stores `discover_org_wide` beside its selectors, a malformed
add, or an operator's malformed update, is a bad config, the mining switch named alone
registers nothing again, and a check names an API the upstream turned off and releases
no source held for it."""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncIterator, Iterator
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from server.clients import _vendor
from server.core import request_work
from server.core.errors import BackendUnavailableError, ValidationError
from server.knowledge.api.models_sources import (
    KnowledgeSourceAddInput,
    KnowledgeSourceCheckInput,
    KnowledgeSourceCrawlOptions,
    KnowledgeSourceListInput,
    KnowledgeSourceRemoveInput,
    KnowledgeSourceSyncNowInput,
    KnowledgeSourceUpdateInput,
)
from server.knowledge.app import crawl_sources, source_push, sources
from server.knowledge.domain.sources import KnowledgeSource
from server.knowledge.store import sources as source_store
from server.knowledge.store.source_retirements import Retirement

_SOURCE = KnowledgeSource(
    org="org",
    namespace="team",
    name="workspace",
    kind="gdrive",
    source_id="a8895a80-d41c-4515-8c89-57fc1f7b4994",
    config={},
    credential_mode="crawl",
    access="mirrored",
    items=[{"type": "folder", "id": "folder-identifier"}],
    crawl_options={
        "directory_subject": "directory@example.com",
        "subjects": [{"type": "group", "email": "team@example.com"}],
    },
    approval_enc="sealed-approval",
    registrant_subject="admin@example.com",
)


@pytest.fixture
def in_request() -> Iterator[None]:
    """A request's work bag, as a served call has one."""
    marker = request_work._current.set(None)
    request_work.begin()
    yield
    request_work._current.reset(marker)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    seen: dict[str, list[Any]] = {"operator": [], "inserted": [], "state": []}

    @contextlib.asynccontextmanager
    async def lease(*_a: Any, **_k: Any) -> AsyncIterator[None]:
        yield

    async def source(*_a: Any) -> KnowledgeSource:
        return _SOURCE

    async def operator(src: KnowledgeSource) -> None:
        seen["operator"].append(src.name)

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def queued(src: KnowledgeSource, **_: Any) -> Retirement:
        return Retirement(src.org, src.namespace, src.name, src.source_id, src.kind, "mirror")

    async def state(_src: KnowledgeSource) -> dict[str, str]:
        return {}

    async def update(_src: KnowledgeSource, _state: Any, change: dict[str, Any]) -> None:
        seen["state"].append(change)

    async def insert(src: KnowledgeSource) -> None:
        seen["inserted"].append(src)

    monkeypatch.setattr(sources, "sources_lease", lease)
    monkeypatch.setattr(sources.store, "get_source", source)
    monkeypatch.setattr(sources.store, "insert_source", insert)
    monkeypatch.setattr(sources, "_queue_removal", queued)
    monkeypatch.setattr(sources, "_require_source_namespace", nothing)
    monkeypatch.setattr(sources, "_read_state", state)
    monkeypatch.setattr(sources, "_update_state", update)
    monkeypatch.setattr(source_push, "retire", nothing)
    monkeypatch.setattr(crawl_sources, "require_operator", operator)
    return seen


@pytest.mark.asyncio
async def test_remove_checks_the_operator_and_clears_the_crawl_selection(
    world: dict[str, list[Any]],
) -> None:
    await sources.handle_knowledge_source_remove(
        KnowledgeSourceRemoveInput(
            org="org", namespace="team", name="workspace", confirm="workspace"
        )
    )
    assert world["operator"] == ["workspace"]
    (retired,) = world["inserted"]
    assert not retired.active and retired.pending_delete
    assert (retired.crawl_options, retired.approval_enc, retired.registrant_subject) == ({}, "", "")
    assert (retired.credential_enc, retired.secret_enc) == ("", "")


@pytest.mark.asyncio
async def test_sync_now_checks_the_operator_before_and_under_the_lease(
    world: dict[str, list[Any]],
) -> None:
    await sources.handle_knowledge_source_sync_now(
        KnowledgeSourceSyncNowInput(org="org", namespace="team", name="workspace")
    )
    assert world["operator"] == ["workspace", "workspace"]
    assert len(world["state"]) == 1


@pytest.mark.asyncio
async def test_a_refused_operator_records_no_sync_request(
    world: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refused(_src: KnowledgeSource) -> None:
        raise crawl_sources.unavailable()

    monkeypatch.setattr(crawl_sources, "require_operator", refused)
    with pytest.raises(ValidationError) as caught:
        await sources.handle_knowledge_source_sync_now(
            KnowledgeSourceSyncNowInput(org="org", namespace="team", name="workspace")
        )
    assert caught.value.to_detail()["code"] == "CREDENTIAL_REFUSED"
    assert not world["state"]


@pytest.mark.asyncio
async def test_namespace_retirement_clears_the_crawl_selection(
    world: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def listed(*_a: Any) -> list[KnowledgeSource]:
        return [_SOURCE]

    monkeypatch.setattr(sources.store, "list_sources", listed)
    assert await sources.deactivate_namespace_sources("org", "team") == ["workspace"]
    (retired,) = world["inserted"]
    assert not retired.active and retired.pending_delete
    assert (retired.crawl_options, retired.approval_enc, retired.registrant_subject) == ({}, "", "")


@pytest.mark.asyncio
@pytest.mark.parametrize("operator", [True, False])
async def test_a_listing_shows_crawl_options_only_to_an_operator_from_cached_grants(
    in_request: None, world: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch, operator: bool
) -> None:
    asked: list[bool] = []

    async def checked(_src: KnowledgeSource, *, fresh: bool = True) -> None:
        asked.append(fresh)
        if not operator:
            raise crawl_sources.unavailable()

    async def listed(*_a: Any) -> list[KnowledgeSource]:
        return [_SOURCE]

    async def states(*_a: Any) -> dict[str, Any]:
        return {}

    async def nothing_refused(*_a: Any) -> None:
        return None

    monkeypatch.setattr(crawl_sources, "require_operator", checked)
    monkeypatch.setattr(sources.store, "list_sources", listed)
    monkeypatch.setattr(sources.store, "read_states", states)
    monkeypatch.setattr(sources, "place_refusal", nothing_refused)
    out = await sources.handle_knowledge_source_list(
        KnowledgeSourceListInput(org="org", namespace="team")
    )
    (entry,) = out.sources
    assert asked == [False]
    assert entry.crawl_options == (_SOURCE.crawl_options if operator else {})
    # A crawl source is nobody's own, and its details are an operator's alone.
    assert entry.owned_by_caller is False
    assert entry.items == (_SOURCE.items if operator else [])


@pytest.mark.asyncio
@pytest.mark.parametrize("operator", [True, False])
async def test_inspect_shows_a_crawl_source_and_its_documents_only_to_an_operator(
    in_request: None,
    world: dict[str, list[Any]],
    monkeypatch: pytest.MonkeyPatch,
    operator: bool,
) -> None:
    from types import SimpleNamespace

    from server.knowledge.api.models_sources import KnowledgeSourceInspectInput

    async def checked(_src: KnowledgeSource, *, fresh: bool = True) -> None:
        if not operator:
            raise crawl_sources.unavailable()

    async def plan(*_a: Any) -> Any:
        return SimpleNamespace(marked=False)

    async def states(*_a: Any) -> dict[str, Any]:
        return {}

    collected: list[str] = []

    async def titles(*_a: Any, **_k: Any) -> list[Any]:
        collected.append("titles")
        return []

    monkeypatch.setattr(crawl_sources, "require_operator", checked)
    monkeypatch.setattr(sources.source_access, "prepare", plan)
    monkeypatch.setattr(sources.store, "read_states", states)
    monkeypatch.setattr(sources.source_titles, "collect", titles)
    out = await sources.handle_knowledge_source_inspect(
        KnowledgeSourceInspectInput(org="org", namespace="team", name="workspace")
    )
    assert out.owned_by_caller is False
    assert out.crawl_options == (_SOURCE.crawl_options if operator else {})
    assert out.items == (_SOURCE.items if operator else [])
    # Only an operator's inspect reads the source's document titles.
    assert collected == (["titles"] if operator else []) and out.documents == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "retryable"),
    [
        ("unreachable", True),
        ("rate-limited", True),
        ("server-error", True),
        ("timeout", True),
        ("refused", False),
        ("invalid", False),
    ],
)
async def test_a_provider_outage_answers_retryably_and_a_refusal_does_not(
    in_request: None, raised: str, retryable: bool
) -> None:
    errors: dict[str, Exception] = {
        "unreachable": _vendor.Unreachable("delegated read unavailable"),
        "rate-limited": _vendor.RateLimited("delegated read", status=429),
        "server-error": _vendor.VendorError("delegated read: http_503", status=503),
        "timeout": TimeoutError(),
        "refused": _vendor.CredentialRefused("delegated read refused", status=400),
        "invalid": _vendor.VendorError("invalid directory response"),
    }
    with pytest.raises(BackendUnavailableError if retryable else ValidationError) as caught:
        async with crawl_sources.private():
            raise errors[raised]
    if not retryable:
        assert caught.value.to_detail()["code"] == "CREDENTIAL_REFUSED"


@pytest.mark.asyncio
@pytest.mark.parametrize("item", ["folder-identifier", "folder-unheld"])
async def test_a_non_operator_learns_nothing_of_the_items_from_an_update(
    in_request: None, monkeypatch: pytest.MonkeyPatch, item: str
) -> None:
    async def refused(*_a: Any) -> None:
        raise crawl_sources.unavailable()

    monkeypatch.setattr(crawl_sources, "_draft", refused)
    with pytest.raises(ValidationError) as caught:
        await crawl_sources.update(
            _SOURCE,
            KnowledgeSourceUpdateInput(
                org="org",
                namespace="team",
                name="workspace",
                remove_items=[{"type": "folder", "id": item}],
            ),
        )
    # A held and an unheld item answer alike, before the change is compared.
    assert caught.value.to_detail()["code"] == "CREDENTIAL_REFUSED"


def _crawl_options(*emails: str) -> KnowledgeSourceCrawlOptions:
    return KnowledgeSourceCrawlOptions(
        directory_subject="directory@example.com",
        subjects=[{"type": "person", "email": address} for address in emails],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("dry_run", [True, False])
async def test_every_source_answer_states_its_access_rule(
    in_request: None, world: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch, dry_run: bool
) -> None:
    from types import SimpleNamespace

    from server.knowledge.api.models_sources import KnowledgeSourceInspectInput

    operator = True
    committed: list[str] = []

    async def approved(source: KnowledgeSource, _credential: str, *, expected: Any) -> Any:
        return source, crawl_sources._Draft(source, None, None, deadline=0.0)

    async def commit(source: KnowledgeSource, _draft: Any) -> None:
        committed.append(source.name)

    async def checked(_src: KnowledgeSource, *, fresh: bool = True) -> None:
        if not operator:
            raise crawl_sources.unavailable()

    async def listed(*_a: Any) -> list[KnowledgeSource]:
        return [_SOURCE]

    async def nothing(*_a: Any, **_k: Any) -> Any:
        return {}

    async def plan(*_a: Any) -> Any:
        return SimpleNamespace(marked=False)

    monkeypatch.setattr(type(sources.settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(sources.settings, "knowledge_mirrored_sources_enabled", True)
    monkeypatch.setattr(sources.settings, "jwt_secret", "unit-test-root-secret")
    monkeypatch.setattr(crawl_sources, "_approve", approved)
    monkeypatch.setattr(crawl_sources, "_commit", commit)
    monkeypatch.setattr(crawl_sources, "require_operator", checked)
    monkeypatch.setattr(sources.store, "list_sources", listed)
    monkeypatch.setattr(sources.store, "read_states", nothing)
    monkeypatch.setattr(sources, "place_refusal", nothing)
    monkeypatch.setattr(sources.source_access, "prepare", plan)
    monkeypatch.setattr(sources.source_titles, "collect", nothing)
    request = KnowledgeSourceAddInput(
        org="org",
        namespace="team",
        name="workspace",
        kind="gdrive",
        credential_mode="crawl",
        credential="key",
        crawl_options=_crawl_options("one@example.com"),
        dry_run=dry_run,
    )
    added = await crawl_sources.add(
        request, name="workspace", kind="gdrive", config={}, items=_SOURCE.items
    )
    assert committed == ([] if dry_run else ["workspace"])
    rule = {
        "reader_policy": "source_permission_checked",
        "reason": "",
        "stores_copy": True,
        "later_matches": True,  # a folder lists what is in it on each pass
        "limits": ["selected_groups_only", "link_shares_not_read"],
        "permission_lag_bound_s": None,
        "capped": False,
    }
    assert added.access_rule is not None and added.access_rule.model_dump() == rule
    for operator in (True, False):
        (entry,) = (
            await sources.handle_knowledge_source_list(
                KnowledgeSourceListInput(org="org", namespace="team")
            )
        ).sources
        seen = await sources.handle_knowledge_source_inspect(
            KnowledgeSourceInspectInput(org="org", namespace="team", name="workspace")
        )
        for answer in (entry, seen):
            # What follows from the items goes only to the operator who is shown them.
            assert answer.items == (_SOURCE.items if operator else [])
            assert answer.access_rule is not None
            assert answer.access_rule.model_dump() == rule | {
                "later_matches": True if operator else None
            }
    # The switch that stops every crawl read is stated, with nothing else changed.
    monkeypatch.setattr(sources.settings, "knowledge_mirrored_sources_enabled", False)
    (entry,) = (
        await sources.handle_knowledge_source_list(
            KnowledgeSourceListInput(org="org", namespace="team")
        )
    ).sources
    assert entry.access_rule is not None
    assert entry.access_rule.model_dump(exclude_defaults=True) == {
        "reader_policy": "unavailable",
        "reason": "mirrored_sources_off",
        "stores_copy": True,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("on", [True, False])
async def test_an_add_stores_discover_org_wide_beside_the_selectors(
    in_request: None, monkeypatch: pytest.MonkeyPatch, on: bool
) -> None:
    """Fails when a crawl add drops `discover_org_wide`, or when the switch changes the
    selectors its approval covers, as the stored row reads back."""
    committed: list[KnowledgeSource] = []

    async def approve(source: KnowledgeSource, _credential: str, *, expected: Any) -> Any:
        return source, crawl_sources._Draft(source, None, None, deadline=0.0)

    async def commit(source: KnowledgeSource, _draft: Any) -> None:
        committed.append(source)

    monkeypatch.setattr(crawl_sources, "_approve", approve)
    monkeypatch.setattr(crawl_sources, "_commit", commit)
    monkeypatch.setattr(crawl_sources.source_gates, "require_fleet", AsyncMock())
    request = KnowledgeSourceAddInput(
        org="org",
        namespace="team",
        name="workspace",
        kind="gdrive",
        credential_mode="crawl",
        credential="key",
        crawl_options=_crawl_options("one@example.com"),
        discover_org_wide=on,
    )
    await crawl_sources.add(request, name="workspace", kind="gdrive", config={}, items=[])
    [saved] = committed
    stored = source_store._source(source_store._row(saved, source_store._raw_columns(saved)))
    assert stored.discover_org_wide is on
    assert stored.crawl_options == {
        "directory_subject": "directory@example.com",
        "subjects": [{"type": "person", "email": "one@example.com"}],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "options", "credential", "code"),
    [
        ("notion", _crawl_options("one@example.com"), "key", "BAD_CONFIG"),
        ("gdrive", None, "key", "BAD_CONFIG"),
        ("gdrive", _crawl_options("one@example.com"), "", "CREDENTIAL_REFUSED"),
        ("gdrive", _crawl_options("not-an-address"), "key", "BAD_CONFIG"),
        ("gdrive", _crawl_options("one@example.com", "One@Example.com"), "key", "BAD_CONFIG"),
    ],
)
async def test_a_malformed_crawl_add_is_a_bad_config_and_a_missing_key_is_refused(
    in_request: None, kind: str, options: Any, credential: str, code: str
) -> None:
    request = KnowledgeSourceAddInput.model_construct(
        org="org", namespace="team", credential=credential, crawl_options=options
    )
    with pytest.raises(ValidationError) as caught:
        await crawl_sources.add(request, name="workspace", kind=kind, config={}, items=[])
    assert caught.value.to_detail()["code"] == code


@pytest.mark.asyncio
@pytest.mark.parametrize("operator", [False, True])
async def test_malformed_update_options_are_judged_only_for_an_operator(
    in_request: None, monkeypatch: pytest.MonkeyPatch, operator: bool
) -> None:
    async def draft(*_a: Any) -> None:
        if not operator:
            raise crawl_sources.unavailable()

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    def opened(*_a: Any) -> str:
        raise AssertionError("the credential opened for a refused change")

    monkeypatch.setattr(crawl_sources, "_draft", draft)
    monkeypatch.setattr(crawl_sources.crawl_authority, "validate_indexed", nothing)
    monkeypatch.setattr(crawl_sources.crawl_authority, "open_credential", opened)
    with pytest.raises(ValidationError) as caught:
        await crawl_sources.update(
            _SOURCE,
            KnowledgeSourceUpdateInput(
                org="org",
                namespace="team",
                name="workspace",
                crawl_options=_crawl_options("not-an-address"),
            ),
        )
    detail = caught.value.to_detail()
    assert detail["code"] == ("BAD_CONFIG" if operator else "CREDENTIAL_REFUSED")
    assert ("crawl_options" in detail["message"]) is operator


@pytest.mark.asyncio
@pytest.mark.parametrize("operator", [False, True])
async def test_the_mining_switch_alone_does_not_register_a_crawl_source_again(
    in_request: None, world: dict[str, list[Any]], monkeypatch: pytest.MonkeyPatch, operator: bool
) -> None:
    """A crawl source is never mined, so the switch is no change to it. The update would
    renew the registration, dropping the approval and the sync state, for nothing."""

    async def draft(*_a: Any) -> None:
        if not operator:
            raise crawl_sources.unavailable()

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    def opened(*_a: Any) -> str:
        raise AssertionError("the credential opened for a switch that changes nothing")

    states: list[Any] = []

    async def write_state(*args: Any, **_k: Any) -> None:
        states.append(args)

    monkeypatch.setattr(crawl_sources.store, "write_state", write_state)
    monkeypatch.setattr(crawl_sources, "_draft", draft)
    monkeypatch.setattr(crawl_sources.crawl_authority, "validate_indexed", nothing)
    monkeypatch.setattr(crawl_sources.crawl_authority, "open_credential", opened)
    with pytest.raises(ValidationError) as caught:
        await sources.handle_knowledge_source_update(
            KnowledgeSourceUpdateInput(
                org="org", namespace="team", name="workspace", mine_decisions=False
            )
        )
    detail = caught.value.to_detail()
    # The operator is proven first: a caller who is not one learns nothing of the source.
    assert detail["code"] == ("BAD_CONFIG" if operator else "CREDENTIAL_REFUSED")
    assert ("crawl_options" in detail["message"]) is operator
    assert world["inserted"] == [] and states == []


@pytest.mark.asyncio
@pytest.mark.parametrize(("bind_host", "creator"), [("127.0.0.1", "you"), ("0.0.0.0", "")])
async def test_the_local_single_user_is_the_crawl_sources_creator(
    in_request: None, monkeypatch: pytest.MonkeyPatch, bind_host: str, creator: str
) -> None:
    """Fails when a crawl source added without a token on a single-user server only this
    machine reaches records no creator, or records `you` on any other server."""
    from server.auth.context import set_current_auth
    from tests.unit.single_user import serve

    approved: list[KnowledgeSource] = []

    async def approve(source: KnowledgeSource, _credential: str, *, expected: Any) -> Any:
        approved.append(source)
        return source, crawl_sources._Draft(source, None, None, deadline=0.0)

    async def commit(*_a: Any) -> None:
        return None

    serve(monkeypatch, bind_host=bind_host)
    set_current_auth(None)
    monkeypatch.setattr(crawl_sources, "_approve", approve)
    monkeypatch.setattr(crawl_sources, "_commit", commit)
    monkeypatch.setattr(crawl_sources.source_gates, "require_fleet", AsyncMock())
    request = KnowledgeSourceAddInput(
        org="org",
        namespace="team",
        name="workspace",
        kind="gdrive",
        credential_mode="crawl",
        credential="key",
        crawl_options=_crawl_options("one@example.com"),
    )
    await crawl_sources.add(request, name="workspace", kind="gdrive", config={}, items=[])
    assert [source.created_by for source in approved] == [creator]


@pytest.mark.asyncio
async def test_a_crawl_check_names_a_turned_off_api_and_releases_no_source(
    world: dict[str, list[Any]], in_request: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a crawl check whose directory read meets an API its admin turned off
    is refused as a credential, or when a passing check, which tries the delegated
    authority and not the API the turns call, releases a source held for that answer or
    does not say how to."""
    off = {"reason": "accessnotconfigured", "action": _vendor.DEFAULT_ACTION, "at": "2020-01-01"}
    held = {"status": "upstream_disabled", "error": "off", "disabled": off}
    turned_off = {"error": {"errors": [{"reason": "accessNotConfigured"}]}}
    answers: list[Any] = [turned_off, None]
    writes: list[Any] = []

    async def prepare() -> None:
        if (answer := answers.pop(0)) is not None:
            _vendor.raise_for_status(httpx.Response(403, json=answer), "delegated read")

    async def resolve(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(prepare=prepare)

    async def permit(_src: KnowledgeSource) -> Any:
        return SimpleNamespace(validate=AsyncMock())

    async def read_states(*_a: Any, **_k: Any) -> dict[str, dict[str, str]]:
        return {_SOURCE.name: {"state_value": "", "detail": json.dumps(held)}}

    async def write_state(*_a: Any, **kw: Any) -> None:
        writes.append(kw)

    monkeypatch.setattr(crawl_sources, "require_operator", permit)
    monkeypatch.setattr(crawl_sources.crawl_authority, "resolve", resolve)
    monkeypatch.setattr(sources.store, "read_states", read_states)
    monkeypatch.setattr(sources.store, "write_state", write_state)
    check = KnowledgeSourceCheckInput(org="org", namespace="team", name="workspace")
    refused = await sources.handle_knowledge_source_check(check)
    assert not refused.reachable
    assert refused.summary.startswith(
        "upstream_disabled: the upstream API is turned off (accessnotconfigured)"
    )
    passed = await sources.handle_knowledge_source_check(check)
    assert passed.reachable
    assert passed.summary.startswith("the delegated read-only authority was accepted")
    assert passed.summary.endswith("sync the source now to try it again")
    assert writes == []
