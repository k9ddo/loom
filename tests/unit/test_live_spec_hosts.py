# ruff: noqa: F811 — the `store`, `ch` and `golden` fixtures are imported and named in signatures
"""What setting a live source's spec answers about the outbound hosts its approval adds,
and what an approval lists: `live.source.set_spec` answers the source's hosts the outbound
host check does not list for its org's live calls (none under `enforce`, none while
`outbound_hosts_implicit` is off), an approval vets every one of them once before the
golden check connects, and once `live.source.approve` commits, the approving process lists
them for that org's live calls alone, while the implicit listing is on."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from server.core import hosts
from server.core.errors import LoomServerError
from server.live.app import registrations
from server.live.app import sources as handlers
from server.live.domain.model import SourceRow
from server.settings import settings
from tests.unit import _hosts
from tests.unit.test_live_sources import Store, store  # noqa: F401 — fixture reuse
from tests.unit.test_live_spec_ops import (  # noqa: F401 — fixture reuse
    _PASSED,
    DIGEST,
    Golden,
    SpecCH,
    _approve,
    _next,
    _set,
    ch,
    golden,
)

# The vetting itself, which the `store` fixture replaces with one that admits every host.
_VET = registrations.vet
_ADDRESS = "93.184.216.34"


@pytest.fixture(autouse=True)
def report(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Report mode with one suffix entry listed, no approved host read yet, and no
    refusal observer."""
    monkeypatch.setattr(hosts, "_observers", [])
    monkeypatch.setattr(hosts, "_approved", {})
    _mode(monkeypatch, "report", ".acme.example")
    yield
    hosts._allow_cache.clear()


def _mode(monkeypatch: pytest.MonkeyPatch, mode: str, allowlist: str) -> None:
    monkeypatch.setattr(settings, "outbound_hosts_mode", mode)
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", allowlist)
    hosts._allow_cache.clear()


async def test_set_spec_answers_the_hosts_the_allowlist_does_not_list(
    store: Store, ch: SpecCH
) -> None:
    store.seed(
        check_items=_PASSED, replica_hosts=["db3.example.com", "db2.acme.example", "127.0.0.1"]
    )
    out = await handlers.handle_set_spec(_set())
    assert out.state == "pending"
    assert out.hosts_added == ["db.example.com", "db3.example.com"]


async def test_an_approval_lists_its_hosts_for_its_orgs_live_calls_on_this_process(
    store: Store, ch: SpecCH, golden: Golden, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.seed(check_items=_PASSED, replica_hosts=["db2.example.com"])
    await handlers.handle_set_spec(_set())
    await handlers.handle_approve(_approve())
    # The approved spec sent again adds no host.
    again = await handlers.handle_set_spec(_set())
    assert (again.state, again.hosts_added) == ("unchanged", [])
    # Enforce, with neither host on the operator's list: the approval lists them.
    _mode(monkeypatch, "enforce", "api.example.com")
    monkeypatch.setattr(registrations, "vet", _VET)
    _hosts.resolves(monkeypatch, lambda host: [_ADDRESS])
    row = SourceRow.of(store.rows[-1])
    pinned = await registrations.pin(row)
    assert (pinned.host, pinned.address, pinned.refusal) == ("db.example.com", _ADDRESS, "")
    assert await registrations.vet("acme", "db2.example.com") == ("", _ADDRESS)
    # Another org's live call and a call that is no live source's are refused.
    refusal, _ = await registrations.vet("globex", "db.example.com")
    assert refusal.startswith("db.example.com is not on the outbound host allowlist")
    assert "loom settings set outbound_hosts_allowlist" in refusal
    assert await hosts.vet_host("db.example.com") == (
        "db.example.com is not on the outbound host allowlist (outbound_hosts_mode=enforce)",
        "",
    )


async def test_an_approval_vets_each_host_of_the_source_once(
    store: Store, ch: SpecCH, golden: Golden
) -> None:
    store.seed(check_items=_PASSED, replica_hosts=["db2.example.com"])
    await handlers.handle_set_spec(_set())
    before = len(store.vetted)
    await handlers.handle_approve(_approve())
    assert sorted(store.vetted[before:]) == [
        ("acme", "db.example.com"),
        ("acme", "db2.example.com"),
    ]


async def test_under_enforce_an_approval_refuses_an_unlisted_replica_host_and_lists_none(
    store: Store, ch: SpecCH, golden: Golden, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Added before enforce was turned on: its host is on the operator's list, its replica
    # host is not.
    store.seed(check_items=_PASSED, replica_hosts=["r.example.com"])
    _mode(monkeypatch, "enforce", "db.example.com")
    monkeypatch.setattr(registrations, "vet", _VET)
    _hosts.resolves(monkeypatch, lambda host: [_ADDRESS])
    out = await handlers.handle_set_spec(_set())
    # Under enforce an approval adds no host, so the answer lists none.
    assert (out.state, out.hosts_added) == ("pending", [])
    with pytest.raises(LoomServerError) as e:
        await handlers.handle_approve(_approve())
    assert e.value.extra["reason"] == "check_failed"
    [item] = e.value.extra["checks"]
    assert (item["code"], item["ok"]) == ("host", False)
    assert item["sentence"].startswith("The host is refused: r.example.com is not on the")
    # Refused before the golden check runs, and nothing is approved or listed.
    assert golden.sent == [] and hosts._approved == {}
    assert (store.rows[-1]["active_spec"], store.rows[-1]["pending_spec"]) == ("", DIGEST)
    assert (await registrations.vet("acme", "r.example.com"))[0]


async def test_with_the_listing_off_set_spec_answers_no_host_and_an_approval_lists_none(
    store: Store, ch: SpecCH, golden: Golden, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report mode with the implicit listing off: an approval adds no host, so the answer
    lists none, and the approved source's hosts are refused once enforce is on. The hosts
    the approval noted are listed again when the listing is turned on."""
    store.seed(check_items=_PASSED, replica_hosts=["db2.example.com"])
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    out = await handlers.handle_set_spec(_set())
    assert (out.state, out.hosts_added) == ("pending", [])
    await handlers.handle_approve(_approve())
    _mode(monkeypatch, "enforce", "api.example.com")
    monkeypatch.setattr(registrations, "vet", _VET)
    _hosts.resolves(monkeypatch, lambda host: [_ADDRESS])
    for host in ("db.example.com", "db2.example.com"):
        refusal, address = await registrations.vet("acme", host)
        assert refusal.startswith(f"{host} is not on the outbound host allowlist")
        assert address == ""
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    assert await registrations.vet("acme", "db.example.com") == ("", _ADDRESS)


async def test_a_moved_source_answers_its_new_host_until_approved_there(
    store: Store, ch: SpecCH, golden: Golden
) -> None:
    store.seed(check_items=_PASSED)
    await handlers.handle_set_spec(_set())
    await handlers.handle_approve(_approve())
    _next(store, host="db4.example.com", check_items=_PASSED, check_state="pending")
    out = await handlers.handle_set_spec(_set())
    assert (out.state, out.hosts_added) == ("pending", ["db4.example.com"])
    await handlers.handle_approve(_approve())
    assert (await handlers.handle_set_spec(_set())).hosts_added == []


async def test_a_refused_approval_lists_no_host(store: Store, ch: SpecCH, golden: Golden) -> None:
    store.seed(check_items=_PASSED)
    await handlers.handle_set_spec(_set())
    golden.codes["event"] = 60
    with pytest.raises(LoomServerError):
        await handlers.handle_approve(_approve())
    assert hosts._approved == {}
    assert (await handlers.handle_set_spec(_set())).hosts_added == ["db.example.com"]
    assert store.rows[-1]["pending_spec"] == DIGEST
