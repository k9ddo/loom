"""The hosts of an org's live sources whose spec is approved, in the outbound host check:
listed for that org's live calls alone, never for another org or another caller, none
before the first read, none while `outbound_hosts_implicit` is off, and named apart from
the operator's list in what an approval would add."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from server.core import hosts
from server.settings import settings
from tests.unit import _hosts
from tests.unit.no_egress import no_sockets

PLAIN = "db.example.com is not on the outbound host allowlist (outbound_hosts_mode=enforce)"


@pytest.fixture
def seen(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """Enforce mode with one listed host, no approved host read yet, and the hosts told
    to the refusal observers."""
    told: list[str] = []
    monkeypatch.setattr(hosts, "_observers", [lambda h, c, m: told.append(h)])
    monkeypatch.setattr(hosts, "_approved", {})
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "api.example.com, .acme.example")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    hosts._allow_cache.clear()
    yield told
    hosts._allow_cache.clear()


def test_an_approved_host_is_listed_for_its_orgs_live_calls_alone(seen: list[str]) -> None:
    hosts.set_approved_hosts({"acme": ["DB.Example.com."], "globex": ["db2.example.com"]})
    assert hosts.egress_check("db.example.com", live_org="acme") == ""
    # Another org's live call, and a call that is no live source's, are refused.
    assert hosts.egress_check("db.example.com", live_org="globex").startswith(PLAIN)
    assert hosts.egress_check("db.example.com") == PLAIN
    assert hosts.egress_check("db2.example.com", live_org="acme").startswith(
        "db2.example.com is not on"
    )
    assert seen == ["db.example.com", "db.example.com", "db2.example.com"]


def test_a_live_refusal_names_who_lists_the_host(seen: list[str]) -> None:
    refused = hosts.egress_check("db.example.com", live_org="acme")
    assert refused == (
        f"{PLAIN}; a platform admin adds it with `loom settings set outbound_hosts_allowlist` "
        "or on Deployment settings (search outbound_hosts_allowlist): approving a live "
        "source adds no host while enforce is on"
    )


def test_no_approved_host_is_listed_before_the_first_read(seen: list[str]) -> None:
    assert hosts.egress_check("db.example.com", live_org="acme").startswith(PLAIN)


def test_a_read_replaces_every_org_and_a_note_adds_to_one(seen: list[str]) -> None:
    hosts.set_approved_hosts({"acme": ["a.example.com"], "globex": ["g.example.com"]})
    hosts.note_approved_hosts("acme", ["b.example.com"])
    for host in ("a.example.com", "b.example.com"):
        assert hosts.egress_check(host, live_org="acme") == ""
    assert hosts.egress_check("g.example.com", live_org="globex") == ""
    # The next read holds what the store holds: a removed source's host leaves.
    hosts.set_approved_hosts({"acme": ["b.example.com"]})
    assert hosts.egress_check("a.example.com", live_org="acme")
    assert hosts.egress_check("g.example.com", live_org="globex")
    assert hosts.egress_check("b.example.com", live_org="acme") == ""


def test_with_the_listing_off_an_approved_host_is_not_listed_for_its_org(
    seen: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only the allowlist admits a live call then; the hosts read stay at hand, so the
    listing turned on again lists them at the next check."""
    hosts.set_approved_hosts({"acme": ["db.example.com"]})
    assert hosts.egress_check("db.example.com", live_org="acme") == ""
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    assert hosts.egress_check("db.example.com", live_org="acme").startswith(PLAIN)
    assert hosts.egress_check("api.example.com", live_org="acme") == ""
    assert hosts.unlisted_hosts(["db.example.com", "api.example.com"], live_org="acme") == [
        "db.example.com"
    ]
    assert seen == ["db.example.com"]
    # Under report the call is told and sent.
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    assert hosts.egress_check("db.example.com", live_org="acme") == ""
    assert seen == ["db.example.com"] * 2
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    assert hosts.egress_check("db.example.com", live_org="acme") == ""


async def test_with_the_listing_off_vet_host_refuses_an_approved_host_before_any_lookup(
    seen: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    hosts.set_approved_hosts({"acme": ["db.example.com"]})
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    with no_sockets():
        refusal, address = await hosts.vet_host("db.example.com", live_org="acme")
    assert refusal.startswith(PLAIN) and address == ""
    assert seen == ["db.example.com"]


def test_report_mode_tells_only_the_hosts_a_live_call_may_not_reach(
    seen: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    hosts.set_approved_hosts({"acme": ["db.example.com"]})
    assert hosts.egress_check("db.example.com", live_org="acme") == ""
    assert hosts.egress_check("db.example.com", live_org="globex") == ""
    assert seen == ["db.example.com"]


def test_unlisted_hosts_leave_out_what_the_check_lists(seen: list[str]) -> None:
    hosts.set_approved_hosts({"acme": ["approved.example.com"], "globex": ["g.example.com"]})
    found = [
        "db.example.com",
        "BÜCHER.example",
        "api.example.com",
        "replica.acme.example",
        "acme.example",
        "127.0.0.1",
        "localhost",
        "approved.example.com",
        "g.example.com",
        "DB.example.com.",
        "",
    ]
    assert hosts.unlisted_hosts(found, live_org="acme") == [
        "db.example.com",
        "g.example.com",
        "xn--bcher-kva.example",
    ]
    # Read the same whatever the mode: what approving lists, for when enforce is on.
    assert hosts.unlisted_hosts(["approved.example.com"], live_org="globex") == [
        "approved.example.com"
    ]
    assert seen == []


async def test_vet_host_lists_an_approved_host_for_its_org_alone(
    seen: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _hosts.resolves(monkeypatch, lambda host: ["93.184.216.34"])
    hosts.set_approved_hosts({"acme": ["db.example.com"]})
    assert await hosts.vet_host("db.example.com", live_org="acme") == ("", "93.184.216.34")
    with no_sockets():
        refusal, address = await hosts.vet_host("db.example.com", live_org="globex")
        assert refusal.startswith(PLAIN) and address == ""
        assert await hosts.vet_host("db.example.com") == (PLAIN, "")
