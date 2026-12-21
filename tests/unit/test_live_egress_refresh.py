"""Every process reads the hosts of each org's live sources whose spec is approved into
the outbound host check: the first read before the process serves, a read replaces them,
a failed read keeps the last ones, every read is tagged, and under `enforce` the hosts
read as unread until a read succeeds, unless `outbound_hosts_implicit` is off."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest

from server.core import hosts
from server.core.ch import current_query_tag
from server.live.app import egress_hosts, registrations
from server.settings import settings


@pytest.fixture(autouse=True)
def _no_hosts_read(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hosts, "_approved", {})
    monkeypatch.setattr(egress_hosts, "_read", False)


async def test_a_read_installs_what_the_store_holds(monkeypatch: pytest.MonkeyPatch) -> None:
    held = {"acme": frozenset({"db.example.com", "db2.example.com"})}
    clients: list[Any] = []

    async def approved_hosts(ch: Any = None) -> dict[str, frozenset[str]]:
        clients.append(ch)
        return held

    monkeypatch.setattr(registrations, "approved_hosts", approved_hosts)
    client = object()
    await egress_hosts.refresh(client)
    assert hosts._approved == held and clients == [client]


async def test_a_failed_read_keeps_the_last_hosts_and_logs_its_error_type(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    hosts.set_approved_hosts({"acme": ["db.example.com"]})

    async def approved_hosts(ch: Any = None) -> dict[str, frozenset[str]]:
        raise ConnectionError("db.example.com:8443 refused the connection")

    monkeypatch.setattr(registrations, "approved_hosts", approved_hosts)
    with caplog.at_level(logging.WARNING, logger=egress_hosts.__name__):
        await egress_hosts.refresh()
    assert hosts._approved == {"acme": frozenset({"db.example.com"})}
    assert [r.getMessage() for r in caplog.records] == [
        "live: the approved hosts were not read: ConnectionError"
    ]


async def test_the_first_read_lands_before_the_refresher_returns_and_the_loop_reads_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tags: list[str] = []
    second = asyncio.Event()

    async def approved_hosts(ch: Any = None) -> dict[str, frozenset[str]]:
        tags.append(current_query_tag())
        if len(tags) == 2:
            second.set()
        return {"acme": frozenset({"db.example.com"})}

    monkeypatch.setattr(registrations, "approved_hosts", approved_hosts)
    monkeypatch.setattr(egress_hosts, "REFRESH_S", 0.01)
    task = await egress_hosts.start_refresher(object())
    try:
        # A re-check that runs as soon as the process starts meets the hosts already read.
        assert hosts._approved == {"acme": frozenset({"db.example.com"})}
        assert tags == ["live.egress_hosts_refresh"] and current_query_tag() == ""
        await asyncio.wait_for(second.wait(), 5)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert tags[:2] == ["live.egress_hosts_refresh"] * 2


async def test_under_enforce_the_hosts_are_unread_until_a_read_succeeds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def failing(ch: Any = None) -> dict[str, frozenset[str]]:
        raise ConnectionError("refused")

    async def empty(ch: Any = None) -> dict[str, frozenset[str]]:
        return {}

    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    assert not egress_hosts.unread()  # report refuses no host
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    assert egress_hosts.unread()
    monkeypatch.setattr(registrations, "approved_hosts", failing)
    await egress_hosts.refresh()
    assert egress_hosts.unread()
    # A read that finds no approved host still reads them.
    monkeypatch.setattr(registrations, "approved_hosts", empty)
    await egress_hosts.refresh()
    assert not egress_hosts.unread()


async def test_with_the_listing_off_nothing_waits_for_a_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No approved host is listed with the implicit listing off, so no check answers
    differently before a read: a re-check has nothing to wait for. A read still installs
    the hosts, for when the listing is turned on."""
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    assert egress_hosts.unread()
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    assert not egress_hosts.unread()

    async def approved_hosts(ch: Any = None) -> dict[str, frozenset[str]]:
        return {"acme": frozenset({"db.example.com"})}

    monkeypatch.setattr(registrations, "approved_hosts", approved_hosts)
    await egress_hosts.refresh()
    assert hosts._approved == {"acme": frozenset({"db.example.com"})}
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    assert not egress_hosts.unread()
