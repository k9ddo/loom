"""An absorb's token revocations between two ClickHouse deployments on a real server
(`server/cli/absorb_revocations.py`): the unexpired revocations that name the absorbed org
or a bot it brings land, each over this deployment's revocation of its key and past a
lapsed one; a cutoff naming neither lands without its reason; another org's, a bot's whose
name another org holds here and a lapsed one stay behind; more keys than one parameter
carries land; and a person the source revoked outright refuses the absorb until this
deployment revokes them too, as written.

Databases of their own on the test's ClickHouse stand for the source's and this
deployment's; each is dropped after."""

from __future__ import annotations

import math
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.auth import revocation
from server.cli import absorb_revocations as ar
from server.cli import consolidate_ch as cc

ORGS = ["acme"]
_TOKEN = "0123456789abcdef0123456789abcdef"
_UUID = "0123456789ab4def8123456789abcdef"  # an undashed UUID, version 4


@pytest.fixture
def databases(ch_client: Any) -> Iterator[tuple[str, str]]:
    names = [f"it_revocations_{side}_{uuid.uuid4().hex[:12]}" for side in ("there", "here")]
    try:
        for name in names:
            ch_client.command("CREATE DATABASE {db:Identifier}", parameters={"db": name})
            for table in ("revoked_tokens", "machine_identities"):
                ch_client.command(f"CREATE TABLE `{name}`.`{table}` AS loom.`{table}`")
        yield names[0], names[1]
    finally:
        for name in names:
            ch_client.command(
                "DROP DATABASE IF EXISTS {db:Identifier} SYNC", parameters={"db": name}
            )


def _revoke(client: Any, db: str, *rows: tuple[str, bool, int, str, int]) -> None:
    """Rows of (key, a cutoff, hours to its expiry, reason, version)."""
    now = datetime.now().replace(microsecond=0)
    client.insert(
        f"{db}.revoked_tokens",
        [
            [key, now - timedelta(hours=1) if cut else None, now + timedelta(hours=h), r, v]
            for key, cut, h, r, v in rows
        ],
        column_names=["jti", "issued_before", "expires_at", "reason", "version"],
        settings={"async_insert": 0},
    )


def _bots(client: Any, db: str, *rows: tuple[str, str]) -> None:
    client.insert(
        f"{db}.machine_identities",
        [[name, org, 1, 1] for org, name in rows],
        column_names=["name", "org", "active", "version"],
        settings={"async_insert": 0},
    )


def test_the_orgs_revocations_land_over_this_deployments(
    ch_client: Any, databases: tuple[str, str]
) -> None:
    there, here = databases
    _bots(ch_client, there, ("acme", "ci-bot"), ("acme", "deploy-bot"))
    _bots(ch_client, here, ("other", "deploy-bot"))
    _revoke(
        ch_client,
        there,
        ("acme/user:u-1", False, 24, "", 2),
        (revocation.CUTOFF_PREFIX + "acme/user:u-2", True, 24, "", 2),
        (
            revocation.CUTOFF_PREFIX + revocation.ORG_ADMIN_PREFIX + "acme/al@a.example",
            True,
            24,
            "",
            2,
        ),
        ("sa:ci-bot", False, 1, "leaked", 2),
        (_TOKEN, False, 1, "", 2),
        ("other/user:u-1", False, 24, "", 2),
        ("sa:deploy-bot", False, 24, "", 2),
        ("acme/user:lapsed", False, -1, "", 2),
        (revocation.CUTOFF_PREFIX + "bob@a.example", True, 24, "offboarded", 2),
    )
    # A lapsed row here at a higher version would hide a copy under it from FINAL.
    _revoke(
        ch_client, here, ("sa:ci-bot", True, 48, "rotated", 7), ("acme/user:u-1", False, -2, "", 9)
    )
    assert (
        ar.carry_ch(ch_client, there, ch_client, here, ORGS, cc.held_bots(ch_client, here, ORGS))
        == 6
    )
    rows = {r.key: r for r in ar.ch_rows(ch_client, here)}
    person = revocation.CUTOFF_PREFIX + "bob@a.example"
    assert sorted(rows) == sorted(
        [
            "acme/user:u-1",
            revocation.CUTOFF_PREFIX + "acme/user:u-2",
            revocation.CUTOFF_PREFIX + revocation.ORG_ADMIN_PREFIX + "acme/al@a.example",
            "sa:ci-bot",
            _TOKEN,
            person,
        ]
    )
    bot = rows["sa:ci-bot"]
    assert (bot.issued_before, bot.reason, bot.version) == (None, "rotated", 8)
    assert bot.expires_at > datetime.now() + timedelta(hours=40)
    assert rows["acme/user:u-1"].version == 10
    assert (rows[person].issued_before is not None, rows[person].reason) == (True, "")
    # A later pass copies them again, to the same rows.
    assert (
        ar.carry_ch(ch_client, there, ch_client, here, ORGS, cc.held_bots(ch_client, here, ORGS))
        == 6
    )
    assert {r.key: r for r in ar.ch_rows(ch_client, here)}["acme/user:u-1"] == rows["acme/user:u-1"]


def test_a_person_the_source_revoked_outright_refuses_until_revoked_here(
    ch_client: Any, databases: tuple[str, str]
) -> None:
    there, here = databases
    # Revoked for good: a token id, and a key that reads as an undashed UUID, which may be
    # a person's subject.
    for_good = math.ceil((revocation.revocation_expiry(None) - datetime.now()).total_seconds())
    hours = for_good // 3600 + 1
    _revoke(
        ch_client,
        there,
        ("ann@a.example", False, 24, "", 1),
        (revocation.SCIM_PREFIX + "cy@a.example", False, 24, "", 1),
        ("acme/user:u-1", False, 24, "", 1),
        (_TOKEN, False, hours, "", 1),
        (_UUID, False, hours, "", 1),
    )
    why = ar.ch_refusal(ch_client, there, ch_client, here, ORGS)
    assert why is not None and "'ann@a.example'" in why and "'cy@a.example'" in why
    assert repr(_UUID) in why and _TOKEN not in why
    # The token gates match a key exactly, so a revocation here in another case admits it.
    _revoke(
        ch_client, here, ("Ann@a.example", False, 24, "", 1), ("cy@a.example", False, 24, "", 1)
    )
    why = ar.ch_refusal(ch_client, there, ch_client, here, ORGS)
    assert why is not None and "'ann@a.example'" in why and "'cy@a.example'" not in why
    _revoke(ch_client, here, ("ann@a.example", False, 24, "", 1), (_UUID, False, hours, "", 1))
    assert ar.ch_refusal(ch_client, there, ch_client, here, ORGS) is None
    ar.carry_ch(ch_client, there, ch_client, here, ORGS, [])
    rows = {r.key: r for r in ar.ch_rows(ch_client, here)}
    assert revocation.never_lapses({"expires_at": rows[_TOKEN].expires_at})


def test_more_token_ids_than_one_parameter_carries_land(
    ch_client: Any, databases: tuple[str, str]
) -> None:
    """6,000 ids render past ClickHouse's 128 KiB field limit in one parameter."""
    there, here = databases
    ids = [uuid.uuid4().hex for _ in range(6000)]
    _revoke(ch_client, there, *((i, False, 24, "logout", 1) for i in ids))
    _revoke(ch_client, here, (ids[0], False, 48, "here", 3))
    assert (
        ar.carry_ch(ch_client, there, ch_client, here, ORGS, cc.held_bots(ch_client, here, ORGS))
        == 6000
    )
    rows = {r.key: r for r in ar.ch_rows(ch_client, here)}
    assert set(ids) <= set(rows) and rows[ids[0]].reason == "here"
