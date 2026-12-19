"""An absorb's token revocations between two ClickHouse deployments on a real server
(`server/cli/absorb_revocations.py`): the unexpired revocations that name the absorbed org
or a bot it brings land, each over this deployment's revocation of its key; another org's,
a bot's whose name another org holds here and a lapsed one stay behind; and a person the
source revoked outright refuses the absorb until this deployment revokes them too.

Databases of their own on the test's ClickHouse stand for the source's and this
deployment's; each is dropped after."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.auth import revocation
from server.cli import absorb_revocations as ar

ORGS = ["acme"]
_TOKEN = "0123456789abcdef0123456789abcdef"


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
        (revocation.CUTOFF_PREFIX + "bob@a.example", True, 24, "", 2),
    )
    _revoke(ch_client, here, ("sa:ci-bot", True, 48, "rotated", 7))
    assert ar.carry_ch(ch_client, there, ch_client, here, ORGS) == 5
    rows = {r.key: r for r in ar.ch_rows(ch_client, here)}
    assert sorted(rows) == sorted(
        [
            "acme/user:u-1",
            revocation.CUTOFF_PREFIX + "acme/user:u-2",
            revocation.CUTOFF_PREFIX + revocation.ORG_ADMIN_PREFIX + "acme/al@a.example",
            "sa:ci-bot",
            _TOKEN,
        ]
    )
    bot = rows["sa:ci-bot"]
    assert (bot.issued_before, bot.reason, bot.version) == (None, "rotated", 8)
    assert bot.expires_at > datetime.now() + timedelta(hours=40)
    # A later pass copies them again, to the same rows.
    assert ar.carry_ch(ch_client, there, ch_client, here, ORGS) == 5
    assert {r.key: r for r in ar.ch_rows(ch_client, here)}["acme/user:u-1"] == rows["acme/user:u-1"]


def test_a_person_the_source_revoked_outright_refuses_until_revoked_here(
    ch_client: Any, databases: tuple[str, str]
) -> None:
    there, here = databases
    _revoke(
        ch_client,
        there,
        ("ann@a.example", False, 24, "", 1),
        (revocation.SCIM_PREFIX + "cy@a.example", False, 24, "", 1),
        ("acme/user:u-1", False, 24, "", 1),
    )
    why = ar.ch_refusal(ch_client, there, ch_client, here, ORGS)
    assert why is not None and "'ann@a.example'" in why and "'cy@a.example'" in why
    _revoke(
        ch_client, here, ("Ann@a.example", False, 24, "", 1), ("cy@a.example", False, 24, "", 1)
    )
    assert ar.ch_refusal(ch_client, there, ch_client, here, ORGS) is None
