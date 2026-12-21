"""The link writer's statements on clickhouse-local, over the production tables and views
(`server.knowledge.store.item_links`): the keyed reads answer the newest version of each
key, tombstones included, for the owners asked in the org and namespace asked; the
derivation records read their newest version. A source's retraction marks the pending or
current records it wrote `pending`, tombstones the live rows of its asserter classes and
every alias of those items, the end rows and the owner-keyed aliases with them, then
marks the records still pending retracted, last: a declarer's rows, another source's
items and another org's or namespace's rows stay, a failed statement leaves the records
pending for the retry, a record a wave wrote `current` meanwhile stays for the next run,
and a second run writes nothing.

A defect these fail on: a read that keeps an older version of a key or another owner's
rows; a tombstone that skips its end rows or loses its owner's identity; a filter that
reads a replacement's column (`SELECT * REPLACE`); a class term that owns `board:o/70`
for `board:o/7`; a record statement that runs before the rows it selects owners for; a
failure that leaves a record `current` over tombstoned links; a record statement that
retracts an item whose rows landed after the tombstones read.
Skips without the clickhouse binary."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.knowledge.app.item_links_write import SOURCE_ASSERTERS
from server.knowledge.domain.addresses import key
from server.knowledge.domain.item_links import owns
from server.knowledge.store.item_links import (
    derivation_records,
    live_aliases,
    live_owned,
    retract_source_rows,
)
from tests.unit import item_link_rows
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH
from tests.unit.item_link_rows import ORG, alias, derivation, link

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

NOW_NS = 2_000_000_000_000_000_000
D, E = "kb://docs/d.md", "kb://docs/e.md"
REMOVER = "ops@example.com"


async def _seed(ch: KeptCH, table: str, rows: list[dict[str, Any]]) -> None:
    await item_link_rows.insert(ch, f"loom.{table}", rows)


async def _newest(ch: KeptCH, table: str, key_columns: str, columns: str) -> list[dict[str, Any]]:
    return await ch.query_all(
        f"SELECT {columns} FROM loom.{table} ORDER BY {key_columns}, version DESC "
        f"LIMIT 1 BY {key_columns}"
    )


async def _counts(ch: KeptCH) -> dict[str, int]:
    return {
        t: int((await ch.query_all(f"SELECT count() AS n FROM loom.{t}"))[0]["n"])
        for t in item_link_rows.TABLES
    }


async def test_keyed_reads_answer_the_newest_version_of_each_key(tmp_path: Path) -> None:
    ch = item_link_rows.kept(tmp_path)
    await _seed(
        ch,
        "item_links",
        [
            link(D, "kb://docs/b.md", version=1),
            link(D, "kb://docs/b.md", version=2, removed=True),
            link(D, "kb://docs/c.md", version=3),
            link(D, "kb://docs/c.md", ns="team", version=4),
            {**link(D, "kb://docs/c.md", version=9), "org": "globex"},
            link(E, "kb://docs/c.md", version=5),
        ],
    )
    await _seed(
        ch,
        "address_aliases",
        [
            alias(D, "ext:1", D, version=1),
            alias(D, "ext:1", D, version=2, removed=True),
            alias(D, "ext:2", D, version=3),
            alias(E, "ext:3", E, version=4),
        ],
    )
    await _seed(
        ch,
        "item_derivations",
        [
            derivation(D, state="pending", version=1, source_name="docs"),
            derivation(D, state="current", version=2, revision=3, source_name="docs"),
            derivation(E, version=1),
        ],
    )
    links = await live_owned(ORG, "pub", [D], ch=ch)
    assert list(links) == [D]
    by_to = {r.to_address: r for r in links[D].values()}
    assert {to: (r.removed, r.version) for to, r in by_to.items()} == {
        "kb://docs/b.md": (1, 2),
        "kb://docs/c.md": (0, 3),
    }
    b = by_to["kb://docs/b.md"]
    assert (b.from_key, b.to_key) == (key(ORG, D), key(ORG, "kb://docs/b.md"))
    assert isinstance(b.asserted_at, datetime) and b.user_id == "ana"
    aliases = await live_aliases(ORG, "pub", [D, "kb://docs/none.md"], ch=ch)
    assert list(aliases) == [D]
    assert {a.alias_address: (a.removed, a.version) for a in aliases[D].values()} == {
        "ext:1": (1, 2),
        "ext:2": (0, 3),
    }
    [record] = (await derivation_records(ORG, "pub", [D], ch=ch)).values()
    assert (record.state, record.revision, record.source_name, record.version) == (
        "current",
        3,
        "docs",
        2,
    )


async def _source_world(ch: KeptCH) -> None:
    """d (current record) and e (pending) of the source `docs`; f, whose record is
    retracted; g, another source's; d again in another namespace and another org."""
    await _seed(
        ch,
        "item_links",
        [
            link(D, "kb://docs/x.md", asserter="field:refs", version=1, user="bo"),
            link(D, "kb://docs/y.md", asserter="person:ada", version=1),
            # a key already tombstoned is not written again
            link(D, "kb://docs/z.md", asserter="stated:text", version=1),
            link(D, "kb://docs/z.md", asserter="stated:text", version=2, removed=True),
            # a live version past the clock: the tombstone passes it
            link(E, "kb://docs/x.md", asserter="extractor:docs/r@1", version=NOW_NS + 5),
            link("kb://docs/f.md", "kb://docs/x.md", asserter="field:refs", version=1),
            link("kb://docs/g.md", "kb://docs/x.md", asserter="field:refs", version=1),
            link(D, "kb://docs/x.md", asserter="field:refs", ns="team", version=1),
            {**link(D, "kb://docs/x.md", asserter="field:refs", version=1), "org": "globex"},
        ],
    )
    await _seed(
        ch,
        "address_aliases",
        [
            alias(D, "kb://docs/D.md", D, version=1, user="bo"),
            {**alias(D, "kb://old/d.md", D, version=1), "reason": "moved"},
            alias("kb://docs/g.md", "ext:g", "kb://docs/g.md", version=1),
        ],
    )
    await _seed(
        ch,
        "item_derivations",
        [
            derivation(D, version=1, source_name="docs"),
            derivation(E, state="pending", version=1, source_name="docs"),
            derivation("kb://docs/f.md", state="retracted", version=1, source_name="docs"),
            derivation("kb://docs/g.md", version=1, source_name="other"),
            derivation(D, ns="team", version=1, source_name="docs"),
            {**derivation(D, version=1, source_name="docs"), "org": "globex"},
        ],
    )


async def _retract(ch: Any) -> int:
    return await retract_source_rows(
        ORG, "pub", "docs", SOURCE_ASSERTERS, actor=REMOVER, now_ns=NOW_NS, ch=ch
    )


async def test_a_source_retraction_tombstones_its_items_rows_and_runs_once(
    tmp_path: Path,
) -> None:
    ch = item_link_rows.kept(tmp_path)
    await _source_world(ch)
    await _retract(ch)
    links = await _newest(
        ch,
        "item_links",
        "org, namespace, owner_uri, asserter, relation, to_key, from_key",
        "org, namespace, owner_uri, asserter, to_address, removed, actor, user_id, version",
    )
    gone = {
        (r["org"], r["namespace"], r["owner_uri"], r["asserter"]): r for r in links if r["removed"]
    }
    assert set(gone) == {
        (ORG, "pub", D, "field:refs"),
        (ORG, "pub", D, "stated:text"),
        (ORG, "pub", E, "extractor:docs/r@1"),
    }
    field = gone[(ORG, "pub", D, "field:refs")]
    assert (field["actor"], field["user_id"], field["to_address"]) == (
        REMOVER,
        "bo",
        "kb://docs/x.md",
    )
    assert int(field["version"]) == NOW_NS
    assert int(gone[(ORG, "pub", E, "extractor:docs/r@1")]["version"]) == NOW_NS + 6
    assert int(gone[(ORG, "pub", D, "stated:text")]["version"]) == 2  # not written again
    ends = await _newest(
        ch,
        "item_link_ends",
        "org, end_key, relation, direction, other_key, namespace, owner_uri, asserter",
        "removed",
    )
    assert sum(r["removed"] for r in ends) == 6  # two end rows per tombstoned link
    field_ends = await ch.query_all(
        "SELECT toString(direction) AS side, removed FROM loom.item_link_ends "
        "WHERE org = {org:String} AND namespace = 'pub' AND owner_uri = {d:String} "
        "AND asserter = 'field:refs' ORDER BY side, version DESC LIMIT 1 BY side",
        {"org": ORG, "d": D},
    )
    assert [(r["side"], r["removed"]) for r in field_ends] == [("in", 1), ("out", 1)]
    for table, key_columns in (
        ("address_aliases", "org, alias_key, namespace, canonical_address, owner_uri"),
        ("address_alias_owners", "org, namespace, owner_uri, alias_key, canonical_address"),
    ):
        aliases = await _newest(
            ch, table, key_columns, "owner_uri, toString(reason) AS reason, removed, actor, user_id"
        )
        assert sorted((a["owner_uri"], a["reason"], a["removed"]) for a in aliases) == [
            (D, "external_key", 1),
            (D, "moved", 1),
            ("kb://docs/g.md", "external_key", 0),
        ]
        assert {(a["actor"], a["user_id"]) for a in aliases if a["removed"]} == {
            (REMOVER, "bo"),
            (REMOVER, "ana"),
        }
    records = await _newest(
        ch,
        "item_derivations",
        "org, namespace, source_uri",
        "org, namespace, source_uri, toString(state) AS state, actor, version",
    )
    assert {
        (r["org"], r["namespace"], r["source_uri"]): (r["state"], r["actor"]) for r in records
    } == {
        (ORG, "pub", D): ("retracted", REMOVER),
        (ORG, "pub", E): ("retracted", REMOVER),
        (ORG, "pub", "kb://docs/f.md"): ("retracted", "human:ana"),
        (ORG, "pub", "kb://docs/g.md"): ("current", "human:ana"),
        (ORG, "team", D): ("current", "human:ana"),
        ("globex", "pub", D): ("current", "human:ana"),
    }
    before = await _counts(ch)
    await _retract(ch)
    assert await _counts(ch) == before


async def test_the_class_term_owns_what_owns_owns(tmp_path: Path) -> None:
    asserters = ("board:o/7", "board:o/70", "field:x", "person:alice", "person:alice2")
    prefixes = ("board:o/7", "field:", "person:alice")
    ch = item_link_rows.kept(tmp_path)
    await _seed(ch, "item_links", [link(D, f"kb://docs/{a}.md", asserter=a) for a in asserters])
    await _seed(ch, "item_derivations", [derivation(D, source_name="docs")])
    await retract_source_rows(ORG, "pub", "docs", prefixes, actor=REMOVER, now_ns=NOW_NS, ch=ch)
    links = await _newest(
        ch,
        "item_links",
        "owner_uri, asserter, relation, to_key, from_key",
        "asserter, removed",
    )
    tombstoned = {r["asserter"] for r in links if r["removed"]}
    assert tombstoned == {a for a in asserters if owns(a, prefixes)}
    assert tombstoned == {"board:o/7", "field:x", "person:alice"}


class _FailsOnce:
    """`ch`, whose first statement into `table` raises; the statements it ran, in order."""

    def __init__(self, ch: KeptCH, table: str) -> None:
        self.ch, self.table, self.ran = ch, table, []
        self.failed = False

    async def execute(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> int:
        target = sql.split()[2]
        if target == self.table and not self.failed:
            self.failed = True
            raise ConnectionError("store unavailable")
        self.ran.append(target)
        return await self.ch.execute(sql, params)


async def test_the_records_go_last_so_a_retry_finds_the_items_left(tmp_path: Path) -> None:
    ch = item_link_rows.kept(tmp_path)
    await _source_world(ch)
    flaky = _FailsOnce(ch, "loom.address_aliases")
    with pytest.raises(ConnectionError):
        await _retract(flaky)
    # each record reads pending over its tombstoned links, so a sync derives it again
    records = await _newest(
        ch,
        "item_derivations",
        "org, namespace, source_uri",
        "org, namespace, source_uri, toString(state) AS state, actor",
    )
    states = {
        (r["org"], r["namespace"], r["source_uri"]): (r["state"], r["actor"]) for r in records
    }
    assert states[(ORG, "pub", D)] == ("pending", REMOVER)
    assert states[(ORG, "pub", E)] == ("pending", "human:ana")  # pending before: left as it was
    assert {r.removed for r in (await live_owned(ORG, "pub", [D], ch=ch))[D].values()} == {0, 1}
    await _retract(flaky)
    assert flaky.ran == [
        "loom.item_derivations",
        "loom.item_links",
        "loom.item_derivations",
        "loom.item_links",
        "loom.address_aliases",
        "loom.item_derivations",
    ]
    aliases = await live_aliases(ORG, "pub", [D], ch=ch)
    assert {a.removed for a in aliases[D].values()} == {1}
    records = await derivation_records(ORG, "pub", [D, E], ch=ch)
    assert {r.state for r in records.values()} == {"retracted"}


class _WaveAfter:
    """`ch`, where a sync wave writes once the statement into `table` ran, before the
    statements after it."""

    def __init__(self, ch: KeptCH, table: str, wave: Callable[[], Awaitable[None]]) -> None:
        self.ch, self.table, self.wave = ch, table, wave

    async def execute(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> int:
        written = await self.ch.execute(sql, params)
        if sql.split()[2] == self.table:
            await self.wave()
        return written


async def test_a_record_a_wave_wrote_current_meanwhile_is_left_to_the_next_run(
    tmp_path: Path,
) -> None:
    """A wave whose rows and `current` record land after the link and alias statements
    read keeps its record `current`, so the removal's next run tombstones its rows."""
    ch = item_link_rows.kept(tmp_path)
    await _source_world(ch)
    late = NOW_NS + 10

    async def wave() -> None:
        await _seed(
            ch, "item_links", [link(D, "kb://docs/w.md", asserter="field:refs", version=late)]
        )
        await _seed(ch, "address_aliases", [alias(D, "kb://docs/W.md", D, version=late)])
        await _seed(ch, "item_derivations", [derivation(D, version=late, source_name="docs")])

    await _retract(_WaveAfter(ch, "loom.address_aliases", wave))
    records = await derivation_records(ORG, "pub", [D, E], ch=ch)
    assert (records[D].state, records[E].state) == ("current", "retracted")
    live = (await live_owned(ORG, "pub", [D], ch=ch))[D].values()
    assert {r.to_address for r in live if not r.removed} == {"kb://docs/w.md", "kb://docs/y.md"}
    await _retract(ch)  # the removal's next run
    live = (await live_owned(ORG, "pub", [D], ch=ch))[D].values()
    assert {r.to_address for r in live if not r.removed} == {"kb://docs/y.md"}  # a declarer's
    aliases = await live_aliases(ORG, "pub", [D], ch=ch)
    assert {a.removed for a in aliases[D].values()} == {1}
    assert (await derivation_records(ORG, "pub", [D], ch=ch))[D].state == "retracted"
