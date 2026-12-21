"""The decisions mined from meetings and chats that quote or name one person: what a
speaker preview lists (docs/architecture/speaker-erasure.md).

A decision quotes the person when one of its quotes is a turn of theirs at the revision
the preview read, a quote names one of their labels as its speaker, or any of its texts
holds a run of the person's words (`speaker_match.quotes_person`). It names the person
when, not quoting, a text names them (`speaker_match.names_person`). Decisions copied into
other namespaces are found too: the caller decides which it may list.
"""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from server.core import pg
from server.erasure.domain.person_hash import Needles
from server.erasure.domain.speaker_match import names_person, quotes_person
from server.knowledge.domain.discussion import normalize_name
from server.memory.app import decision_purge
from server.memory.app.decision_lineage import frozen_by, served
from server.memory.app.decisions import parse_record_json
from server.memory.domain.decision_statement import alternatives
from server.memory.domain.lineage import LineageEdge, MemoryKey
from server.memory.domain.trust import row_content_sha256
from server.memory.store import MemoryRow, memory_rows_by_identity_keys, pg_memory, records
from server.memory.store import decision_purge as purge_store
from server.memory.store import decision_sources as store

_SERVED_EDGES = ("live", "kept")
_EPOCH = datetime(1970, 1, 1)
OUTCOME_CHARS = 200  # not a setting: wire contract of a listed outcome


@dataclass(frozen=True, slots=True)
class FoundDecision:
    key: MemoryKey  # (namespace, agent, user_id, session_id, memory_key)
    memory_id: str
    outcome: str  # the first OUTCOME_CHARS characters
    source_uri: str
    frozen_by: str  # why the row stays when its document leaves, '' when it does not
    quoting: bool
    naming: bool


def _texts(record: dict[str, object], edges: Sequence[LineageEdge]) -> list[str]:
    """Every text of a decision a run of words may sit in: its record's fields and the
    quotes of its edges."""
    fields = [str(record.get(k) or "") for k in ("scenario", "reasoning", "outcome")]
    fields += alternatives(dict(record)) + [str(record.get("decision_maker") or "")]
    fields += [q.text for e in edges for q in e.quotes]
    return [t for t in fields if t.strip()]


def _quotes_turn(
    edges: Sequence[LineageEdge],
    person_labels: Mapping[str, frozenset[str]],
    person_turn_ids: Mapping[str, tuple[int, frozenset[int]]],
) -> bool:
    """A quote that is the person's turn at the revision read, or names their label."""
    for e in edges:
        revision, turns = person_turn_ids.get(e.source_uri, (-1, frozenset()))
        labels = person_labels.get(e.source_uri, frozenset())
        for q in e.quotes:
            if q.turn_id is not None and e.doc_revision == revision and q.turn_id in turns:
                return True
            if q.speaker and normalize_name(q.speaker) in labels:
                return True
    return False


async def _rows(org: str, keys: Collection[MemoryKey]) -> dict[MemoryKey, MemoryRow]:
    found = await memory_rows_by_identity_keys([(org, *k) for k in keys])
    return {k6[1:]: row for k6, row in found.items() if served(row)}


async def find_decisions(
    org: str,
    doc_namespace: str,
    runs: Mapping[str, set[tuple[str, ...]]],
    *,
    person_labels: Mapping[str, frozenset[str]],
    person_turn_ids: Mapping[str, tuple[int, frozenset[int]]],
    needles: Needles,
    include_naming: bool,
) -> list[FoundDecision]:
    """The served decisions mined from the documents of `runs` (address -> the person's
    runs of words in it) that quote the person, and with `include_naming` those that name
    them without quoting. One edge read, one row read, then per namespace of the
    decisions one record read and one author read."""
    by_key: dict[MemoryKey, list[LineageEdge]] = defaultdict(list)
    for e in await store.edges_of_documents(org, doc_namespace, sorted(runs)):
        if e.state in _SERVED_EDGES:
            by_key[e.key].append(e)
    if not by_key:
        return []
    rows = await _rows(org, by_key)
    by_ns: dict[str, list[MemoryKey]] = defaultdict(list)
    for k in rows:
        by_ns[k[0]].append(k)
    found: list[FoundDecision] = []
    for ns, keys in sorted(by_ns.items()):
        names = sorted({k[4] for k in keys})
        active = await records.active_decision_records(org, ns, names)
        record_of = {(r.memory_key, *r.identity): parse_record_json(r.record_json) for r in active}
        authors = await store.content_authors(
            org, ns, [(rows[k].memory_key, row_content_sha256(rows[k])) for k in keys]
        )
        for k in sorted(keys):
            found.extend(
                _judged(
                    k,
                    rows[k],
                    record_of.get((k[4], k[1], k[2], k[3]), {}),
                    by_key[k],
                    authors.get(k[4]),
                    runs,
                    person_labels,
                    person_turn_ids,
                    needles,
                    include_naming,
                )
            )
    return found


def _judged(
    key: MemoryKey,
    row: MemoryRow,
    record: dict[str, object],
    edges: Sequence[LineageEdge],
    author: str | None,
    runs: Mapping[str, set[tuple[str, ...]]],
    person_labels: Mapping[str, frozenset[str]],
    person_turn_ids: Mapping[str, tuple[int, frozenset[int]]],
    needles: Needles,
    include_naming: bool,
) -> list[FoundDecision]:
    texts = _texts(record, edges)
    person_runs = set().union(*(runs.get(e.source_uri, set()) for e in edges))
    quoting = _quotes_turn(edges, person_labels, person_turn_ids) or quotes_person(
        texts, person_runs
    )
    naming = not quoting and include_naming and names_person(texts, needles)
    if not (quoting or naming):
        return []
    edge = next((e for e in edges if e.state == "kept"), edges[0])
    outcome = str(record.get("outcome") or "") or _value_text(row)
    return [
        FoundDecision(
            key=key,
            memory_id=row.memory_id,
            outcome=outcome[:OUTCOME_CHARS],
            source_uri=edge.source_uri,
            frozen_by=frozen_by(row, edge, content_author=author),
            quoting=quoting,
            naming=naming,
        )
    ]


async def citing_counts(
    org: str, doc_namespace: str, uris: Sequence[str], *, excluding: Collection[str]
) -> dict[str, int]:
    """address -> the served edges citing it whose decision is not in `excluding` (memory
    ids): the other decisions a retitle marks "source changed". One edge read."""
    if not uris:
        return {}
    counts: dict[str, int] = defaultdict(int)
    for e in await store.edges_of_documents(org, doc_namespace, sorted(set(uris))):
        if e.state in _SERVED_EDGES and e.memory_id not in excluding:
            counts[e.source_uri] += 1
    return dict(counts)


async def cited_documents(org: str, keys: Sequence[MemoryKey]) -> dict[MemoryKey, str]:
    """key -> the address of the meeting or thread each decision cites in its own
    namespace, read from its edges in any state (a removed document's edge still names
    it), a served edge first, then the newest; a decision citing none is in no answer."""
    out: dict[MemoryKey, str] = {}
    for key, edges in (await store.edges_of_decisions(org, keys)).items():
        own = [e for e in edges if e.doc_namespace == key[0] and e.origin in ("meeting", "chat")]
        if own:
            best = max(own, key=lambda e: (e.state in _SERVED_EDGES, e.changed_at or _EPOCH))
            out[key] = best.source_uri
    return out


def _value_text(row: MemoryRow) -> str:
    value = row.value
    if isinstance(value, dict):
        return str(value.get("outcome") or "")
    return value if isinstance(value, str) else ""


__all__ = ["OUTCOME_CHARS", "FoundDecision", "cited_documents", "citing_counts", "find_decisions"]


# ---- What a speaker erasure does to the decisions it found ----

PURGE_BATCH = 500  # not a setting: keys one purge_decisions call takes
# How long one purge waits on its own mutations before it answers the keys left. A key
# with history or entity rows takes two or three purge calls: the history and entity
# mutations are sent unwaited, and the history only once the entity rows are gone.
PURGE_SETTLE_S: Final = 30.0  # not a setting: the caller's next call purges the rest
PURGE_POLL_S: Final = 0.5  # not a setting: the wait between two reads of the mutations


async def purge(org: str, keys: Sequence[MemoryKey], *, erasure_id: str) -> list[MemoryKey]:
    """Every version and copy of these decisions, frozen ones included, in batches; the
    vectors are rebuilt at the next hourly audit. `purge_decisions` takes its own fence,
    so the caller holds none. Keys a call leaves unconfirmed (a mutation still running, a
    busy fence, a content send that may land) are purged again once the decision tables
    run no mutation, for up to `PURGE_SETTLE_S`. Idempotent. Answers the keys still
    unconfirmed: their heads are gone, so no read finds them again, and the caller keeps
    them for its next call."""
    left = sorted(set(keys))
    deadline = time.monotonic() + PURGE_SETTLE_S
    while left:
        done = 0
        for i in range(0, len(left), PURGE_BATCH):
            done += await decision_purge.purge_decisions(
                org,
                left[i : i + PURGE_BATCH],
                cause="erasure",
                pass_id=erasure_id,
                vectors="now",
            )
        if done >= len(left):
            return []
        left = await _unconfirmed(org, left)
        if not left or not await _settled(deadline):
            break
    return left


async def _unconfirmed(org: str, keys: Sequence[MemoryKey]) -> list[MemoryKey]:
    """The keys with an edge left: a confirmed erasure purge deletes every edge of its key."""
    edges = await store.edges_of_decisions(org, keys)
    return sorted(k for k, found in edges.items() if any(e.state != "deleted" for e in found))


async def _settled(deadline: float) -> bool:
    """Wait until no decision table runs a mutation, a poll at a time; False once
    `deadline` passes first."""
    while (wait := deadline - time.monotonic()) > 0:
        await asyncio.sleep(min(PURGE_POLL_S, wait))
        if not await purge_store.unfinished_mutations():
            return True
    return False


async def residue(org: str, keys: Sequence[MemoryKey]) -> dict[str, int]:
    """What the recorded decision keys still hold, by census key: rows of `loom.memory`
    (every version), `loom.memory_versions` and `loom.decision_reviews`
    (`decisions:<table>`), edges not yet written deleted (`decisions:loom.decision_sources`)
    and, under the Postgres authority, its heads and revisions
    (`decisions:pg:memory_current`, `decisions:pg:memory_journal`). A key with nothing left
    counts nothing."""
    wanted = sorted(set(keys))
    by_ns: dict[str, list[str]] = defaultdict(list)
    for k in wanted:
        by_ns[k[0]].append(k[4])
    out: dict[str, int] = defaultdict(int)
    for ns, names in sorted(by_ns.items()):
        for start in range(0, len(names), PURGE_BATCH):
            for table, n in (
                await purge_store.rows_left(org, ns, names[start : start + PURGE_BATCH])
            ).items():
                out[f"decisions:{table}"] += n
    edges = await store.edges_of_decisions(org, wanted)
    out["decisions:loom.decision_sources"] += sum(
        1 for found in edges.values() for e in found if e.state in _SERVED_EDGES
    )
    if pg.enabled():
        for start in range(0, len(wanted), PURGE_BATCH):
            identities = [(org, *k) for k in wanted[start : start + PURGE_BATCH]]
            for table, n in (await pg_memory.key_rows_left(identities)).items():
                out[f"decisions:pg:{table}"] += n
    return {t: n for t, n in out.items() if n}


async def read_back(org: str, doc_namespace: str, uris: Sequence[str]) -> list[MemoryKey]:
    """The decisions read back from the change descriptions `uris` cite (`pr_citation`) in
    `doc_namespace`, in any namespace, while an edge serves them: a person erasure purges
    those of the changes the person authored."""
    if not uris:
        return []
    edges = await store.edges_of_documents(org, doc_namespace, uris)
    return sorted({e.key for e in edges if e.state in _SERVED_EDGES})


async def edge_clock() -> datetime:
    """The clock an edge's `changed_at` is stamped on (the store's), for a `since` that
    `late_edges` compares with it."""
    return await store.clock()


async def late_edges(
    org: str, doc_namespace: str, revisions: Mapping[str, int], since: datetime
) -> list[MemoryKey]:
    """The decisions mined, after `since`, from a document of `revisions` (address -> the
    revision the erasure rewrote) at or below that revision: an extraction that read the
    text before the rewrite. Whatever they quote, they go."""
    if not revisions:
        return []
    out: set[MemoryKey] = set()
    for e in await store.edges_of_documents(org, doc_namespace, sorted(revisions)):
        if e.state not in _SERVED_EDGES or e.changed_at is None:
            continue
        if e.doc_revision <= revisions[e.source_uri] and e.changed_at > since:
            out.add(e.key)
    return sorted(out)
