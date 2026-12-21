"""A speaker erasure's world in memory, for the unit tests of its saga and its release
runner: live and deleted discussion documents, legal holds, the decisions that quote the
person, the write-ahead items and preview records, and every write a step makes.
`World.install` puts it in place of the stores `speaker_saga` reads and writes; a rewrite
stores the renderer's output as the next head, so a later read sees what the saga left.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.auth import aliases, machines
from server.code.app import person_rows
from server.core.datetimes import naive_utc_now
from server.erasure.app import hold_waits, saga_steps, speaker_entries, speaker_saga
from server.erasure.domain import scopes
from server.erasure.domain import speaker_match as sm
from server.erasure.store import (
    speaker_code_rows,
    speaker_items,
    speaker_suppressions,
    steps_ledgers,
    steps_memory,
)
from server.erasure.store.speaker_items import After, Item
from server.knowledge.app import (
    document_removals,
    legal_holds,
    mirrors,
    source_rules,
    speaker_documents,
)
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.app.speaker_documents import LoadedDoc, Rewritten
from server.knowledge.domain.discussion import Participant, Turn, TurnMap, normalize_name
from server.knowledge.domain.legal_holds import HeldSet
from server.knowledge.domain.speaker_text import remove_turns
from server.knowledge.store.document_purge import PurgeResult
from server.knowledge.store.documents import DocumentRow
from server.memory.app import speaker_decisions
from server.memory.app.speaker_decisions import FoundDecision
from server.memory.domain.lineage import EXTRACTOR_AGENT, MemoryKey

ORG = "o"
NS = "eng"
ERASURE_ID = "3f1c2b7e-0d4e-4c55-9a7b-2f1e8c0d9a11"
PREVIEW_ID = "0b6f5a4e-2d1c-4f7a-9e3b-5c8d7a6f1e20"
EMAIL = "ana@acme.com"
WHEN = datetime(2026, 10, 2, 15, 0)
ANA = Participant("Ana Ruiz", EMAIL, "")
BEN = Participant("Ben Ode", "ben@acme.com", "")
SHIP = "We ship the export on Friday after the review is done"
DEMO = "Then the demo moves to Monday morning for everyone"


def meeting(
    uri: str,
    turns: Sequence[tuple[str, str]],
    participants: Sequence[Participant] = (ANA, BEN),
    *,
    title: str = "Weekly planning",
    revision: int = 2,
    ns: str = NS,
    source: str = "zoom",
) -> LoadedDoc:
    """A Zoom meeting's head: one `<speaker>: <words>` paragraph per turn."""
    text, spans = "", []
    for speaker, words in turns:
        if text:
            text += "\n\n"
        start = len(text)
        text += f"{speaker}: {words}"
        spans.append((start, len(text)))
    names = [normalize_name(p.name) for p in participants]
    turn_map = TurnMap(
        kind="meeting",
        item_type="meeting_transcript",
        item_time=WHEN,
        time_precision="turn",
        recording_start=WHEN,
        recording_link="",
        topic="",
        participants=tuple(participants),
        turns=tuple(
            Turn(
                i + 1,
                speaker,
                names.index(normalize_name(speaker)) if normalize_name(speaker) in names else -1,
                None,
                None,
                None,
                start,
                end,
                "",
                None,
            )
            for i, ((speaker, _w), (start, end)) in enumerate(zip(turns, spans, strict=True))
        ),
        low_confidence=(),
        confidence_available=False,
    )
    tags = [f"source:{source}"]
    row = DocumentRow(
        org=ORG,
        namespace=ns,
        source_uri=uri,
        doc_id=f"d-{revision}-{uri}",
        title=title,
        content=text,
        tags=tags,
        metadata=json.dumps({"ingested_format": "transcript"}),
        version=revision * 10,
        ingested_at=WHEN,
        revision=revision,
    )
    return LoadedDoc(
        source_uri=uri,
        row=row,
        text=text,
        turn_map=turn_map,
        tags=tuple(tags),
        source_names=frozenset({source}),
        source_name=source,
        item_type="meeting_transcript",
        item_time=WHEN,
    )


def timed(
    uri: str,
    turns: Sequence[tuple[str, str, int]],
    participants: Sequence[Participant] = (ANA, BEN),
    **kw: Any,
) -> LoadedDoc:
    """A meeting whose turns keep their recording offsets, (speaker, words, offset ms)
    each: every passage has an identity a later revision names it by."""
    d = meeting(uri, [(who, words) for who, words, _ in turns], participants, **kw)
    at = tuple(
        dataclasses.replace(t, offset_start_ms=ms, recording_file=1)
        for t, (_who, _words, ms) in zip(d.turn_map.turns, turns, strict=True)
    )
    return dataclasses.replace(d, turn_map=dataclasses.replace(d.turn_map, turns=at))


def request(
    *,
    emails: Sequence[str] = (EMAIL,),
    names: Sequence[str] = (),
    slack_ids: Sequence[str] = (),
    namespaces: Sequence[str] = (NS,),
    selection: Mapping[str, Mapping[str, Sequence[str]]] | None = None,
    titles: Mapping[str, Mapping[str, str]] | None = None,
    retitle_later: bool = False,
    include_naming: bool = False,
    preview_id: str = "",
    upstream_ids: Sequence[str] = (),
    mirrors: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """A speaker scope's request form; with no `preview_id`, an earlier release's, whose
    selection names every document the erasure changes."""
    return {
        **({"preview_id": preview_id} if preview_id else {}),
        "namespaces": list(namespaces),
        "identifiers": {
            "emails": list(emails),
            "speaker_names": list(names),
            **({"slack_user_ids": list(slack_ids)} if slack_ids else {}),
            **({"upstream_ids": list(upstream_ids)} if upstream_ids else {}),
        },
        "selection": {
            ns: {u: list(v) for u, v in d.items()} for ns, d in (selection or {}).items()
        },
        "titles": {ns: dict(d) for ns, d in (titles or {}).items()},
        **({"mirrors": dict(mirrors)} if mirrors else {}),
        "retitle_later": retitle_later,
        "include_naming_decisions": include_naming,
    }


def stored(
    req: Mapping[str, Any],
    *,
    narrowed: Mapping[str, Mapping[str, Sequence[str]]] | None = None,
    reach: scopes.DecisionReach = "scope",
    org: str = ORG,
) -> str:
    """The stored form of a request, as `prepare` writes it; `narrowed` names labels."""
    return scopes.hash_speaker_scope(
        org,
        scopes.parse_speaker_scope(json.dumps(req)),
        preview_sha256="",
        narrowed={
            ns: {u: [sm.label_hash(org, x) for x in labels] for u, labels in docs.items()}
            for ns, docs in (narrowed or {}).items()
        },
        decisions_reach=reach,
    )


def run_of(
    scope_value: str,
    *,
    detail: dict[str, Any] | None = None,
    replay: bool = False,
) -> speaker_saga.SpeakerRun:
    scope = scopes.parse_speaker_scope(scope_value)
    return speaker_saga.SpeakerRun(
        org=ORG,
        erasure_id=ERASURE_ID,
        scope=scope,
        person=sm.HashedPerson.of_scope(ORG, scope),
        detail=detail if detail is not None else speaker_saga._fresh_detail(),
        requested_at=WHEN,
        actor="human:ada",
        reference="T-1",
        replay=replay,
        namespaces=(*scope.namespaces, *scope.included_mirrors),
    )


def entry_of(
    scope_value: str,
    ns: str = NS,
    *,
    selected: Mapping[str, frozenset[str]] | None = None,
    org: str = ORG,
) -> sm.SuppressionEntry:
    """The suppression entry `speaker.suppress` writes in `ns` for a scope stored in `org`."""
    scope = scopes.parse_speaker_scope(scope_value)
    titles = scope.titles.get(ns, {})
    return sm.SuppressionEntry(
        entry_id=speaker_entries.entry_id_of(ERASURE_ID, ns),
        erasure_id=ERASURE_ID,
        reference="T-1",
        person=sm.HashedPerson.of_scope(org, scope),
        retitle_later=scope.retitle_later,
        retitled=frozenset(address_sha256(u) for u, c in titles.items() if c == "retitle"),
        selected=dict(selected or {}),
        kept_titles=frozenset(address_sha256(u) for u, c in titles.items() if c == "keep"),
        decision_reach=("*",) if scope.decisions_reach == "org" else scope.namespaces,
        include_naming_decisions=scope.include_naming_decisions,
        state="active",
    )


def decision(key: str, uri: str, *, ns: str = NS, naming: bool = False) -> FoundDecision:
    return FoundDecision(
        key=(ns, EXTRACTOR_AGENT, "-", "-", key),
        memory_id=f"m-{key}",
        outcome="ship on Friday",
        source_uri=uri,
        frozen_by="",
        quoting=not naming,
        naming=naming,
    )


@dataclass
class World:
    live: dict[tuple[str, str], LoadedDoc] = field(default_factory=dict)
    gone: dict[tuple[str, str], LoadedDoc] = field(default_factory=dict)
    holds: dict[tuple[str, str], tuple[int, ...]] = field(default_factory=dict)
    # address -> what find_decisions answers for that document
    quoting: dict[str, list[FoundDecision]] = field(default_factory=dict)
    late: dict[str, list[MemoryKey]] = field(default_factory=dict)
    # the store's clock, which stamps an edge's changed_at, and the cut late_edges read
    edge_now: datetime = WHEN
    late_since: list[datetime] = field(default_factory=list)
    stored_keys: set[MemoryKey] = field(default_factory=set)
    unconfirmed: set[MemoryKey] = field(default_factory=set)
    conflicts: dict[str, int] = field(default_factory=dict)
    leaky: set[str] = field(default_factory=set)
    deferred: set[str] = field(default_factory=set)  # deleted documents a removal defers
    notes: dict[tuple[str, str], str] = field(default_factory=dict)
    entries: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    active_counts: dict[str, int] = field(default_factory=dict)
    below: dict[tuple[str, str], int] = field(default_factory=dict)  # rows under each head
    privacy: set[tuple[str, str]] = field(default_factory=set)  # removal records written
    items: list[tuple[str, str, str, str]] = field(default_factory=list)  # each insert's rows
    # loom.speaker_erasure_items, both stores as one: (erasure or preview id, kind,
    # namespace, key) -> value, a later write of an item replacing the earlier
    item_store: dict[tuple[str, str, str, str], str] = field(default_factory=dict)
    item_reads: list[tuple[str, str | None, int]] = field(default_factory=list)
    waits: list[dict[str, Any]] = field(default_factory=list)
    # address -> its wait row, as the release leg reads it and `note_decision_keys` writes it
    wait_rows: dict[str, dict[str, Any]] = field(default_factory=dict)
    wait_writes: list[dict[str, Any]] = field(default_factory=list)
    purged_keys: list[list[MemoryKey]] = field(default_factory=list)
    rewritten: list[str] = field(default_factory=list)
    calls: list[str] = field(default_factory=list)
    # The receipts and ledger rows: the values they name people by, each namespace's
    # mirrors, the addresses of Loom principals, and the rows naming the person per table.
    receipt_values: list[str] = field(default_factory=list)
    mirrors: dict[str, str] = field(default_factory=dict)
    principals: set[str] = field(default_factory=set)
    receipt_rows: dict[str, int] = field(default_factory=dict)
    receipt_scopes: list[tuple[list[str], list[str]]] = field(default_factory=list)
    # The text each address still holds below its head (or with no head at all), which a
    # rewrite adds the replaced head's to and a purge clears.
    copies: dict[tuple[str, str], list[str]] = field(default_factory=dict)
    # Each namespace's live mirror, as the preview's mirror lines name them.
    live_mirrors: dict[str, str] = field(default_factory=dict)
    # The person's code-host logins the code rows name, and each strip's (ns, logins).
    logins: tuple[str, ...] = ()
    stripped: list[tuple[str, tuple[str, ...]]] = field(default_factory=list)
    # The highest migration every live replica runs (`machines.fleet_at`).
    fleet_runs: int = 10**6

    def add(self, *docs: LoadedDoc, deleted: bool = False) -> None:
        for d in docs:
            (self.gone if deleted else self.live)[(d.row.namespace, d.source_uri)] = d

    def head(self, uri: str, ns: str = NS) -> LoadedDoc:
        return self.live[(ns, uri)]

    def recorded(self, kind: str, ns: str | None = None) -> dict[str, dict[str, Any]]:
        """key -> value of the items of `kind` the saga recorded (in `ns`)."""
        return {
            k: json.loads(v or "{}")
            for (e, kd, n, k), v in sorted(self.item_store.items())
            if e == ERASURE_ID and kd == kind and (ns is None or n == ns)
        }

    def decisions(self) -> set[MemoryKey]:
        """The decision keys the saga recorded."""
        return {speaker_items.key_of(k) for k in self.recorded("decision")}

    def preview(
        self,
        *docs: LoadedDoc,
        ns: str = NS,
        names: Sequence[str] = (),
        selected: Mapping[str, Sequence[str]] | None = None,
        age: timedelta = timedelta(),
    ) -> None:
        """The record a preview of `ns` by EMAIL and `names` wrote under PREVIEW_ID `age`
        ago: each of `docs` with every name matched selected, or the labels `selected`
        names for it (a preview again with the admin's choices)."""
        marker = speaker_items.dumps({"at": (naive_utc_now() - age).isoformat()})
        rows: list[Item] = [(speaker_items.PREVIEW_NAMESPACE, ns, "", marker)]
        person = sm.ClearPerson.of([EMAIL], [], names)
        for d in docs:
            m_all = sm.match_turn_map(person, d.turn_map, d.text, selected=None)
            m = m_all
            if selected is not None and d.source_uri in selected:
                keys = frozenset(person.selection_key(x) for x in selected[d.source_uri])
                m = sm.match_turn_map(person, d.turn_map, d.text, selected=keys)
            said = [t for t in d.turn_map.turns if t.turn_id in set(m.turn_ids)]
            bodies = {sm.turn_sha256(t.speaker, sm.turn_body(d.text, t)): t for t in said}
            value = {
                "rev": d.row.revision,
                "deleted": False,
                "held": False,
                "matched": sorted(sm.label_hash(ORG, x) for x in m_all.labels),
                "turns": [
                    {"hash": h, "id": sm.passage_identity(d.turn_map, t)} for h, t in bodies.items()
                ],
            }
            rows.append((speaker_items.PREVIEW_DOC, ns, d.source_uri, speaker_items.dumps(value)))
            runs = sm.runs_record(ORG, {h: sm.turn_body(d.text, t) for h, t in bodies.items()})
            if runs["runs"]:
                rows.append(
                    (speaker_items.PREVIEW_RUNS, ns, d.source_uri, speaker_items.dumps(runs))
                )
        for kind, n, key, value in rows:
            self.item_store[(PREVIEW_ID, kind, n, key)] = value

    def rows(self, uris: Sequence[str], entry_id: str) -> list[dict[str, Any]]:
        """The waiting rows of `uris` the release leg hands the runner: the same row each
        pass, so a key one pass writes on it is read by the next."""
        for uri in uris:
            self.wait_rows.setdefault(
                uri,
                {
                    "erasure_id": ERASURE_ID,
                    "source_uri": uri,
                    "suppression_entry": entry_id,
                    "decision_keys": [],
                    "state": hold_waits.WAITING,
                    "version": 1,
                },
            )
        return [self.wait_rows[u] for u in uris]

    def install(self, monkeypatch: pytest.MonkeyPatch) -> World:
        w = self

        async def insert_items(org: str, erasure_id: str, at: Any, rows: Any, **kw: Any) -> None:
            w.calls.append("record")
            w.items.extend(rows)
            for kind, ns, key, value in rows:
                w.item_store[(erasure_id, kind, ns, key)] = value

        def stored_page(
            the_id: str, kind: str, namespace: str | None, after: After, limit: int
        ) -> list[Item]:
            w.item_reads.append((kind, namespace, limit))
            found = sorted(
                (n, k, v)
                for (e, kd, n, k), v in w.item_store.items()
                if e == the_id
                and kd == kind
                and (namespace is None or n == namespace)
                and (after is None or (n, k) > after)
            )
            return [(kind, n, k, v) for n, k, v in found[:limit]]

        async def page(
            org: str,
            erasure_id: str,
            kind: str,
            namespace: str | None,
            after: After,
            limit: int,
            **kw: Any,
        ) -> list[Item]:
            return stored_page(erasure_id, kind, namespace, after, limit)

        async def values(
            org: str, erasure_id: str, kind: str, namespace: str, keys: Sequence[str], **kw: Any
        ) -> dict[str, str]:
            return {
                k: w.item_store[(erasure_id, kind, namespace, k)]
                for k in keys
                if (erasure_id, kind, namespace, k) in w.item_store
            }

        async def preview_page(
            org: str,
            preview_id: str,
            kind: str,
            namespace: str,
            after: str | None,
            limit: int,
            **kw: Any,
        ) -> list[Item]:
            at = None if after is None else (namespace, after)
            return stored_page(preview_id, kind, namespace, at, limit)

        async def preview_values(
            org: str, preview_id: str, kind: str, namespace: str, keys: Sequence[str], **kw: Any
        ) -> dict[str, str]:
            return await values(org, preview_id, kind, namespace, keys)

        async def entry(org: str, ns: str, entry_id: str) -> Any:
            return w.entries.get((ns, entry_id))

        async def active_count(org: str, ns: str) -> int:
            return w.active_counts.get(ns, 0)

        async def insert_entry(org: str, ns: str, **kw: Any) -> None:
            w.calls.append(f"entry:{ns}")
            w.entries[(ns, kw["entry_id"])] = kw

        async def nothing(*a: Any, **kw: Any) -> Any:
            return {}

        async def wait_turns_end(*a: Any, **kw: Any) -> None:
            w.calls.append("wait_turns")

        def matched(ns: str, person: sm.HashedPerson, deleted: bool) -> dict[str, str]:
            docs = w.gone if deleted else w.live
            return {
                u: sm.match_turn_map(person, d.turn_map, d.text, selected=None).basis
                for (n, u), d in docs.items()
                if n == ns
            }

        async def matching_by_hash(
            org: str,
            ns: str,
            person: Any,
            *,
            name_only: bool,
            deleted: bool = False,
            limit: int,
            after: str = "",
        ) -> list[str]:
            wanted = ("name_only",) if name_only else ("email", "uid", "slack_id")
            found = matched(ns, person, deleted)
            return sorted(u for u, basis in found.items() if basis in wanted and u > after)[:limit]

        async def no_list(*a: Any, **kw: Any) -> list[Any]:
            return []

        async def load_current(org: str, ns: str, uris: Sequence[str]) -> dict[str, LoadedDoc]:
            return {u: w.live[(ns, u)] for u in uris if (ns, u) in w.live}

        async def load_deleted(org: str, ns: str, uris: Sequence[str]) -> dict[str, LoadedDoc]:
            return {u: w.gone[(ns, u)] for u in uris if (ns, u) in w.gone}

        async def rewrite_document(
            org: str,
            ns: str,
            d: LoadedDoc,
            m: sm.DocMatch,
            retitle_at: datetime | None,
            *,
            erasure_id: str,
            actor: str,
        ) -> Rewritten:
            uri = d.source_uri
            w.calls.append(f"rewrite:{uri}")
            if w.conflicts.get(uri, 0) > 0:
                w.conflicts[uri] -= 1
                return Rewritten(False, True, d.row.revision, 0, 0, False)
            if uri in w.leaky:
                return Rewritten(False, False, d.row.revision, 0, 0, False, leaked=True)
            r = remove_turns(
                d.text,
                d.turn_map,
                d.row.title,
                turn_ids=m.turn_ids,
                participants=m.participants,
                retitle_at=retitle_at,
            )
            revision = d.row.revision + 1
            row = d.row.model_copy(
                update={
                    "title": r.title,
                    "content": r.text,
                    "revision": revision,
                    "version": d.row.version + 1,
                }
            )
            w.live[(ns, uri)] = dataclasses.replace(d, row=row, text=r.text, turn_map=r.turn_map)
            w.below[(ns, uri)] = w.below.get((ns, uri), 0) + 1
            w.copies.setdefault((ns, uri), []).append(d.text)
            w.rewritten.append(uri)
            return Rewritten(
                True, False, revision, r.turns_removed, r.participants_removed, r.retitled
            )

        async def version_heads(org: str, ns: str, uris: Sequence[str]) -> dict[str, int]:
            return {u: w.live[(ns, u)].row.revision for u in uris if (ns, u) in w.live}

        async def version_residue(org: str, ns: str, below: Mapping[str, int]) -> dict[str, int]:
            n = sum(w.below.get((ns, u), 0) for u in below)
            return {"loom.chunks": n} if n else {}

        async def purge_older_versions(
            org: str, ns: str, below: Mapping[str, int], **kw: Any
        ) -> PurgeResult:
            w.calls.append("purge_below:" + ",".join(sorted(below)))
            for u in below:
                w.below[(ns, u)] = 0
                w.copies.pop((ns, u), None)
            return PurgeResult(done=sorted(below), left=[], statements=1)

        async def purge_headless(org: str, ns: str, uris: Sequence[str], **kw: Any) -> PurgeResult:
            w.calls.append("purge_headless:" + ",".join(sorted(uris)))
            for u in uris:
                w.copies.pop((ns, u), None)
            return PurgeResult(done=sorted(uris), left=[], statements=1)

        async def retained_copies(
            org: str, ns: str, heads: Mapping[str, LoadedDoc | None]
        ) -> dict[str, sm.Copies]:
            return {u: sm.Copies.of(org, w.copies.get((ns, u), ())) for u in heads}

        async def source_kinds(org: str, namespaces: Sequence[str]) -> list[str]:
            return ["recording"]

        async def live_mirrors(org: str, namespaces: Sequence[str]) -> dict[str, str]:
            return {ns: m for ns, m in w.live_mirrors.items() if ns in namespaces}

        async def logins_of(
            org: str, namespaces: Sequence[str], uid_hashes: Any, **kw: Any
        ) -> list[str]:
            return sorted(w.logins) if uid_hashes else []

        async def strip_text_rows(org: str, ns: str, logins: Sequence[str], **kw: Any) -> int:
            w.calls.append(f"strip:{ns}")
            w.stripped.append((ns, tuple(logins)))
            return len(logins)

        async def count_code_rows(org: str, namespaces: Any, logins: Any, **kw: Any) -> Any:
            return {}

        async def fleet_at(ch: Any, migration: int) -> bool:
            return migration <= w.fleet_runs

        async def remove_deleted(
            org: str, ns: str, uris: Sequence[str], **kw: Any
        ) -> document_removals.RemoveResult:
            w.calls.append("remove_deleted:" + ",".join(uris))
            removed = [u for u in uris if u not in w.deferred]
            w.privacy.update((ns, u) for u in removed)
            return document_removals.RemoveResult(
                removed=removed, deferred=[u for u in uris if u in w.deferred]
            )

        async def purge_deleted(
            org: str, ns: str, docs: Mapping[str, str], **kw: Any
        ) -> PurgeResult:
            w.calls.append("purge_deleted:" + ",".join(sorted(docs)))
            done = sorted(u for u in docs if (ns, u) in w.privacy)
            for u in done:
                w.gone.pop((ns, u), None)
                w.copies.pop((ns, u), None)
            return PurgeResult(done=done, left=sorted(set(docs) - set(done)), statements=1)

        async def deleted_residue(org: str, ns: str, docs: Mapping[str, str]) -> dict[str, int]:
            out: dict[str, int] = {}
            if missing := sum(1 for u in docs if (ns, u) not in w.privacy):
                out["loom.documents"] = missing
            if left := sum(1 for u in docs if (ns, u) in w.privacy and (ns, u) in w.gone):
                out["versions:loom.documents"] = left
            return out

        async def head_titles(org: str, ns: str, uris: Sequence[str]) -> dict[str, str]:
            return {u: w.live[(ns, u)].row.title for u in uris if (ns, u) in w.live}

        async def held_set(org: str, ns: str) -> HeldSet:
            return HeldSet({}, {u: ids for (n, u), ids in w.holds.items() if n == ns})

        async def held_documents(
            org: str, ns: str, uris: Sequence[str], *, held: HeldSet | None = None
        ) -> dict[str, tuple[int, ...]]:
            return {u: w.holds[(ns, u)] for u in uris if (ns, u) in w.holds}

        async def find_decisions(org: str, ns: str, runs: Mapping[str, Any], **kw: Any) -> Any:
            w.calls.append("find_decisions")
            out = [f for u in sorted(runs) for f in w.quoting.get(u, [])]
            return [f for f in out if f.quoting or (kw["include_naming"] and f.naming)]

        async def purge(org: str, keys: Sequence[MemoryKey], *, erasure_id: str) -> list[MemoryKey]:
            w.calls.append("purge_decisions")
            w.purged_keys.append(list(keys))
            # Every head goes, confirmed or not, so no later find_decisions finds one.
            for uri, found in w.quoting.items():
                w.quoting[uri] = [f for f in found if f.key not in keys]
            w.stored_keys -= set(keys) - w.unconfirmed
            return sorted(set(keys) & w.unconfirmed)

        async def late_edges(org: str, ns: str, revisions: Any, since: Any) -> list[MemoryKey]:
            w.late_since.append(since)
            return list(w.late.get(ns, []))

        async def edge_clock() -> datetime:
            return w.edge_now

        async def residue(org: str, keys: Sequence[MemoryKey]) -> dict[str, int]:
            n = len(set(keys) & w.stored_keys)
            return {"decisions:loom.memory": n} if n else {}

        async def record_waits(*a: Any, **kw: Any) -> None:
            w.calls.append("waits")
            w.waits.append({"namespace": a[1], "docs": a[4], **kw})
            for uri, keys in (kw.get("decision_keys") or {}).items():
                [row] = w.rows([uri], kw["suppression_entry"])
                row["decision_keys"] = sorted({*row["decision_keys"], *keys})

        async def stored_rows(
            org: str, ns: str, erasure_id: str, uris: Sequence[str]
        ) -> dict[str, dict[str, Any]]:
            return {u: w.wait_rows[u] for u in uris if u in w.wait_rows}

        async def write_waits(rows: Sequence[Mapping[str, Any]]) -> None:
            w.calls.append("wait_row")
            w.wait_writes.extend(dict(r) for r in rows)

        async def retitle_document_notes(org: str, ns: str, fn: Any) -> int:
            changed = 0
            for (n, address), note in sorted(w.notes.items()):
                if n != ns:
                    continue
                new = fn(address, note)
                if new is not None and new != note:
                    w.notes[(n, address)] = new
                    changed += 1
            return changed

        async def drop_caches(org: str, namespaces: Any) -> None:
            w.calls.append("drop_caches")

        async def save() -> None:
            return None

        async def mirrors_of(org: str, namespace: Any, **kw: Any) -> dict[str, str]:
            w.calls.append(f"mirrors:{','.join(namespace)}:{kw.get('live_only', False)}")
            return dict(w.mirrors)

        async def speaker_values(org: str, namespaces: Sequence[str], **kw: Any) -> list[str]:
            return list(w.receipt_values)

        async def held_by_loom_principal(org: str, email: str, **kw: Any) -> bool:
            w.calls.append(f"held:{email}")
            return email in w.principals

        async def delete_speaker_receipts(
            org: str, namespaces: Sequence[str], spellings: Sequence[str], **kw: Any
        ) -> int:
            w.calls.append("receipts")
            w.receipt_scopes.append((list(namespaces), list(spellings)))
            return sum(w.receipt_rows.pop(t, 0) for t in steps_ledgers.RECEIPT_TABLES)

        async def scrub_speaker_events(
            org: str, namespaces: Sequence[str], spellings: Sequence[str], **kw: Any
        ) -> int:
            w.calls.append("events")
            tables = (*steps_memory.EVENT_TABLES, "loom.agent_spend_hourly")
            return sum(w.receipt_rows.pop(t, 0) for t in tables)

        async def count_speaker_rows(
            org: str, namespaces: Sequence[str], spellings: Sequence[str], **kw: Any
        ) -> dict[str, int]:
            return {t: n for t, n in w.receipt_rows.items() if n and spellings}

        monkeypatch.setattr(saga_steps, "mirrors_of", mirrors_of)
        monkeypatch.setattr(steps_ledgers, "speaker_values", speaker_values)
        monkeypatch.setattr(steps_ledgers, "delete_speaker_receipts", delete_speaker_receipts)
        monkeypatch.setattr(steps_ledgers, "count_speaker_rows", count_speaker_rows)
        monkeypatch.setattr(steps_memory, "scrub_speaker_events", scrub_speaker_events)
        monkeypatch.setattr(aliases, "held_by_loom_principal", held_by_loom_principal)
        monkeypatch.setattr(speaker_items, "insert_items", insert_items)
        monkeypatch.setattr(speaker_items, "page", page)
        monkeypatch.setattr(speaker_items, "values", values)
        monkeypatch.setattr(speaker_items, "preview_page", preview_page)
        monkeypatch.setattr(speaker_items, "preview_values", preview_values)
        monkeypatch.setattr(speaker_documents, "purge_headless", purge_headless)
        monkeypatch.setattr(speaker_documents, "retained_copies", retained_copies)
        monkeypatch.setattr(speaker_documents, "source_kinds", source_kinds)
        monkeypatch.setattr(mirrors, "live_mirrors", live_mirrors)
        monkeypatch.setattr(speaker_code_rows, "logins_of", logins_of)
        monkeypatch.setattr(speaker_code_rows, "strip_text_rows", strip_text_rows)
        monkeypatch.setattr(speaker_code_rows, "count_code_rows", count_code_rows)
        monkeypatch.setattr(person_rows, "citation_repositories", lambda org: {})
        monkeypatch.setattr(machines, "fleet_at", fleet_at)
        monkeypatch.setattr(speaker_saga, "get_client", lambda: None)
        monkeypatch.setattr(speaker_saga.pg, "enabled", lambda: False)
        monkeypatch.setattr(speaker_suppressions, "entry", entry)
        monkeypatch.setattr(speaker_suppressions, "active_count", active_count)
        monkeypatch.setattr(speaker_suppressions, "insert_entry", insert_entry)
        monkeypatch.setattr(speaker_documents, "running_turns", nothing)
        monkeypatch.setattr(speaker_documents, "wait_turns_end", wait_turns_end)
        monkeypatch.setattr(speaker_documents, "matching_by_hash", matching_by_hash)
        monkeypatch.setattr(speaker_documents, "owed_heads", no_list)
        monkeypatch.setattr(speaker_documents, "pending_uris", no_list)
        monkeypatch.setattr(speaker_documents, "load_current", load_current)
        monkeypatch.setattr(speaker_documents, "load_deleted", load_deleted)
        monkeypatch.setattr(speaker_documents, "rewrite_document", rewrite_document)
        monkeypatch.setattr(speaker_documents, "version_heads", version_heads)
        monkeypatch.setattr(speaker_documents, "version_residue", version_residue)
        monkeypatch.setattr(speaker_documents, "purge_older_versions", purge_older_versions)
        monkeypatch.setattr(speaker_documents, "remove_deleted", remove_deleted)
        monkeypatch.setattr(speaker_documents, "purge_deleted", purge_deleted)
        monkeypatch.setattr(speaker_documents, "deleted_residue", deleted_residue)
        monkeypatch.setattr(speaker_documents, "head_titles", head_titles)
        monkeypatch.setattr(legal_holds, "held_set", held_set)
        monkeypatch.setattr(legal_holds, "held_documents", held_documents)
        monkeypatch.setattr(speaker_decisions, "find_decisions", find_decisions)
        monkeypatch.setattr(speaker_decisions, "purge", purge)
        monkeypatch.setattr(speaker_decisions, "late_edges", late_edges)
        monkeypatch.setattr(speaker_decisions, "edge_clock", edge_clock)
        monkeypatch.setattr(speaker_decisions, "residue", residue)
        monkeypatch.setattr(hold_waits, "record_waits", record_waits)
        monkeypatch.setattr(hold_waits.store, "write", write_waits)
        monkeypatch.setattr(hold_waits.store, "stored_rows", stored_rows)
        monkeypatch.setattr(source_rules, "retitle_document_notes", retitle_document_notes)
        monkeypatch.setattr(speaker_saga, "_drop_answer_caches", drop_caches)
        return w
