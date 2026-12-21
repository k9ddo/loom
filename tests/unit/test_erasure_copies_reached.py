"""An erasure receipt's record of every store its saga reached: one entry per census key
in key order, the document bucket's noncurrent versions with their bound, the process
caches and the mirrors; labels a compliance admin reads; and a `detail` merge that keeps
a speaker saga's counts."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from server.erasure.domain import receipts
from server.erasure.domain.receipts import (
    MIRRORS,
    NONCURRENT_RESIDUE,
    PROCESS_CACHES,
    BucketReach,
    CopyReached,
)
from server.erasure.store import census

AT = datetime(2026, 3, 4, 10, 0, 0)
OWNERS = {
    "documents.tombstone": ("loom.documents", "loom.chunks"),
    "memory.retire": ("loom.memory",),
}
COVERED = BucketReach(versioned=True, days=1, readable=True)


def _reach(
    census_: dict[str, int],
    *,
    bucket: BucketReach | None = None,
    ttl: float = 60.0,
    mirrors: int = 0,
    steps: list[tuple[str, int]] | None = None,
) -> tuple[CopyReached, ...]:
    return receipts.copies_reached(
        census_,
        steps or [("documents.tombstone", 7), ("memory.retire", 3)],
        OWNERS,
        completed_at=AT,
        bucket=bucket,
        cache_ttl_s=ttl,
        mirrors=mirrors,
    )


def test_every_census_key_appears_once_in_key_order_then_the_caches() -> None:
    got = _reach({"loom.memory": 0, "loom.chunks": 0, "loom.documents": 0})
    assert [r.store for r in got] == [
        "loom.chunks",
        "loom.documents",
        "loom.memory",
        PROCESS_CACHES,
    ]
    assert all(r.residue == 0 for r in got)


def test_a_sole_owner_gives_its_rows_and_a_shared_owner_none() -> None:
    by_store = {r.store: r for r in _reach({"loom.memory": 0, "loom.chunks": 2, "pg:x": 0})}
    assert (by_store["loom.memory"].rows, by_store["loom.memory"].step) == (3, "memory.retire")
    assert (by_store["loom.chunks"].rows, by_store["loom.chunks"].residue) == (None, 2)
    assert by_store["loom.chunks"].step == "documents.tombstone"
    assert (by_store["pg:x"].rows, by_store["pg:x"].step) == (None, "")


def test_the_noncurrent_versions_take_their_bound_from_the_bucket_days() -> None:
    [rec] = [
        r for r in _reach({NONCURRENT_RESIDUE: 0}, bucket=COVERED) if r.store == NONCURRENT_RESIDUE
    ]
    assert rec == CopyReached(
        NONCURRENT_RESIDUE,
        0,
        gone_by=receipts.noncurrent_bound(AT, 1),
        note="noncurrent_days:1",
    )
    # A namespace scope with no rule counted what is left: residue.
    [left] = _reach({NONCURRENT_RESIDUE: 4}, bucket=BucketReach(True, None, True))[:1]
    assert (left.residue, left.note, left.gone_by) == (4, "no_noncurrent_expiry", None)


@pytest.mark.parametrize(
    ("bucket", "note", "residue", "bounded"),
    [
        (BucketReach(True, None, True), "keys_not_listed", None, False),
        (COVERED, "noncurrent_days:1", None, True),
        (BucketReach(False, None, True), "not_versioned", 0, False),
        (BucketReach(False, None, False), "lifecycle_unreadable", None, False),
    ],
)
def test_a_scope_without_the_census_key_records_the_bucket_rules_read_at_completion(
    bucket: BucketReach, note: str, residue: int | None, bounded: bool
) -> None:
    got = _reach({"loom.memory": 0}, bucket=bucket)
    [rec] = [r for r in got if r.store == NONCURRENT_RESIDUE]
    assert (rec.note, rec.residue, rec.gone_by is not None) == (note, residue, bounded)
    # The noncurrent record sits after the census keys and before the caches.
    assert [r.store for r in got] == ["loom.memory", NONCURRENT_RESIDUE, PROCESS_CACHES]


def test_no_bucket_gives_no_noncurrent_record_and_a_plain_census_key() -> None:
    assert NONCURRENT_RESIDUE not in [r.store for r in _reach({"loom.memory": 0})]
    [rec] = _reach({NONCURRENT_RESIDUE: 0})[:1]
    assert rec == CopyReached(NONCURRENT_RESIDUE, 0, None, "")


def test_the_caches_take_the_ttl_and_mirrors_appear_only_when_reached() -> None:
    got = _reach({}, ttl=300.0)
    assert got == (CopyReached(PROCESS_CACHES, 0, gone_by=AT + timedelta(seconds=300), note="ttl"),)
    last = _reach({}, mirrors=2)[-1]
    assert last == CopyReached(MIRRORS, 0, rows=2, note="codes_only")


def test_every_note_a_record_takes_is_one_of_the_reach_notes() -> None:
    buckets = [
        None,
        COVERED,
        BucketReach(True, None, True),
        BucketReach(False, None, True),
        BucketReach(False, None, False),
    ]
    notes = {
        r.note.partition(":")[0]
        for bucket in buckets
        for census_ in ({"loom.memory": 0}, {NONCURRENT_RESIDUE: 2})
        for r in _reach(census_, bucket=bucket, mirrors=1)
    }
    assert notes == set(receipts.REACH_NOTES)


def test_the_cli_and_the_dashboard_put_every_note_in_words() -> None:
    """Each note but '' and `noncurrent_days:<n>`, which both spell out with its days, is
    in their maps, so a note the server writes never shows without words."""
    from loom import cli_erasure_saga

    worded = set(receipts.REACH_NOTES) - {"", "noncurrent_days"}
    assert set(cli_erasure_saga._REACH_NOTES) == worded
    view = Path(__file__).resolve().parents[2] / "frontend/src/views/admin/Erasures.tsx"
    words = re.search(
        r"const REACH_NOTES: Record<string, string> = \{(.*?)\};", view.read_text(), re.S
    )
    assert words, "REACH_NOTES not found in Erasures.tsx"
    assert set(re.findall(r"^\s*(\w+):", words[1], re.M)) == worded


@pytest.mark.parametrize(
    ("completed", "days", "lo_h", "hi_h"),
    [
        (datetime(2026, 3, 4, 0, 0, 1), 1, 71, 72),
        (datetime(2026, 3, 4, 23, 59, 59), 1, 48, 49),
        (datetime(2026, 3, 4, 0, 0, 1), 2, 95, 96),
        (datetime(2026, 3, 4, 0, 0, 0), 1, 48, 48),
    ],
)
def test_the_noncurrent_bound_counts_to_midnight_and_a_day_for_the_store(
    completed: datetime, days: int, lo_h: int, hi_h: int
) -> None:
    bound = receipts.noncurrent_bound(completed, days)
    assert (bound.hour, bound.minute, bound.second) == (0, 0, 0)
    hours = (bound - completed).total_seconds() / 3600
    assert lo_h <= hours <= hi_h
    assert hours >= 24 * (days + 1) - 1


def test_with_reach_keeps_the_speaker_counts_and_accepts_no_detail() -> None:
    reach = _reach({"loom.memory": 0}, bucket=COVERED)
    speaker = json.dumps({"counts": {"turns_removed": 3}, "suppressed_at": "x"})
    ended = AT.replace(microsecond=250_000)
    merged = json.loads(receipts.with_reach(speaker, reach, ended))
    assert merged["counts"] == {"turns_removed": 3} and merged["suppressed_at"] == "x"
    entries = merged[receipts.COPIES_REACHED]
    assert [e["store"] for e in entries] == [r.store for r in reach]
    assert entries[1]["gone_by"] == receipts.noncurrent_bound(AT, 1).isoformat() + ".000Z"
    # Stamped with the run's end to the second, as the ledger's completed_at keeps it.
    assert merged[receipts.REACHED_AT] == "2026-03-04T10:00:00Z" == receipts.reached_stamp(AT)
    assert json.loads(receipts.with_reach("", reach, AT))[receipts.COPIES_REACHED] == entries
    # A run with no complete census takes away an earlier run's record, and keeps the rest.
    assert json.loads(receipts.with_reach(json.dumps(merged), None, AT)) == json.loads(speaker)
    assert receipts.with_reach("", None, AT) == ""


def test_an_abandoned_row_restamps_the_last_runs_record_only() -> None:
    later = AT + timedelta(minutes=5)
    speaker = '{"counts": {"turns_removed": 1}}'
    detail = receipts.with_reach(speaker, _reach({}), AT)
    moved = json.loads(receipts.restamped(detail, AT.replace(microsecond=9), later))
    assert moved[receipts.REACHED_AT] == receipts.reached_stamp(later)
    assert {k: v for k, v in moved.items() if k != receipts.REACHED_AT} == {
        k: v for k, v in json.loads(detail).items() if k != receipts.REACHED_AT
    }
    # A later run that kept the record as it read it (a build N-1 one) ended the saga, or
    # no run's end is known: the record is dropped, the rest kept.
    for last in (AT + timedelta(minutes=1), None):
        assert json.loads(receipts.restamped(detail, last, later)) == json.loads(speaker)
    for unrecorded in ("", speaker, "not json"):
        assert receipts.restamped(unrecorded, AT, later) == unrecorded


def test_a_stored_gone_by_reads_back_as_utc() -> None:
    from server.erasure.api.erasure import CopyReachedOut

    [entry] = [receipts.reach_entry(r) for r in _reach({}, ttl=30.0)]
    out = CopyReachedOut.of(entry)
    assert out.gone_by == (AT + timedelta(seconds=30)).replace(tzinfo=UTC)
    assert out.label == "Server caches"


def test_codes_only_empties_the_stores_reached() -> None:
    hidden = receipts.codes_only({"copies_reached": [{"store": MIRRORS}], "reach_extra": [1]})
    assert hidden == {"copies_reached": [], "reach_extra": []}


def _keys() -> set[str]:
    keys = {s.table for s in census._CENSUS}
    keys |= {t for tables in census.STEP_ONLY_TABLES.values() for t in tables}
    return keys | {
        census.OBJECT_RESIDUE,
        census.PART_RESIDUE,
        NONCURRENT_RESIDUE,
        PROCESS_CACHES,
        MIRRORS,
        "provider_rebuild_copies",
        "pg:loom.memory_current",
        "versions:loom.chunks",
        "events:loom.agent_events",
    }


def test_every_store_reads_as_words() -> None:
    def raw(label: str) -> bool:
        return not label[:1].isupper() or any(part in label for part in ("loom.", "pg:", "_"))

    assert [key for key in sorted(_keys()) if raw(receipts.store_label(key))] == []


def test_a_table_label_is_its_name_in_words() -> None:
    assert receipts.store_label("loom.knowledge_chunks") == "Knowledge chunks"
    assert receipts.store_label("loom.read_receipts") == "Read receipts"
    assert receipts.store_label("loom.read_receipts_private") == "Private read receipts"
    assert receipts.store_label("pg:loom.memory_current") == "Memory current (live memory store)"
    # A word the name abbreviates is spelled out.
    assert receipts.store_label("loom.code_pr_history") == "Code pull request history"
    assert receipts.store_label("loom.code_gh_items") == "Code host issues and pull requests"
    assert receipts.store_label("loom.code_symbol_ids") == "Code symbol IDs"
    assert receipts.store_label("loom.llm_response_cache") == "LLM response cache"
    assert receipts.store_label(NONCURRENT_RESIDUE) == "Earlier versions of document files"
