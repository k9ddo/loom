"""An erasure receipt: the codes of one whose counts include a mirror, and the record of
every store its saga reached (`copies_reached`), kept in the ledger row's `detail`."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import Any, Final

from server.core.datetimes import to_naive_utc_second

# A stale unmarked writer cannot supersede a receipt that already counted mirrors.
MIRROR_VERSION_BIT = 1 << 63

# The keys a receipt names beside the census's: the noncurrent versions a versioned
# document bucket keeps of the erased originals, the server's process caches, and the
# mirrors of the erased namespaces.
NONCURRENT_RESIDUE: Final = "objects.noncurrent_versions"
PROCESS_CACHES: Final = "process_caches"
MIRRORS: Final = "mirrors"
# The keys of the record in the ledger row's `detail` JSON: the stores, and the terminal
# time of the run that wrote them, which a reader matches against the row's `completed_at`
# (a run of another build may have ended the saga since, leaving the record as it was).
COPIES_REACHED: Final = "copies_reached"
REACHED_AT: Final = "copies_reached_at"
# not a setting: a store applies an expired lifecycle rule within a day of the expiry
ASYNC_LIFECYCLE_S: Final = 86_400
# Why a store is counted as it is (`CopyReached.note`): '' for a plain count;
# `noncurrent_days`, written `noncurrent_days:<n>`, for noncurrent versions a rule of n
# days expires; `no_noncurrent_expiry` when no rule expires them; `not_versioned` for a
# bucket where a delete is final; `lifecycle_unreadable` when the bucket refused its rules;
# `keys_not_listed` when they were not counted (a user scope, whose deleted keys cannot be
# listed again, or a run that stopped before its census); `ttl` for copies that expire by
# time; `codes_only` for mirrors, whose receipts are codes only. The CLI and the dashboard
# put each but '' in words.
REACH_NOTES: Final = (
    "",
    "noncurrent_days",
    "no_noncurrent_expiry",
    "not_versioned",
    "lifecycle_unreadable",
    "keys_not_listed",
    "ttl",
    "codes_only",
)


@dataclass(frozen=True, slots=True)
class CopyReached:
    """One store an erasure's saga reached, with what it left there, and why it is
    counted as it is (`note`, one of `REACH_NOTES`)."""

    store: str  # a census key, or NONCURRENT_RESIDUE, PROCESS_CACHES or MIRRORS
    residue: int | None  # rows or objects left; None when not counted (`note` says why)
    # What the owning step removed in this run, when it owns this store alone.
    rows: int | None = None
    step: str = ""  # the saga step that owns the store; '' when none does
    gone_by: datetime | None = None  # UTC: a copy that expires by itself is gone by then
    note: str = ""


@dataclass(frozen=True, slots=True)
class BucketReach:
    """What the document bucket does with an erased original."""

    versioned: bool  # versioning Enabled or Suspended: a delete leaves a noncurrent version
    days: int | None  # the NoncurrentDays of the rule covering the prefix; None: no such rule
    readable: bool  # its versioning and lifecycle were both read


def receipt_version(at_ns: int, *, mirror_marked: bool) -> int:
    """Marked receipts supersede every unmarked version; time orders each group."""
    return at_ns | (MIRROR_VERSION_BIT if mirror_marked else 0)


def noncurrent_bound(completed_at: datetime, days: int) -> datetime:
    """When a version made noncurrent at `completed_at` is gone at the latest: a store
    expires it `days` later counted to the next midnight UTC, and applies the expiry
    within ASYNC_LIFECYCLE_S. At most (days + 2) days after `completed_at`."""
    start = completed_at + timedelta(days=days)
    midnight = start.replace(hour=0, minute=0, second=0, microsecond=0)
    if midnight < start:
        midnight += timedelta(days=1)
    return midnight + timedelta(seconds=ASYNC_LIFECYCLE_S)


def copies_reached(
    census: Mapping[str, int],
    steps: Sequence[tuple[str, int]],
    owners: Mapping[str, Sequence[str]],
    *,
    completed_at: datetime,
    bucket: BucketReach | None,
    cache_ttl_s: float,
    mirrors: int,
) -> tuple[CopyReached, ...]:
    """One record for each key of the receipt's `census`, in key order, with the step
    that owns it (`owners`: step -> its census keys) and, when that step owns this key
    alone, the rows it removed in this run (`steps`); then the document bucket's
    noncurrent versions when the census has no such key and a bucket is configured
    (`bucket` not None); then the process caches, gone `cache_ttl_s` after
    `completed_at`; then the `mirrors` mirror namespaces, when there are any."""
    owner_of = {key: step for step, keys in owners.items() for key in keys}
    rows_of = dict(steps)
    out: list[CopyReached] = []
    for key in sorted(census):
        step = owner_of.get(key, "")
        sole = bool(step) and len(owners[step]) == 1
        if key == NONCURRENT_RESIDUE and bucket is not None:
            out.append(_noncurrent(census[key], bucket, completed_at))
        else:
            out.append(CopyReached(key, census[key], rows_of.get(step) if sole else None, step))
    if bucket is not None and NONCURRENT_RESIDUE not in census:
        out.append(_noncurrent(None, bucket, completed_at))
    gone = completed_at + timedelta(seconds=cache_ttl_s)
    out.append(CopyReached(PROCESS_CACHES, 0, gone_by=gone, note="ttl"))
    if mirrors:
        out.append(CopyReached(MIRRORS, 0, rows=mirrors, note="codes_only"))
    return tuple(out)


def _noncurrent(left: int | None, bucket: BucketReach, completed_at: datetime) -> CopyReached:
    """The noncurrent versions' record: `left` counted (a namespace scope), or None for a
    scope whose deleted keys cannot be listed again."""
    if not bucket.readable:
        return CopyReached(NONCURRENT_RESIDUE, left, note="lifecycle_unreadable")
    if not bucket.versioned:
        return CopyReached(NONCURRENT_RESIDUE, 0, note="not_versioned")
    if bucket.days is not None:
        return CopyReached(
            NONCURRENT_RESIDUE,
            left,
            gone_by=noncurrent_bound(completed_at, bucket.days),
            note=f"noncurrent_days:{bucket.days}",
        )
    return CopyReached(
        NONCURRENT_RESIDUE,
        left,
        note="no_noncurrent_expiry" if left is not None else "keys_not_listed",
    )


def reach_entry(record: CopyReached) -> dict[str, Any]:
    """A record as the receipt stores it: `gone_by` as ISO-8601 UTC with a `Z`."""
    entry = asdict(record)
    if record.gone_by is not None:
        entry["gone_by"] = (
            record.gone_by.replace(tzinfo=None).isoformat(timespec="milliseconds") + "Z"
        )
    return entry


def reached_stamp(ended_at: datetime) -> str:
    """The terminal time a record is stamped with: whole seconds, as the ledger's
    `completed_at` column keeps it, ISO-8601 UTC with a `Z`."""
    return to_naive_utc_second(ended_at).isoformat() + "Z"


def with_reach(detail: str, reach: Sequence[CopyReached] | None, ended_at: datetime) -> str:
    """The ledger row's `detail` with `reach` as its `copies_reached`, stamped with the
    run's terminal time `ended_at`, or with none when `reach` is None (no complete
    census). Every other key is kept: a speaker saga's counts and times are read from it.
    A `detail` that is no JSON object is returned as it is."""
    try:
        parsed = json.loads(detail) if detail else {}
    except ValueError:
        return detail
    if not isinstance(parsed, dict):
        return detail
    if reach is None:
        parsed.pop(COPIES_REACHED, None)
        parsed.pop(REACHED_AT, None)
    else:
        parsed[COPIES_REACHED] = [reach_entry(r) for r in reach]
        parsed[REACHED_AT] = reached_stamp(ended_at)
    return _dumped(parsed)


def restamped(detail: str, last_ended_at: datetime | None, ended_at: datetime) -> str:
    """`detail` with its record restamped to `ended_at`: the terminal row of an abandoned
    saga keeps its last run's record under the time it was abandoned, when the record is
    stamped with that run's end, `last_ended_at`. A record of an earlier run (one a build
    N-1 run kept as it read it) is dropped. A `detail` with no record is returned as it is."""
    try:
        parsed = json.loads(detail) if detail else None
    except ValueError:
        return detail
    if not isinstance(parsed, dict) or COPIES_REACHED not in parsed:
        return detail
    if last_ended_at is not None and parsed.get(REACHED_AT) == reached_stamp(last_ended_at):
        parsed[REACHED_AT] = reached_stamp(ended_at)
    else:
        del parsed[COPIES_REACHED]
        parsed.pop(REACHED_AT, None)
    return _dumped(parsed)


def _dumped(parsed: Mapping[str, Any]) -> str:
    return json.dumps(parsed, sort_keys=True, separators=(",", ":")) if parsed else ""


# What a compliance admin reads for each key that is not a table's name.
STORE_LABELS: Final[Mapping[str, str]] = {
    "objects.document_originals": "Document files",
    "objects.code_scip_parts": "Code index upload files",
    NONCURRENT_RESIDUE: "Earlier versions of document files",
    "provider_rebuild_copies": "Embedding rebuild copies",
    PROCESS_CACHES: "Server caches",
    MIRRORS: "Access mirrors",
    "loom.code_gh_items": "Code host issues and pull requests",
    "loom.read_receipts_private": "Private read receipts",
}
# The words a table's name abbreviates, spelled out in its label.
_WORDS: Final[Mapping[str, str]] = {
    "doc": "document",
    "freq": "frequencies",
    "ids": "IDs",
    "llm": "LLM",
    "mcp": "MCP",
    "pr": "pull request",
    "scip": "index upload",
    "stats": "statistics",
}
# A key that names a table's rows of one kind: its prefix and the words after the table.
_PREFIX_LABELS: Final = (
    ("copy:", "migration copy"),
    ("versions:", "earlier versions"),
    ("decisions:", "purged decisions"),
    ("notes:", "rule notes"),
    ("events:", "event rows"),
)


def store_label(key: str) -> str:
    """The words for a receipt's store key: `STORE_LABELS`, else a table's name made
    readable (`loom.knowledge_chunks` reads "Knowledge chunks", `loom.code_pr_history`
    "Code pull request history", a Postgres table's gets " (live memory store)"), and a
    key of one kind of a table's rows names the kind."""
    if key in STORE_LABELS:
        return STORE_LABELS[key]
    for prefix, kind in _PREFIX_LABELS:
        if key.startswith(prefix):
            return f"{store_label(key.removeprefix(prefix))} ({kind})"
    postgres = key.startswith("pg:")
    name = key.removeprefix("pg:").removeprefix("loom.")
    words = " ".join(_WORDS.get(w, w) for w in name.split("_") if w)
    label = words[:1].upper() + words[1:] if words else key
    return f"{label} (live memory store)" if postgres else label


def codes_only(receipt: dict[str, Any]) -> dict[str, Any]:
    """Hide the whole receipt: subtracting a named namespace's counts reveals its mirror."""
    result = dict(receipt)
    for name, value in {
        "residue_count": 0,
        "residue": {},
        "census": None,
        "verified_at": None,
        "storage_clear_at": None,
    }.items():
        if name in result:
            result[name] = value
    # The stores reached too: the mirrors record counts the mirrors.
    for name in (
        "steps",
        "steps_completed",
        "completed_steps",
        "previously_completed",
        COPIES_REACHED,
        "reach_extra",
    ):
        if name in result:
            result[name] = []
    for name in ("current_step", "steps_completed_count"):
        if name in result:
            result[name] = 0
    for name in ("failure_reason", "error", "last_error"):
        if result.get(name):
            result[name] = "ERASURE_FAILED"
    return result


def audit_subject(row: Mapping[str, Any], subject: dict[str, Any]) -> dict[str, Any]:
    """An audit row outlives the mirror and is readable by the namespace's admin."""
    return codes_only(subject) if row.get("mirror_marked") else subject
