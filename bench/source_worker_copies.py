"""Source worker copy capacity: how many owner-only worker copies one Loom process keeps
served, measured through the real setup operations and sync passes.

The `MCP source worker copy capacity` workflow runs this against a Loom server started
from the checkout, its own ClickHouse and Postgres, and the fixture of
`bench/source_worker_copies_fixture.py` (the bundled source worker and two owned
synthetic MCP upstreams). Free: no model, provider or external service is called.

Setup goes through the server's HTTP operations as the people who own the sources would,
in each of the fixture's orgs (`orgs` in `harness.json`, one worker serving all of them):
the org's administrator creates `--collections` collections (the fixture's count) and
grants each its owner the writer role; the administrator approves both provisioned profiles
(`knowledge.source.worker_profiles`, `knowledge.source.worker_approve`); each owner links
one account per profile (`knowledge.source.worker_enroll`) and registers its sources
(`knowledge.source.worker_preview`, `knowledge.source.worker_register`). Each request
declares session protection (`X-Loom-Session-Protection: v1`), as this harness's own
client, and carries a personal sign-in token minted here with a session id; the
directory contacts those sign-ins need are written straight into ClickHouse as trusted
fixture inputs. Source `i` lives in org `i % orgs`. With `k = i // orgs`, its place in
that org, it lives in collection `k % collections`, is a `snapshot` source when `k` is even
and a `selected_refresh` one when odd, and reads through the resource profile when `k // 2`
is even and the mapped-tool profile otherwise; each selects `--resources` resources. With
one org, `k` is `i`.

`--registered` adds that many registrations beyond the sources, each the row
`knowledge.source.worker_register` writes, through the same row encoder
(`encode_worker_source`) and store writer (`sources.insert_worker_registration`) after its
selection check, without the preview proof and the operation's other checks, for which
`require_seed_room` stands in on quota. Registration `j` lives in org `j % orgs` and
collection `(j // orgs) % collections`, and copies the binding (worker, profile, account
and generations) of the first source registered in that org's collection, so it needs at
least one source for each collection of each org. Each is a `live` registration: active
and counted against the collection's quotas, but one the sync keeps no copy of
(`worker_copied`), so a pass reads it in its source scan and drops it before any lease,
state read or worker request. A live source is one a person can register through the same
setup operations, which a paused one is not.
After seeding, the driver reads the registry back as a pass does and refuses a run whose
registered and eligible counts in any org are not the planned ones.

After setup the driver runs `--passes` sync passes in this process, each the pass the
`knowledge_source_sync` worker runs (`run_sync()` over every source), `--pass-interval`
seconds apart from start to start or back to back when a pass overruns. The server runs
with that worker off, so these are the only passes. It writes the fixture's fault table
(`--faults`, at most one fault per resource: the first resource of sources 1, 2, ... in
turn, then of source 0, then each source's second resource, so source 0's first resource
is the last first resource to take one) after the first pass at whose end every faulted
resource holds a stored copy, so each fault reaches a copy the sync keeps: the upstream's
denial retires it, and an `unsupported` copy lapses. The document names that pass, or that
the faults never went on.

`passes * pass_interval` plus `--setup-allowance` (setup and seeding together) may be at
most `STEP_BUDGET_SECONDS`, the workflow step's time, and the allowance plus one pass bound
(`knowledge_source_sync_max_pass_seconds`) and `PASS_START_MARGIN_SECONDS` at most that time
less `END_MARGIN_SECONDS`, so a setup that uses its whole allowance still leaves the first
pass room to start and run. Setup that runs past its allowance, or past the time that leaves
that room, stops the run. A pass that runs past `knowledge_source_sync_max_pass_seconds` is
cancelled and recorded as timed out, and no pass starts when one more such bound would end
past the step, less `END_MARGIN_SECONDS`; the document says why the run stopped early. Per
pass it records:

- every worker request a turn makes, timed from its authority read to its last check
  (`copy` reads content, `check` confirms access), and its answer: confirmed, or the
  refusal reason (`overloaded` is the worker's 429 or this process's channel share);
- each source's turn: its status (`raised:<ExceptionName>` for one that raised), whether
  it reached a pass bound, its time, the copies it wrote and retired, and the listing it
  recorded; a source with no turn in the pass is one whose turn never started (see
  `not_reached`), and a pass with such a source or a marked turn is cut;
- listing lapses: a source is served while its recorded listing is younger than
  `knowledge_source_acl_stale_seconds` at the pass's end; a lapse is a source that was
  served and is not; the served, unserved and never listed counts are also kept by org;
- the worker's own request counts by route and HTTP status, and its request durations;
- the pass's source scan (`sources.all_active_sources`, its time and rows) and its
  choice of the sources of active namespaces it reads (`source_sync._active`, its time
  and the sources it kept), which show what the registrations no pass serves cost each
  pass.

It writes one JSON document of fixed shape (`SCHEMA`, checked by `validate_metrics`) to
`--out` before setup, after setup and after every pass, replacing the last one whole, and
once more at the end, so a run stopped by its time limit keeps what it finished. It exits 1
only on a harness error (a setup step that did not answer `ok`, an HTTP failure, a pass
that raised, a fixture that could not be read, any other failure of the run) and records
the error in the document; capacity figures never fail the run.

    PYTHONPATH=$PWD .venv/bin/python bench/source_worker_copies.py \\
        --base-url http://127.0.0.1:7777 --harness "$FIXTURE/harness.json" \\
        --sources 40 --resources 20 --passes 6 --out source-worker-copies.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import sys
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final

import httpx

SCHEMA = "loom.bench.source_worker_copies.v1"
FAULT_KINDS = ("denied", "unsupported", "timeout", "unavailable", "slow")
KINDS = ("resource", "mapped")
SETUP_OPS = (
    "collection.create",
    "grants.create",
    "knowledge.source.worker_profiles",
    "knowledge.source.worker_approve",
    "knowledge.source.worker_enroll",
    "knowledge.source.worker_preview",
    "knowledge.source.worker_register",
)
# The setup answers a retry may clear: another proof or enrollment held the slot.
_RETRIED = frozenset({"overloaded", "timeout"})
_SETUP_ATTEMPTS = 5
_ADMIN = "capacity-admin"
# The most orgs a fixture serves (`--orgs` of `bench/source_worker_copies_fixture.py`).
MAX_ORGS = 16
# Every percentile summary has exactly these keys.
SUMMARY_KEYS = ("count", "mean", "p50", "p90", "p99", "max")
# The workflow's Measure step runs 75 minutes; setup gets `--setup-allowance` seconds of it
# (900 by default), the passes the rest.
STEP_BUDGET_SECONDS = 75 * 60
SETUP_ALLOWANCE_SECONDS = 15 * 60
# The mode of every registration beyond `--sources`: active, and never copied by the sync.
INELIGIBLE_MODE: Final = "live"
# Writers that seed registrations at once.
_SEED_CONCURRENCY = 8
# Kept back from the step for the final document and the process's exit.
END_MARGIN_SECONDS = 60
# Kept between setup's end and the first pass's start: the setup document, the sync hooks,
# the worker runtime and the first stats read.
PASS_START_MARGIN_SECONDS = 30


# --- pure parts ------------------------------------------------------------------------


@dataclass(frozen=True)
class Config:
    base_url: str
    harness: Path
    out: Path
    sources: int
    resources: int
    passes: int
    pass_interval: float
    refresh_interval: int
    faults: dict[str, int]
    registered: int = 0
    setup_allowance: float = SETUP_ALLOWANCE_SECONDS


def parse_faults(spec: str) -> dict[str, int]:
    """`denied=1,timeout=2` as {kind: count}, every kind present; '' or 'none' for none."""
    counts = dict.fromkeys(FAULT_KINDS, 0)
    spec = spec.strip()
    if spec in ("", "none"):
        return counts
    for part in spec.split(","):
        name, sep, value = part.strip().partition("=")
        if not sep or name not in counts:
            raise ValueError(f"unknown fault {name!r}; known: {', '.join(FAULT_KINDS)}")
        if not value.isdigit():
            raise ValueError(f"fault {name} needs a whole count, got {value!r}")
        counts[name] += int(value)
    return counts


def parse_config(argv: list[str] | None = None) -> Config:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base-url", required=True, help="The Loom server under test")
    parser.add_argument("--harness", required=True, help="The fixture's harness.json")
    parser.add_argument("--out", required=True, help="Where the metrics JSON goes")
    parser.add_argument("--sources", type=int, default=40, help="Worker sources, 1 to 2000")
    parser.add_argument("--resources", type=int, default=20, help="Resources per source, 1 to 240")
    parser.add_argument("--passes", type=int, default=6, help="Sync passes, 1 to 100")
    parser.add_argument(
        "--pass-interval",
        type=float,
        default=60.0,
        help="Seconds from one pass's start to the next's (0: back to back)",
    )
    parser.add_argument(
        "--refresh-interval",
        type=int,
        default=300,
        help="interval_seconds of the selected_refresh sources, 300 to 86400",
    )
    parser.add_argument(
        "--faults",
        default="denied=1,unsupported=1,timeout=1,unavailable=1,slow=2",
        help=f"Resources per fault kind ({', '.join(FAULT_KINDS)}), or 'none'",
    )
    parser.add_argument(
        "--registered",
        type=int,
        default=0,
        help="Live registrations beyond the sources, which no pass copies, 0 to 20000",
    )
    parser.add_argument(
        "--setup-allowance",
        type=float,
        default=float(SETUP_ALLOWANCE_SECONDS),
        help="Seconds for setup and seeding, at least 60 and at most 4410 less the sync"
        " max pass seconds (checked once the settings are read)",
    )
    args = parser.parse_args(argv)
    try:
        faults = parse_faults(args.faults)
    except ValueError as error:
        parser.error(str(error))
    checks = (
        (1 <= args.sources <= 2000, "--sources must be 1 to 2000"),
        (1 <= args.resources <= 240, "--resources must be 1 to 240"),
        (1 <= args.passes <= 100, "--passes must be 1 to 100"),
        (0 <= args.pass_interval <= 3600, "--pass-interval must be 0 to 3600"),
        (300 <= args.refresh_interval <= 86_400, "--refresh-interval must be 300 to 86400"),
        (0 <= args.registered <= 20_000, "--registered must be 0 to 20000"),
        (60 <= args.setup_allowance, "--setup-allowance must be at least 60"),
        (
            sum(faults.values()) <= args.sources * args.resources,
            "--faults names more resources than the sources select",
        ),
        (
            args.passes * args.pass_interval + args.setup_allowance <= STEP_BUDGET_SECONDS,
            "--passes times --pass-interval plus --setup-allowance must be at most "
            f"{STEP_BUDGET_SECONDS} seconds, the step's time",
        ),
    )
    for ok, message in checks:
        if not ok:
            parser.error(message)
    return Config(
        base_url=args.base_url.rstrip("/"),
        harness=Path(args.harness),
        out=Path(args.out),
        sources=args.sources,
        resources=args.resources,
        passes=args.passes,
        pass_interval=args.pass_interval,
        refresh_interval=args.refresh_interval,
        faults=faults,
        registered=args.registered,
        setup_allowance=args.setup_allowance,
    )


@dataclass(frozen=True)
class SourcePlan:
    index: int
    name: str
    collection: int
    mode: str
    kind: str
    resources: tuple[str, ...]
    # The position of the source's org in the fixture's `orgs`.
    org: int = 0


def resource_id(kind: str, source: int, resource: int) -> str:
    return f"urn:capacity:{kind}:s{source:05d}:r{resource:04d}"


def plan_sources(sources: int, resources: int, collections: int, orgs: int = 1) -> list[SourcePlan]:
    """Source `i` goes to org `i % orgs`. Its place in that org, `k = i // orgs`, sets its
    collection, mode and profile as source `k` of a one-org run would, so each org is laid
    out as one org is."""
    plans = []
    for i in range(sources):
        k = i // orgs
        kind = KINDS[(k // 2) % 2]
        plans.append(
            SourcePlan(
                index=i,
                name=f"cap{i:05d}",
                collection=k % collections,
                mode="snapshot" if k % 2 == 0 else "selected_refresh",
                kind=kind,
                resources=tuple(resource_id(kind, i, r) for r in range(resources)),
                org=i % orgs,
            )
        )
    return plans


def plan_faults(plans: list[SourcePlan], faults: dict[str, int]) -> dict[str, str]:
    """{resource id: fault}, deterministic: faults go in `FAULT_KINDS` order to the first
    resource of sources 1, 2, ..., then source 0, then the second resource of each, so each
    fault lands on its own source while there are sources enough."""
    order = [*plans[1:], *plans[:1]]
    slots = [plan.resources[r] for r in range(len(plans[0].resources)) for plan in order]
    wanted = [kind for kind in FAULT_KINDS for _ in range(faults.get(kind, 0))]
    if len(wanted) > len(slots):
        raise ValueError("more faults than resources")
    return dict(zip(slots, wanted, strict=False))


def percentile(sorted_values: list[float], q: float) -> float:
    """Nearest-rank percentile of an ascending list: the smallest value with at least
    q percent of the values at or below it."""
    if not sorted_values:
        raise ValueError("no values")
    if not 0 < q <= 100:
        raise ValueError("q must be in (0, 100]")
    rank = math.ceil(q / 100 * len(sorted_values))
    return sorted_values[rank - 1]


def summarize(values: Iterable[float]) -> dict[str, float | int | None]:
    ordered = sorted(values)
    if not ordered:
        return {"count": 0, "mean": None, "p50": None, "p90": None, "p99": None, "max": None}
    return {
        "count": len(ordered),
        "mean": round(sum(ordered) / len(ordered), 3),
        "p50": round(percentile(ordered, 50), 3),
        "p90": round(percentile(ordered, 90), 3),
        "p99": round(percentile(ordered, 99), 3),
        "max": round(ordered[-1], 3),
    }


def listing_state(
    listed: dict[str, str], names: Iterable[str], at: datetime, stale_seconds: int
) -> dict[str, list[str]]:
    """Which sources the mirror read gate serves at `at`: those whose recorded listing is
    younger than the stale window. `never` have recorded none."""
    window = timedelta(seconds=stale_seconds)
    state: dict[str, list[str]] = {"served": [], "unserved": [], "never": []}
    for name in names:
        stamp = listed.get(name, "")
        if not stamp:
            state["never"].append(name)
            continue
        when = datetime.fromisoformat(stamp)
        state["served" if at - when < window else "unserved"].append(name)
    return state


def listing_by_org(
    listing: dict[str, list[str]], org_of: dict[str, str], orgs: Iterable[str]
) -> dict[str, dict[str, int]]:
    """`listing`'s served, unserved and never listed counts in each of `orgs`, an org with
    no source counting zeros, as `setup.by_org` does. `org_of` maps each source to its
    org."""
    counts = {org: dict.fromkeys(("served", "unserved", "never"), 0) for org in orgs}
    for state, names in listing.items():
        for name in names:
            counts[org_of[name]][state] += 1
    return counts


@dataclass
class Exchange:
    """One worker request a turn made."""

    operation: str  # "copy" or "check"
    ms: float
    outcome: str  # "confirmed" or the refusal reason


@dataclass
class TurnRecord:
    source: str
    status: str
    cut: bool
    changed: int
    removed: int
    seconds: float


@dataclass
class PassRecord:
    index: int
    started_s: float
    seconds: float
    # The sources the pass had to visit: one without a turn is one it did not reach.
    sources: int
    exchanges: list[Exchange] = field(default_factory=list)
    turns: list[TurnRecord] = field(default_factory=list)
    errors: int = 0
    listing: dict[str, list[str]] = field(default_factory=dict)
    # The listing's counts in each org (`listing_by_org`).
    listing_orgs: dict[str, dict[str, int]] = field(default_factory=dict)
    lapsed: list[str] = field(default_factory=list)
    worker_counts: dict[str, dict[str, int]] = field(default_factory=dict)
    worker_ms: dict[str, list[float]] = field(default_factory=dict)
    # The pass ran past `knowledge_source_sync_max_pass_seconds` and was cancelled.
    timed_out: bool = False
    # The fixture's faults applied during the pass.
    faults_on: bool = False
    # The pass's source scan: its time and the active rows it read.
    scan_seconds: float = 0.0
    scan_rows: int = 0
    # Choosing the sources the pass syncs from those rows: its time and how many it kept.
    select_seconds: float = 0.0
    usable: int = 0


@dataclass
class RunState:
    """How the run went as a whole: why it stopped early, if it did, and when faults began."""

    stopped: str = ""  # "", "setup_time" or "step_time"
    faults_planned: int = 0
    # The pass after which the faults were switched on; None while they never were.
    faults_on_after_pass: int | None = None


def faults_ready(
    faults: dict[str, str],
    owner: dict[str, str],
    stored: dict[str, set[str]],
    digest: Callable[[str], str],
) -> bool:
    """Whether every faulted resource holds a stored copy, so each fault reaches a copy the
    sync already keeps rather than a resource it has yet to read. `owner` maps a resource to
    its source's name, and `stored` a source to the digests of its stored copies."""
    return bool(faults) and all(
        digest(resource) in stored.get(owner[resource], set()) for resource in faults
    )


def _exchange_summary(exchanges: list[Exchange], operation: str) -> dict[str, Any]:
    mine = [e for e in exchanges if e.operation == operation]
    return {
        "attempted": len(mine),
        "confirmed": sum(e.outcome == "confirmed" for e in mine),
        "outcomes": dict(sorted(Counter(e.outcome for e in mine).items())),
        "latency_ms": summarize(e.ms for e in mine if e.outcome == "confirmed"),
    }


def _worker_429(counts: dict[str, dict[str, int]]) -> int:
    return sum(statuses.get("429", 0) for statuses in counts.values())


def not_reached(record: PassRecord) -> int:
    """Sources whose turn never started: the mirrored phase's time ran out before them (it
    stops starting turns once its budget is spent, which `PassResult.cut` does not record),
    or another copy held the source's lease (not counted in `errors`) or taking it failed
    (counted there), or the pass ran past its bound and the sources after the cancelled
    turn never began. A turn that raised was reached and recorded."""
    return max(0, record.sources - len({t.source for t in record.turns}))


def pass_cut(record: PassRecord) -> bool:
    """A source the pass did not reach (see `not_reached`), or a turn the pass bound cut."""
    return not_reached(record) > 0 or any(t.cut for t in record.turns)


def pass_metrics(record: PassRecord) -> dict[str, Any]:
    exchanges = record.exchanges
    return {
        "index": record.index,
        "started_s": round(record.started_s, 3),
        "seconds": round(record.seconds, 3),
        "cut": pass_cut(record),
        "sources_not_reached": not_reached(record),
        "timed_out": record.timed_out,
        "faults_on": record.faults_on,
        "scan": {
            "seconds": round(record.scan_seconds, 3),
            "rows": record.scan_rows,
            "select_seconds": round(record.select_seconds, 3),
            "usable": record.usable,
        },
        "errors": record.errors,
        "turns": len(record.turns),
        "turn_seconds": summarize(t.seconds for t in record.turns),
        "turn_statuses": dict(sorted(Counter(t.status for t in record.turns).items())),
        "pass_bound_marks": sum(t.cut for t in record.turns),
        "copies": _exchange_summary(exchanges, "copy"),
        "checks": _exchange_summary(exchanges, "check"),
        "confirmed": sum(e.outcome == "confirmed" for e in exchanges),
        "written": sum(t.changed for t in record.turns),
        "retired": sum(t.removed for t in record.turns),
        "overloaded": sum(e.outcome == "overloaded" for e in exchanges),
        "listing": {
            "served": len(record.listing.get("served", [])),
            "unserved": len(record.listing.get("unserved", [])),
            "never": len(record.listing.get("never", [])),
            "lapses": len(record.lapsed),
            "lapsed_sources": sorted(record.lapsed),
            "by_org": record.listing_orgs,
        },
        "worker": {
            "counts": record.worker_counts,
            "status_429": _worker_429(record.worker_counts),
            "latency_ms": {
                route: summarize(values) for route, values in sorted(record.worker_ms.items())
            },
        },
    }


def build_metrics(
    *,
    config: Config,
    environment: dict[str, Any],
    setup: dict[str, Any],
    passes: list[PassRecord],
    errors: list[str],
    state: RunState | None = None,
) -> dict[str, Any]:
    state = state or RunState()
    exchanges = [e for p in passes for e in p.exchanges]
    worker_ms: dict[str, list[float]] = {}
    for p in passes:
        for route, values in p.worker_ms.items():
            worker_ms.setdefault(route, []).extend(values)
    settings = asdict(config)
    settings["harness"], settings["out"] = str(config.harness), str(config.out)
    return {
        "schema": SCHEMA,
        "config": settings,
        "environment": environment,
        "setup": setup,
        "run": {
            "passes_run": len(passes),
            "stopped": state.stopped,
            "timed_out_passes": sum(p.timed_out for p in passes),
            "faults_planned": state.faults_planned,
            "faults_on_after_pass": state.faults_on_after_pass,
        },
        "passes": [pass_metrics(p) for p in passes],
        "totals": {
            "passes": len(passes),
            "copy_latency_ms": summarize(
                e.ms for e in exchanges if e.operation == "copy" and e.outcome == "confirmed"
            ),
            "check_latency_ms": summarize(
                e.ms for e in exchanges if e.operation == "check" and e.outcome == "confirmed"
            ),
            "confirmed": sum(e.outcome == "confirmed" for e in exchanges),
            "errors": sum(p.errors for p in passes),
            "written": sum(t.changed for p in passes for t in p.turns),
            "retired": sum(t.removed for p in passes for t in p.turns),
            "outcomes": dict(sorted(Counter(e.outcome for e in exchanges).items())),
            "overloaded": sum(e.outcome == "overloaded" for e in exchanges),
            "worker_429": sum(_worker_429(p.worker_counts) for p in passes),
            "worker_latency_ms": {
                route: summarize(values) for route, values in sorted(worker_ms.items())
            },
            "pass_bound_marks": sum(t.cut for p in passes for t in p.turns),
            "passes_cut": sum(pass_cut(p) for p in passes),
            "sources_not_reached": sum(not_reached(p) for p in passes),
            "turn_seconds": summarize(t.seconds for p in passes for t in p.turns),
            "lapses": sum(len(p.lapsed) for p in passes),
            "scan_seconds": summarize(p.scan_seconds for p in passes),
            "select_seconds": summarize(p.select_seconds for p in passes),
        },
        "harness_errors": list(errors),
    }


_TOP = {
    "schema": str,
    "config": dict,
    "environment": dict,
    "setup": dict,
    "run": dict,
    "passes": list,
    "totals": dict,
    "harness_errors": list,
}
_PASS = {
    "index": int,
    "started_s": float,
    "seconds": float,
    "cut": bool,
    "sources_not_reached": int,
    "timed_out": bool,
    "faults_on": bool,
    "scan": dict,
    "errors": int,
    "turns": int,
    "turn_seconds": dict,
    "turn_statuses": dict,
    "pass_bound_marks": int,
    "copies": dict,
    "checks": dict,
    "confirmed": int,
    "written": int,
    "retired": int,
    "overloaded": int,
    "listing": dict,
    "worker": dict,
}
_TOTALS = {
    "passes": int,
    "copy_latency_ms": dict,
    "check_latency_ms": dict,
    "confirmed": int,
    "errors": int,
    "written": int,
    "retired": int,
    "outcomes": dict,
    "overloaded": int,
    "worker_429": int,
    "worker_latency_ms": dict,
    "pass_bound_marks": int,
    "passes_cut": int,
    "sources_not_reached": int,
    "turn_seconds": dict,
    "lapses": int,
    "scan_seconds": dict,
    "select_seconds": dict,
}


_RUN: dict[str, type | tuple[type, ...]] = {
    "passes_run": int,
    "stopped": str,
    "timed_out_passes": int,
    "faults_planned": int,
    "faults_on_after_pass": (int, type(None)),
}


def _is(item: object, kind: type) -> bool:
    """`item` is a `kind`: a whole number is a valid float, and a bool is never a number."""
    if isinstance(item, bool):
        return kind is bool
    if kind is float:
        return isinstance(item, (int, float))
    return isinstance(item, kind)


def _check_fields(where: str, value: Any, fields: dict[str, Any]) -> list[str]:
    if not isinstance(value, dict):
        return [f"{where}: not an object"]
    problems = (
        [f"{where}: keys {sorted(value)} != {sorted(fields)}"] if set(value) != set(fields) else []
    )
    for name, kind in fields.items():
        if name not in value:
            continue
        item = value[name]
        kinds = kind if isinstance(kind, tuple) else (kind,)
        if not any(_is(item, one) for one in kinds):
            names = " or ".join(one.__name__ for one in kinds)
            problems.append(f"{where}.{name}: expected {names}")
    return problems


def _check_summary(where: str, value: Any) -> list[str]:
    if not isinstance(value, dict) or tuple(value) != SUMMARY_KEYS:
        return [f"{where}: summary keys must be {SUMMARY_KEYS}"]
    return []


def validate_metrics(doc: Any) -> list[str]:
    """Every way `doc` departs from the fixed shape; empty when it conforms."""
    problems = _check_fields("metrics", doc, _TOP)
    if problems:
        return problems
    if doc["schema"] != SCHEMA:
        problems.append(f"schema: expected {SCHEMA}")
    problems += _check_fields("run", doc["run"], _RUN)
    for i, entry in enumerate(doc["passes"]):
        where = f"passes[{i}]"
        found = _check_fields(where, entry, _PASS)
        problems += found
        if found:
            continue
        problems += _check_summary(f"{where}.turn_seconds", entry["turn_seconds"])
        for part in ("copies", "checks"):
            problems += _check_summary(f"{where}.{part}.latency_ms", entry[part].get("latency_ms"))
        for route, summary in entry["worker"].get("latency_ms", {}).items():
            problems += _check_summary(f"{where}.worker.latency_ms.{route}", summary)
    totals = doc["totals"]
    problems += _check_fields("totals", totals, _TOTALS)
    if not problems:
        names = (
            "copy_latency_ms",
            "check_latency_ms",
            "turn_seconds",
            "scan_seconds",
            "select_seconds",
        )
        for name in names:
            problems += _check_summary(f"totals.{name}", totals[name])
        if totals["passes"] != len(doc["passes"]):
            problems.append("totals.passes: does not match the pass list")
    return problems


# --- the run ---------------------------------------------------------------------------


class HarnessError(Exception):
    """A step of the harness itself failed; the run's figures are incomplete."""


class _Setup:
    """The setup operations over HTTP, each timed and its answer recorded."""

    def __init__(self, client: Any) -> None:
        self.client = client
        self.ms: dict[str, list[float]] = {op: [] for op in SETUP_OPS}
        self.statuses: dict[str, Counter[str]] = {op: Counter() for op in SETUP_OPS}
        self.retries = 0

    async def call(self, op: str, org: str, bearer: str, body: dict[str, Any]) -> dict[str, Any]:
        payload = {"org": org, **body}
        for attempt in range(_SETUP_ATTEMPTS):
            started = time.perf_counter()
            response = await self.client.post(
                f"/v1/{op}",
                json=payload,
                headers={
                    "Authorization": f"Bearer {bearer}",
                    # This harness's own client keeps no session content, so it declares
                    # protection as the integration witnesses' clients do.
                    "X-Loom-Session-Protection": "v1",
                },
            )
            self.ms[op].append((time.perf_counter() - started) * 1000)
            last = attempt == _SETUP_ATTEMPTS - 1
            if response.status_code == 429 and not last:
                # Loom's own rate limit: wait as it asks, then send the same request again.
                self.statuses[op]["http_429"] += 1
                self.retries += 1
                await asyncio.sleep(float(response.headers.get("retry-after", "1")))
                continue
            if response.status_code != 200:
                self.statuses[op][f"http_{response.status_code}"] += 1
                raise HarnessError(f"{op}: HTTP {response.status_code}: {response.text[:300]}")
            answer = response.json()
            status = str(answer.get("status", "ok"))
            self.statuses[op][status] += 1
            if status == "ok":
                return answer
            if status not in _RETRIED or last:
                raise HarnessError(f"{op}: answered {status!r} for {org}/{body.get('namespace')}")
            self.retries += 1
            await asyncio.sleep(0.5 * (attempt + 1))
        raise AssertionError("unreachable")

    def report(self, seconds: float, sources: int, resources: int) -> dict[str, Any]:
        return {
            "seconds": round(seconds, 3),
            "sources": sources,
            "resources": resources,
            "retries": self.retries,
            "ops": {
                op: {
                    "statuses": dict(sorted(self.statuses[op].items())),
                    "latency_ms": summarize(self.ms[op]),
                }
                for op in SETUP_OPS
            },
        }


def _bearer(subject: str, org: str, namespaces: list[str], role: str) -> str:
    """A personal sign-in with a session id, which worker setup needs."""
    from server.auth.jwt import mint_token

    return mint_token(
        subject,
        org,
        namespaces,
        [role],
        is_service_account=False,
        session_id=uuid.uuid4().hex,
        ttl_seconds=4 * 3600,
    )


def collection_name(index: int) -> str:
    return f"col-capacity-{index:03d}"


async def _seed_identities(org: str, subjects: list[str]) -> None:
    """Directory contacts for the sign-ins, as trusted fixture inputs: an owner's standing
    and the setup caller check resolve each subject through them."""
    from server.core.ch import get_client, set_query_tag

    set_query_tag("bench.source_worker_copies.identities")
    rows = [
        {
            "org": org,
            "namespace": f"identity-{subject}",
            "owner_email": subject,
            "contact_email": f"{subject}@example.test",
            "password_hash": "",
            "active": True,
        }
        for subject in subjects
    ]
    await get_client().insert("loom.namespaces", rows)


def harness_orgs(harness: dict[str, Any]) -> list[str]:
    """The fixture's orgs in order: at least one, at most `MAX_ORGS`, each named once."""
    orgs = harness["orgs"]
    if (
        not isinstance(orgs, list)
        or not 1 <= len(orgs) <= MAX_ORGS
        or not all(isinstance(org, str) and org for org in orgs)
        or len(set(orgs)) != len(orgs)
    ):
        raise ValueError(f"orgs must be 1 to {MAX_ORGS} distinct names")
    return orgs


def admin_name(org_index: int) -> str:
    """The administrator of the fixture's org at `org_index`, distinct across orgs."""
    return f"{_ADMIN}-{org_index:02d}" if org_index else _ADMIN


async def _setup_org(
    setup: _Setup, harness: dict[str, Any], org_index: int, org: str
) -> tuple[dict[tuple[int, int], str], dict[tuple[int, int, str], str]]:
    """One org's collections, grants, approvals and accounts, as its administrator and
    owners would set them up. Returns the owners' tokens by (org_index, collection) and
    the accounts' connection ids by (org_index, collection, kind) for its registrations."""
    collections = int(harness["collections"])
    worker_id, digests = harness["worker_id"], harness["profiles"]
    mine = [a for a in harness["accounts"] if a["org"] == org]
    owners = {a["collection"]: a["owner"] for a in mine}
    accounts = {(org_index, a["collection"], a["kind"]): a["connection_id"] for a in mine}
    if len(accounts) != collections * len(KINDS):
        raise HarnessError(
            f"harness.json: expected one account per collection and profile in {org}"
        )
    await _seed_identities(org, [admin_name(org_index), *owners.values()])
    admin = _bearer(admin_name(org_index), org, ["*"], "org_admin")
    owner_tokens = {
        (org_index, c): _bearer(owners[c], org, [collection_name(c)], "writer")
        for c in range(collections)
    }
    for c in range(collections):
        ns = collection_name(c)
        await setup.call("collection.create", org, admin, {"namespace": ns})
        await setup.call(
            "grants.create", org, admin, {"namespace": ns, "subject": owners[c], "role": "writer"}
        )
        listed = await setup.call("knowledge.source.worker_profiles", org, admin, {"namespace": ns})
        offered = {(p["worker_id"], p["profile_digest"]): p for p in listed["profiles"]}
        for kind in KINDS:
            profile = offered.get((worker_id, digests[kind]))
            if profile is None or "snapshot" not in profile["provisioned_modes"]:
                raise HarnessError(f"{org}/{ns}: the {kind} profile is not provisioned")
            await setup.call(
                "knowledge.source.worker_approve",
                org,
                admin,
                {
                    "namespace": ns,
                    "worker_id": worker_id,
                    "profile_digest": digests[kind],
                    "modes": ["live", "snapshot", "selected_refresh"],
                    "expected_generation": profile["approval_generation"],
                },
            )
        for kind in KINDS:
            await setup.call(
                "knowledge.source.worker_enroll",
                org,
                owner_tokens[(org_index, c)],
                {
                    "namespace": ns,
                    "worker_id": worker_id,
                    "profile_digest": digests[kind],
                    "connection_id": accounts[(org_index, c, kind)],
                    "connection_generation": "1",
                },
            )
    return owner_tokens, accounts


async def run_setup(
    config: Config,
    harness: dict[str, Any],
    orgs: list[str],
    plans: list[SourcePlan],
    client: Any,
) -> _Setup:
    setup = _Setup(client)
    worker_id, digests = harness["worker_id"], harness["profiles"]
    owner_tokens: dict[tuple[int, int], str] = {}
    accounts: dict[tuple[int, int, str], str] = {}
    for k, org in enumerate(orgs):
        tokens, linked = await _setup_org(setup, harness, k, org)
        owner_tokens |= tokens
        accounts |= linked
    for plan in plans:
        body: dict[str, Any] = {
            "namespace": collection_name(plan.collection),
            "name": plan.name,
            "worker_id": worker_id,
            "profile_digest": digests[plan.kind],
            "connection_id": accounts[(plan.org, plan.collection, plan.kind)],
            "mode": plan.mode,
            "selection": [{"type": "resource", "id": rid} for rid in plan.resources],
        }
        if plan.mode == "selected_refresh":
            body["interval_seconds"] = config.refresh_interval
        org, token = orgs[plan.org], owner_tokens[(plan.org, plan.collection)]
        preview = await setup.call("knowledge.source.worker_preview", org, token, body)
        await setup.call(
            "knowledge.source.worker_register",
            org,
            token,
            {**body, "fingerprint": preview["fingerprint"], "evidence": preview["evidence"]},
        )
    return setup


def require_seed_room(config: Config, collections: int, quota: int, orgs: int = 1) -> None:
    """Refuse extra registrations the product would not have taken: each copies a source
    of its own org's collection, and no collection may hold more than its owner's quota of
    sources on a person's account (the lesser of the namespace and per-person bounds).
    Sources and registrations go round-robin over the orgs and then over each org's
    collections, so the first collection of the first org holds the most of both."""
    if not config.registered:
        return
    spread = orgs * collections
    if config.sources < spread:
        raise HarnessError(
            f"--registered needs at least one source per collection ({collections}"
            f" in each of {orgs} orgs)"
        )
    most = math.ceil(config.sources / spread) + math.ceil(config.registered / spread)
    if most > quota:
        raise HarnessError(
            f"a collection would hold {most} sources, past its quota of {quota}"
            " (LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_NAMESPACE or _PER_PERSON)"
        )


def registration_name(index: int) -> str:
    return f"reg{index:05d}"


def seed_rows(config: Config, plans: list[SourcePlan], templates: dict[int, Any]) -> Iterator[Any]:
    """The `--registered` rows, in order: registration `j` copies the binding of the source
    `templates[j % len(templates)]` was registered as, in `INELIGIBLE_MODE`, through the row
    encoder `knowledge.source.worker_register` uses. `templates` holds the first source of
    each collection of each org, sources `0` to `orgs * collections - 1`, so registration
    `j` lands in org `j % orgs` and collection `(j // orgs) % collections`."""
    from server.knowledge.domain.mcp_identity import ResourceIdentity
    from server.knowledge.domain.mcp_worker_setup import checked_worker_selection
    from server.knowledge.domain.mcp_worker_source import (
        WorkerSourceConfig,
        decode_worker_source,
        encode_worker_source,
    )

    spread = len(templates)
    # Only the selection, name and id vary by row; each collection's config is built once.
    settled = {
        t: WorkerSourceConfig.model_validate(
            {
                **decode_worker_source(src)[0].model_dump(),
                "mode": INELIGIBLE_MODE,
                "interval_seconds": None,
            }
        )
        for t, src in templates.items()
    }
    for j in range(config.registered):
        t = j % spread
        source = templates[t]
        kind = plans[t].kind
        # The selection check the registration makes of what it is sent.
        selection = checked_worker_selection(
            tuple(
                ResourceIdentity(type="resource", id=resource_id(kind, config.sources + j, r))
                for r in range(config.resources)
            ),
            INELIGIBLE_MODE,
        )
        yield encode_worker_source(
            org=source.org,
            namespace=source.namespace,
            name=registration_name(j),
            source_id=uuid.uuid4(),
            owner=source.owner_subject,
            config=settled[t],
            selection=selection,
        )


async def seed_registrations(
    config: Config, harness: dict[str, Any], orgs: list[str], plans: list[SourcePlan]
) -> dict[str, Any]:
    """Write the `--registered` rows with the store writer `knowledge.source.worker_register`
    calls, then read the registry back as a pass does and count what it holds, in all and
    in each org."""
    from server.core.ch import set_query_tag
    from server.knowledge.store import sources as store

    set_query_tag("bench.source_worker_copies.seed")
    collections = int(harness["collections"])
    started = time.monotonic()
    templates: dict[int, Any] = {}
    if config.registered:
        for t in range(len(orgs) * collections):
            plan = plans[t]
            found = await store.get_source(
                orgs[plan.org], collection_name(plan.collection), plan.name
            )
            if found is None:
                raise HarnessError(f"{plan.name}: not registered, so nothing to copy")
            templates[t] = found
    # Each row is built only when a writer takes it, never all of them up front.
    rows = seed_rows(config, plans, templates)

    async def writer() -> None:
        for row in rows:
            await store.insert_worker_registration(row)

    await asyncio.gather(*(writer() for _ in range(_SEED_CONCURRENCY)))
    by_org = await _registry_counts(orgs)
    seconds = time.monotonic() - started
    counts = {
        "registered": sum(c["registered"] for c in by_org.values()),
        "eligible": sum(c["eligible"] for c in by_org.values()),
        "ineligible": config.registered,
        "ineligible_mode": INELIGIBLE_MODE,
        "seeding_seconds": round(seconds, 3),
        "by_org": by_org,
    }
    for k, org in enumerate(orgs):
        planned = planned_in_org(config, plans, k, len(orgs))
        held = (by_org[org]["registered"], by_org[org]["eligible"])
        if held != planned:
            raise HarnessError(
                f"{org} holds {held[0]} registrations, {held[1]} eligible;"
                f" planned {planned[0]}, {planned[1]} eligible"
            )
    return counts


def planned_in_org(
    config: Config, plans: list[SourcePlan], org_index: int, orgs: int
) -> tuple[int, int]:
    """The registrations and eligible sources the run plans in one org: its sources, and
    registration `j` lands in org `j % orgs`."""
    eligible = sum(plan.org == org_index for plan in plans)
    return eligible + len(range(org_index, config.registered, orgs)), eligible


async def _registry_counts(orgs: list[str]) -> dict[str, dict[str, int]]:
    """Each org's active registrations and the eligible ones, read as a pass reads them."""
    from server.knowledge.domain.mcp_worker_source import worker_copied
    from server.knowledge.store import sources as store

    by_org = {org: {"registered": 0, "eligible": 0} for org in orgs}
    for source in await store.all_active_sources():
        if source.org in by_org:
            by_org[source.org]["registered"] += 1
            by_org[source.org]["eligible"] += worker_copied(source)
    return by_org


class _Recorder:
    """Times each worker request and each turn the sync makes in this process, and keeps
    each source's last listing and stored copies as its turns report them."""

    def __init__(self) -> None:
        self.current: PassRecord | None = None
        self.listed: dict[str, str] = {}
        # Per source, the resource digests whose copy its last finished turn holds.
        self.stored: dict[str, set[str]] = {}

    def timed_turn(
        self, turn: Callable[..., Awaitable[Any]], listed_key: str, copies_key: str
    ) -> Callable[..., Awaitable[Any]]:
        """`turn`, recording each call in the current pass. A turn that raises (the sync
        records it as the source's failed turn) is still a turn the pass reached."""

        async def timed(src: Any, state: Any, run: Any) -> Any:
            started = time.perf_counter()
            result: Any = None
            raised = ""
            try:
                result = await turn(src, state, run)
                listed = str(result.kind_state.get(listed_key) or "")
                if listed:
                    self.listed[src.name] = listed
                copies = result.kind_state.get(copies_key) or {}
                # A stored copy's entry carries its digest; one with no copy has none.
                self.stored[src.name] = {
                    resource
                    for resource, entry in copies.items()
                    if isinstance(entry, dict) and "sha" in entry
                }
                return result
            except BaseException as error:
                raised = f"raised:{type(error).__name__}"
                raise
            finally:
                if self.current is not None:
                    self.current.turns.append(
                        TurnRecord(
                            src.name,
                            raised or result.status,
                            not raised and result.cut,
                            0 if raised else result.changed,
                            0 if raised else result.removed,
                            time.perf_counter() - started,
                        )
                    )

        return timed

    def install(self) -> Callable[[], None]:
        from server.knowledge.app import source_sync_worker as worker
        from server.knowledge.app.mcp_worker_read import WorkerReadRefused
        from server.knowledge.domain.mcp_worker_source import WORKER_COPIES

        exchange, turn = worker._Turn._exchange, worker.turn
        recorder = self

        async def timed_exchange(self: Any, item: Any, *, content: bool) -> Any:
            started, outcome = time.perf_counter(), "confirmed"
            try:
                return await exchange(self, item, content=content)
            except WorkerReadRefused as refusal:
                # The upstream's own refusal of the account is the one denial that retires.
                upstream = refusal.reason == "denied" and refusal.upstream_access
                outcome = "denied_upstream" if upstream else str(refusal.reason)
                raise
            except BaseException as error:
                outcome = f"raised:{type(error).__name__}"
                raise
            finally:
                if recorder.current is not None:
                    recorder.current.exchanges.append(
                        Exchange(
                            "copy" if content else "check",
                            (time.perf_counter() - started) * 1000,
                            outcome,
                        )
                    )

        worker._Turn._exchange = timed_exchange
        worker.turn = self.timed_turn(turn, worker._LISTED, WORKER_COPIES)
        restore_scan = self.install_scan()

        def restore() -> None:
            worker._Turn._exchange = exchange
            worker.turn = turn
            restore_scan()

        return restore

    def install_scan(self) -> Callable[[], None]:
        """Time the pass's source scan and its choice of the sources it syncs."""
        from server.knowledge.app import source_sync as sync
        from server.knowledge.store import sources as store

        scan, choose, recorder = store.all_active_sources, sync._active, self

        async def timed_scan(*args: Any, **kwargs: Any) -> Any:
            started = time.perf_counter()
            found = await scan(*args, **kwargs)
            if recorder.current is not None:
                recorder.current.scan_seconds += time.perf_counter() - started
                recorder.current.scan_rows += len(found)
            return found

        async def timed_choose(found: Any) -> Any:
            started = time.perf_counter()
            usable = await choose(found)
            if recorder.current is not None:
                recorder.current.select_seconds += time.perf_counter() - started
                recorder.current.usable += len(usable)
            return usable

        store.all_active_sources = timed_scan
        sync._active = timed_choose

        def restore() -> None:
            store.all_active_sources = scan
            sync._active = choose

        return restore


async def _worker_stats(client: Any, url: str) -> dict[str, Any]:
    response = await client.get(url)
    response.raise_for_status()
    return response.json()


@dataclass
class PassLoop:
    """What the pass loop runs against: the sync, the worker's stats, the clock's limits and
    the fault table it switches on. Tests stand in for the sync and the stats."""

    sync: Callable[[], Awaitable[Any]]
    stats: Callable[[], Awaitable[dict[str, Any]]]
    recorder: _Recorder
    digest: Callable[[str], str]
    max_pass_seconds: float
    stale_seconds: int
    # Monotonic time by which the last pass must have ended.
    deadline: float
    faults: dict[str, str]
    faults_file: Path
    # The fixture's org names, by a plan's `org`, for the listing counts by org.
    orgs: tuple[str, ...]


async def drive_passes(
    config: Config,
    plans: list[SourcePlan],
    loop: PassLoop,
    state: RunState,
    passes: list[PassRecord],
    on_pass: Callable[[], None],
) -> None:
    """Run the passes, appending each to `passes` and calling `on_pass` after it.

    A pass that runs past the sync's own pass bound is cancelled and recorded as timed out.
    No pass starts when one more could end past `loop.deadline`. The faults go on after the
    first pass at whose end every faulted resource holds a stored copy."""
    recorder, names = loop.recorder, [plan.name for plan in plans]
    owner = {resource: plan.name for plan in plans for resource in plan.resources}
    org_of = {plan.name: loop.orgs[plan.org] for plan in plans}
    state.faults_planned = len(loop.faults)
    served_before: set[str] = set()
    await loop.stats()  # what setup sent is not the first pass's
    origin = time.monotonic()
    for index in range(config.passes):
        start_at = max(time.monotonic(), origin + index * config.pass_interval)
        if start_at + loop.max_pass_seconds > loop.deadline:
            state.stopped = "step_time"
            return
        await asyncio.sleep(start_at - time.monotonic())
        record = PassRecord(
            index=index,
            started_s=time.monotonic() - origin,
            seconds=0,
            sources=len(plans),
            faults_on=state.faults_on_after_pass is not None,
        )
        recorder.current = record
        started = time.monotonic()
        limit = asyncio.timeout(loop.max_pass_seconds)
        try:
            async with limit:
                result = await loop.sync()
            record.errors = len(result.errors)
        except TimeoutError as error:
            if not limit.expired():  # a timeout inside the pass, not the pass's own bound
                raise HarnessError(f"pass {index} raised TimeoutError: {error}") from error
            record.timed_out = True
        except Exception as error:  # any other failure of a pass is the harness's error
            raise HarnessError(f"pass {index} raised {type(error).__name__}: {error}") from error
        finally:
            recorder.current = None
        record.seconds = time.monotonic() - started
        record.listing = listing_state(
            recorder.listed, names, datetime.now(UTC), loop.stale_seconds
        )
        record.listing_orgs = listing_by_org(record.listing, org_of, loop.orgs)
        served = set(record.listing["served"])
        record.lapsed = sorted(served_before - served)
        served_before = served
        stats = await loop.stats()
        record.worker_counts = stats["counts"]
        record.worker_ms = stats["duration_ms"]
        if state.faults_on_after_pass is None and faults_ready(
            loop.faults, owner, recorder.stored, loop.digest
        ):
            loop.faults_file.write_text(json.dumps(loop.faults, indent=2))
            state.faults_on_after_pass = index
        passes.append(record)
        on_pass()
        print(json.dumps(pass_metrics(record)["listing"] | {"pass": index}), flush=True)


async def run_passes(
    config: Config,
    harness: dict[str, Any],
    orgs: list[str],
    plans: list[SourcePlan],
    client: Any,
    state: RunState,
    passes: list[PassRecord],
    on_pass: Callable[[], None],
    deadline: float,
) -> None:
    """The passes against this process's sync and the fixture's worker."""
    from server.core.ch import set_query_tag
    from server.knowledge.app.mcp_worker_runtime import source_worker_runtime
    from server.knowledge.app.source_sync import run_sync
    from server.knowledge.domain.mcp_identity import resource_digest
    from server.settings import settings

    set_query_tag("bench.source_worker_copies.passes")
    recorder = _Recorder()
    restore = recorder.install()
    loop = PassLoop(
        sync=run_sync,
        stats=lambda: _worker_stats(client, harness["stats_url"]),
        recorder=recorder,
        digest=resource_digest,
        max_pass_seconds=float(settings.knowledge_source_sync_max_pass_seconds),
        stale_seconds=int(settings.knowledge_source_acl_stale_seconds),
        deadline=deadline,
        faults=plan_faults(plans, config.faults),
        faults_file=Path(harness["faults_file"]),
        orgs=tuple(orgs),
    )
    try:
        async with source_worker_runtime(settings.knowledge_source_worker_routes_file):
            await drive_passes(config, plans, loop, state, passes, on_pass)
    finally:
        restore()


def _environment(harness: dict[str, Any]) -> dict[str, Any]:
    from server.settings import settings

    names = (
        "knowledge_source_worker_copies_enabled",
        "knowledge_source_acl_stale_seconds",
        "knowledge_source_sync_interval_seconds",
        "knowledge_source_sync_max_pass_seconds",
        "knowledge_source_mirror_documents_per_pass",
        "knowledge_source_worker_live_timeout_s",
        "knowledge_source_worker_copy_concurrency",
        "knowledge_source_worker_turn_concurrency",
    )
    return {
        "loom": {name: getattr(settings, name) for name in names},
        "worker": harness.get("worker", {}),
        "python": sys.version.split()[0],
    }


def require_setup_room(setup_allowance: float, max_pass_seconds: float) -> None:
    """Refuse a setup allowance that would leave no room for the first pass's start margin
    and one pass bound before the step ends: such a run could start no pass, and its
    allowance could outlast the step."""
    room = STEP_BUDGET_SECONDS - END_MARGIN_SECONDS - max_pass_seconds - PASS_START_MARGIN_SECONDS
    if setup_allowance > room:
        raise HarnessError(
            f"--setup-allowance {setup_allowance} s leaves no {max_pass_seconds} s pass"
            f" before the step ends; at most {room} s"
        )


def setup_limit(allowance: float, deadline: float, now: float, max_pass_seconds: float) -> float:
    """Seconds setup may run from `now`: its allowance, and no later than leaves the first
    pass its start margin and one pass bound before `deadline`."""
    return min(allowance, deadline - now - max_pass_seconds - PASS_START_MARGIN_SECONDS)


def _require_worker_room(environment: dict[str, Any]) -> None:
    """Refuse a copy concurrency times the turn concurrency past the worker's per-org read
    limit: a pass with more requests in flight than that limit answers `overloaded`, which
    would read as a figure, not as a misconfigured run. The product bounds a pass's
    requests over all the orgs, so it bounds each org's against the worker's limit too."""
    concurrency = environment["loom"]["knowledge_source_worker_copy_concurrency"]
    turns = environment["loom"]["knowledge_source_worker_turn_concurrency"]
    per_org = environment["worker"].get("concurrent_per_org")
    if per_org is not None and concurrency * turns > per_org:
        raise HarnessError(
            f"LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_CONCURRENCY {concurrency} times"
            f" LOOM_KNOWLEDGE_SOURCE_WORKER_TURN_CONCURRENCY {turns} exceeds the"
            f" worker's concurrent_per_org {per_org}"
        )


def write_metrics(path: Path, doc: dict[str, Any]) -> None:
    """Replace `path` whole with `doc`: a reader, or a run stopped mid-write, sees the
    previous document or this one, never part of one."""
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(doc, indent=2) + "\n")
    os.replace(temporary, path)


async def _run(config: Config, orgs: list[str]) -> dict[str, Any]:
    """The run, over `orgs`: the harness's org list, which `main` checked before it
    connected for them."""
    deadline = time.monotonic() + STEP_BUDGET_SECONDS - END_MARGIN_SECONDS
    errors: list[str] = []
    environment: dict[str, Any] = {}
    setup_report: dict[str, Any] = {}
    passes: list[PassRecord] = []
    state = RunState()

    def snapshot() -> dict[str, Any]:
        return build_metrics(
            config=config,
            environment=environment,
            setup=setup_report,
            passes=passes,
            errors=errors,
            state=state,
        )

    try:
        harness = json.loads(config.harness.read_text())
        environment = _environment(harness)
        if not environment["loom"]["knowledge_source_worker_copies_enabled"]:
            raise HarnessError("LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED is off")
        _require_worker_room(environment)
        max_pass = float(environment["loom"]["knowledge_source_sync_max_pass_seconds"])
        require_setup_room(config.setup_allowance, max_pass)
        from server.settings import settings

        # Without the fixture's routes every turn answers unavailable, which would read as
        # a figure, not as a run that measured nothing.
        routes = str(settings.knowledge_source_worker_routes_file or "")
        if Path(routes).resolve() != Path(harness["routes_file"]).resolve():
            raise HarnessError("LOOM_KNOWLEDGE_SOURCE_WORKER_ROUTES_FILE is not the fixture's")
        collections = int(harness["collections"])
        quota = min(
            settings.knowledge_connected_sources_max_per_namespace,
            settings.knowledge_connected_sources_max_per_person,
        )
        require_seed_room(config, collections, quota, len(orgs))
        plans = plan_sources(config.sources, config.resources, collections, len(orgs))
        write_metrics(config.out, snapshot())  # a run stopped in setup still leaves a document
        async with httpx.AsyncClient(base_url=config.base_url, timeout=120) as client:
            started = time.monotonic()
            allowed = setup_limit(config.setup_allowance, deadline, started, max_pass)
            limit = asyncio.timeout(allowed)
            try:
                async with limit:
                    setup = await run_setup(config, harness, orgs, plans, client)
                    counts = await seed_registrations(config, harness, orgs, plans)
            except TimeoutError:
                if not limit.expired():
                    raise  # a timeout inside setup, not its allowance running out
                # No pass can run without every source, so the run measured nothing.
                state.stopped = "setup_time"
                raise HarnessError(f"setup ran past its {round(allowed, 3)} s allowance") from None
            setup_report = (
                setup.report(time.monotonic() - started, len(plans), len(plans) * config.resources)
                | counts
            )
            write_metrics(config.out, snapshot())  # a run stopped before a pass keeps setup
            await run_passes(
                config,
                harness,
                orgs,
                plans,
                client,
                state,
                passes,
                lambda: write_metrics(config.out, snapshot()),
                deadline,
            )
    except Exception as error:  # noqa: BLE001 — any failure is recorded beside the passes kept
        errors.append(f"{type(error).__name__}: {error}")
    final = snapshot()
    # On disk before the connection closes, so a failure after this keeps the run's state.
    write_metrics(config.out, final)
    return final


async def _connected(ch: Any, config: Config, orgs: list[str]) -> dict[str, Any]:
    """Load the signing keyring, which minting the setup tokens needs, then run. Outside
    the server nothing else loads it; an unreadable one signs as kid `default`."""
    from server.auth import keyring

    await keyring.load_for_connected_mint(ch=ch)
    return await _run(config, orgs)


def finish(config: Config, metrics: dict[str, Any]) -> int:
    """Write the final document, with any shape problem as a harness error; 1 on an error."""
    problems = validate_metrics(metrics)
    metrics["harness_errors"] += [f"metrics shape: {p}" for p in problems]
    write_metrics(config.out, metrics)
    print(json.dumps(metrics["totals"], indent=2))
    for error in metrics["harness_errors"]:
        print(f"harness error: {error}", file=sys.stderr)
    return 1 if metrics["harness_errors"] else 0


def _after_failure(config: Config, failed: str) -> dict[str, Any]:
    """The document the run last wrote with `failed` added to its harness errors, or an empty
    one when it wrote none: a failure after `_run` returned leaves its passes in place."""
    try:
        metrics = json.loads(config.out.read_text())
        if not validate_metrics(metrics):
            metrics["harness_errors"].append(failed)
            return metrics
    except (OSError, ValueError):
        pass
    return build_metrics(config=config, environment={}, setup={}, passes=[], errors=[failed])


def main(argv: list[str] | None = None) -> int:
    config = parse_config(argv)
    try:
        # The one check of the org list, before connecting for those orgs.
        orgs = harness_orgs(json.loads(config.harness.read_text()))
    except (OSError, ValueError, KeyError, TypeError) as error:
        failed = f"harness file: {type(error).__name__}: {error}"
        metrics = build_metrics(config=config, environment={}, setup={}, passes=[], errors=[failed])
        return finish(config, metrics)
    from server.cli._ch import run_connected
    from server.wiring import wire

    # The composition root the server and the CLI run: without it no namespace directory
    # is wired, and every sync turn refuses its source (`DirectoryNotWired`).
    wire()
    # An earlier run's document at `--out` is never taken for this run's.
    write_metrics(
        config.out,
        build_metrics(config=config, environment={}, setup={}, passes=[], errors=[]),
    )
    try:
        metrics = run_connected(lambda ch: _connected(ch, config, orgs), orgs=tuple(orgs))
    except Exception as error:  # noqa: BLE001 — `_run` records its own; this is the connection
        metrics = _after_failure(config, f"connection: {type(error).__name__}: {error}")
    return finish(config, metrics)


if __name__ == "__main__":
    raise SystemExit(main())
