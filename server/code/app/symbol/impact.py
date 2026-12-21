"""code.impact: the multi-hop callers radius of a symbol, a diff or a PR, with the tests
linked to it, owners and the verdict of what the radius can vouch for.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Collection, Iterable
from typing import Any, NamedTuple

from server.code.api.models_symbol import CodeImpactInput, CodeImpactOutput
from server.code.app import cross_repo, shipments
from server.code.app.common import (
    answer_args,
    new_trace_run_id,
    require_code_intel,
    resolve_code_identity,
    risk_for,
    schedule_code_trace,
    tier_of,
)
from server.code.app.index.pr_overlay import parse_symbols, reads_post_image
from server.code.app.index.symbol_forms import resolved_by_of
from server.code.app.spans import code_span, set_code_span_attributes, span_attrs
from server.code.app.symbol.coverage import (
    _coverage_marks_and_stale,
    _declined_safe,
    _env_fields,
    _graph_paths,
    _unindexed_paths,
)
from server.code.app.symbol.diff import (
    DEFINITION_KINDS,
    Hunk,
    NewSide,
    Side,
    _parse_unified_diff_full,
    new_side_paths,
    paired_extents,
    touched_by_diff,
)
from server.code.app.symbol.dispatch import PROBE_ERROR_TTL_S, _dispatch_missing, _dispatch_seeds
from server.code.app.symbol.edges import (
    _IMPACT_READ_LIMIT,
    _expand_impact,
    _hop_counts,
    _overlay_added_rows,
    _pr_overlay,
)
from server.code.app.symbol.resolve import _resolve_symbols, _seed_ids_of
from server.code.app.symbol.test_links import (
    LINK_DEPTH,
    READ_LIMIT,
    Links,
    definition_links,
    gate_of,
    link_tests,
    touched_of,
)
from server.code.domain.extract.extractor_stamp import (
    extractor_stamp,
    heal_families,
    heal_stages,
    language_family_of_path,
    stage_stamps,
)
from server.code.domain.extract.treesitter import lang_for_path
from server.code.domain.index.compiler_tiers import state_value
from server.code.domain.index.epistemic import (
    CAUSE_NEW_SIDE_FAILED,
    CAUSE_NEW_SIDE_UNREAD,
    CAUSE_PLACEMENT_PENDING,
    CAUSE_UNMAPPED,
)
from server.code.domain.index.epistemic import envelope as _envelope
from server.code.domain.index.state import shipped_stage_converged
from server.code.domain.index.test_gate import is_test_path
from server.code.domain.index.verdicts import (
    impact_reason,
    impact_verdict,
    is_abstain,
    is_graphed_path,
    verdict_is_exact,
)
from server.code.domain.index.verdicts import paths_seen as _paths_seen
from server.code.domain.spread import round_robin_by_file
from server.code.store.index import CodeRepo
from server.code.store.index.symbols import FUNCTION_KINDS
from server.core.ch import shared_work
from server.core.errors import NotFoundError, caller_text
from server.core.ttl_cache import TtlCache
from server.observability import degradations
from server.settings import settings

logger = logging.getLogger(__name__)

# `impacted_tests` rows served: the test map's page size.
# not a setting: the cap the field's description states
_TEST_ROWS = 30


def _test_map_paths(seed_paths: list[str], impacted: dict[str, Any]) -> list[str]:
    """The paths the test-map read sees, in a fixed order: the seeds first, then the
    radius, each sorted. The read cuts at 50 paths and then pages tied rows, so a set's
    per-process iteration order (hash randomisation) would pick both the 50 and the page,
    and the same request would page differently per process. Seeds first so a wide radius
    never cuts the changed files out of the read."""
    seeds = sorted(set(seed_paths))
    radius = {str(v["path"]) for v in impacted.values()} - set(seeds)
    return [*seeds, *sorted(radius)]


def _page_by_hop(
    impacted: dict[str, dict[str, Any]], *, per_hop_limit: int, offset: int
) -> tuple[list[tuple[str, dict[str, Any]]], bool]:
    """Slice the radius PER HOP (`per_hop_limit` rows of each hop from `offset` within
    that hop, hop 1 first, names sorted) so a hub's hop-1 fan-out cannot starve hop 2 of
    the page. Returns (rows, truncated) where truncated says omitted rows exist."""
    by_hop: dict[int, list[tuple[str, dict[str, Any]]]] = {}
    for sid, v in impacted.items():
        by_hop.setdefault(int(v["hop"]), []).append((sid, v))
    page: list[tuple[str, dict[str, Any]]] = []
    truncated = False
    for hop in sorted(by_hop):
        rows = sorted(by_hop[hop], key=lambda kv: kv[1]["qualified_name"])
        page.extend(rows[offset : offset + per_hop_limit])
        omitted = len(rows) > offset + per_hop_limit or (offset > 0 and len(rows) > 0)
        truncated = truncated or omitted
    return page, truncated


# The most index rows `touched_symbols` lists, and the most functions the PR adds after
# them; `touched_source_left_out` counts the source rows past it.
# not a setting: it bounds one answer's list
TOUCHED_ROWS = 200


def _touched_wire(
    touched_rows: list[dict[str, Any]], *, ids: bool = False
) -> tuple[list[dict[str, Any]], int]:
    """(the touched rows on the wire, how many source rows it left out): the index's rows,
    and then the functions the PR adds, each list cut by `_cap_touched`; with `ids` each
    row's end line and id too, and the tier ids of a row both tiers hold. The added seeds
    are the rows a pre-merge reader came for, so a wide PR's master rows never push them
    off."""
    wire = [
        {
            "qualified_name": str(r["qualified_name"]),
            "path": str(r["path"]),
            "start_line": int(r["start_line"] or 0),
            "tier": str(r["tier"]),
            "via": r["via"],
            **(
                {
                    "end_line": int(r.get("end_line") or 0),
                    "symbol_id": str(r["symbol_id"]),
                    **({"tier_ids": [str(t) for t in r["tier_ids"]]} if r.get("tier_ids") else {}),
                }
                if ids
                else {}
            ),
        }
        for r in touched_rows
    ]
    index_rows, index_left = _cap_touched([r for r in wire if r["via"] != "added"])
    added, added_left = _cap_touched([r for r in wire if r["via"] == "added"])
    return index_rows + added, index_left + added_left


def _cap_touched(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """(`rows`, or `TOUCHED_ROWS` of them past the cap; how many source rows it left out).
    Past the cap the source rows come before the test files', so a test takes no source
    row's place, and each part is picked one per file before a second and listed in
    `rows`' order. A test is never a brief's subject, so the tests left out are not
    counted."""
    if len(rows) <= TOUCHED_ROWS:
        return rows, 0
    source = [r for r in rows if not is_test_path(r["path"])]
    tests = [r for r in rows if is_test_path(r["path"])]
    kept = _spread(source, TOUCHED_ROWS)
    return kept + _spread(tests, TOUCHED_ROWS - len(kept)), len(source) - len(kept)


def _spread(rows: list[dict[str, Any]], n: int) -> list[dict[str, Any]]:
    """`n` of `rows`, picked by `round_robin_by_file` and listed in their order."""
    picked = round_robin_by_file(range(len(rows)), lambda i: rows[i]["path"])[:n]
    return [rows[i] for i in sorted(picked)]


async def _impact_inputs(
    repo: CodeRepo,
    org: str,
    ns: str,
    input: CodeImpactInput,
) -> tuple[Any, list[str], str]:
    """(overlay, files, diff): an open PR's post-image merged over the index for this
    read; with no files / diff of its own, the request is the PR's range (merge-base ..
    head)."""
    overlay: Any = None
    in_files, in_diff = list(input.files), input.diff
    if input.pr_number:
        with code_span("impact.overlay", seeds=input.pr_number) as sp:
            overlay = await _pr_overlay(repo, org, ns, input.pr_number)
            span_attrs(sp, results=len(overlay.symbols) if overlay.ok else 0)
        if overlay.ok and not in_files and not in_diff:
            in_files, in_diff = overlay.changed_paths[:50], overlay.diff[:200_000]
    return overlay, in_files, in_diff


# The most definition rows impact reads for the diff's files, and the most parser-tier
# struct and function rows it reads of their C++ files for placement.
# not a setting: a bound on one request's reads; at that many rows no line is placed
_ROWS_LIMIT = 2000


class SymbolStage(NamedTuple):
    """Which files' rows the namespace's state says come from the running symbol extraction
    (`current`), and the error that kept the state from being read."""

    # every file's rows are the running parser's
    converged: bool
    # a re-extraction onto the running stamps has healed every path of `languages` up to
    # this one, in sorted order ('' when it has healed none or names none)
    through: str = ""
    # the families the heal re-extracts: a file of another family is current
    languages: frozenset[str] = frozenset()
    error: str = ""

    def current(self, path: str) -> bool:
        """Whether the rows of `path` are the running parser's: the namespace converged, or
        a re-extraction onto the running stamps healed the file or leaves its family alone.
        A file a commit changed during the heal is the running parser's too, and still reads
        as held until the heal passes it."""
        if self.converged:
            return True
        if not self.languages:  # no re-extraction this build can read
            return False
        return language_family_of_path(path) not in self.languages or path <= self.through


# How long a namespace's stage read is kept.
# not a setting: the five minutes the docs promise a stage read and a held rebuild
STAGE_READ_TTL_S = 300.0
# Per namespace this deployment indexes, what its state says of its rows' symbol extraction.
_SYMBOL_STAGE_CACHE: TtlCache[tuple[str, str], SymbolStage] = TtlCache(
    STAGE_READ_TTL_S, name="code.symbol_stage"
)


def _symbol_stage_migrating(state: dict[str, Any]) -> bool:
    """Whether the state records a re-extraction of the symbol stage under way: the
    `extractor_stamp` row names a target, and the stages it re-runs hold `symbol`
    (`heal_stages`, the ingest's own rule). A detail that is no JSON object reads as one
    under way. This sees a re-extraction only once its first batch is recorded, and no
    row an older build writes as it ingests a commit."""
    detail = _stamp_detail(state)
    if detail is None:
        return True
    return bool(detail.get("target")) and "symbol" in heal_stages(detail)


def _stamp_detail(state: dict[str, Any]) -> dict[str, Any] | None:
    """The `extractor_stamp` row's detail, None when it is no JSON object."""
    raw = str((state.get("extractor_stamp") or {}).get("detail") or "{}")
    try:
        detail = json.loads(raw)
    except ValueError:
        return None
    return detail if isinstance(detail, dict) else None


def _stage_of(state: dict[str, Any]) -> SymbolStage:
    """`SymbolStage` of a state read. A re-extraction places a file once the heal passed
    it, only when it is onto the running stamps (its target is the running combined
    stamp) and its detail names the last path healed and the families healed; a detail
    an older build wrote names neither, and holds every file. A list naming no family
    this build knows holds by `through` in every family. A re-extraction onto the running
    stamps whose stages leave out `symbol` (the edge walk after a symbol walk) places
    every file: the stage keys move only when it completes."""
    recorded = state_value(state, "extractor_stamp_symbol")
    if (
        bool(recorded)
        and recorded == stage_stamps()["symbol"]
        and not _symbol_stage_migrating(state)
    ):
        return SymbolStage(True)
    detail = _stamp_detail(state) or {}
    if detail.get("target") == extractor_stamp() and "symbol" not in heal_stages(detail):
        return SymbolStage(True)
    through, languages = detail.get("through"), detail.get("languages")
    if (
        detail.get("target") != extractor_stamp()
        or not isinstance(through, str)
        or not isinstance(languages, list)
        or not languages
    ):
        return SymbolStage(False)
    return SymbolStage(False, through, heal_families(languages))


async def placement_held(repo: CodeRepo, org: str, ns: str, paths: list[str] | None) -> bool:
    """Whether `code.impact` may place no line of a change to `paths` now and a later call
    may: one of them is a source file the index reads whose rows may not be the running
    parser's (`SymbolStage.current`), or with `paths` unknown (None) the namespace has not
    converged, and `code_extractor_rechunk_enabled` is on (`placement_pending`)."""
    if not settings.code_extractor_rechunk_enabled:
        return False  # no re-extraction runs: no later call places more
    stage = await _symbol_stage(repo, org, ns)
    if paths is None:
        return not stage.converged
    return bool(_held(stage, paths, _indexed_prefixes(org, ns)))


def _held(
    stage: SymbolStage,
    paths: Iterable[str],
    prefixes: tuple[str, ...],
    *,
    read: Iterable[str] = (),
) -> set[str]:
    """The source files of `paths`, and of `read` (those whose rows were read), whose rows
    may not be the running parser's, so no placement reads them now. A test file and one
    outside the call graph hold nothing, nor does a path of `paths` outside the indexed
    `prefixes`, as no row of it is read."""
    inside = [p for p in paths if not prefixes or p.startswith(prefixes)]
    return {
        p
        for p in [*inside, *read]
        if is_graphed_path(p) and not is_test_path(p) and not stage.current(p)
    }


async def _symbol_stage(repo: CodeRepo, org: str, ns: str) -> SymbolStage:
    """What the namespace's state says of its rows' symbol extraction (`SymbolStage`). While
    the ingest re-extracts after a parser change, a file's rows are the old parser's until
    the heal passes it: a type or a method it gave no row reads as part of the class around
    it, so a line is placed only on rows of the running parser. One state read per namespace
    per five minutes; an unreadable state places nothing, and that answer is kept only
    `PROBE_ERROR_TTL_S`, so one transient error does not hold the namespace. An entry
    another Loom instance indexes is judged by `_shipped_symbol_stage`, and kept for no
    other call."""
    if shipments.external(org, ns):
        return await _shipped_symbol_stage(repo, org, ns)
    hit = _SYMBOL_STAGE_CACHE.get((org, ns))
    if hit is None:
        ttl: float | None = None
        try:
            with shared_work():
                state = await repo.all_state(org, ns)
        except Exception as e:  # noqa: BLE001 — state unreadable: place no line
            hit, ttl = SymbolStage(False, error=caller_text(e)), PROBE_ERROR_TTL_S
        else:
            hit = _stage_of(state)
        _SYMBOL_STAGE_CACHE.put((org, ns), hit, ttl_s=ttl)
    if hit.error:
        degradations.partial("code_index", "symbol_stage_unread", hit.error)
    return hit


async def _shipped_symbol_stage(repo: CodeRepo, org: str, ns: str) -> SymbolStage:
    """`_symbol_stage` of an entry another Loom instance indexes, from the rows of the
    call's state reads (`shipments.Round`): its rows are never of two extractors, so every
    file is placed once its recorded symbol stamp is set and no heal is recorded, whatever
    the running stamps are (`shipped_stage_converged`), and none before. A complete
    snapshot can move its recorded stamps either way, so nothing is kept per process."""
    rnd = await shipments.begin(repo, org, [ns])
    state = rnd.latest(ns) if rnd is not None else None
    if state is None:
        error = "index state unread"
        degradations.partial("code_index", "symbol_stage_unread", error)
        return SymbolStage(False, error=error)
    return SymbolStage(shipped_stage_converged(state, "symbol"))


class DiffTouch(NamedTuple):
    """What a diff touches in the index (`diff_touch`)."""

    # the files the request reads: the files sent, then the diff's
    seed_paths: list[str]
    # the index's definitions in them, classes aside, then an open PR's post-image symbols
    symbol_rows: list[dict[str, Any]]
    # the definitions the diff touches, ranked (`_touched_rank`), then the functions an
    # open PR adds
    touched_rows: list[dict[str, Any]]
    # the ids a walk from them seeds
    seed_ids: list[str]
    # the definitions code.test_gate reads for the change, and those of its files
    gate_rows: tuple[list[dict[str, Any]], list[dict[str, Any]]]
    # why a changed line was not placed: `new_side_unread`, `new_side_failed`,
    # `unmapped_changes` and `placement_pending`
    causes: list[str]
    # per source file, the changed lines placed on no definition (`Placement.unmapped`)
    unmapped: dict[str, list[tuple[int, int, Side]]]
    # per file the index reads, the diff's hunks
    changes: dict[str, list[Hunk]]
    # the changed files whose new side was read (`_new_side`): the lines they add were
    # placed on it, those of any other file on no definition
    new_side: frozenset[str]


async def diff_touch(
    repo: CodeRepo,
    org: str,
    ns: str,
    files: list[str],
    diff: str,
    overlay: Any,
    new_side_sha: str = "",
    *,
    exclude_paths: Collection[str] = frozenset(),
) -> DiffTouch:
    """What `files` and `diff` touch in the index (`DiffTouch`): the definitions it touches,
    which seed code.impact's walk, the definitions code.test_gate reads, as code.test_gate
    reads them (classes included, the index's rows only, none of a test file), and the
    causes that say a changed line was not placed. The changed lines narrow whole files to
    the functions actually edited, which is what makes this sharper than a flat file-level
    reaching set; the functions an open PR adds are seeds the index lacks, appended as tier
    `overlay`. A line the diff adds is placed on its new side (`_new_side`), read from an
    open PR's overlay or at `new_side_sha`. A file of `exclude_paths` is read as if the
    diff did not name it: its lines would land on rows of other code."""
    with code_span("impact.diff_parse") as sp:
        hunks, _, changes = _parse_unified_diff_full(diff) if diff else ({}, {}, {})
        span_attrs(sp, results=len(hunks))
    if exclude_paths:
        hunks = {p: r for p, r in hunks.items() if p not in exclude_paths}
        changes = {p: h for p, h in changes.items() if p not in exclude_paths}
    seed_paths = [p for p in dict.fromkeys([*files, *hunks]) if p not in exclude_paths][:200]
    with code_span("impact.functions_for_paths", seeds=len(seed_paths)) as sp:
        definitions = (
            await repo.functions_for_paths(
                org, ns, seed_paths, limit=_ROWS_LIMIT, kinds=DEFINITION_KINDS
            )
            if seed_paths
            else []
        )
        span_attrs(sp, results=len(definitions))
    # Only the files the index reads: a path outside its prefixes holds no function
    prefixes = _indexed_prefixes(org, ns)
    changes = {p: h for p, h in changes.items() if not prefixes or p.startswith(prefixes)}
    # a line is placed by the rows around it: a file past the 200 read has no rows at all,
    # so its class-body lines would read as file scope, and with either read cut at its
    # limit a missing row (a method, a struct) would leave its lines in the class around it
    read = set(seed_paths)
    within = all(p in read for p in changes)
    (new_side, unread, failed), parsed, stage = await asyncio.gather(
        _new_side(repo, org, ns, changes, definitions, overlay, new_side_sha),
        _parser_rows(repo, org, ns, changes if within else {}),
        _symbol_stage(repo, org, ns),
    )
    added_rows = _overlay_added_rows(overlay)
    complete = within and len(definitions) < _ROWS_LIMIT and len(parsed) < _ROWS_LIMIT
    # held: the files whose rows may be an older parser's, of those whose rows are read and
    # every other file the request reads or changes, one it deletes included: a file with no
    # rows yet may get one before the diff merges
    row_paths = {str(r["path"]) for r in [*definitions, *parsed]}
    held_paths = _held(stage, [*seed_paths, *changes], prefixes, read=row_paths)
    structs = [r for r in parsed if str(r.get("kind")) == "struct"]
    signatures = {
        str(r["symbol_id"]): str(r.get("signature") or "")
        for r in parsed
        if str(r.get("kind")) in FUNCTION_KINDS
    }
    touched_rows, gate_touched, unmapped = touched_by_diff(
        [*definitions, *structs],
        changes,
        new_side=new_side,
        added=added_rows,
        placing=complete,
        held=held_paths,
        signatures=signatures,
    )
    causes = [CAUSE_NEW_SIDE_UNREAD] if unread else []
    if failed:
        causes.append(CAUSE_NEW_SIDE_FAILED)
    # a changed line in no function and on no definition its text names: the touched
    # functions are then a floor
    if unmapped:
        causes.append(CAUSE_UNMAPPED)
        # a held file's rows place no line, its own or another file's prototype
        if held_paths and settings.code_extractor_rechunk_enabled:
            causes.append(CAUSE_PLACEMENT_PENDING)
    # The radius is seeded by a changed test function too. The test links are not: a
    # changed test file is a row on its own evidence, as in code.test_gate.
    gate_rows = (
        [r for r in gate_touched if not is_test_path(str(r["path"]))],
        [r for r in definitions if not is_test_path(str(r["path"]))],
    )
    seed_ids = _seed_ids_of(touched_rows)
    symbol_rows = [r for r in definitions if str(r.get("kind")) != "class"]
    if added_rows:
        # a prototype placed on an added function names it already
        touched = {(str(r["path"]), str(r["symbol_id"])) for r in touched_rows}
        touched_rows = [
            *touched_rows,
            *(r for r in added_rows if (str(r["path"]), str(r["symbol_id"])) not in touched),
        ]
        seed_ids = list(dict.fromkeys([*seed_ids, *(str(r["symbol_id"]) for r in added_rows)]))
        symbol_rows = [*symbol_rows, *(s.row() for s in overlay.symbols)]
    return DiffTouch(
        seed_paths,
        symbol_rows,
        touched_rows,
        seed_ids,
        gate_rows,
        causes,
        unmapped,
        changes,
        frozenset(new_side or ()),
    )


async def _parser_rows(
    repo: CodeRepo, org: str, ns: str, changes: dict[str, list[Any]]
) -> list[dict[str, Any]]:
    """The parser tier's struct and function rows of the diff's C++ files, which
    `place_lines` reads alone. A struct is no definition impact reads, but a line of its
    body declares in it, not in the class or the file around it; a function's parser row
    holds its parameter list, which a prototype is matched by, where the compiler tier's
    signature names an overload by a hash."""
    cpp = [p for p in changes if lang_for_path(p) == "cpp"]
    if not cpp:
        return []
    with code_span("impact.parser_rows", seeds=len(cpp)) as sp:
        rows = await repo.functions_for_paths(
            org,
            ns,
            cpp,
            limit=_ROWS_LIMIT,
            kinds=("struct", *FUNCTION_KINDS),
            source_only=True,
        )
        span_attrs(sp, results=len(rows))
    return list(rows)


async def _new_side(
    repo: CodeRepo,
    org: str,
    ns: str,
    changes: dict[str, list[Any]],
    definitions: list[dict[str, Any]],
    overlay: Any,
    sha: str,
) -> tuple[NewSide | None, list[str], bool]:
    """(the diff's new side, the changed source files whose new side was asked for and
    not read, whether a read of it failed). Its functions are an open PR's head, as its
    overlay parsed it, or at `sha` (a merged review brief's reversed diff, whose new side
    is the merge's parent) each changed source file the diff adds lines to, parsed as the
    ingest parses it (`_parsed_at`). Each pairs with the index's parser-tier row of its
    name in the file (`paired_extents`), and a function the overlay marks `added` places
    its lines on itself. Neither: None, and no line the diff adds is placed."""
    if overlay is None and not sha:
        return None, [], False
    wanted = new_side_paths(changes)[:50]
    functions: dict[str, list[tuple[int, int, str, str]]] = {}
    failed = False
    if overlay is not None:
        if overlay.ok:
            functions = {p: [] for p in wanted if p in overlay.parsed}
            for s in overlay.symbols:
                if s.path in functions:
                    own = s.symbol_id if s.status == "added" else ""
                    functions[s.path].append((s.start_line, s.end_line, s.qualified_name, own))
    else:
        functions, failed = await _parsed_at(org, ns, sha, wanted)
    read = list(functions)
    named = (
        await repo.functions_for_paths(
            org, ns, read, limit=2000, kinds=("function", "method"), source_only=True
        )
        if read
        else []
    )
    rows: dict[str, list[dict[str, Any]]] = {}
    for r in named:
        rows.setdefault(str(r["path"]), []).append(r)
    defs: dict[str, list[dict[str, Any]]] = {}
    for r in definitions:
        defs.setdefault(str(r["path"]), []).append(r)
    side = {p: paired_extents(functions[p], rows.get(p, []), defs.get(p, [])) for p in read}
    return side, [p for p in wanted if p not in functions], failed


async def _parsed_at(
    org: str, ns: str, sha: str, paths: list[str]
) -> tuple[dict[str, list[tuple[int, int, str, str]]], bool]:
    """(the functions of each of `paths` at commit `sha` of the namespace's mirror, as
    `paired_extents` reads them; whether a read failed). Each file is parsed as the ingest
    parses it, on the overlay's parse pool in the namespace's turn
    (`pr_overlay.parse_symbols`), and none starts once `code_pr_overlay_parse_window_s`
    have passed. A file the mirror lacks at `sha`, or past the ingest's size cap, is left
    out, as every build leaves it, and so is one whose parse raised or ran past its
    limits, as the overlay leaves it out of `PrOverlay.parsed`: the same blob parses the
    same way. A git call that failed, a mirror not ready, a parse the window did not run
    and one that could not run here are left out and failed: a later read may read them."""
    from server.code.app.index import gitrepo
    from server.code.app.index.mirrors import history_dir
    from server.code.domain.index.repos import repo_for_namespace

    cfg = repo_for_namespace(org, ns)
    if cfg is None or not paths:
        return {}, False
    git_dir, gap = await history_dir(cfg)
    if gap:
        logger.info("impact: no mirror to read %s at: %s", sha[:12], gap)
        return {}, True
    deadline = time.monotonic() + settings.code_pr_overlay_parse_window_s
    out: dict[str, list[tuple[int, int, str, str]]] = {}
    failed = False
    for p in paths:
        try:
            source = await gitrepo.show_file(
                git_dir, sha, p, max_bytes=settings.code_ingest_max_file_bytes
            )
        except gitrepo.BlobTooLarge:
            continue
        except gitrepo.GitError as e:
            logger.info("impact: %s at %s not read: %s", p, sha[:12], e)
            failed = True
            continue
        if source is None:
            continue
        parsed = await parse_symbols(org, ns, p, source, deadline)
        if parsed is None:
            failed = True
            continue
        if parsed[1]:
            continue
        out[p] = [
            (int(s.start_line), int(s.end_line), str(s.qualified_name), "")
            for s in parsed[0]
            if s.kind in ("function", "method") and getattr(s, "has_body", True)
        ]
    return out, failed


async def _test_links(
    repo: CodeRepo,
    org: str,
    ns: str,
    seeds: list[dict[str, Any]],
    gate_rows: tuple[list[dict[str, Any]], list[dict[str, Any]]] | None,
) -> tuple[list[dict[str, Any]], Links]:
    """(the definitions the request touches as code.test_gate reads them, their test
    links). The diff shape hands over its touched definitions (`gate_rows`); the symbol
    shape touches the resolved seeds. The links are walked at code.test_gate's default
    depth whatever depth the radius is asked at, so `impacted_tests` is that answer."""
    if gate_rows is None:
        found, _, links = await definition_links(repo, org, ns, seeds, depth=LINK_DEPTH)
        return found, links
    touched, definitions = gate_rows
    links = await link_tests(
        repo,
        org,
        ns,
        touched,
        definitions,
        depth=LINK_DEPTH,
        read_limit=READ_LIMIT,
        neighbors=settings.code_test_neighbor_rows,
    )
    return touched, links


@reads_post_image
async def handle_code_impact(
    input: CodeImpactInput, *, check_unsearched: bool = True
) -> CodeImpactOutput:
    """code.impact. `check_unsearched=False` (the review brief's in-process read, whose reader
    cannot call again with `repo_group`) runs no check for the groups not searched."""
    require_code_intel()
    started = time.monotonic()
    org, ns = resolve_code_identity(input.org, input.namespace)
    side = await cross_repo.side_for(
        input.repo_group, org, ns, op="code.impact", check_unsearched=check_unsearched
    )
    try:
        return await _impact(input, org, ns, side, started)
    finally:
        side.cancel()


async def _impact(
    input: CodeImpactInput, org: str, ns: str, side: cross_repo.Side, started: float
) -> CodeImpactOutput:
    repo = CodeRepo()

    overlay, in_files, in_diff = await _impact_inputs(repo, org, ns, input)

    # A request that names no shape at all (no symbol, no files, an empty diff) is a diff
    # that parsed to nothing: the verdict is `no_match`, not a 404 "symbol not found".
    diff_shaped = bool(in_files or in_diff) or not (input.name or input.symbol_id)
    route = "impact_diff" if in_diff else ("impact_files" if in_files else "impact_symbol")
    if diff_shaped and not (in_files or in_diff):
        route = "impact_diff"
    touched_symbols: list[dict[str, Any]] = []
    touched_source_left_out = 0
    co_change_missing: list[dict[str, Any]] = []
    dispatch_n = 0
    dispatch_rows: list[dict[str, Any]] = []
    seeds: list[dict[str, Any]] = []
    symbol_rows: list[dict[str, Any]] = []
    gate_rows: tuple[list[dict[str, Any]], list[dict[str, Any]]] | None = None
    placement_causes: list[str] = []
    changes: dict[str, list[Hunk]] = {}
    if diff_shaped:
        touch = await diff_touch(repo, org, ns, in_files, in_diff, overlay, input.new_side_sha)
        seed_paths, symbol_rows, seeds = touch.seed_paths, touch.symbol_rows, touch.touched_rows
        seed_ids, gate_rows, placement_causes = touch.seed_ids, touch.gate_rows, touch.causes
        changes = touch.changes
        touched_symbols, touched_source_left_out = _touched_wire(seeds, ids=input.touched_ids)
    else:
        seeds, seed_ids, seed_paths, dispatch_rows, dispatch_n = await _symbol_seeds(
            repo, org, ns, input
        )
    side.start(repo, org, ns, seeds, hunks=changes, files=in_files)

    if diff_shaped:
        known_paths, bare_paths = _graph_paths(list(seed_paths), symbol_rows)
    else:
        known_paths, bare_paths = list(seed_paths), []
    with code_span("impact.hop_walk", seeds=len(seed_ids), depth=input.depth) as sp:
        # The envelope's disclosure reads (declined sites named like the seeds; compiler
        # coverage of the seed files) and the test links are independent of the walk:
        # gathered with it, they add no round trip. Both shapes size their floor.
        (
            (impacted, capped),
            (unresolved_n, ambiguous_n),
            (scip_paths, marked, stale),
            unindexed,
            dispatch_missing,
            (linked_rows, links),
        ) = await asyncio.gather(
            _expand_impact(
                repo,
                org,
                ns,
                seed_ids,
                input.depth,
                # a page larger than the read cap needs a larger read
                read_limit=max(_IMPACT_READ_LIMIT, input.per_hop_limit),
                overlay=overlay,
            ),
            _declined_safe(repo, org, ns, seeds),
            _coverage_marks_and_stale(
                repo, org, ns, known_paths, symbol_rows if diff_shaped else seeds
            ),
            _unindexed_paths(repo, org, ns, bare_paths),
            _dispatch_missing(repo, org, ns, seeds, dispatch_rows, attempted=True)
            if not diff_shaped
            else _false(),
            _test_links(repo, org, ns, seeds, gate_rows),
        )
        span_attrs(sp, results=len(impacted))
    by_hop_counts = _hop_counts(impacted)

    impacted_paths = _test_map_paths(seed_paths, impacted)
    with code_span("impact.tests", seeds=len(impacted_paths)) as sp:
        tests = await repo.test_map_for(org, ns, impacted_paths)
        # The gate's rows for the same change, so the two ops name the same tests; the
        # test map's rows of the radius ride as `test_map` rows.
        changed = (
            list(seed_paths) if diff_shaped else [p for p in seed_paths if not is_test_path(p)]
        )
        gate = gate_of(links, changed, touched_of(linked_rows), tests, limit=_TEST_ROWS)
        span_attrs(sp, results=len(gate.tests))
    co_changed, co_ranked, owners, reverts = await _pr_history_facts(
        repo, org, ns, seed_paths, diff_shaped=diff_shaped, exclude=tuple(input.exclude_authors)
    )

    if diff_shaped:
        co_change_missing = _co_change_gaps(co_changed, seed_paths)

    impacted_sorted, paged = _page_by_hop(
        impacted, per_hop_limit=input.per_hop_limit, offset=input.offset
    )
    truncated = paged or capped
    impacted_rows = [v for _, v in impacted_sorted]
    env = _envelope(
        unresolved=unresolved_n,
        ambiguous=ambiguous_n,
        seed_paths=[*known_paths, *sorted(unindexed)],
        scip_paths=scip_paths,
        unindexed_paths=unindexed,
        dispatch_missing=dispatch_missing,
        scip_stale=bool(marked or stale),
        truncated=truncated,
    )
    if placement_causes:
        env.epistemic, env.causes = "lower_bound", [*env.causes, *placement_causes]
    # An empty radius is a verdict, not an abstain. Seeds that resolved and a walk that
    # found nobody is "nothing calls this" (risk by the seeds' tier, as for any graph
    # answer); a change that touches no indexed function is "the graph is untouched". Only
    # a source path the index does not hold, or a diff that parsed to nothing, abstains.
    verdict = impact_verdict(
        seed_paths=list(seed_paths),
        symbol_rows=symbol_rows if diff_shaped else seeds,
        seeds=seeds,
        impacted=impacted,
        unindexed=unindexed,
    )
    # The paths behind the verdict, each with its class, so the consumer can act on
    # `no_indexed_paths` (all `test` = a test-only PR) without re-deriving it. A
    # test/doc/config-only verdict is exact by construction (no function of the graph lives
    # in those paths) whatever the compiler tier covers; the envelope's own reading stands
    # for every other verdict.
    seen_paths = (
        _paths_seen(list(seed_paths), prefixes=_indexed_prefixes(org, ns), unindexed=unindexed)
        if diff_shaped
        else []
    )
    if verdict_is_exact(verdict, seen_paths):
        env.epistemic, env.causes = "exact", []
    walk_causes = list(env.causes)  # the trace's reason: the walk's, not the leg's
    cross = await side.merge(env)  # after the reset, which would drop its causes
    abstain = is_abstain(verdict)
    risk = _impact_risk(impacted_rows, seeds, abstain=abstain)
    trace_run_id = new_trace_run_id()
    schedule_code_trace(
        org=org,
        ns=ns,
        op="code.impact",
        # the touched paths, files and diff headers alike, so a diff-only call is
        # replayable from the ledger ("diff" only when there are none)
        query=(input.name or input.symbol_id or ",".join(seed_paths) or "diff"),
        route=route,
        returned_ids=[sid for sid, _ in impacted_sorted],
        returned_paths=[v["path"] for v in impacted_rows],
        returned_scores=[],
        top_k=200,
        tokens_returned=0,
        abstain=abstain,
        retrieval_risk=risk,
        embedding_model="",
        started_monotonic=started,
        trace_run_id=trace_run_id,
        args=_impact_args(input),
        consumer=input.consumer,
        agent=input.agent,
        user_id=input.user_id,
        verdict=verdict,
        reason=impact_reason(verdict, walk_causes, seen_paths),
    )
    set_code_span_attributes(
        route=route,
        tier=tier_of(impacted_rows),
        results=len(impacted_rows),
        seeds=len(seed_ids),
        dispatch_seeds=dispatch_n,
        depth=input.depth,
        abstain=abstain,
        retrieval_risk=risk,
        verdict=verdict,
        consumer=input.consumer,
    )
    out = CodeImpactOutput(
        impacted_symbols=[] if input.summary_only else impacted_rows,
        impacted_tests=gate.tests,
        co_change_files=[{"path": p, "prs": n} for p, n in co_ranked[:20]],
        blast_radius_score=round(min(1.0, len(impacted) / 50.0 + len(tests) / 40.0), 3),
        touched_symbols=touched_symbols,
        touched_source_left_out=touched_source_left_out,
        co_change_missing=co_change_missing,
        owners=owners,
        reverts=reverts,
        unresolved_calls=unresolved_n,
        ambiguous_calls=ambiguous_n,
        by_hop_counts=by_hop_counts,
        truncated=truncated,
        verdict=verdict,
        paths_seen=seen_paths,
        resolved_by=resolved_by_of(seeds) if not diff_shaped else "",
        **_env_fields(env),
        **(overlay.disclosure() if overlay is not None else {}),
        cross_repo=cross,
        trace_run_id=trace_run_id,
    )
    out._paths = list(seed_paths)
    return out


def _co_change_gaps(
    co_changed: list[dict[str, Any]], seed_paths: list[str]
) -> list[dict[str, Any]]:
    """The files that often change WITH the files a change touches and leaves out.

    "You changed these files; these often change WITH them and are absent from this
    change." Same precision floor as the PR pack (support >= 4 of the PRs considered,
    confidence >= 15%, at most 5): a looser floor (2-of-50, up to 15 leads) measured
    25% precision and a PR reviewer agent chased every lead (+63% cost, findings
    unchanged); this floor measures ~36%.
    """
    from server.code.app.index.packs import render_co_change_gaps

    return render_co_change_gaps(co_changed, list(seed_paths))


def _impact_risk(
    impacted_rows: list[dict[str, Any]], seeds: list[dict[str, Any]], *, abstain: bool
) -> str:
    """The answer's retrieval risk: the radius's tier, an abstain, or the seeds' tier when
    nothing calls them."""
    if impacted_rows:
        return risk_for(impacted_rows)
    if abstain:
        return "abstain"
    return risk_for(seeds) if seeds else "low"


async def _symbol_seeds(
    repo: CodeRepo, org: str, ns: str, input: CodeImpactInput
) -> tuple[list[dict[str, Any]], list[str], list[str], list[dict[str, Any]], int]:
    """A symbol-shaped call's seeds: the resolved symbols, their ids plus the ids their
    virtual dispatch adds, their paths, the dispatch rows and how many ids dispatch
    added. A name that resolves to nothing is a 404."""
    with code_span("impact.resolve") as sp:
        seeds = await _resolve_symbols(repo, org, ns, symbol_id=input.symbol_id, name=input.name)
        span_attrs(sp, results=len(seeds), tier=tier_of(seeds))
    if not seeds:
        raise NotFoundError(f"symbol not found: {input.name or input.symbol_id}")
    seed_ids = _seed_ids_of(seeds)
    seed_paths = sorted({str(r["path"]) for r in seeds})
    # Same virtual-dispatch rule as code.callers: an override's blast radius flows
    # through the base declaration's call sites.
    with code_span("impact.dispatch", seeds=len(seeds)) as sp:
        dispatch_rows = await _dispatch_seeds(repo, org, ns, seeds)
        span_attrs(sp, results=len(dispatch_rows))
    dispatch_n = 0
    for d in dispatch_rows:
        if str(d["symbol_id"]) not in seed_ids:
            seed_ids.append(str(d["symbol_id"]))
            dispatch_n += 1
    return seeds, seed_ids, seed_paths, dispatch_rows, dispatch_n


async def _pr_history_facts(
    repo: CodeRepo,
    org: str,
    ns: str,
    seed_paths: list[str],
    *,
    diff_shaped: bool,
    exclude: tuple[str, ...],
) -> tuple[list[dict[str, Any]], list[tuple[str, int]], list[Any], list[dict[str, Any]]]:
    """What the seed paths' merged PRs say: the co-changed PRs and the files ranked by how
    often they changed with the seeds, who to ask (authorship and review, topped up with
    the namespace's busiest reviewers), and the recent reverts."""
    with code_span("impact.co_change", seeds=len(seed_paths)) as sp:
        # One PR read serves two consumers: owners want a wide window (hub files' recent PRs
        # are mostly CI robots), co-change keeps the 50/10 it was tuned on; the rows are
        # newest-first, so co-change reads the head of the same window.
        from server.code.domain.index.owners import (
            MAX_OWNERS,
            PR_WINDOW,
            PRIOR_DAYS,
            fill_with_prior,
            rank_owners,
        )

        pr_rows = await repo.pr_history_for(org, ns, paths=seed_paths, limit=PR_WINDOW)
        co_changed = pr_rows[: 50 if diff_shaped else 10]
        span_attrs(sp, results=len(co_changed))
    co_files: dict[str, int] = {}
    for pr in co_changed:
        for f in pr.get("files") or []:
            f = str(f)
            if f not in seed_paths:
                co_files[f] = co_files.get(f, 0) + 1
    co_ranked = sorted(co_files.items(), key=lambda kv: -kv[1])
    # Who to ask: recency-decayed authorship AND review over the seed paths (one reviewer
    # read for the window; on the bench, authorship alone lost to the busiest-reviewers
    # baseline); the change's own author excluded.
    with code_span("impact.reviewers", seeds=len(pr_rows)) as sp:
        by_pr = await repo.reviewers_by_pr(org, ns, [int(pr["pr_number"]) for pr in pr_rows])
        for pr in pr_rows:
            # inline commenters ∪ the people the repo assigned to review (the assignee is
            # the reviewer of record on ClickHouse)
            seen: set[str] = set()
            merged_reviewers: list[str] = []
            assigned = [str(a) for a in (pr.get("assignees") or [])]
            for login in list(by_pr.get(int(pr["pr_number"]), [])) + assigned:
                if login and login.lower() not in seen:
                    seen.add(login.lower())
                    merged_reviewers.append(login)
            pr["reviewers"] = merged_reviewers
        span_attrs(sp, results=sum(len(v) for v in by_pr.values()))
    owners = rank_owners(pr_rows, exclude=exclude)
    # Fewer than three from the area: top up with the namespace's busiest reviewers
    # (bench: hit@3 0.360 → 0.447), labelled via="namespace".
    prior: list[str] = []
    if len(owners) < MAX_OWNERS:
        prior = await repo.top_reviewers(org, ns, days=PRIOR_DAYS, limit=MAX_OWNERS * 2)
    owners = fill_with_prior(owners, prior, exclude=exclude)
    # reverts over the same 200-PR window as owners (newest first, <=5)
    reverts = [
        {
            "pr_number": int(pr["pr_number"]),
            "title": str(pr.get("title") or "")[:120],
            "merged_at": str(pr.get("merged_at") or ""),
        }
        for pr in pr_rows
        if pr.get("is_revert")
    ][:5]
    return co_changed, co_ranked, owners, reverts


def _impact_args(input: CodeImpactInput) -> dict[str, Any]:
    """The impact knobs on the trace row: the request's shape and depth, file and author
    counts, the diff's size."""
    shape = "symbol" if (input.name or input.symbol_id) else ("diff" if input.diff else "files")
    return answer_args(
        input,
        "depth",
        "files",
        "exclude_authors",
        "summary_only",
        "per_hop_limit",
        "offset",
        "pr_number",
        "new_side_sha",
        "repo_group",
        shape=shape,
        diff_bytes=len(input.diff) or None,
    )


def _indexed_prefixes(org: str, ns: str) -> tuple[str, ...]:
    """The repo entry's indexed path prefixes for `paths_seen`'s `unindexed` class; ()
    when the namespace has no entry (nothing is outside an index we cannot describe).
    Never raises: telemetry on a verdict must not fail the verdict."""
    try:
        from server.code.domain.index.repos import repo_for_namespace

        cfg = repo_for_namespace(org, ns)
        return tuple(cfg.path_prefixes) if cfg else ()
    except Exception as e:  # noqa: BLE001 — no prefixes: no path reads as outside the index
        degradations.partial("code_index", "path_prefixes_unread", e)
        logger.debug("repo prefixes lookup skipped: %s", e)
        return ()


async def _false() -> bool:
    return False
