"""Operator command bodies for the `loom` CLI: recalibration, knowledge rechunk
and lexical stats, the state and the reset of a namespace's postings, and the
sensitivity and integrity repairs. `loom --help` lists them."""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import logging
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextlib import nullcontext, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from server.cli._apply import add_apply_flags
from server.cli._ch import OrgFree, dry_run_orgs, reads, run_connected, writes

if TYPE_CHECKING:
    from server.embedding import Embedder
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.domain.chunking import Chunk
    from server.knowledge.domain.discussion import TurnMap
    from server.knowledge.store.documents import DocumentRow

log = logging.getLogger(__name__)


def _cmd_recalibrate(args: argparse.Namespace) -> int:
    """Manually trigger the recalibration worker pass.

    Same logic as the weekly recalibration worker, but immediate. Use after
    shipping a new corpus so per-NS thresholds activate without waiting up to
    a week. Exit 0 on success, 1 on probe failure.
    """
    import sys

    from server.memory.workers.recalibration import run_pass

    async def _run(ch: Any) -> int:
        try:
            result = await run_pass()
        except Exception as e:  # noqa: BLE001 — a failed probe is exit 1, the calibration stays
            print(f"recalibration failed: probe error: {e}", file=sys.stderr)
            return 1
        if not result.ran:
            # Skipped on a fake embedder is OK, not a failure.
            print(f"recalibration skipped: {result.skipped_reason}", file=sys.stderr)
            return 0
        assert result.new_calibration_at is not None  # set whenever the pass ran
        print(f"✓ recalibration complete at {result.new_calibration_at.isoformat()}")
        if result.drift_warnings:
            print(f"  {len(result.drift_warnings)} drift warning(s):")
            for w in result.drift_warnings:
                print(f"    - {w}")
        return 0

    return run_connected(_run, org_free=writes("the embedder's calibration, deployment-wide"))


# ----------------------------------------------------------------------
# loom rechunk — cut stored documents again under the current windows
# ----------------------------------------------------------------------

# The run's rows in loom.worker_status, which Health → Workers shows, and its ledger rows.
RECHUNK_WORKER = "knowledge_rechunk"
RECHUNK_OPERATION = "cli.rechunk"
# How often a run writes its progress row.
PROGRESS_EVERY_S = 60.0  # not a setting: a row a minute shows a long run moving
# The exit codes besides 0 (done) and 1 (a document failed).
EXIT_REFUSED = 2  # a bad argument or an unknown source
EXIT_HELD = 3  # held at the daily spend cap where the documents live


class RechunkRefused(Exception):
    """The run cannot start; the message is the command's error line."""


@dataclass
class ClassCounts:
    """The changed documents of one content class: their windows, the inputs sent to the
    embedder and those a stored vector answered, and the spend, estimated for a dry run
    (`cost_estimated`)."""

    documents: int = 0
    windows: int = 0
    re_embedded: int = 0
    reused: int = 0
    cost_usd: float = 0.0
    cost_estimated: bool = False


@dataclass
class RechunkCounts:
    """One run of `loom rechunk`. `home` is where the documents live: the namespace, or a
    mirrored source's mirror. Of the `documents` listed, `unchanged` already have the
    windows the current settings cut and are left as they are, `skipped_uploads` are the
    addresses of files `knowledge.ingest` stored, and the rest are `rewritten` or `failed`,
    an address with no live row among the failed; `classes` counts the changed ones by
    content class, and `windows_written` the windows of the rewritten ones."""

    org: str
    namespace: str
    home: str
    source: str = ""
    source_uri: str = ""
    documents: int = 0
    unchanged: int = 0
    skipped_uploads: list[str] = field(default_factory=list)
    rewritten: int = 0
    windows_written: int = 0
    failed: list[str] = field(default_factory=list)
    classes: dict[str, ClassCounts] = field(default_factory=dict)
    held_at_cap: bool = False
    duration_s: float = 0.0
    dry_run: bool = True
    model: str = ""
    priced: bool = True

    def total(self) -> ClassCounts:
        """Every class's counts summed."""
        out = ClassCounts()
        for c in self.classes.values():
            out.documents += c.documents
            out.windows += c.windows
            out.re_embedded += c.re_embedded
            out.reused += c.reused
            out.cost_usd += c.cost_usd
            out.cost_estimated |= c.cost_estimated
        return out

    def exit_code(self) -> int:
        if self.held_at_cap:
            return EXIT_HELD
        return 1 if self.failed else 0


async def _selection(org: str, namespace: str, source: str) -> tuple[str, dict[str, Any] | None]:
    """Where the run reads and writes, and the listing filter that selects its documents:
    the namespace and every document, or for `source` its home and the copies it owns, as
    `source_exclusions._copies` finds them (an assigned source's address prefix, else its
    tag); None, reading nothing, for a mirrored source whose namespace has no mirror yet.
    RechunkRefused for a source that is not active, or whose home this build cannot
    name."""
    from server.core.tag_sql import TagFilter
    from server.knowledge.app.mirrors import live_mirror
    from server.knowledge.domain import sources as domain
    from server.knowledge.domain.assigned_source import assigned_prefix
    from server.knowledge.store import sources as sources_repo

    if not source:
        return namespace, {}
    name = domain.normalize_name(source)
    src = await sources_repo.get_source(org, namespace, name)
    if src is None:
        raise RechunkRefused(f"no active source named {name} in {org}/{namespace}")
    if src.access == domain.MIRRORED_ACCESS:
        mirror = await live_mirror(org, namespace)
        if not mirror:
            return namespace, None
        src = dataclasses.replace(src, mirror=mirror)
    try:
        home, tag = domain.home(src)
    except ValueError as e:
        raise RechunkRefused(str(e)) from None
    if domain.is_assigned(src):
        return home, {"uri_prefixes": [assigned_prefix(src.source_id)]}
    return home, {"tag_filter": TagFilter((tag,), "exact_any")}


def _rewrite_body(row: DocumentRow) -> KnowledgeUpsertInput:
    """The upsert that sends a stored document's own text again: its address, title,
    description, tags and metadata as stored."""
    from server.knowledge.api.models_knowledge import KnowledgeUpsertInput
    from server.knowledge.domain.sources import json_object

    return KnowledgeUpsertInput(
        org=row.org,
        namespace=row.namespace,
        source_uri=row.source_uri,
        content=row.content,
        title=row.title or "",
        description=row.description or "",
        tags=list(row.tags or []),
        metadata=json_object(row.metadata),
    )


class _Rechunk:
    """A run's state: its counts, the serving embedder, the listing filter and when it
    last reported its progress."""

    def __init__(
        self,
        counts: RechunkCounts,
        embedder: Embedder,
        select: dict[str, Any],
        page_size: int,
        progress: Callable[[RechunkCounts], Awaitable[None]] | None,
    ) -> None:
        from server.core.naming import is_mirror_name

        self.counts = counts
        self.embedder = embedder
        self.select = select
        self.page_size = page_size
        self.progress = progress
        self.reported = time.monotonic()
        # A mirror's work is private: its spend goes to the mirror's own ledger.
        self.private = is_mirror_name(counts.home)

    async def pages(self) -> None:
        """The documents newest first, a page at a time. A rewritten document moves above
        the cursor, so no page reads it again. A write checks the spend cap before the
        first page and before each page after one that spent, and stops when it holds."""
        # not served: lists addresses; `_page` reads each row's text to cut it again
        from server.knowledge.domain import list_order
        from server.knowledge.store import documents as documents_repo

        c = self.counts
        if not c.dry_run and await self._over_cap():
            return
        if c.source_uri:
            await self._page([c.source_uri])
            return
        cursor: list_order.Position | None = None
        spent = False
        while True:
            page = await documents_repo.live_addresses(
                c.org, c.home, limit=self.page_size, cursor=cursor, **self.select
            )
            if not page or (spent and await self._over_cap()):
                return
            last = page[-1]
            cursor = list_order.position("ingested", last, c.home, str(last["source_uri"]))
            spent = await self._page([str(d["source_uri"]) for d in page])
            if len(page) < self.page_size:
                return

    async def _over_cap(self) -> bool:
        """Whether the home's daily spend cap holds the run, read uncached once the spend
        the run emitted is in the ledger; a failed read holds it."""
        from server.observability import budget
        from server.observability.events import get_emitter

        await get_emitter().flush_now()
        c = self.counts
        c.held_at_cap = await budget.namespace_over_cap(c.org, c.home, fail_open=False)
        return c.held_at_cap

    async def _page(self, uris: list[str]) -> bool:
        """Re-chunk the documents at `uris`, reading their rows, their carried turn maps and
        their live chunks' inputs one statement each. True when a write spent."""
        # not served: re-chunks the stored text, whose hidden marks the same text keeps
        from server.knowledge.app import discussion_writes
        from server.knowledge.domain.sources import json_object
        from server.knowledge.store import chunks as chunks_repo
        from server.knowledge.store import documents as documents_repo

        c = self.counts
        found = {
            r.source_uri: r for r in await documents_repo.get_many_by_uris(c.org, c.home, uris)
        }
        c.documents += len(uris)
        rows: list[DocumentRow] = []
        for uri in uris:
            row = found.get(uri)
            if row is None:
                self._failed(uri, "no live document row")
            elif row.artifact_sha256:
                # A file knowledge.ingest stored: its windows come from the file, which a
                # new ingest of it cuts again; its text alone would lose its locators.
                c.skipped_uploads.append(uri)
            else:
                rows.append(row)
        if not rows:
            return False
        maps = await discussion_writes.carried_maps(
            [(r, r.content, json_object(r.metadata)) for r in rows]
        )
        live = await chunks_repo.live_inputs(
            c.org, c.home, self.embedder.model_name, self.embedder.dim, [r.source_uri for r in rows]
        )
        spent = False
        for row in rows:
            spent |= await self._document(row, maps.get(row.source_uri), live.get(row.source_uri))
            if self.progress and time.monotonic() - self.reported >= PROGRESS_EVERY_S:
                self.reported = time.monotonic()
                await self.progress(c)
        return spent

    async def _document(
        self, row: DocumentRow, turn_map: TurnMap | None, live: list[str] | None
    ) -> bool:
        """Plan the windows a rewrite of the document's text cuts. Equal to its live chunks'
        embedding inputs, the document is unchanged and nothing is sent or written; else a
        dry run estimates the rewrite and a write rewrites it. True when it spent."""
        from server.knowledge.app import writes as knowledge_writes
        from server.knowledge.domain.chunking import embed_input_digest

        body = _rewrite_body(row)
        try:
            plan = await asyncio.to_thread(
                knowledge_writes.rewrite_plan, body, row, turn_map, self.embedder
            )
        except Exception as e:  # noqa: BLE001 — one bad document must not stop the run
            self._failed(row.source_uri, f"{type(e).__name__}: {e}")
            return False
        digests = [embed_input_digest(t) for t in knowledge_writes.embedding_texts(plan)]
        if digests == live:
            self.counts.unchanged += 1
            return False
        counted = self.counts.classes.setdefault(plan[0].content_class, ClassCounts())
        counted.documents += 1
        counted.windows += len(plan)
        if self.counts.dry_run:
            self._estimate(counted, plan, digests, live or [])
            return False
        return await self._rewrite(row, body, turn_map, counted, len(plan))

    def _estimate(
        self, counted: ClassCounts, plan: list[Chunk], digests: list[str], live: list[str]
    ) -> None:
        """A dry run's count of one document: a window whose input its own live chunks hold
        keeps its vector, and each other distinct input is embedded at the price of its
        tokens. An upper bound: the write also finds inputs elsewhere in the namespace."""
        from server.observability.cost_accumulator import embed_cost_usd

        held = set(live)
        fresh = {d: chunk.tokens for d, chunk in zip(digests, plan, strict=True) if d not in held}
        counted.reused += sum(d in held for d in digests)
        counted.re_embedded += len(fresh)
        counted.cost_usd += embed_cost_usd(self.embedder.model_name, sum(fresh.values()))
        counted.cost_estimated = True

    async def _rewrite(
        self,
        row: DocumentRow,
        body: KnowledgeUpsertInput,
        turn_map: TurnMap | None,
        counted: ClassCounts,
        windows: int,
    ) -> bool:
        """Write the document's `windows` again as a revision under its own access list,
        author and hidden passages, its unchanged windows keeping their vectors, and book the
        spend where the namespace cap reads it. True when it spent."""
        from server.core.pg_lease import PublicationPending
        from server.knowledge.app import vector_reuse
        from server.knowledge.app import writes as knowledge_writes
        from server.knowledge.domain import access_list
        from server.llm import customer
        from server.observability import cost_accumulator
        from server.workers import cost_event

        c = self.counts
        started = time.monotonic()
        with (
            cost_accumulator.isolated_op() as acc,
            customer.for_org(c.org, namespace=c.home),
            vector_reuse.tally() as tally,
        ):
            try:
                # PublicationPending: committed, and the delivery worker publishes it.
                with suppress(PublicationPending):
                    await knowledge_writes.handle_knowledge_upsert(
                        body,
                        # A write of the document since the read refuses this one (HeadMoved).
                        read_version=row.version,
                        permissions=access_list.from_json(row.access_json),
                        review_route="internal:rechunk",
                        turn_map=turn_map,
                        embed_path="rechunk",
                        rewrite=True,  # its source's screen; stored text is never refused
                    )
                c.rewritten += 1
                c.windows_written += windows
            except Exception as e:  # noqa: BLE001 — one bad document must not stop the run
                self._failed(row.source_uri, f"{type(e).__name__}: {e}")
            finally:
                counted.re_embedded += tally.embedded
                counted.reused += tally.reused
                counted.cost_usd += acc.cost_usd
                counted.cost_estimated |= acc.cost_estimated
                spent = cost_event.spent(acc)
                # Both drain `acc` into the document's ledger row and never raise.
                if self.private:
                    await cost_event.write_private_cost_event_for(
                        org=c.org, namespace=c.home, operation=RECHUNK_OPERATION, started=started
                    )
                else:
                    cost_event.emit_worker_cost_event_for(
                        org=c.org, namespace=c.home, operation=RECHUNK_OPERATION, started=started
                    )
        return spent

    def _failed(self, uri: str, error: str) -> None:
        self.counts.failed.append(f"{uri}: {error}")
        log.warning(
            "rechunk of %s/%s: %s failed: %s", self.counts.org, self.counts.home, uri, error
        )


async def rechunk_documents(
    org: str,
    namespace: str,
    *,
    source: str = "",
    source_uri: str = "",
    dry_run: bool = True,
    page_size: int = 50,
    progress: Callable[[RechunkCounts], Awaitable[None]] | None = None,
) -> RechunkCounts:
    """Cut a namespace's live documents again from their stored text under the current
    window settings and the serving embedder: `source`'s alone (in its mirror for a
    mirrored source), or the one at `source_uri`. A document whose windows equal its live
    chunks' is left as it is, at no cost. A changed one is written again through
    `knowledge.upsert` as a new revision with its access list, author and hidden passages,
    each unchanged window keeping its stored vector, so only the new windows are embedded.
    `dry_run` writes nothing and estimates the windows and the cost. A write stops when
    the daily spend cap of the namespace, or of the mirror, holds it (`held_at_cap`),
    after at most one page's spend past it. `progress` is called with the run's counts
    as it starts and then about every `PROGRESS_EVERY_S`. RechunkRefused when the run
    cannot start."""
    from server.core.ch import query_tag
    from server.embedding import get_embedder
    from server.knowledge.app import private_sync
    from server.knowledge.domain.sources import normalize_name
    from server.observability.cost_accumulator import is_priced_for
    from server.observability.events import get_emitter

    started = time.monotonic()
    with query_tag(RECHUNK_OPERATION):
        home, select = await _selection(org, namespace, source)
        embedder = get_embedder()
        counts = RechunkCounts(
            org,
            namespace,
            home,
            # As the source is looked up and named in an error.
            source=normalize_name(source),
            source_uri=source_uri,
            dry_run=dry_run,
            model=embedder.model_name,
            priced=is_priced_for(embedder.model_name, embedding=True),
        )
        if select is None:
            return counts
        run = _Rechunk(counts, embedder, select, page_size, progress)
        # A mirror's work runs in its private scope, which also keeps its log lines out.
        with private_sync.scope() if run.private else nullcontext():
            try:
                if progress:
                    await progress(counts)
                await run.pages()
            finally:
                # The last page's spend reaches the ledger before the process exits.
                await get_emitter().flush_now()
            counts.duration_s = time.monotonic() - started
            _log_run(counts)
    return counts


def _log_run(c: RechunkCounts) -> None:
    total = c.total()
    log.info(
        "rechunk of %s/%s: %d document(s), %d unchanged, %d rewritten, %d failed, "
        "%d window(s) re-embedded, %d reused, $%.4f%s",
        c.org,
        c.home,
        c.documents,
        c.unchanged,
        c.rewritten,
        len(c.failed),
        total.re_embedded,
        total.reused,
        total.cost_usd,
        ", held at the spend cap" if c.held_at_cap else "",
    )


def _rechunk_scope(c: RechunkCounts) -> str:
    """What a run re-chunked, as its first line names it."""
    if c.source:
        where = f" (documents in {c.org}/{c.home})" if c.home != c.namespace else ""
        return f"source {c.source} of {c.org}/{c.namespace}{where}"
    if c.source_uri:
        return f"{c.source_uri} of {c.org}/{c.namespace}"
    return f"{c.org}/{c.namespace}"


def _rechunk_row(name: str, c: ClassCounts) -> str:
    return (
        f"{name:<13}{c.documents:>9}{c.windows:>9}{c.re_embedded:>13}{c.reused:>8}"
        f"{c.cost_usd:>10.4f}"
    )


def rechunk_lines(c: RechunkCounts) -> list[str]:
    """What `loom rechunk` prints: the documents, a table of the changed ones by content
    class, the duration and the model, and the notes the counts call for."""
    verb = "would re-chunk" if c.dry_run else "re-chunked"
    lines = [
        f"{verb} {_rechunk_scope(c)}: {c.documents} document(s), {c.unchanged} unchanged, "
        f"{len(c.skipped_uploads)} uploaded file(s) skipped, {len(c.failed)} failed",
        f"{'class':<13}{'documents':>9}{'windows':>9}{'re-embedded':>13}{'reused':>8}"
        f"{'cost_usd':>10}",
    ]
    lines += [_rechunk_row(name, counted) for name, counted in c.classes.items()]
    total = c.total()
    lines.append(_rechunk_row("total", total))
    took = f"took {c.duration_s:.1f} s; model {c.model}"
    if not c.priced:
        took += " (the model has no price: cost shows 0)"
    elif total.cost_estimated and not c.dry_run:
        took += " (cost estimated)"
    lines.append(took)
    if c.dry_run:
        lines.append(
            "(estimated: at most this many windows re-embedded; run with --apply to re-chunk)"
        )
    if c.skipped_uploads:
        lines.append(
            "an uploaded file is cut from its original, not its stored text: ingest the "
            "original again to re-chunk it"
        )
        lines += [f"  to ingest again: {u}" for u in c.skipped_uploads]
    if c.held_at_cap:
        lines.append(
            f"held at the daily spend cap of {c.org}/{c.home} after {c.documents} document(s); "
            "run the command again after the cap resets"
        )
    lines += [f"  failed: {f}" for f in c.failed]
    return lines


@dataclass
class _PassRows:
    """A run's rows in loom.worker_status, which Health → Workers shows: its progress, then
    its end. They share the run's pass id and start, and each later finish replaces the row
    before. A run on a mirror writes only its end, its state with no count, spend or
    duration, as every private pass does: each of its rows would carry its start as its
    finish, and the last of them could not be told from the others."""

    namespace: str
    started: datetime = field(default_factory=lambda: datetime.now(UTC))
    pass_id: uuid.UUID = field(default_factory=uuid.uuid4)
    # The run's own counts, which it goes on adding to, from its start (`progress`).
    counts: RechunkCounts | None = None

    async def progress(self, counts: RechunkCounts) -> None:
        """A row that shows the run running with its counts so far, at its start and then
        about every `PROGRESS_EVERY_S`; none on a mirror."""
        from server.core.naming import is_mirror_name

        self.counts = counts
        if not is_mirror_name(counts.home):
            await self.write("partial", "running", counts)

    async def stop(self, error: BaseException) -> None:
        """End a run that raised: `cancelled` when interrupted, else `failed`, with its
        counts and spend as they stood when it raised, or its state alone when it raised
        before it started."""
        status = "failed" if isinstance(error, Exception) else "cancelled"
        await self.write(status, f"stopped: {type(error).__name__}", self.counts)

    async def write(self, status: str, state: str, counts: RechunkCounts | None) -> None:
        """One row: the state with `counts` and the duration, or the state alone without
        counts or on a mirror."""
        from server.core.naming import is_mirror_name
        from server.workers import status_store

        extra = {"command": "loom rechunk", "state": state}
        try:
            if counts is None or is_mirror_name(counts.home):
                fields: dict[str, Any] = {
                    "finished": self.started,
                    "detail": status_store.detail_text(None, extra),
                }
            else:
                total = counts.total()
                fields = {
                    "finished": datetime.now(UTC),
                    "items_planned": counts.documents,
                    "items_done": counts.rewritten + counts.unchanged + len(counts.skipped_uploads),
                    "rows_written": counts.windows_written,
                    "spent_usd": total.cost_usd,
                    "partial_failures": len(counts.failed),
                    "detail": status_store.detail_text(
                        {
                            "unchanged": counts.unchanged,
                            "re_embedded": total.re_embedded,
                            "reused": total.reused,
                        },
                        extra,
                    ),
                }
            await status_store.record_manual_pass(
                RECHUNK_WORKER,
                namespace=self.namespace,
                status=status,
                started=self.started,
                pass_id=self.pass_id,
                **fields,
            )
        except Exception as e:  # noqa: BLE001 — health reporting never fails the command
            print(f"note: worker_status row not written: {e}", file=sys.stderr)


# A run's end in its loom.worker_status row: status and state, by exit code.
_RECHUNK_ENDS = {
    0: ("ok", "done"),
    1: ("failed", "documents failed"),
    EXIT_HELD: ("partial", "held at the spend cap"),
}


def _cmd_rechunk(args: argparse.Namespace) -> int:
    """Cut a namespace's documents, or one source's, again under the current window
    settings and embedder, and print what that re-embedded, reused and cost; the counts
    as one JSON object with `--json`. Exits 1 when a document failed, 2 on a bad argument
    or an unknown source, 3 when held at the daily spend cap."""

    async def _run(ch: Any) -> int:
        rows = None if args.dry_run else _PassRows(args.namespace)
        try:
            counts = await rechunk_documents(
                args.org,
                args.namespace,
                source=args.source or "",
                source_uri=args.source_uri or "",
                dry_run=bool(args.dry_run),
                progress=rows.progress if rows is not None else None,
            )
        except RechunkRefused as e:
            print(f"error: {e}", file=sys.stderr)
            return EXIT_REFUSED
        except BaseException as e:  # The row ends the run failed or cancelled; the error goes on.
            if rows is not None:
                await rows.stop(e)
            raise
        rc = counts.exit_code()
        if rows is not None:
            await rows.write(*_RECHUNK_ENDS[rc], counts)
        if args.json:
            print(json.dumps(dataclasses.asdict(counts)))
        else:
            print("\n".join(rechunk_lines(counts)))
        return rc

    return run_connected(_run, orgs=dry_run_orgs(args))


# ----------------------------------------------------------------------
# loom lexical-stats-rebuild — recompute BM25 document frequency and spelling counts
# ----------------------------------------------------------------------


def _cmd_lexical_stats_rebuild(args: argparse.Namespace) -> int:
    """Recompute BM25 document frequency for a namespace from its live rows
    (knowledge chunks, memory excerpts, session turns), and the spelling counts of its
    memory excerpts. Run after bulk deletes / supersessions or on a schedule; the views
    only see inserts. `--backfill` fills the session statistics of every namespace
    instead."""

    from server.memory.store import term_freq as term_freq_repo

    if args.backfill:
        if args.org or args.namespace:
            print(
                "error: --backfill fills every namespace: drop --org and --namespace",
                file=sys.stderr,
            )
            return 2

        async def _backfill(ch: Any) -> int:
            n = await term_freq_repo.backfill_sessions(ch)
            print(f"session statistics filled for {n} namespace(s)")
            return 0

        return run_connected(
            _backfill, org_free=writes("session statistics of every org's namespaces")
        )
    if not (args.org and args.namespace):
        print(
            "error: name the namespace with --org and --namespace, or pass --backfill",
            file=sys.stderr,
        )
        return 2
    # The spelling counts are of memory excerpts: --no-memory skips them too.
    planes = tuple(
        p for p in term_freq_repo.PLANES if getattr(args, "memory" if p == "spelling" else p, True)
    )

    async def _run(ch: Any) -> int:
        # not served: term counts only
        deleted = await term_freq_repo.rebuild(
            ch, org=args.org, namespace=args.namespace, planes=planes
        )
        for plane, n in deleted.items():
            print(f"{plane}: replaced {n} aggregate row(s) for {args.org}/{args.namespace}")
        return 0

    return run_connected(_run, orgs=(args.org,))


# ----------------------------------------------------------------------
# loom lexical-postings-status / lexical-postings-reset — a namespace's postings
# ----------------------------------------------------------------------


def _at(when: Any) -> str:
    """A time ClickHouse answered, in UTC to the second."""
    return f"{when:%Y-%m-%dT%H:%M:%SZ}"


def _postings_line(org: str, row: Mapping[str, Any]) -> str:
    """One namespace's postings as `loom lexical-postings-status` prints them."""
    line = (
        f"{org}/{row['namespace']}  {row['state']}  "
        f"{int(row['chunk_rows'])} of {int(row['rankable_chunks'])} chunk(s) with postings  "
    )
    if row["checked_at"]:
        line += (
            f"last check {_at(row['checked_at'])}: filled {int(row['filled_by_last_check'])}, "
            f"found {int(row['orphans_found_by_last_check'])} version(s) without chunks"
        )
    else:
        line += "no finished check on record"
    if row["reset_requested_at"]:
        line += f"  reset requested {_at(row['reset_requested_at'])}"
    return line


def _cmd_lexical_postings_status(args: argparse.Namespace) -> int:
    """Print the state of the postings of each namespace of an org, or of one: its
    state, its chunk rows against the chunks lexical search ranks (the two counts a
    search compares before it ranks a complete namespace from its postings), the last
    check and a reset still to be answered; the largest first. It writes nothing."""
    from server.embedding.embedder import served_model_label
    from server.knowledge.store import chunk_terms
    from server.settings import settings

    async def _run(ch: Any) -> int:
        # The served model's label, not its embedder: the command embeds nothing.
        model = served_model_label(settings.embedding_model)
        rows = await chunk_terms.postings(args.org, args.namespace or None, model=model, ch=ch)
        for row in rows:
            print(_postings_line(args.org, row))
        if not rows:
            scope = f"{args.org}/{args.namespace}" if args.namespace else args.org
            print(f"{scope} holds no document chunk and no postings")
        return 0

    return run_connected(_run, org_free=reads("reads the state of an org's postings"))


def _cmd_lexical_postings_reset(args: argparse.Namespace) -> int:
    """Ask the postings worker to delete one namespace's postings and write them again
    from its chunks. The command writes the request and deletes nothing: the worker
    marks the namespace `filling`, deletes the postings `RESET_HOLD_SECONDS` later and
    fills them. From that mark until the worker's clean check, searches of the namespace
    rank from chunk text: the same results, at the cost of reading its text. The parser
    requires `--namespace`, and the command refuses a namespace that holds no chunk and
    no postings, which the request would otherwise leave a row for."""
    from server.embedding.embedder import served_model_label
    from server.knowledge.domain.chunk_terms import RESET_HOLD_SECONDS
    from server.knowledge.store import chunk_terms
    from server.memory.domain.provenance import cli_actor
    from server.settings import settings

    scope = f"{args.org}/{args.namespace}"

    async def _run(ch: Any) -> int:
        # The served model's label, not its embedder: the command embeds nothing.
        model = served_model_label(settings.embedding_model)
        held = await chunk_terms.postings(args.org, args.namespace, model=model, ch=ch)
        if not held:
            print(
                f"error: {scope} holds no document chunk and no postings: nothing to reset",
                file=sys.stderr,
            )
            return 1
        await chunk_terms.request_terms_reset(
            args.org, args.namespace, actor=cli_actor(args.cmd), ch=ch
        )
        print(
            f"reset requested for the postings of {scope}; nothing is deleted yet.\n"
            "The postings worker marks the namespace filling at its next pass, deletes "
            f"its postings {RESET_HOLD_SECONDS} s later and writes them again from the "
            "namespace's chunks. No chunk is touched.\n"
            "Search of the namespace answers throughout with the same results: from "
            "that pass on its lexical leg ranks from chunk text, which costs more a "
            "search, until the worker has refilled the namespace and found it complete.\n"
            f"Follow it with: loom lexical-postings-status --org {args.org} "
            f"--namespace {args.namespace}"
        )
        return 0

    return run_connected(_run, orgs=(args.org,))


def _add_lexical_postings_parsers(sub: Any) -> None:
    """`loom lexical-postings-status` and `loom lexical-postings-reset`."""
    p_status = sub.add_parser(
        "lexical-postings-status",
        help="Print the state of the postings (each chunk's stored term counts) of every "
        "namespace of an org, the largest first: none, filling or complete, the chunks "
        "with postings, the last check and a reset still to be answered. Read-only.",
    )
    p_status.add_argument("--org", required=True, help="Org whose namespaces are listed")
    p_status.add_argument("--namespace", default="", help="Only this namespace")
    p_status.set_defaults(func=_cmd_lexical_postings_status)

    p_reset = sub.add_parser(
        "lexical-postings-reset",
        help="Ask the postings worker to delete one namespace's postings and write them "
        "again from its chunks, after a suspected fault. The command deletes nothing "
        "itself and touches no chunk. Search answers throughout with the same results: "
        "searches of the namespace rank from chunk text, at a higher cost, until the "
        "worker has refilled it. "
        "It does not rebuild document frequencies: that is lexical-stats-rebuild.",
    )
    p_reset.add_argument("--org", required=True, help="Org that owns the namespace")
    p_reset.add_argument(
        "--namespace", required=True, help="Namespace whose postings are written again"
    )
    p_reset.set_defaults(func=_cmd_lexical_postings_reset)


# ---------------------------------------------------------------------------
# loom sensitivity-sweep / loom integrity-repair
# ---------------------------------------------------------------------------


def _cmd_sensitivity_sweep(args: argparse.Namespace) -> int:
    """Label live rows the sensitivity detector would have labelled on write.

    `--dry-run` (default) prints the counts by level, by probe shape and by
    namespace and writes nothing. `--apply` writes one new memory version per
    labelled row, tombstones a `high` row's embedding rows and entity
    vectors, tags a `medium` row's embedding rows. The closing line is the
    high-sensitivity invariant: live `high` rows that still have a live embedding row.
    """
    return run_connected(
        lambda ch: _sensitivity_sweep_run(ch, args),
        org_free=_sweep_org_free(args),
    )


async def _sensitivity_sweep_run(ch: Any, args: argparse.Namespace) -> int:
    from server.memory.app import sensitivity_sweep as sweep
    from server.settings import settings

    org = args.org or None
    ns = args.namespace or None
    limit = args.limit
    report = await sweep.scan(
        org=org,
        namespace=ns,
        since_days=int(args.since_days or 0) or None,
        limit=limit,
        # A small `--limit` still reads the scope in pages as large as the worker's.
        page_size=max(limit, int(settings.sensitivity_sweep_max_rows_per_pass)),
        pages=None,  # page through the whole scope, up to `--limit` candidates
        only_shapes=getattr(args, "only_shape", None) or None,
        ch=ch,
    )
    levels, shapes = report.by_level, report.by_shape
    scope = " ".join(x for x in (f"org={org}" if org else "", f"namespace={ns}" if ns else "") if x)
    print(
        f"{report.scanned} unlabelled row(s) matched the coarse shape filter"
        + (f" ({scope})" if scope else "")
        + ("; --limit candidates found — re-run after applying" if report.truncated else "")
    )
    print(
        f"detector would label {len(report.candidates)}: high={levels.get('high', 0)} "
        f"medium={levels.get('medium', 0)} | shapes: credential={shapes.get('credential', 0)} "
        f"email={shapes.get('email', 0)} phone={shapes.get('phone', 0)} "
        f"other={shapes.get('other', 0)}"
    )
    per_ns = sorted(report.by_namespace().items(), key=lambda kv: -sum(kv[1].values()))
    for (o, n), c in per_ns[: int(args.show)]:
        print(f"  {o}/{n:<40} high={c.get('high', 0):>4} medium={c.get('medium', 0):>5}")
    if len(per_ns) > int(args.show):
        print(f"  … {len(per_ns) - int(args.show)} more namespace(s)")
    rc = 0
    if not args.dry_run and report.candidates:
        result = await sweep.apply(report.candidates, ch=ch)
        print(f"applied: {json.dumps(result.as_dict(), sort_keys=True)}")
        for err in result.errors[:10]:
            print(f"  error: {err}", file=sys.stderr)
        if result.errors:
            rc = 1
    elif report.candidates:
        print("dry run — pass --apply to write the labels")
        rc = 1
    high_live = await sweep.high_with_embedding_count(org=org, namespace=ns, ch=ch)
    print(f"invariant: high rows with a live embedding row = {high_live}")
    return rc if high_live == 0 else 1


def _cmd_integrity_repair(args: argparse.Namespace) -> int:
    """Read the three row-level invariants and, with
    `--apply`, re-emit the dim-0-with-vector rows with their true dimension.
    The drift and valid_to counts are listed, not repaired."""
    return run_connected(
        lambda ch: _integrity_repair_run(ch, args),
        org_free=_repair_org_free(args),
    )


async def _integrity_repair_run(ch: Any, args: argparse.Namespace) -> int:
    from server.memory.store import integrity as repo

    org = args.org or None
    ns = args.namespace or None
    counts = await repo.integrity_counts(ch=ch)
    print(
        "gauges: " + " ".join(f"{k}={counts.get(k, 0)}" for k in repo.GAUGES) + " (deployment-wide)"
    )
    rows = await repo.dim0_with_vector_rows(limit=int(args.limit), org=org, namespace=ns, ch=ch)
    by_ns: dict[str, int] = {}
    for r in rows:
        key = f"{r.get('org')}/{r.get('namespace')}"
        by_ns[key] = by_ns.get(key, 0) + 1
    print(f"{len(rows)} dim-0 row(s) holding a vector in scope")
    for key, n in sorted(by_ns.items(), key=lambda kv: -kv[1])[: int(args.show)]:
        print(f"  {key:<50} rows={n:>5}")
    drift = await repo.drift_sample(limit=int(args.show), org=org, namespace=ns, ch=ch)
    if drift:
        print("tombstone/status drift, largest first (listed, not repaired):")
        for d in drift:
            print(
                f"  {d['org']}/{str(d['namespace']):<40} status={d['status']:<11} "
                f"rows={int(d['n']):>6}"
            )
    rc = 0
    if rows and not args.dry_run:
        n = await repo.repair_dim0_rows(rows, ch=ch)
        print(f"re-emitted {n} embedding row(s) with embedding_dim = length(embedding)")
        counts = await repo.integrity_counts(ch=ch)
        print("gauges after: " + " ".join(f"{k}={counts.get(k, 0)}" for k in repo.GAUGES))
    elif rows:
        print("dry run — pass --apply to re-emit them")
        rc = 1
    return rc if not any(counts.get(k, 0) for k in repo.GAUGES) else max(rc, 1)


def _positive_int(value: str) -> int:
    try:
        n = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"{value!r} is not a positive integer") from None
    if n < 1:
        raise argparse.ArgumentTypeError(f"{value!r} is not a positive integer")
    return n


def _add_sensitivity_sweep_parser(sub: Any) -> None:
    """`loom sensitivity-sweep`: the detector's late pass."""
    p_ssw = sub.add_parser(
        "sensitivity-sweep",
        help="Label live rows the sensitivity detector would have "
        "labelled on write but a path skipped. Dry run by default: "
        "counts by level, probe shape and namespace. --apply writes one new version "
        "per row, tombstones a high row's embedding rows and tags a medium row's. "
        "The closing line is the high-sensitivity invariant (high rows with a live "
        "embedding).",
    )
    p_ssw.add_argument("--org", default="", help="Limit to one org")
    p_ssw.add_argument("--namespace", default="", help="Limit to one namespace")
    p_ssw.add_argument(
        "--since-days", type=int, default=0, help="Only rows created in the last N days (0 = all)"
    )
    p_ssw.add_argument(
        "--limit",
        type=_positive_int,
        default=20000,
        help="Candidates found per run, labelled with --apply (default 20000)",
    )
    p_ssw.add_argument("--show", type=int, default=20, help="Namespaces to print")
    p_ssw.add_argument(
        "--only-shape",
        action="append",
        choices=["credential", "email", "phone", "other"],
        help="Select only rows of this probe shape (repeatable); credential is every row "
        "the detector reads as high (a credential, card number, SSN or stated PIN); the "
        "phone shape is a ten-digit run and the noisiest, so apply credential + email first",
    )
    add_apply_flags(p_ssw, writes="write the labels")
    p_ssw.set_defaults(func=_cmd_sensitivity_sweep)


def _add_recalibrate_parser(sub: Any) -> None:
    """The `recalibrate` subcommand."""
    p_recal = sub.add_parser(
        "recalibrate",
        help="Re-probe the embedder + run per-NS calibration immediately "
        "(otherwise this runs weekly via the recalibration worker).",
    )
    p_recal.set_defaults(func=_cmd_recalibrate)


def _sweep_org_free(args: argparse.Namespace) -> OrgFree:
    """What this run does to the cell's stores: its read-only mode reads."""
    if args.dry_run:
        return reads("counts what a sweep would label")
    return writes("sweeps the cell's own rows: every org it touches is held")


def _repair_org_free(args: argparse.Namespace) -> OrgFree:
    """What this run does to the cell's stores: its read-only mode reads."""
    if args.dry_run:
        return reads("counts the invariants a repair would fix")
    return writes("repairs the cell's own rows: every org it touches is held")
