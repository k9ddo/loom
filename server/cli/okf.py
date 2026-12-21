"""`loom export` / `loom import` — a namespace, or every one, as git-native OKF bundles.

  loom export --namespace NS --out ./knowledge      # rows → Markdown files
  loom import ./knowledge --namespace NS [--verify]  # Markdown files → rows
  loom export --out ./memory                         # every namespace, ./memory/<ns>/
  loom import ./memory                               # each folder into its namespace

Both talk to a running Loom over HTTP with the caller's JWT, or with none on a
single-user server (Loom Lite's default), so they work against any deployment
and go through the same authz, conflict detection and audit as every other write.
The mapping lives in `server/memory/domain/okf_bundle.py` (pure, unit-tested); this
module is the transport and the file system.

Export writes nothing to Loom: `memory.list` pages every live row of the namespace
(all agents), `memory.bulk_get` fetches full values in batches, and the
planned files are written under `--out`. A complete export also removes the
files an earlier export wrote there that this one no longer writes, so a directory
exported into again (a git checkout) stays the namespace; files without Loom's
frontmatter are left alone. Commit the result to a repo the team already
reviews — memory changes, deletes included, become a diff.

Typed edges travel: export pages the namespace's live
`operator_edges` through `memory.export_evidence kind=edges` and writes them
as `relates_to` frontmatter; import re-creates them with `memory.link`
(`--no-links` skips either side). Provenance travels: the
`loom:` block carries `source_class`, `sensitivity`, `superseded_by` and
`valid_to`; `sensitivity: high` rows stay home unless `--include-high`.

Import is `memory.set` per concept (under the writer each file records, or `--agent`), subject
to conflict detection. A concept whose live row already holds everything the
set would write is skipped, as is an edge that is already live: re-sending
them would count as reinforcement and write version and audit rows, so a
scheduled sync stays a no-op until the source changes. `--prune` deletes the
rows an earlier import wrote whose key has left the bundle, and retracts the caller's own
row of each link an earlier import wrote that has left it, when the export marked its
typed links complete. With
`--verify`, concepts whose frontmatter carries a `human:` verification are
re-attested through `memory.verify` AS THE IMPORTING CALLER — the server
decides the actor from the token (without one, the single user of a server only this
machine reaches, such as Loom Lite); the bundle's actor is recorded in the memory's
tags for provenance, never forged.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
from collections import Counter
from collections.abc import Collection, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from server.cli._client import (
    add_client_options,
    connect,
    count_notes,
    error_line,
    jwt_claims,
    not_signed_in,
    printed_command,
    refused_for_agent,
    renewed,
    run_notes,
    sdk_words,
    shed_wait_s,
)
from server.cli._proposed import stored_as_proposal, waiting_lines
from server.core.datetimes import naive_utc_now as _now
from server.core.datetimes import to_naive_utc
from server.core.hashing import sha256_value
from server.core.http_redirects import drop_location
from server.core.naming import SENTINEL, fits_rule
from server.memory.domain import okf_bundle as okf
from server.memory.domain import okf_evidence as okf_ev
from server.memory.domain import okf_lint
from server.memory.domain.edge_relations import canonical_edge
from server.memory.domain.graph_quality import canonical_entities
from server.memory.domain.provenance import class_from_trace
from server.memory.domain.sensitivity import ATTRIBUTE_TAG_PREFIX, SENSITIVITY_TAG_PREFIX, is_high
from server.memory.domain.trust import actor_for

_PAGE = 1000
_BULK = 500
_DIGESTS = 2000  # not a setting: the most digests memory.export_evidence serves in one call
# Listings of a namespace that keeps changing before the export gives up calling it complete.
_LIST_ATTEMPTS = 3  # not a setting: a CLI's consistency retry while a namespace changes
# Every concept row the import writes carries this source_trace prefix; --prune deletes
# nothing else.
_TRACE_PREFIX = "okf:"
# The agent of a concept that names none, imported without --agent.
_NO_AGENT = "okf-import"
# A target row: (agent, user_id, session_id, memory_key).
type Row = tuple[str, str, str, str]
# Tags memory.set adds itself (sensitivity tier, attribute labels); a live row carrying one
# the bundle lacks is not a change, since the next write adds it back.
_SERVER_TAGS = (SENSITIVITY_TAG_PREFIX, ATTRIBUTE_TAG_PREFIX)
_LIVE_FIELDS = [
    # the writer, read when the import keeps each row's identity
    "agent",
    "user_id",
    "session_id",
    "memory_type",
    "confidence",
    "source_trace",
    "valid_at",
    "tags",
    "verification",
    "expires_at",
    # prune deletes only the version this listing saw with the import's trace
    "version",
    # a row no import wrote that changed after the export is not written over
    "updated_at",
]
# What memory.list does not return, or blanks for a high row (its hash and entities are
# served by key only); read with memory.bulk_get.
_BULK_FIELDS = ["valid_to", "source_class", "content_sha256", "entities"]


def _resolve_token(args: argparse.Namespace) -> str:
    """The token `connect` resolved, '' for none (a single-user server, as Loom Lite runs
    by default, takes calls without one), with `args.server_url` set to its server; exit
    2 for an agent without one, and exit 1 for a server `address_refusal` refuses, before
    a session's token is read."""
    token, source = connect(args, own_client=True)
    if refused_for_agent(source):
        sys.exit(2)
    return token


def _resolve_org(args: argparse.Namespace, token: str) -> str:
    """`--org`, else the token's; '' without a token, which a single-user server fills
    with its own org (`gates.with_single_user_identity`)."""
    org = args.org or str(jwt_claims(token).get("org") or "")
    if not org and token:
        print("Could not infer org from the token; pass --org.", file=sys.stderr)
        sys.exit(2)
    return org


class _OpRefused(RuntimeError):
    """A non-200 answer: its printed line, with the error envelope's `code` and `detail`
    for a caller that counts one refusal apart or reads a field the line cuts."""

    def __init__(self, line: str, raw: bytes) -> None:
        super().__init__(line)
        try:
            detail = json.loads(raw or b"{}").get("detail")
        except (ValueError, AttributeError):
            detail = None
        self.detail: dict[str, Any] = detail if isinstance(detail, dict) else {}
        self.code = str(self.detail.get("code") or "")


def _suite_refusal(e: RuntimeError) -> str:
    """The line of a write a required regression suite refused: the suite and the hash
    to record results under, read from `detail.held` because the capped error line can
    cut the hash. '' for any other failure."""
    if not isinstance(e, _OpRefused) or e.code != "CHECKS_REQUIRED":
        return ""
    held = e.detail.get("held") or [{}]
    first = held[0] if isinstance(held[0], dict) else {}
    return (
        f"held by required regression suite {first.get('suite', '')!r} "
        f"(revision {first.get('revision', '')}): record passing results for content hash "
        f"{first.get('content_sha256', '')} with knowledge.suites.submit_results, "
        "then import again"
    )


class _Client:
    def __init__(self, args: argparse.Namespace, token: str) -> None:
        import httpx

        # Kept beside the client: `renewed` is asked with the token a call was sent with
        # and the URL as it was given, which httpx rewrites (host case, a default port).
        self._base, self._token = args.server_url.rstrip("/"), token
        # What a 401 to a call sent without a token adds to its line.
        self._signed_out = "" if token else not_signed_in(args)
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self._c = httpx.AsyncClient(
            base_url=self._base,
            timeout=60.0,
            headers=headers,
            event_hooks={"response": [drop_location]},
        )

    async def post(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        """The op's JSON object. Every failure is a RuntimeError — no answer, a
        non-200 (named by its error envelope, never the raw body, which can
        quote the concept's content back), a body that is not JSON — so an
        import counts it against the one concept, link or batch and goes on. A 401 to
        a `loom login` session's token is answered by one refresh and one resend, and a
        call the server's request pool refused before it ran (`shed_wait_s`) by one
        resend after the wait it names: `memory.import_evidence` is a batch op, which
        the pool refuses before it is full."""
        import httpx

        try:
            sent = self._token
            r = await self._c.post(f"/v1/{op}", json=body)
            if r.status_code == 401 and (
                token := await asyncio.to_thread(renewed, sent, f"{self._base}/v1/{op}")
            ):
                self._token = token
                self._c.headers["Authorization"] = f"Bearer {token}"
                r = await self._c.post(f"/v1/{op}", json=body)
            if (wait := shed_wait_s(r.status_code, r.content)) is not None:
                await asyncio.sleep(wait)
                r = await self._c.post(f"/v1/{op}", json=body)
        except httpx.HTTPError as e:
            raise RuntimeError(f"{op} → no answer ({type(e).__name__}: {e})") from e
        if r.status_code != 200:
            line = f"{op} → {error_line(r.status_code, r.reason_phrase, r.content)}"
            if r.status_code == 401 and self._signed_out:
                line += f"; {self._signed_out}"
            raise _OpRefused(line, r.content)
        try:
            data = r.json()
        except ValueError as e:
            raise RuntimeError(f"{op} → HTTP 200, not a JSON answer") from e
        count_notes(data)
        return data if isinstance(data, dict) else {}

    async def close(self) -> None:
        await self._c.aclose()

    async def __aenter__(self) -> _Client:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


# ------------------------------------------------------------------
# export
# ------------------------------------------------------------------


async def _fetch_namespace(
    client: _Client,
    org: str,
    namespace: str,
    *,
    include_tombstoned: bool,
    include_high: bool = False,
    limit: int | None = None,
) -> tuple[list[dict[str, Any]], list[str], str, bool]:
    """Every live row of `namespace` (all agents, users and sessions), full
    values, as memory_to_concept dicts; the keys left out because bulk_get did not
    answer them; why the rows are not known to be every row ('' when they are); and
    whether the listing stopped at `limit`, which caps the rows for smoke runs."""
    # Offset pages shift when the namespace changes mid-listing, which can skip a live row;
    # a bundle that says complete without it would let --prune delete its copy. An export
    # that stopped at --limit, or keeps deleted rows, is never complete, so it is listed once.
    for _ in range(_LIST_ATTEMPTS):
        entries, capped = await _list_namespace(
            client, org, namespace, include_tombstoned=include_tombstoned, limit=limit
        )
        if capped or include_tombstoned:
            why = ""
            break
        why = await _not_listed(client, org, namespace, entries)
        if why != _SHIFTED:
            break
    rows, unreadable = await _with_full_values(
        client,
        org,
        namespace,
        entries,
        include_tombstoned=include_tombstoned,
        include_high=include_high,
    )
    if unreadable and not why:
        # Its absence says nothing about the rows around it.
        why = "a listed row was deleted before its full read"
    return rows, unreadable, why, capped


_SHIFTED = "the source changed while it was read (a row was written while it was listed)"


async def _list_namespace(
    client: _Client,
    org: str,
    namespace: str,
    *,
    include_tombstoned: bool,
    limit: int | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    """The `memory.list` entries of every row, and whether the listing stopped at `limit`."""
    query: dict[str, Any] = {
        "org": org,
        "namespace": namespace,
        # "*" drops the predicate on each identity column (memory.list
        # otherwise scopes to one writer identity, default '-').
        "agent": "*",
        "user_id": "*",
        "session_id": "*",
        "sort_by": "recency",
        "include_tombstoned": include_tombstoned,
        # memory.list hides superseded and duplicate rows by default; the
        # bundle renders them as `status: deprecated`, and a bundle without
        # them would let --prune delete their copies.
        "include_superseded": True,
        "include_duplicates": True,
    }
    # A row a shifted page served twice counts once, as the pages arrive: a repeat must not
    # count toward --limit.
    seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    offset = 0
    while True:
        page_size = _PAGE if limit is None else max(1, min(_PAGE, limit - len(seen)))
        page = await client.post("memory.list", {**query, "limit": page_size, "offset": offset})
        rows = page.get("entries") or []
        for r in rows:
            seen.setdefault(_entry_id(r), r)
        if not page.get("truncated") or not rows:
            return list(seen.values()), False
        # Stopped at the limit only when the server said more rows remain: a namespace of
        # exactly `limit` rows was read whole.
        if limit is not None and len(seen) >= limit:
            return list(seen.values())[:limit], True
        offset += len(rows)


async def _not_listed(
    client: _Client, org: str, namespace: str, entries: list[dict[str, Any]]
) -> str:
    """Why `entries` may miss a live row, or '' when every row memory.keys reads (one
    statement, so the namespace at one moment) is among them. A row written after that
    moment is a later change, which the next export carries."""
    try:
        got = await client.post("memory.keys", {"org": org, "namespace": namespace})
    except RuntimeError as e:
        return f"the source did not answer memory.keys ({e})"
    keys = got.get("keys") or []
    if got.get("truncated"):
        return f"the source holds more live rows than one memory.keys answer ({len(keys)})"
    listed = {_entry_id(r) for r in entries}
    for k in keys:
        if (
            k.get("agent"),
            k.get("user_id"),
            k.get("session_id"),
            k.get("memory_key"),
        ) not in listed:
            return _SHIFTED
    return ""


def _entry_id(r: dict[str, Any]) -> tuple[Any, ...]:
    return (r.get("agent"), r.get("user_id"), r.get("session_id"), r.get("memory_key"))


async def _with_full_values(
    client: _Client,
    org: str,
    namespace: str,
    entries: list[dict[str, Any]],
    *,
    include_tombstoned: bool,
    include_high: bool,
) -> tuple[list[dict[str, Any]], list[str]]:
    """The entries with their full values, and the keys left out because `memory.bulk_get`
    did not answer them: deleted since the listing, or, with `include_tombstoned`, a deleted
    row whose list preview is a cut value. A deleted row the list carries in full keeps it."""
    # Full values (list previews are capped) grouped by the writer identity,
    # since bulk_get resolves keys within one identity tuple.
    by_ident: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for r in entries:
        ident = (r.get("agent") or "*", r.get("user_id") or "-", r.get("session_id") or "-")
        by_ident.setdefault(ident, []).append(r)

    out: list[dict[str, Any]] = []
    unreadable: list[str] = []
    for (agent, user_id, session_id), rows in by_ident.items():
        # A row the list already calls high stays home, so its value is never read.
        held = {
            r["memory_key"]
            for r in rows
            if not include_high and is_high(r.get("sensitivity"), r.get("tags"))
        }
        keys = [r["memory_key"] for r in rows if r["memory_key"] not in held]
        full: dict[str, dict[str, Any]] = {}
        for i in range(0, len(keys), _BULK):
            got = await client.post(
                "memory.bulk_get",
                {
                    "org": org,
                    "namespace": namespace,
                    "agent": agent or "*",
                    "user_id": user_id,
                    "session_id": session_id,
                    "memory_keys": keys[i : i + _BULK],
                },
            )
            full.update(got.get("results") or {})
        for r in rows:
            g = full.get(r["memory_key"])
            if g is not None and _answered_by_parent(r["memory_key"], g, r.get("version")):
                # A key shaped like a chunk id that bulk_get answered with its parent's row
                # (no row held the key when it read): that is not this row's value.
                g = None
            if g is None and r["memory_key"] not in held and _past_retention(r):
                # bulk_get never serves a high row past its retention window; the list still
                # does until the expiry sweep. It has left the source, as the bundle says.
                continue
            kept_deleted = include_tombstoned and r.get("tombstoned_at")
            if (
                g is None
                and r["memory_key"] not in held
                and not (kept_deleted and not r.get("value_truncated"))
            ):
                # Deleted since the listing, or a deleted row the list does not carry in full
                # (a cut preview, or none for a high row).
                unreadable.append(r["memory_key"])
                continue
            merged = {**r, **{k: v for k, v in (g or {}).items() if v not in (None, "", [], {})}}
            if g is not None:
                # bulk_get's answer, kept even when empty, unless the list says high: during
                # a rolling upgrade the two reads can reach builds that disagree.
                high = is_high(r.get("sensitivity"), r.get("tags"))
                merged["sensitivity"] = "high" if high else g.get("sensitivity")
            merged.setdefault("namespace", namespace)
            merged["agent"] = agent if agent != "*" else (r.get("agent") or "")
            out.append(merged)
    return out, unreadable


def _past_retention(r: dict[str, Any]) -> bool:
    """A high row whose `expires_at` has passed: memory.bulk_get no longer serves it."""
    expires = _when(r.get("expires_at"))
    if not isinstance(expires, datetime) or not is_high(r.get("sensitivity"), r.get("tags")):
        return False
    return expires <= _now()


def _answered_by_parent(
    memory_key: str, answer: dict[str, Any], listed_version: int | None
) -> bool:
    """Whether bulk_get answered `memory_key` with another row: a chunk-id-shaped key
    (`chunk:memory.set:<parent>:<n>`) that no row holds reads its parent. This build marks
    that answer with `resolved_from`, and a duplicate row's own answer with `duplicate_of`,
    which an older build's bulk_get never filled. An older build marks a parent's answer only
    by `canonical_key` (a duplicate parent's own canonical), so a chunk-shaped key answered
    with a canonical key and another version than the listed row is taken as another row's
    too."""
    if answer.get("resolved_from"):
        return True
    if answer.get("duplicate_of"):
        return False  # the row's own answer: it is a duplicate
    rest = memory_key.removeprefix("chunk:memory.set:")
    parent, _, index = rest.rpartition(":")
    if rest == memory_key or not index.isdigit():
        return False
    version = answer.get("version")
    other_version = listed_version is not None and version not in (None, listed_version)
    canonical = answer.get("canonical_key")
    return canonical == parent or (bool(canonical) and other_version)


async def _fetch_evidence(
    client: _Client, org: str, namespace: str, *, include_high: bool, page: int = 500
) -> tuple[list[okf_ev.ChunkRecord], list[okf_ev.DigestRecord], int, bool]:
    """Every live raw chunk (with its memory_chunk_sources links) and session
    digest of the namespace, through memory.export_evidence, how many the
    server held back as 'high', and whether the digests are all of them: the server
    serves the first `_DIGESTS` digests and pages no further."""
    chunks: list[okf_ev.ChunkRecord] = []
    held = 0
    cursor = ""
    while True:
        resp = await client.post(
            "memory.export_evidence",
            {
                "org": org,
                "namespace": namespace,
                "kind": "chunks",
                "limit": page,
                "cursor": cursor,
                "include_high": include_high,
            },
        )
        held += int(resp.get("held_high") or 0)
        for c in resp.get("chunks") or []:
            chunks.append(
                okf_ev.ChunkRecord(
                    session_id=str(c.get("session_id") or ""),
                    chunk_index=int(c.get("chunk_index") or 0),
                    content=str(c.get("content") or ""),
                    content_sha256=str(c.get("content_sha256") or ""),
                    agent=str(c.get("agent") or ""),
                    parent_memory_key=str(c.get("parent_memory_key") or ""),
                    memory_keys=[str(k) for k in (c.get("memory_keys") or [])],
                    line_start=int(c.get("line_start") or 0),
                    line_end=int(c.get("line_end") or 0),
                    created_at=str(c.get("created_at") or ""),
                    source_url=str(c.get("source_url") or ""),
                )
            )
        cursor = str(resp.get("next_cursor") or "")
        if not resp.get("has_more") or not cursor:
            break
    resp = await client.post(
        "memory.export_evidence",
        {
            "org": org,
            "namespace": namespace,
            "kind": "digests",
            "limit": _DIGESTS,
            "include_high": include_high,
        },
    )
    held += int(resp.get("held_high") or 0)
    digests = [
        okf_ev.DigestRecord(
            session_id=str(d.get("session_id") or ""),
            summary_text=str(d.get("summary_text") or ""),
            agent=str(d.get("agent") or "-"),
            user_id=str(d.get("user_id") or "-"),
            key_facts=[str(k) for k in (d.get("key_facts") or [])],
            derived_from=[str(k) for k in (d.get("derived_from") or [])],
            valid_at=str(d.get("valid_at") or ""),
            created_at=str(d.get("created_at") or ""),
        )
        for d in (resp.get("digests") or [])
    ]
    return chunks, digests, held, not resp.get("has_more")


class _OwnNotListed(RuntimeError):
    """An answer to a read of the caller's own links that does not say it lists them."""


async def _fetch_edges(
    client: _Client, org: str, namespace: str, *, own: bool = False, page: int = 2000
) -> tuple[list[dict[str, Any]], str]:
    """Every live typed edge of the namespace, paged by edge
    `(from_key, to_key, relation)` through memory.export_evidence kind=edges, and why the
    edges are not known to be every one ('' when they are): a page the server answered in
    part, or a listing that ended before its last page. With `own`, the edges the caller
    holds a live row of, each with that row's explanation. A server that does not know
    `own` lists every author's edges and names the field in `ignored_args`; only an answer
    that says `own` is taken as the caller's, and any other raises `_OwnNotListed`."""
    edges: list[dict[str, Any]] = []
    cursor, why = "", ""
    while True:
        body = {"org": org, "namespace": namespace, "kind": "edges", "limit": page}
        resp = await client.post(
            "memory.export_evidence", {**body, "cursor": cursor, **({"own": True} if own else {})}
        )
        if own and resp.get("own") is not True:
            raise _OwnNotListed("memory.export_evidence → the answer does not say `own`")
        if resp.get("degraded"):
            why = why or "the server answered a page of typed links in part"
        edges.extend(dict(e) for e in (resp.get("edges") or []))
        cursor = str(resp.get("next_cursor") or "")
        if not resp.get("has_more"):
            return edges, why
        if not cursor:
            return edges, why or "the listing of typed links ended before its last page"


def _server_build(server_url: str) -> str:
    """The exporting server's `build_commit` from /v1/health, '' when unreachable;
    the generation pointer records which build rendered."""
    try:
        import httpx

        r = httpx.get(f"{server_url.rstrip('/')}/v1/health", timeout=5.0)
        data = r.json() if r.status_code == 200 else {}
        return str(data.get("build_commit") or "") if isinstance(data, dict) else ""
    except Exception:  # noqa: BLE001 — the pointer is informational
        return ""


def _plan_export(
    entries: list[dict[str, Any]],
    edges: list[dict[str, Any]],
    chunks: list[okf_ev.ChunkRecord],
    digests: list[okf_ev.DigestRecord],
    *,
    namespace: str,
    title: str | None,
    include_high: bool,
    server_url: str = "",
    complete: bool,
    links_complete: bool = False,
) -> tuple[dict[str, str], list[str], int]:
    """The bundle's files, its orphan concepts, and how many `high` rows stayed
    home. Digests link to the concepts they compressed."""
    kept = [e for e in entries if okf.is_exportable(e, include_high=include_high)]
    files = okf.plan_bundle(
        kept,
        namespace=namespace,
        exported_at=datetime.now(UTC),
        title=title,
        edges=edges,
        build_commit=_server_build(server_url),
        complete=complete,
        links_complete=links_complete,
    )
    orphans = okf.bundle_orphans(files)  # concepts only: evidence files are not concepts
    if chunks or digests:
        paths = okf.concept_paths_by_key(okf.plan_concepts(kept, edges))
        files.update(okf_ev.plan_files(chunks, digests, paths))
        files["log.md"] = files.get("log.md", "") + (
            f"* **Evidence**: {len(chunks)} raw chunks (`evidence/`) and {len(digests)} "
            f"session digests (`digests/`) travel with the concepts; the importing server "
            f"re-embeds them.\n"
        )
    return files, orphans, len(entries) - len(kept)


def _frontmatter(text: str) -> tuple[dict[str, Any], str]:
    """A file's frontmatter mapping and body; {} when it has none."""
    fm_text, body, has_fm = okf.split_frontmatter(text)
    try:
        fm = yaml.safe_load(fm_text) if has_fm else None
    except Exception:  # noqa: BLE001 — a file Loom cannot parse is not one it wrote
        return {}, body
    return (fm if isinstance(fm, dict) else {}), body


def _export_shaped(rel: str) -> bool:
    """A path an export writes: `<type>/<name>.md`, `digests/<session>.md` or
    `evidence/<session>/<n>.md`. A file deeper down, such as an older export in a
    subfolder, is never one this export wrote."""
    parts = rel.split("/")
    return len(parts) == (3 if parts[0] == okf_ev.EVIDENCE_DIR else 2)


def _written_kind(rel: str, text: str, namespace: str) -> str:
    """What an export of `namespace` wrote at the export-shaped `rel`, read from its
    frontmatter: `concept`, `chunk`, `digest`, or "" for a file it did not write. A concept
    names the namespace, sits in its type's directory and its body is still the one an
    export wrote (`okf_lint.written_by_export`), so a file whose body a person writes or
    edits, even in a copy of an exported one, stays."""
    fm, body = _frontmatter(text)
    raw = fm.get("loom")
    loom: dict[str, Any] = raw if isinstance(raw, dict) else {}
    if okf_ev.is_evidence_path(rel):
        return str(loom.get("kind") or "")
    ours = (
        okf.is_concept_path(rel)
        and loom.get("memory_key")
        and loom.get("namespace") == namespace
        and rel.split("/")[0] == okf.type_directory(str(loom.get("memory_type") or ""))
        and okf_lint.written_by_export(fm, body, loom)
    )
    return "concept" if ours else ""


def _stale_files(
    out_dir: Path, files: dict[str, str], *, namespace: str, kinds: Collection[str]
) -> list[str]:
    """The files under `out_dir` an earlier export of `namespace` wrote that this one does
    not, of `kinds` (`concept`, `chunk`, `digest`), with the index of each type directory
    they leave holding nothing else. Left there, a deleted row's file would break the corpus
    digest (so `--prune` refuses) and an import would write the row again."""
    bundle = okf_lint.read_bundle(out_dir)
    stale = [
        rel
        for rel, text in bundle.items()
        if rel not in files and _export_shaped(rel) and _written_kind(rel, text, namespace) in kinds
    ]
    gone = set(stale)
    for d in {rel.split("/")[0] for rel in stale if not okf_ev.is_evidence_path(rel)}:
        left = [
            c
            for c in (out_dir / d).iterdir()
            if c.name != "index.md" and not c.name.startswith(".") and f"{d}/{c.name}" not in gone
        ]
        if f"{d}/index.md" in bundle and f"{d}/index.md" not in files and not left:
            stale.append(f"{d}/index.md")
    return sorted(stale)


def _removable(
    out_dir: Path,
    files: dict[str, str],
    *,
    namespace: str,
    evidence: bool,
    complete: bool,
    all_digests: bool,
) -> list[str]:
    """What an export removes. Only one that read every row knows a missing file's row
    has left, and it removes only the kinds of file it read whole."""
    if not complete:
        return []
    kinds = {"concept"}
    if evidence:
        kinds |= {"chunk", "digest"} if all_digests else {"chunk"}
    return _stale_files(out_dir, files, namespace=namespace, kinds=kinds)


def _write_bundle(
    out_dir: Path, files: dict[str, str], stale: Sequence[str] = ()
) -> tuple[int, int]:
    # Removed first: on a case-insensitive file system a stale name can be a planned one.
    for rel in stale:
        (out_dir / rel).unlink(missing_ok=True)
    created = updated = 0
    for rel, text in files.items():
        p = out_dir / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        if p.exists():
            if p.read_text(encoding="utf-8") == text:
                continue
            updated += 1
        else:
            created += 1
        p.write_text(text, encoding="utf-8")
    emptied = {d for rel in stale for d in (out_dir / rel).parents if out_dir in d.parents}
    for d in sorted(emptied, key=lambda d: len(d.parts), reverse=True):
        if not any(d.iterdir()):
            d.rmdir()
    return created, updated


async def _export_namespace(
    args: argparse.Namespace, token: str, org: str, namespace: str, out_dir: Path
) -> int:
    """`loom export` of one namespace into `out_dir`."""
    chunks: list[okf_ev.ChunkRecord] = []
    digests: list[okf_ev.DigestRecord] = []
    edges: list[dict[str, Any]] = []
    links_why = ""
    held_evidence = 0
    all_digests = True
    async with _Client(args, token) as client:
        entries, unreadable, why, capped = await _fetch_namespace(
            client,
            org,
            namespace,
            include_tombstoned=bool(args.include_tombstoned),
            include_high=bool(args.include_high),
            limit=args.limit,
        )
        if not args.no_evidence:
            chunks, digests, held_evidence, all_digests = await _fetch_evidence(
                client, org, namespace, include_high=bool(args.include_high)
            )
        if not args.no_links:
            edges, links_why = await _fetch_edges(client, org, namespace)
    if not args.include_high:
        # The rows this export held home, which the server's rule may not cover (a level
        # it does not know, or a server that holds nothing back).
        held = {e["memory_key"] for e in entries if not okf.is_exportable(e)}
        held.update(unreadable)  # left out, so their evidence is too
        chunks, digests, held_here = okf_ev.without_high(chunks, digests, held)
        held_evidence += held_here
    # A bundle that keeps deleted rows says nothing about which keys left the source.
    complete = not why and not capped and not args.include_tombstoned
    files, orphans, skipped_high = _plan_export(
        entries,
        edges,
        chunks,
        digests,
        namespace=namespace,
        title=args.title,
        include_high=bool(args.include_high),
        server_url=args.server_url,
        complete=complete,
        # The typed links are every one only when the rows are, and none was left unread.
        links_complete=complete and not args.no_links and not links_why,
    )
    stale = _removable(
        out_dir,
        files,
        namespace=namespace,
        evidence=not args.no_evidence,
        complete=complete,
        all_digests=all_digests,
    )
    n_concepts = len(entries) - skipped_high
    evidence_note = (
        f", {len(chunks)} raw chunks, {len(digests)} session digests"
        if not args.no_evidence
        else ""
    )
    edge_note = "" if args.no_links else f", {len(edges)} typed edges read"
    if args.dry_run:
        print(
            f"would write {len(files)} files ({n_concepts} concepts{evidence_note}"
            f"{edge_note}) to {out_dir}"
        )
        for rel in sorted(files):
            print(f"  {rel}")
        for rel in stale:
            print(f"  remove {rel}")
    else:
        created, updated = _write_bundle(out_dir, files, stale)
        print(
            f"wrote {n_concepts} concepts{evidence_note}{edge_note} to {out_dir} "
            f"({created} new files, {updated} changed, "
            f"{len(files) - created - updated} unchanged, {len(stale)} removed)"
        )
    if not all_digests:
        print(
            f"  only the first {_DIGESTS} session digests were read: no session digest "
            f"file {'would be' if args.dry_run else 'was'} removed, and those of later "
            "sessions stay as an earlier export wrote them"
        )
    if skipped_high:
        print(
            f"  {skipped_high} row(s) with sensitivity=high, or no known sensitivity, "
            f"stayed in the database (--include-high exports them)"
        )
    if held_evidence:
        print(
            f"  {held_evidence} raw chunk(s) or session digest(s) stayed in the database: "
            "linked to a row kept home, or holding a high shape "
            "(--include-high exports them)"
        )
    if unreadable:
        print(
            f"  {len(unreadable)} row(s) left out: bulk_get did not answer them (deleted "
            "since the list, a high row past its retention window, or a deleted row whose "
            "full value the list does not carry): "
            + ", ".join(unreadable[:5])
            + (" …" if len(unreadable) > 5 else "")
        )
    for note in _unmarked_notes(args, capped=capped, why=why, links_why=links_why):
        print(note)
    if orphans:
        print(
            f"  {len(orphans)} concept(s) carry no edge and share no entity with any "
            f"other (`loom lint` lists them as orphans): "
            + ", ".join(orphans[:5])
            + (" …" if len(orphans) > 5 else "")
        )
    if args.namespace and not args.dry_run:  # an export of every namespace prints one
        print("  check with:", printed_command(["loom", "lint", str(out_dir)]))
    return 0


def _unmarked_notes(
    args: argparse.Namespace, *, capped: bool, why: str, links_why: str
) -> list[str]:
    """What an export says about a marker it left off the root index: `loom.complete`,
    or, on a bundle marked complete, `loom.links_complete` when its typed links were not
    read whole. `--no-links` leaves that one off without a line: the caller chose it."""
    if args.include_tombstoned:
        return [
            "  not marked complete: --include-tombstoned keeps deleted rows, so it never prunes"
        ]
    if capped:
        return [f"  not marked complete: it stopped at --limit {args.limit}"]
    if why:
        return [
            f"  not marked complete: {why}; an import with --prune writes it and skips the prune"
        ]
    if links_why:
        return [
            f"  typed links not marked complete: {links_why}; an import with --prune "
            "retracts no link"
        ]
    return []


async def _memory_namespaces(args: argparse.Namespace, token: str, org: str) -> list[str]:
    """The memory namespaces the caller reads (without a token, a single-user server's),
    in name order: the org's every one for an org admin (namespace.list), else the
    caller's own (namespace.list_mine)."""
    names: set[str] = set()
    async with _Client(args, token) as client:
        try:
            cursor = None
            while True:
                page = await client.post(
                    "namespace.list", {"org": org, "limit": 2000, "cursor": cursor}
                )
                _refuse_partial("namespace.list", page)
                names |= {r["namespace"] for r in page.get("rows") or [] if _memory_kind(r)}
                cursor = page.get("next_cursor")
                if not cursor:
                    return sorted(names)
        except _OpRefused as e:
            # namespace.list is the org admin's: a member's token gets the role refusal, a
            # token scoped per namespace IDENTITY_INCOMPLETE. Any other refusal would narrow
            # an org admin's export without a word.
            if e.code not in ("AUTH_INSUFFICIENT", "IDENTITY_INCOMPLETE"):
                raise
            mine = await client.post("namespace.list_mine", {"org": org})
            _refuse_partial("namespace.list_mine", mine)
            claims = jwt_claims(token)
            # As the server's asks_token_role: such a token's role is asked on every row.
            every_row = bool(claims.get("ns_roles") or claims.get("creator"))
            return sorted(
                r["namespace"]
                for r in mine.get("rows") or []
                if r.get("status", "active") == "active"
                and _memory_kind(r)
                and not _unreadable(r, every_row, bool(mine.get("token_roles_read")))
            )


# The listing notes that mean namespaces were left out: a restricted one whose gate was
# not read, a token's inherited ones. Other notes (owners, metadata) do not narrow it.
_NARROWED = ("restricted_unread", "restricted_unverified", "inherited_rows_unread")


def _refuse_partial(op: str, page: dict[str, Any]) -> None:
    """Stops an export of every namespace whose listing left some out."""
    notes = [str(n) for n in page.get("degraded") or [] if any(k in str(n) for k in _NARROWED)]
    if notes:
        raise RuntimeError(f"{op} may leave out namespaces: {', '.join(notes)}")


def _memory_kind(row: dict[str, Any]) -> bool:
    return str(row.get("kind") or "memory") == "memory"


def _unreadable(row: dict[str, Any], every_row: bool, roles_read: bool) -> bool:
    """A namespace.list_mine row the token holds no role on: one whose `token_role` the
    answer asked (every row for a token scoped per namespace or delegated, a `jwt` row for
    any) and found none."""
    asked = every_row or row.get("role") == "jwt"
    return roles_read and asked and row.get("token_role") is None


@run_notes()
def _cmd_export_okf(args: argparse.Namespace) -> int:
    if args.title and not args.namespace:
        print(
            "--title needs --namespace: each namespace's index is titled with its name",
            file=sys.stderr,
        )
        return 2
    out_dir = Path(args.out)
    if args.namespace and not _bundle_root(out_dir) and _namespace_folders(out_dir):
        print(
            f"{out_dir} holds a folder per namespace: export {args.namespace} into "
            f"{out_dir / args.namespace}",
            file=sys.stderr,
        )
        return 2
    if not args.namespace and _bundle_root(out_dir):
        print(
            f"{out_dir} holds one namespace's export (its index.md): export every namespace "
            "into an empty folder, or pass --namespace",
            file=sys.stderr,
        )
        return 2
    token = _resolve_token(args)
    org = _resolve_org(args, token)
    if args.namespace:
        try:
            return asyncio.run(_export_namespace(args, token, org, args.namespace, out_dir))
        except RuntimeError as e:
            print(f"could not export {args.namespace}: {e}", file=sys.stderr)
            return 1
    # Every memory namespace, each into a folder of its name, which `loom import` reads back.
    try:
        names = asyncio.run(_memory_namespaces(args, token, org))
    except RuntimeError as e:
        print(f"could not list the namespaces to export: {e}", file=sys.stderr)
        return 1
    rc, exported = 0, 0
    for namespace in names:
        print(f"{namespace}:")
        if not fits_rule(namespace):
            # Some such names (`a/b`, `..`, `Team` beside `team`) are no folder the import
            # of the folder reads back, or one every file system keeps apart.
            print(
                f"  ✗ {namespace}: not of the naming rule, so not exported with the others; "
                "export it with --namespace and --out of a folder of its own, and import "
                "that folder with --namespace",
                file=sys.stderr,
            )
            rc = 1
            continue
        try:
            done = asyncio.run(_export_namespace(args, token, org, namespace, out_dir / namespace))
        except RuntimeError as e:
            print(f"  ✗ {namespace}: {e}", file=sys.stderr)
            done = 1
        rc = max(rc, done)
        exported += done == 0
    if not names or not token:
        # Unlisted without a token: rows written before their namespace was registered, and,
        # on a server with another identity provider, a namespace written only without a
        # token, since such a write registers nothing.
        alone = printed_command(["--namespace", "NS", "--out", str(out_dir / "NS")])
        print(
            (
                "no memory namespace is listed for this caller: nothing exported; "
                if not names
                else ""
            )
            + "a namespace it reads that is not listed (under a `*` claim, or one no write has "
            f"registered) exports with {alone}"
        )
    if exported and not args.dry_run:
        print("check with:", printed_command(["loom", "lint", str(out_dir)]))
    return rc


# ------------------------------------------------------------------
# import
# ------------------------------------------------------------------


def _walk_bundle(files: dict[str, str]) -> list[okf.Concept]:
    """The concepts among a bundle's files, as `okf_lint.read_bundle` read them."""
    concepts: list[okf.Concept] = []
    for rel in sorted(files):
        parts = rel.split("/")
        if any(part.startswith(".") or part == "node_modules" for part in parts):
            continue
        if parts[-1] in okf.RESERVED_FILES:
            continue
        if okf_ev.is_evidence_path(rel):
            continue  # raw chunks and digests: `_walk_evidence`, not concepts
        c = okf.parse_concept(rel, files[rel])
        if not c.type:
            print(f"  skip {rel}: no `type` in frontmatter (not an OKF concept)", file=sys.stderr)
            continue
        concepts.append(c)
    return concepts


def _walk_evidence(root: Path) -> tuple[list[okf_ev.ChunkRecord], list[okf_ev.DigestRecord]]:
    files: dict[str, str] = {}
    for d in okf_ev.EVIDENCE_DIRS:
        base = root / d
        if not base.is_dir():
            continue
        for p in sorted(base.rglob("*.md")):
            if p.name in okf.RESERVED_FILES:
                continue
            files[p.relative_to(root).as_posix()] = p.read_text(encoding="utf-8")
    return okf_ev.parse_files(files)


def _session_batches(chunks: list[okf_ev.ChunkRecord]) -> list[list[okf_ev.ChunkRecord]]:
    """The chunks in calls of at most `okf_ev.IMPORT_MAX_ITEMS`, each session's chunks
    whole and in `chunk_index` order. The server finds a key cut at a chunk boundary
    only when both chunks arrive in one call, so only a session longer than the cap is
    split."""
    sessions: dict[str, list[okf_ev.ChunkRecord]] = {}
    for c in chunks:
        sessions.setdefault(c.session_id, []).append(c)
    batches: list[list[okf_ev.ChunkRecord]] = []
    current: list[okf_ev.ChunkRecord] = []
    for session in sessions.values():
        session.sort(key=lambda c: c.chunk_index)
        if current and len(current) + len(session) > okf_ev.IMPORT_MAX_ITEMS:
            batches.append(current)
            current = []
        while len(session) > okf_ev.IMPORT_MAX_ITEMS:
            batches.append(session[: okf_ev.IMPORT_MAX_ITEMS])
            session = session[okf_ev.IMPORT_MAX_ITEMS :]
        current += session
    if current:
        batches.append(current)
    return batches


async def _import_evidence(
    client: _Client,
    org: str,
    args: argparse.Namespace,
    chunks: list[okf_ev.ChunkRecord],
    digests: list[okf_ev.DigestRecord],
) -> dict[str, int]:
    """memory.import_evidence in batches; the server re-embeds."""
    totals = {
        "chunks_written": 0,
        "links_written": 0,
        "digests_written": 0,
        "edited": 0,
        "skipped": 0,
        "failed": 0,
    }

    def _chunk(c: okf_ev.ChunkRecord) -> dict[str, Any]:
        return {
            "session_id": c.session_id,
            "chunk_index": c.chunk_index,
            "content": c.content,
            "content_sha256": c.content_sha256,
            "agent": c.agent,
            "parent_memory_key": c.parent_memory_key,
            "memory_keys": c.memory_keys,
            "line_start": c.line_start,
            "line_end": c.line_end,
            "created_at": c.created_at,
            "source_url": c.source_url,
        }

    def _digest(d: okf_ev.DigestRecord) -> dict[str, Any]:
        return {
            "session_id": d.session_id,
            "summary_text": d.summary_text,
            "agent": d.agent,
            "user_id": d.user_id,
            "key_facts": d.key_facts,
            "derived_from": d.derived_from,
            "valid_at": d.valid_at,
            "created_at": d.created_at,
        }

    payload_base = {
        "org": org,
        "namespace": args.namespace,
        "agent": args.agent or _NO_AGENT,
        "user_id": args.user_id or SENTINEL,
        "source_trace": "okf-import",
    }
    batches: list[dict[str, Any]] = []
    for group in _session_batches(chunks):
        batches.append({**payload_base, "chunks": [_chunk(c) for c in group]})
    for i in range(0, len(digests), okf_ev.IMPORT_MAX_ITEMS):
        digest_group = digests[i : i + okf_ev.IMPORT_MAX_ITEMS]
        batches.append({**payload_base, "digests": [_digest(d) for d in digest_group]})
    for body in batches:
        try:
            res = await client.post("memory.import_evidence", body)
        except RuntimeError as e:
            totals["failed"] += len(body.get("chunks") or []) + len(body.get("digests") or [])
            print(f"  ✗ import_evidence batch: {e}", file=sys.stderr)
            continue
        for k in ("chunks_written", "links_written", "digests_written", "skipped"):
            totals[k] += int(res.get(k) or 0)
        totals["edited"] += len(res.get("edited") or [])
    return totals


def _lint_before_import(root: Path, args: argparse.Namespace) -> int | None:
    """A bundle is linted before it is written. A critical
    finding refuses the import (exit 2) unless `--force-import`; warnings are
    printed and the import proceeds. `--no-lint` skips the gate."""
    if getattr(args, "no_lint", False):
        return None
    rep = okf_lint.lint_bundle(root)
    if rep.criticals or rep.warnings:
        print(rep.render(), file=sys.stderr)
    if rep.criticals and not getattr(args, "force_import", False):
        print(
            f"refusing to import: {len(rep.criticals)} critical lint finding(s); "
            "fix the bundle or pass --force-import",
            file=sys.stderr,
        )
        return 2
    return None


def _concept_payload(c: okf.Concept, org: str, args: argparse.Namespace) -> dict[str, Any]:
    """The memory.set body for one concept, identity included."""
    # A blank org (no token) is the one the server fills: unknown here, not a name.
    payload = okf.concept_to_memory(c, target_org=org or None, target_namespace=args.namespace)
    bundle_actor = okf.human_verified_actor(c)
    if bundle_actor:
        payload["tags"] = [*payload["tags"], f"okf:verified_by:{bundle_actor}"]
    if args.agent:
        agent, user_id = args.agent, args.user_id or SENTINEL
        session_id = (okf.concept_session_id(c) if args.keep_sessions else "") or (
            args.session_id or SENTINEL
        )
    else:  # each row comes back under the identity it was exported with
        agent = str(c.loom.get("agent") or _NO_AGENT)
        user_id = str(c.loom.get("user_id") or SENTINEL)
        session_id = okf.concept_session_id(c) or SENTINEL
    payload.update(
        {
            "org": org,
            "namespace": args.namespace,
            "agent": agent,
            "user_id": user_id,
            "session_id": session_id,
            # The path inside the bundle, not where the bundle sits on disk: a run that
            # exports to a new directory must not look like a change to every row.
            "source_trace": f"{_TRACE_PREFIX}{c.path}",
        }
    )
    return payload


def _row_of(payload: dict[str, Any]) -> Row:
    """The target row a memory.set payload writes."""
    return (payload["agent"], payload["user_id"], payload["session_id"], payload["memory_key"])


async def _live_rows(
    client: _Client, org: str, args: argparse.Namespace, planned: set[Row]
) -> dict[Row, dict[str, Any]]:
    """The live rows the import may write in the target namespace, by (agent, user_id,
    session_id, memory_key): under `--agent`, that agent's; without it, every writer's.
    A `planned` row also carries every field memory.set writes that a read returns; the
    rest only what the listing returns, which is all prune reads."""
    agent = args.agent or "*"
    user_id = (args.user_id or SENTINEL) if args.agent else "*"
    sessions = "*" if args.keep_sessions or not args.agent else (args.session_id or SENTINEL)
    rows: dict[Row, dict[str, Any]] = {}
    now = _now()
    offset = 0
    while True:
        page = await client.post(
            "memory.list",
            {
                "org": org,
                "namespace": args.namespace,
                "agent": agent,
                "user_id": user_id,
                "session_id": sessions,
                "limit": _PAGE,
                "offset": offset,
                "sort_by": "recency",
                # memory.set overwrites these rows too, so they count as live.
                "include_duplicates": True,
                "include_superseded": True,
                "fields": _LIVE_FIELDS,
            },
        )
        entries = page.get("entries") or []
        for r in entries:
            expires = _when(r.get("expires_at"))
            if isinstance(expires, datetime) and expires <= now:
                continue  # memory.get and search already hide it, so write it again
            # A scoped list leaves out the identity column it was scoped by; a stored ''
            # user is the '-' the plan writes.
            who = (
                r.get("agent") or agent,
                r.get("user_id") or args.user_id or SENTINEL,
            )
            rows[(*who, str(r.get("session_id") or SENTINEL), str(r["memory_key"]))] = r
        if not page.get("truncated") or not entries:
            break
        offset += len(entries)

    by_writer: dict[tuple[str, str, str], list[str]] = {}
    for a, u, sid, key in sorted(rows.keys() & planned):
        by_writer.setdefault((a, u, sid), []).append(key)
    for (a, u, sid), keys in by_writer.items():
        for i in range(0, len(keys), _BULK):
            got = await client.post(
                "memory.bulk_get",
                {
                    "org": org,
                    "namespace": args.namespace,
                    "agent": a,
                    "user_id": u,
                    "session_id": sid,
                    "memory_keys": keys[i : i + _BULK],
                    "fields": _BULK_FIELDS,
                },
            )
            for key, g in (got.get("results") or {}).items():
                if g.get("resolved_from"):
                    continue  # another row answered (the listed one is gone): not its fields
                rows[(a, u, sid, key)].update({f: g.get(f) for f in _BULK_FIELDS})
    return rows


def _when(v: Any) -> datetime | str | None:
    """A bundle or wire timestamp as naive UTC whole seconds (the column's precision)."""
    if not v:
        return None
    try:
        d = datetime.fromisoformat(str(v))
    except ValueError:
        return str(v)  # never equal to a parsed time, so the server sees and judges it
    return to_naive_utc(d).replace(microsecond=0)


def _one_per_row(
    concepts: list[okf.Concept], org: str, args: argparse.Namespace
) -> list[tuple[okf.Concept, dict[str, Any]]]:
    """The concepts with their payloads, one per target row. An export holds a key once
    per writer; under `--agent` every concept of a key lands on one row, and of those the
    most recently updated is written, so a run does not alternate between them."""
    newest: dict[Row, tuple[okf.Concept, dict[str, Any]]] = {}
    for c in concepts:
        p = _concept_payload(c, org, args)
        k = _row_of(p)
        if k not in newest or _updated_at(c) > _updated_at(newest[k][0]):
            newest[k] = (c, p)
    if len(newest) < len(concepts):
        print(
            f"  ! {len(concepts) - len(newest)} concept(s) share a key with a newer one "
            f"in the bundle; only the newest is written",
            file=sys.stderr,
        )
    return list(newest.values())


def _updated_at(c: okf.Concept) -> str:
    return str(c.loom.get("updated_at") or "")


def _exported_sha256(c: okf.Concept) -> str:
    """The stored value's hash an unedited concept file records, which the body may not
    carry exactly (outer whitespace, its own `# <title>` line); '' once the body changed."""
    recorded = str(c.loom.get("content_sha256") or "")
    if not recorded or okf_lint.edited_since_export({"title": c.title}, c.body, c.loom):
        return ""
    return recorded


def _home(row: dict[str, Any]) -> bool:
    """A row no import wrote (its trace is not `okf:`): the concept coming home. A trace the
    read did not return says nothing, so only a read one marks it."""
    return "source_trace" in row and not str(row["source_trace"] or "").startswith(_TRACE_PREFIX)


def _moved_on(row: dict[str, Any], c: okf.Concept) -> bool:
    """A row coming home that Loom changed after the file was exported: writing the file
    would undo that change."""
    exported, live = _when(c.loom.get("updated_at")), _when(row.get("updated_at"))
    return (
        _home(row)
        and isinstance(exported, datetime)
        and isinstance(live, datetime)
        and live > exported
    )


def _unchanged(payload: dict[str, Any], row: dict[str, Any], exported_sha256: str) -> bool:
    """True when the live row already holds everything memory.set would write.
    `content_sha256` covers the value only, so the metadata is compared too. A row no
    import wrote (its trace is not `okf:`) is the concept coming home: the import's own
    marks, its trace, the class that trace implies and the `okf:` tags, are not compared,
    so an unedited round trip leaves the row as it was."""
    if payload.get("source_resource_id"):
        # memory.list does not return source_resource_id, and naming it in bulk_get's
        # `fields` is a 422 from a server that predates the field.
        return False
    home = _home(row)
    tags = [t for t in payload["tags"] if not (home and t.startswith(_TRACE_PREFIX))]
    row_tags = [t for t in row.get("tags") or [] if not (home and t.startswith(_TRACE_PREFIX))]
    return (
        row.get("content_sha256") in {sha256_value(payload["value"]), exported_sha256} - {""}
        and row.get("memory_type") == payload["memory_type"]
        and (home or row.get("source_trace") == payload["source_trace"])
        and _comparable_tags(row_tags, tags) == set(tags)
        and math.isclose(float(row.get("confidence") or 0), payload["confidence"], abs_tol=1e-6)
        # A bundle without entities leaves them to the target's extractor.
        and (
            "entities" not in payload
            or (row.get("entities") or []) == canonical_entities(payload["entities"])
        )
        and _when(row.get("valid_at")) == _when(payload.get("valid_at"))
        and _when(row.get("valid_to")) == _when(payload.get("valid_to"))
        and _stored_class_matches(row, payload, home=home)
    )


def _stored_class_matches(row: dict[str, Any], payload: dict[str, Any], *, home: bool) -> bool:
    """Whether the live row carries the class this write would store: the declared one, or,
    without one, what the server derives from the `okf:` trace (`imported`), which a row
    coming home never took. A source row that stops declaring `derived` must not leave its
    copy derived."""
    expected = payload.get("source_class") or (
        "" if home else class_from_trace(str(payload.get("source_trace") or ""))
    )
    return not expected or row.get("source_class") == expected


def _comparable_tags(row_tags: list[str], payload_tags: list[str]) -> set[str]:
    """The row's tags without those memory.set added that the payload does not carry."""
    return {t for t in row_tags if t in payload_tags or not t.startswith(_SERVER_TAGS)}


async def _import_concepts(
    client: _Client,
    org: str,
    args: argparse.Namespace,
    planned: list[tuple[okf.Concept, dict[str, Any]]],
    live: dict[Row, dict[str, Any]],
    waiting: list[str],
) -> Counter[str]:
    """memory.set per changed or new concept (conflict detection, blacklist and audit
    apply); `--verify` re-attests human-verified concepts as the caller. A write the
    server stored as a proposal is counted apart from the written ones and its key joins
    `waiting`."""
    n: Counter[str] = Counter()
    for c, payload in planned:
        bundle_actor = okf.human_verified_actor(c)
        row = live.get(_row_of(payload))
        if row is not None and _unchanged(payload, row, _exported_sha256(c)):
            n["unchanged"] += 1
            # A skipped row is re-attested when no attestation binds its current content.
            unattested = row.get("verification") in ("none", "stale")
            if args.verify and bundle_actor and not args.dry_run and unattested:
                n[await _verify(client, org, args, payload, c)] += 1
            continue
        if row is not None and _moved_on(row, c):
            n["moved_on"] += 1
            print(
                f"  ✗ {c.path}: changed in Loom since the export, not written: export "
                "again and re-apply any edit of this file",
                file=sys.stderr,
            )
            continue
        if args.dry_run:
            note = (
                f" verify-as-caller (bundle: {bundle_actor})"
                if bundle_actor and args.verify
                else ""
            )
            cls = f" source_class={payload['source_class']}" if payload.get("source_class") else ""
            print(
                f"  {c.path} → {payload['memory_type']}:{payload['memory_key']} "
                f"tags={payload['tags']}{cls}{note}"
            )
            n["written"] += 1
            continue
        try:
            res = await client.post("memory.set", payload)
        except RuntimeError as e:
            n["failed"] += 1
            refusal = _suite_refusal(e)
            if refusal:
                n["checks_required"] += 1
                print(f"  ✗ {c.path}: {refusal}", file=sys.stderr)
            else:
                if isinstance(e, _OpRefused) and e.code == "KEY_HOLDS_FACT":
                    # A failure counted apart; the server's line names the remedy.
                    n["over_fact"] += 1
                print(f"  ✗ {c.path}: {e}", file=sys.stderr)
            continue
        verdict = res.get("conflict_verdict")
        if verdict == "merge":
            # Folded into another key's row, so nothing lands at this key and the next run
            # sends it again.
            n["merged"] += 1
            continue
        if stored_as_proposal(res):
            # Stored, and served to nobody until a review accepts it.
            n["proposed"] += 1
            waiting.append(payload["memory_key"])
        else:
            n["written"] += 1
        # The judge runs after the write unless asked to wait: its conflicts arrive as pending.
        if verdict in ("conflict", "pending"):
            n[verdict] += 1
        if args.verify and bundle_actor:
            n[await _verify(client, org, args, payload, c)] += 1
    return n


async def _verify(
    client: _Client, org: str, args: argparse.Namespace, payload: dict[str, Any], c: okf.Concept
) -> str:
    """memory.verify as the caller: the summary count it adds to."""
    try:
        v = await client.post(
            "memory.verify",
            {
                "org": org,
                "namespace": args.namespace,
                "agent": payload["agent"],
                "user_id": payload["user_id"],
                "session_id": payload["session_id"],
                "memory_key": payload["memory_key"],
            },
        )
    except RuntimeError as e:
        print(f"  ✗ {c.path}: verify failed: {e}", file=sys.stderr)
        return "verify_failed"
    return "verified" if v.get("found") else "verify_missed"


async def _import_links(
    client: _Client,
    org: str,
    args: argparse.Namespace,
    links: list[dict[str, str]],
    unresolved: list[dict[str, str]],
    live_edges: set[tuple[str, str, str]],
) -> Counter[str]:
    """Re-create the bundle's `relates_to` edges that are not live yet with memory.link; the
    author is whoever the token names. Entries that name no concept in the bundle (a
    `loom://` pointer, a file that did not travel) are reported, never written, and a self
    link, which memory.link refuses, is counted and skipped."""
    for u in unresolved[:10]:
        print(
            f"  ! {u['path']}: relates_to {u['kind']} → {u['target']} is not in the bundle; "
            f"not linked",
            file=sys.stderr,
        )
    if len(unresolved) > 10:
        print(f"  ! … {len(unresolved) - 10} more unresolved relates_to entries", file=sys.stderr)
    n: Counter[str] = Counter(links_unresolved=len(unresolved))
    # One key exported for several writers carries its edges once per concept. A self link
    # stored before memory.link refused them is exported but would fail on every run.
    edges = {_edge_key(e): e for e in links}
    wanted = {k: e for k, e in edges.items() if k[0] != k[1]}
    n["links_self"] = len(edges) - len(wanted)
    new = [e for k, e in wanted.items() if k not in live_edges]
    n["links_unchanged"] = len(wanted) - len(new)
    if args.dry_run:
        n["links"] = len(new)
        return n
    for e in new:
        try:
            await client.post(
                "memory.link",
                {
                    "org": org,
                    "namespace": args.namespace,
                    "from_key": e["from_key"],
                    "to_key": e["to_key"],
                    "relation": e["relation"],
                    "explanation": f"{okf.IMPORT_LINK_MARK}{e['path']}",
                },
            )
            n["links"] += 1
        except RuntimeError as err:
            n["links_failed"] += 1
            print(f"  ✗ link {e['from_key']} {e['relation']} {e['to_key']}: {err}", file=sys.stderr)
    return n


def _edge_key(e: dict[str, str]) -> tuple[str, str, str]:
    """(from_key, to_key, relation) as memory.link stores the edge."""
    edge = canonical_edge(e["from_key"], e["to_key"], e["relation"])
    return edge.from_key, edge.to_key, edge.relation


def _prune_refusal(files: dict[str, str], concepts: list[okf.Concept], *, empty_ok: bool) -> str:
    """Why this bundle must not be imported with --prune at all, or ''. An empty bundle
    (unless `empty_ok`) or one whose files no longer hash to `loom.corpus_digest` is not
    what the export wrote."""
    if not concepts and not empty_ok:
        return "the bundle has no concepts"
    declared = str(okf_lint.generation_pointer(files).get("corpus_digest") or "")
    if not declared:
        return "index.md carries no loom.corpus_digest, so this is not a complete export"
    if declared != okf_lint.bundle_digest(files):
        return (
            "the concept files do not match index.md's loom.corpus_digest: a partial or "
            "edited export, an incomplete export over an older bundle, or a concept file the "
            "export did not write (added or edited by hand, or another namespace's)"
        )
    return ""


def _marked_complete(files: dict[str, str]) -> bool:
    """Whether the export read every row: only then does the bundle say which keys have
    left the source."""
    return okf_lint.generation_pointer(files).get("complete") is True


_PRUNE_SKIPPED = (
    "not pruning this run: index.md does not mark the export complete (it stopped at "
    "--limit, ran with --include-tombstoned, could not tell it read every row, or an "
    "older release wrote it); "
    "the writes go ahead"
)


# What prune reads of a candidate before it deletes it.
_PRUNE_FIELDS = ["agent", "actor", "version", "lock_mode"]


async def _prune(
    client: _Client,
    org: str,
    args: argparse.Namespace,
    live: dict[Row, dict[str, Any]],
    keep: set[Row],
    actor: str,
) -> Counter[str]:
    """Delete each row an earlier import wrote whose key has left the bundle. Only rows
    under the import's identity that this token (or a run without one) wrote and nobody
    locked, still at the version the listing saw with the import's source_trace,
    qualify. memory.delete_version removes exactly that version: a row rewritten since is
    kept, and an older server, which does not know the op, deletes nothing."""
    gone = sorted(
        k
        for k, r in live.items()
        if k not in keep and str(r.get("source_trace") or "").startswith(_TRACE_PREFIX)
    )
    n: Counter[str] = Counter()
    for agent, user_id, session_id, key in gone:
        who = {
            "org": org,
            "namespace": args.namespace,
            "agent": agent,
            "user_id": user_id,
            "session_id": session_id,
        }
        try:
            # memory.bulk_get reads the row stored under the key itself, a key shaped like a
            # search chunk's id too (memory.get reads those from the chunk table).
            answer = await client.post(
                "memory.bulk_get", {**who, "memory_keys": [key], "fields": _PRUNE_FIELDS}
            )
            got = (answer.get("results") or {}).get(key) or {}
            # Gone, or answered by a chunk's parent fact rather than a row under the key.
            if not got or got.get("resolved_from") or got.get("agent") != agent:
                continue
            listed = live[(agent, user_id, session_id, key)].get("version")
            # Another writer's row, a copy someone locked to keep it, or one rewritten since
            # the listing that saw its import trace.
            if (
                got.get("actor") != actor
                or got.get("lock_mode")
                or got.get("version") is None
                or str(got["version"]) != str(listed)
            ):
                n["prune_kept"] += 1
                continue
            if args.dry_run:
                where = f" (session {session_id})" if session_id != "-" else ""
                print(f"  would delete {key}{where}")
                n["pruned"] += 1
                continue
            res = await client.post(
                "memory.delete_version", {**who, "memory_key": key, "version": str(listed)}
            )
        except RuntimeError as e:
            n["prune_failed"] += 1
            print(f"  ✗ prune {key}: {e}", file=sys.stderr)
            continue
        if res.get("tombstoned"):
            n["pruned"] += 1
        else:
            # Rewritten, or gone, since prune's read: nothing of ours was deleted.
            n["prune_kept"] += 1
    return n


def _links_marked_complete(files: dict[str, str]) -> bool:
    """Whether the export read every typed link: only then does the bundle say which
    links have left the source."""
    return okf_lint.generation_pointer(files).get("links_complete") is True


# Why a pruning import retracted no link, by the count `_prune_links` answers it with.
_NO_LINK_RETRACTED = {
    "links_unmarked": (
        "the export does not mark its typed links complete (it ran with --no-links, could "
        "not read every link, or an older release wrote it)"
    ),
    "links_own_unlisted": "the server does not list a caller's own links",
    "links_unread": "this caller's links could not be read",
}


async def _prune_links(
    client: _Client,
    org: str,
    args: argparse.Namespace,
    live: dict[Row, dict[str, Any]],
    links: list[dict[str, str]],
    *,
    marked: bool,
) -> Counter[str]:
    """Retract each link an earlier import wrote that has left the bundle, with
    memory.link and `tombstone`: the caller's own row of the edge alone, so another
    author's row of it stays and the edge with it. `okf.links_left_behind` selects them
    from the caller's own live rows: a link someone made by hand, or one between keys this
    import did not write, is never among them. Nothing is retracted from a bundle whose
    export did not mark its typed links complete (`marked`), or when the server does not
    say the rows it listed are the caller's own."""
    if not marked:
        return Counter(links_unmarked=1)
    try:
        # A list read in part only leaves a link for a later run: each row in it is the
        # caller's own.
        own, _ = await _fetch_edges(client, org, args.namespace, own=True)
    except _OwnNotListed:
        return Counter(links_own_unlisted=1)
    except RuntimeError as e:
        print(f"  ✗ cannot list this caller's links: {e}", file=sys.stderr)
        return Counter(links_unread=1)
    # The rows this import wrote: under its identity with its trace when the run listed
    # them, those this run pruned among them.
    imported = {
        key
        for (_agent, _user, _session, key), r in live.items()
        if str(r.get("source_trace") or "").startswith(_TRACE_PREFIX)
    }
    gone, kept = okf.links_left_behind(own, {_edge_key(e) for e in links}, imported)
    n: Counter[str] = Counter(links_kept=kept)
    for from_key, to_key, relation in gone:
        if args.dry_run:
            print(f"  would retract {from_key} {relation} {to_key}")
            n["links_retracted"] += 1
            continue
        edge = {"from_key": from_key, "to_key": to_key, "relation": relation}
        try:
            await client.post(
                "memory.link", {"org": org, "namespace": args.namespace, **edge, "tombstone": True}
            )
            n["links_retracted"] += 1
        except RuntimeError as err:
            n["links_retract_failed"] += 1
            print(f"  ✗ retract {from_key} {relation} {to_key}: {err}", file=sys.stderr)
    return n


def _retracted_part(n: Counter[str], would: str) -> str:
    """The last line's count of the links a pruning import retracted, with those it kept
    or failed to retract, or why it retracted none."""
    for count, why in _NO_LINK_RETRACTED.items():
        if n[count]:
            return f"no typed edge{would} retracted: {why}"
    notes = []
    if n["links_kept"]:
        notes.append(f"{n['links_kept']} kept: an end is not a row this import wrote")
    if n["links_retract_failed"]:
        notes.append(f"{n['links_retract_failed']} failed")
    return f"{n['links_retracted']} typed edges{would} retracted" + (
        f" ({', '.join(notes)})" if notes else ""
    )


def _import_destination(args: argparse.Namespace) -> str:
    """Label the destination with CLI arguments so token claims stay out of diagnostics."""
    return f"{args.org}/{args.namespace}" if args.org else f"namespace {args.namespace}"


def _print_import_summary(
    n: Counter[str],
    args: argparse.Namespace,
    rows: int,
    chunks: int,
    digests: int,
    *,
    prune_skipped: bool,
    waiting: list[str],
) -> None:
    """The keys of the writes stored as proposals, then the summary as the last line."""
    destination = _import_destination(args)
    would = " would be" if args.dry_run else ""
    moved = f", {n['moved_on']} changed in Loom since the export" if n["moved_on"] else ""
    if args.dry_run:
        head = (
            f"dry run: {n['written']} of {rows} rows ({n['unchanged']} unchanged{moved}), "
            f"{chunks} raw chunks and {digests} session digests would be written to {destination}"
        )
    else:
        stored = n["proposed"]
        proposals = f"{stored} stored as {'a proposal' if stored == 1 else 'proposals'}, "
        head = (
            f"{rows} rows from the bundle into {destination}: {n['written']} written, "
            f"{proposals if stored else ''}{n['unchanged']} unchanged, {n['failed']} failed"
        )
        refusals = (
            ("checks_required", "refused by a required suite"),
            ("over_fact", "over an accepted fact"),
        )
        if refused := [f"{n[count]} {why}" for count, why in refusals if n[count]]:
            head += f" ({', '.join(refused)})"
        if n["merged"]:
            head += f", {n['merged']} merged into another key"
        head += moved
        head += (
            f" ({n['conflict']} flagged conflicted, {n['pending']} awaiting a conflict verdict, "
            f"{n['verified']} re-attested as caller"
        )
        if n["verify_missed"]:
            head += f", {n['verify_missed']} not found to re-attest"
        if n["verify_failed"]:
            head += f", {n['verify_failed']} failed to re-attest"
        head += ")"
    parts = [head]
    if not args.no_links:
        notes = [f"{n['links_unchanged']} unchanged"]
        if n["links_unresolved"]:
            notes.append(f"{n['links_unresolved']} unresolved")
        if n["links_self"]:
            notes.append(f"{n['links_self']} self links skipped")
        if n["links_failed"]:
            notes.append(f"{n['links_failed']} failed")
        parts.append(f"{n['links']} typed edges{would} linked ({', '.join(notes)})")
    if prune_skipped:
        parts.append("prune skipped: the export is not complete")
    elif args.prune:
        notes = []
        if n["prune_kept"]:
            notes.append(
                f"{n['prune_kept']} kept: written by another writer under this --agent, "
                "locked, or changed during the run"
            )
        if n["prune_failed"]:
            notes.append(f"{n['prune_failed']} failed")
        parts.append(f"{n['pruned']}{would} pruned" + (f" ({', '.join(notes)})" if notes else ""))
        if not args.no_links:
            parts.append(_retracted_part(n, would))
    # The words of the line are built, from the stored sessions, only when it is printed.
    for line in waiting_lines(waiting, args.namespace, sdk_words(args)) if waiting else ():
        print(line)
    print(", ".join(parts))


def _bundles(root: Path, namespace: str | None) -> list[tuple[str | None, Path]]:
    """The bundles in `root`: each folder of it whose `index.md` declares `okf_version`
    (a type folder's index has no frontmatter), named for its namespace, as `loom export`
    of every namespace writes them (only `namespace`'s when one is named); `root` itself
    when its own `index.md` declares it or it holds no such folder."""
    found = _namespace_folders(root)
    if _bundle_root(root) or not found:
        return [(namespace, root)]
    return [b for b in found if namespace in (None, b[0])]


def _namespace_folders(root: Path) -> list[tuple[str, Path]]:
    if not root.is_dir():
        return []
    return [
        (d.name, d)
        for d in sorted(root.iterdir())
        if d.is_dir() and not d.name.startswith(".") and _bundle_root(d)
    ]


def _bundle_root(d: Path) -> bool:
    index = d / "index.md"
    return index.is_file() and "okf_version" in _frontmatter(index.read_text(errors="replace"))[0]


@run_notes()
def _cmd_import_okf(args: argparse.Namespace) -> int:
    if args.prune and not args.agent:
        # Prune deletes every import row of its agent that this bundle lacks, so each
        # bundle imported into a namespace needs an agent of its own.
        print("refusing to prune: --prune needs an explicit --agent", file=sys.stderr)
        return 2
    if not args.agent and (args.user_id or args.session_id or args.keep_sessions):
        print(
            "--user-id, --session-id and --keep-sessions need --agent: without it each row "
            "comes back under the identity it was exported with",
            file=sys.stderr,
        )
        return 2
    root = Path(args.path)
    if not root.is_dir():
        print(f"{root} is not a directory", file=sys.stderr)
        return 2
    if _bundle_root(root) and _namespace_folders(root):
        # Read whole, the namespace folders' concepts would land in this one namespace.
        print(
            f"{root} holds one namespace's export and namespace folders beside it: import "
            "each folder on its own",
            file=sys.stderr,
        )
        return 2
    bundles = _bundles(root, args.namespace)
    if not bundles:
        print(f"{root} holds no folder of namespace {args.namespace}", file=sys.stderr)
        return 2
    if bundles[0][0] is None:
        print("pass --namespace: the namespace to import this bundle into", file=sys.stderr)
        return 2
    rc = 0
    for namespace, path in bundles:
        if len(bundles) > 1:
            print(f"{namespace}:")
        one = argparse.Namespace(**{**vars(args), "namespace": namespace})
        rc = max(rc, _import_bundle(one, path, in_folder=path != root))
    return rc


def _import_bundle(args: argparse.Namespace, root: Path, *, in_folder: bool) -> int:
    """`loom import` of the bundle at `root` into `args.namespace`. In a folder of every
    namespace, the folder's name is one the export listed, so an empty bundle is that
    namespace with no rows left, which prune follows when the export marked it complete."""
    refused = _lint_before_import(root, args)
    if refused is not None:
        return refused

    # The keys prune keeps and the digest and marker it checks come from one read of the
    # bundle, even when the directory changes during the run.
    files = okf_lint.read_bundle(root)
    concepts = _walk_bundle(files)
    if args.prune:
        reason = _prune_refusal(files, concepts, empty_ok=in_folder)
        if reason:
            print(f"refusing to prune: {reason}", file=sys.stderr)
            return 2
    prune_skipped = bool(args.prune) and not _marked_complete(files)
    if prune_skipped:
        print(_PRUNE_SKIPPED, file=sys.stderr)
    prunes = bool(args.prune) and not prune_skipped
    token = _resolve_token(args)
    org = _resolve_org(args, token)
    ev_chunks, ev_digests = ([], []) if args.no_evidence else _walk_evidence(root)
    if not concepts and not ev_chunks and not ev_digests and not prunes:
        print("no concepts found")
        return 0

    async def _go() -> int:
        planned = _one_per_row(concepts, org, args)
        keep = {_row_of(p) for _, p in planned}
        links, unresolved = okf.resolve_relates_to(concepts)
        n: Counter[str] = Counter()
        waiting: list[str] = []
        async with _Client(args, token) as client:
            live_edges: set[tuple[str, str, str]] = set()
            try:
                live = await _live_rows(client, org, args, keep)
                if links and not args.no_links:
                    edges, _ = await _fetch_edges(client, org, args.namespace)
                    live_edges = {_edge_key(e) for e in edges}
            except RuntimeError as e:
                print(f"cannot read {_import_destination(args)}: {e}", file=sys.stderr)
                return 1
            if prunes:
                # Before the writes: a key renamed in the source would otherwise merge into
                # its stale row, which prune then deletes.
                claims = jwt_claims(token)
                # The writer the server stamped on our rows; the agent name is the client's.
                # A server without sign-in stamps none on a call sent without a token.
                actor = (
                    actor_for(
                        str(claims.get("sub") or ""), is_service_account=claims.get("sa") is True
                    )
                    if token
                    else ""
                )
                n.update(await _prune(client, org, args, live, keep, actor))
                if not args.no_links:
                    marked = _links_marked_complete(files)
                    n.update(await _prune_links(client, org, args, live, links, marked=marked))
            n.update(await _import_concepts(client, org, args, planned, live, waiting))
            if not args.no_links:
                n.update(await _import_links(client, org, args, links, unresolved, live_edges))
            if (ev_chunks or ev_digests) and not args.dry_run:
                ev = await _import_evidence(client, org, args, ev_chunks, ev_digests)
                print(
                    f"  evidence: {ev['chunks_written']}/{len(ev_chunks)} raw chunks "
                    f"({ev['links_written']} links), {ev['digests_written']}/{len(ev_digests)} "
                    f"session digests re-embedded by the server"
                    + (f", {ev['edited']} chunk(s) edited since export" if ev["edited"] else "")
                    + (f", {ev['skipped']} skipped" if ev["skipped"] else "")
                    + (f", {ev['failed']} FAILED" if ev["failed"] else "")
                )
                n["evidence_failed"] = ev["failed"]
        _print_import_summary(
            n,
            args,
            len(planned),
            len(ev_chunks),
            len(ev_digests),
            prune_skipped=prune_skipped,
            waiting=waiting,
        )
        failures = (
            "failed",
            "moved_on",
            "links_failed",
            "links_retract_failed",
            "links_unread",
            "prune_failed",
            "evidence_failed",
            "verify_failed",
        )
        return 1 if any(n[k] for k in failures) else 0

    return asyncio.run(_go())


# ------------------------------------------------------------------
# lint
# ------------------------------------------------------------------


def _cmd_okf_lint(args: argparse.Namespace) -> int:
    """The compile gate for a bundle directory, or for each namespace folder of one
    `loom export` of every namespace wrote: no server, no ClickHouse.
    Exit 2 on a critical finding, 1 on warnings (2 under --strict), 0 clean."""
    root = Path(args.path)
    bundles = _bundles(root, None) if root.is_dir() else [(None, root)]
    reports = [(ns, okf_lint.lint_bundle(path, strict=bool(args.strict))) for ns, path in bundles]
    if args.json and reports[0][0] is not None:
        # One document, keyed by namespace: a reader loads the whole output.
        print(json.dumps({ns: json.loads(okf_lint.report_json(r)) for ns, r in reports}, indent=2))
    else:
        for _, rep in reports:
            print(okf_lint.report_json(rep) if args.json else rep.render())
    return max(rep.exit_code for _, rep in reports)


# ------------------------------------------------------------------
# registration
# ------------------------------------------------------------------


def _common(p: argparse.ArgumentParser) -> None:
    add_client_options(p)
    p.add_argument(
        "--org",
        default=None,
        help="Org (default: the token's `org` claim; without a token, a single-user "
        "server's own; needed without a token on another server without sign-in)",
    )
    p.add_argument(
        "--namespace",
        default=None,
        help="Namespace to export, or to import into. Without it, export writes every "
        "memory namespace the token holds a role on (an org admin: the org's; without a "
        "token, a single-user server's) into a folder of its name, and "
        "import reads each such folder into the namespace it names",
    )


def register_okf_cli(sub: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    p_exp = sub.add_parser(
        "export",
        help="Write a namespace's memories, or every namespace's, to a folder as Markdown "
        "files, one per memory, ready to commit to git.",
    )
    _common(p_exp)
    p_exp.add_argument(
        "--out",
        required=True,
        help="Bundle directory (created if missing); without --namespace, the folder that "
        "holds one bundle per namespace. A complete export also removes the files an "
        "earlier export wrote there that this one no longer writes; a namespace no longer "
        "listed keeps its folder",
    )
    p_exp.add_argument(
        "--title", default=None, help="Root index title (default: the namespace); needs --namespace"
    )
    p_exp.add_argument(
        "--include-tombstoned",
        action="store_true",
        help="Also export soft-deleted rows (status: deprecated); one the list does not "
        "carry in full (a value past the preview, or a high row under --include-high) is "
        "named and left out.",
    )
    p_exp.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Export at most N most-recent rows (smoke runs; default: all)",
    )
    p_exp.add_argument(
        "--dry-run",
        action="store_true",
        help="Read the namespace and list the files it would write and remove; write nothing",
    )
    p_exp.add_argument(
        "--no-evidence",
        action="store_true",
        help="Concepts only; skip the raw chunks and session digests "
        "(evidence/, digests/) the bundle carries by default.",
    )
    p_exp.add_argument(
        "--no-links",
        action="store_true",
        help="Skip the namespace's typed edges (operator_edges → relates_to); "
        "shared-entity links are still written. An import of such a bundle with --prune "
        "retracts no link.",
    )
    p_exp.add_argument(
        "--include-high",
        action="store_true",
        help="Also export rows with sensitivity=high, the raw chunks and digests linked to "
        "them, and raw text that holds a high shape (a credential, card number, SSN or "
        "stated PIN); the server audits each released item. bulk_get does not serve a high "
        "row past its retention window, so it is named and left out. Off by default: a "
        "mirror repository is a wider audience than the namespace's grants.",
    )
    p_exp.set_defaults(func=_cmd_export_okf)

    p_imp = sub.add_parser(
        "import",
        help="Write the memories in a folder from `loom export` into a namespace, or each "
        "namespace's folder into its namespace.",
    )
    p_imp.add_argument(
        "path", help="Bundle directory (contains index.md), or a folder of them, one per namespace"
    )
    _common(p_imp)
    p_imp.add_argument(
        "--agent",
        default=None,
        help="Write every row under this agent. Without it, each row comes back under the "
        "agent, user and session it was exported with. Required with --prune; use one "
        "agent per bundle imported into a namespace.",
    )
    p_imp.add_argument(
        "--user-id", default=None, help="With --agent: user_id of the imported rows (default: -)"
    )
    p_imp.add_argument(
        "--session-id",
        default=None,
        help="With --agent: session_id of the imported rows (default: -)",
    )
    p_imp.add_argument(
        "--keep-sessions",
        action="store_true",
        help="With --agent: write each concept under the session recorded in its "
        "`loom.session_id` so a key that lived under "
        "several sessions stays several rows; --session-id is the fallback "
        "for rows that had none.",
    )
    p_imp.add_argument(
        "--verify",
        action="store_true",
        help="Re-attest concepts carrying a human: verification, as the caller",
    )
    p_imp.add_argument(
        "--dry-run",
        action="store_true",
        help="Lint the bundle and read the namespace, then list the rows it would write or "
        "prune and the links it would retract; write nothing",
    )
    p_imp.add_argument(
        "--no-evidence", action="store_true", help="Skip evidence/ and digests/ (concepts only)."
    )
    p_imp.add_argument(
        "--no-lint",
        action="store_true",
        help="Skip the lint gate that runs before the import.",
    )
    p_imp.add_argument(
        "--force-import",
        action="store_true",
        help="Import even when the lint gate reports critical findings.",
    )
    p_imp.add_argument(
        "--no-links",
        action="store_true",
        help="Do not re-create the bundle's relates_to edges with memory.link, and "
        "retract none with --prune.",
    )
    p_imp.add_argument(
        "--prune",
        action="store_true",
        help="Delete the rows an earlier import wrote (this --agent, an okf: source_trace, "
        "and the token this run sends, or none when it sends none) whose key is no longer "
        "in the bundle. Refuses an empty bundle (but not a namespace's folder imported "
        "through the folder that holds it) or one that does not match its "
        "loom.corpus_digest; a bundle its export did not mark "
        "complete is written but not pruned. Also retracts this caller's own row of each "
        "link an earlier import wrote, between rows the import wrote, that is no longer in "
        "the bundle, when the export marked its typed links complete. With --dry-run, "
        "lists the rows it would delete and the links it would retract.",
    )
    p_imp.set_defaults(func=_cmd_import_okf)

    p_lint = sub.add_parser(
        "lint",
        help="Check a folder `loom export` wrote, offline: the gate a memory "
        "repository's CI runs. Exit 2 critical, 1 warnings, 0 clean.",
    )
    p_lint.add_argument(
        "path", help="Bundle directory (contains index.md), or a folder of them, one per namespace"
    )
    p_lint.add_argument("--json", action="store_true", help="Machine-readable report")
    p_lint.add_argument(
        "--strict",
        action="store_true",
        help="Warnings fail too (exit 2); orphans stay informational.",
    )
    p_lint.set_defaults(func=_cmd_okf_lint)
