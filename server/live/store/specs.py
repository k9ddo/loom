"""A live source's specs (`loom.live_specs`): one row per operation of each spec, by the
spec's digest, and a header row (`operation = ''`) holding the card texts and the ids of
the spec's operations. A pending spec and the approved one live side by side under their
digests; the registration row names which is which.

The row builders build whole rows and never insert them: `registrations.write_next`
stamps them with the registration row's version and inserts them before that row, under
the namespace's claim and the org's writer fence. Every read is keyed by a digest a
registration row named, so each is a decision statement: what it answers decides what an
approval activates and which operations a caller is shown.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final

from server.core.ch import decision_reads, sequential_reads
from server.core.repo_base import _CHClient, _default_client
from server.live.domain import spec as specs
from server.live.domain.model import Operation, SourceRow, Spec, instant
from server.live.store.sources import SPEC_COLUMNS, SPECS
from server.memory.domain.provenance import source_class_for

# The stored header's form; a header of any other form reads as no header.
HEADER_FORMAT: Final = 1
_NEVER = datetime(1970, 1, 1)
_KEY = "org = {org:String} AND namespace = {ns:String} AND source_name = {name:String}"
_COLUMNS = ", ".join(SPEC_COLUMNS)
# The (namespace, name, digest) keys a read of many registrations' specs names.
_KEYS = (
    "org = {org:String} AND namespace IN {nss:Array(String)} "
    "AND (namespace, source_name, spec_digest) IN {keys:Array(Tuple(String, String, String))}"
)
# A spec's rows: its operations and its header.
_ROWS_MAX: Final = specs.OPERATIONS_MAX + 1


@dataclass(frozen=True, slots=True)
class ActiveOp:
    """An approved operation and what its last golden-parameter probe found."""

    operation: Operation
    # ok | failing | unknown
    probe_state: str
    # When the last probe ran; None before the first.
    probed_at: datetime | None = None
    # Why the last probe failed; "" when it passed or none ran.
    probe_reason: str = ""
    consecutive_failures: int = 0


def _row(
    cur: SourceRow,
    digest: str,
    operation: str,
    definition: Mapping[str, Any],
    *,
    title: str = "",
    description: str = "",
    tags: Sequence[str] = (),
    actor: str,
    now: datetime,
) -> dict[str, Any]:
    """One pending row, every column but `version`, which the write stamps."""
    return {
        "org": cur.org,
        "namespace": cur.namespace,
        "source_name": cur.source_name,
        "spec_digest": digest,
        "operation": operation,
        "deleted": 0,
        "state": "pending",
        "definition": json.dumps(definition, ensure_ascii=False, sort_keys=True),
        "title": title,
        "description": description,
        "tags": list(tags),
        "probe_state": "unknown",
        "probed_at": _NEVER,
        "probe_reason": "",
        "consecutive_failures": 0,
        "set_by": actor,
        "approved_by": "",
        "approved_at": _NEVER,
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "actor": actor,
        "source_class": source_class_for(default="asserted"),
        "updated_at": now,
    }


def pending_rows(cur: SourceRow, spec: Spec, *, actor: str, now: datetime) -> list[dict[str, Any]]:
    """The rows of `spec` waiting for approval: its header and one row per operation,
    each holding the operation's canonical definition."""
    form = specs.canonical(spec)
    header = {
        "format": HEADER_FORMAT,
        "operations": [o["id"] for o in form["operations"]],
        "description": form["description"],
        "cards": form["cards"],
    }
    rows = [
        _row(
            cur,
            spec.digest,
            "",
            header,
            description=form["description"] or "",
            actor=actor,
            now=now,
        )
    ]
    rows += [
        _row(
            cur,
            spec.digest,
            o["id"],
            o,
            title=o["title"],
            description=o["description"],
            tags=o["tags"],
            actor=actor,
            now=now,
        )
        for o in form["operations"]
    ]
    return rows


def activation_rows(
    stored: Sequence[Mapping[str, Any]], *, approved_by: str, now: datetime
) -> list[dict[str, Any]]:
    """The stored rows of a spec, active and approved by `approved_by`."""
    return [
        {
            **r,
            "state": "active",
            "approved_by": approved_by,
            "approved_at": now,
            "actor": approved_by,
            "updated_at": now,
        }
        for r in stored
    ]


def retired_rows(
    stored: Sequence[Mapping[str, Any]], *, actor: str, now: datetime
) -> list[dict[str, Any]]:
    """The stored rows of a spec an approval or a newer pending spec replaced."""
    return [{**r, "state": "retired", "actor": actor, "updated_at": now} for r in stored]


async def rows(
    org: str, namespace: str, name: str, digest: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Every row of the registration's spec of `digest`, whole; none for no digest."""
    if not digest:
        return []
    with sequential_reads(), decision_reads():
        return await (ch or _default_client()).query_all(
            f"SELECT {_COLUMNS} FROM {SPECS} FINAL WHERE {_KEY} "
            "AND spec_digest = {digest:String} AND deleted = 0 "
            "ORDER BY operation LIMIT {lim:UInt32}",
            params={"org": org, "ns": namespace, "name": name, "digest": digest, "lim": _ROWS_MAX},
        )


def _header_of(definition: str) -> dict[str, Any] | None:
    """A stored header row's definition; None for a header of another format."""
    header: dict[str, Any] = json.loads(definition)
    return header if header.get("format") == HEADER_FORMAT else None


def spec_of(stored: Sequence[Mapping[str, Any]], *, namespace: str, name: str) -> Spec | None:
    """The spec its stored rows hold, its digest recomputed from them; None without a
    header of `HEADER_FORMAT`, with an operation the header names missing, or with rows
    that no longer hold a spec's shape."""
    header = next((_header_of(r["definition"]) for r in stored if r["operation"] == ""), None)
    if header is None:
        return None
    defined = {r["operation"]: json.loads(r["definition"]) for r in stored if r["operation"]}
    if any(op_id not in defined for op_id in header["operations"]):
        return None
    form = {
        "description": header["description"],
        "cards": header["cards"],
        "operations": [defined[op_id] for op_id in header["operations"]],
    }
    return specs.stored_spec(form, namespace=namespace, source_name=name)


async def read(org: str, namespace: str, name: str, digest: str) -> Spec | None:
    """The registration's spec of `digest`, with its card texts in `Spec.header`; None
    for no digest or no whole spec under it."""
    return spec_of(await rows(org, namespace, name, digest), namespace=namespace, name=name)


def _keyed(keys: Sequence[tuple[str, str, str]]) -> dict[str, Any]:
    """The parameters of a read of the (namespace, name, digest) keys with a digest."""
    wanted = [k for k in dict.fromkeys(keys) if k[2]]
    return {
        "nss": sorted({ns for ns, _, _ in wanted}),
        "keys": wanted,
        "lim": len(wanted) * _ROWS_MAX,
    }


async def active_operations(
    org: str, keys: Sequence[tuple[str, str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], tuple[ActiveOp, ...]]:
    """The operations of each (namespace, name, digest) key's spec, by (namespace, name),
    in one statement. A row counts only under the digest its own key asked for, so two
    namespaces' registrations of one name never merge."""
    params = _keyed(keys)
    if not params["keys"]:
        return {}
    with decision_reads():
        found = await (ch or _default_client()).query_all(
            "SELECT namespace, source_name, spec_digest, operation, definition, probe_state, "
            "probed_at, probe_reason, consecutive_failures "
            f"FROM {SPECS} FINAL WHERE {_KEYS} AND operation != '' AND deleted = 0 "
            "ORDER BY namespace, source_name, operation LIMIT {lim:UInt32}",
            params={"org": org, **params},
        )
    asked = {(ns, name): digest for ns, name, digest in params["keys"]}
    out: dict[tuple[str, str], list[ActiveOp]] = {}
    for r in found:
        key = (str(r["namespace"]), str(r["source_name"]))
        op = specs.stored_operation(json.loads(r["definition"]))
        if asked.get(key) == r["spec_digest"] and op is not None:
            out.setdefault(key, []).append(_active(op, r))
    return {k: tuple(v) for k, v in out.items()}


def _active(op: Operation, r: Mapping[str, Any]) -> ActiveOp:
    probed = r.get("probed_at")
    return ActiveOp(
        op,
        str(r["probe_state"]),
        probed_at=instant(probed) if isinstance(probed, datetime) else None,
        probe_reason=str(r.get("probe_reason") or ""),
        consecutive_failures=int(r.get("consecutive_failures") or 0),
    )


async def active_ops(
    org: str, namespace: str, name: str, digest: str, *, ch: _CHClient | None = None
) -> tuple[ActiveOp, ...]:
    """The operations of one registration's spec of `digest`."""
    found = await active_operations(org, [(namespace, name, digest)], ch=ch)
    return found.get((namespace, name), ())


async def headers(
    org: str, keys: Sequence[tuple[str, str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], Mapping[str, Any]]:
    """The card texts (`description`, `cards`) of each (namespace, name, digest) key's
    spec, by (namespace, name), in one statement, kept only under the digest each key
    asked for and from a header of `HEADER_FORMAT`."""
    params = _keyed(keys)
    if not params["keys"]:
        return {}
    with decision_reads():
        found = await (ch or _default_client()).query_all(
            f"SELECT namespace, source_name, spec_digest, definition FROM {SPECS} FINAL "
            f"WHERE {_KEYS} AND operation = '' AND deleted = 0 LIMIT {{lim:UInt32}}",
            params={"org": org, **params},
        )
    asked = {(ns, name): digest for ns, name, digest in params["keys"]}
    out: dict[tuple[str, str], Mapping[str, Any]] = {}
    for r in found:
        key = (str(r["namespace"]), str(r["source_name"]))
        if asked.get(key) == r["spec_digest"] and (header := _header_of(r["definition"])):
            out[key] = {"description": header["description"], "cards": header["cards"]}
    return out


async def header(
    org: str, namespace: str, name: str, digest: str, *, ch: _CHClient | None = None
) -> Mapping[str, Any]:
    """The card texts of one registration's spec of `digest`; {} for none."""
    found = await headers(org, [(namespace, name, digest)], ch=ch)
    return found.get((namespace, name), {})
