"""`loom.ontology_code_refs`: one row per code ref of an accepted vocabulary entry, the
follow state of the code it names (docs/architecture/team-vocabulary.md#the-refs-table).

Keyed by the repository's trunk code namespace and the code's place, so the follow
engine's reads ("which refs are on these paths") are point ranges. A read by entry or by
ontology namespace finds its keys without FINAL through the `namespace` bloom index, then
reads those keys under FINAL (`keyed_by_index`): one FINAL statement by `namespace` would
read the org's whole range. Every write is made under the repository's refs lease by a
writer that read the rows under it.
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Final, cast, get_origin, get_type_hints

from server.code.domain.anchor_rows import FollowRow
from server.core.datetimes import naive_utc_now_ms
from server.core.final_reads import keyed_by_index
from server.core.key_range import after_key_params, after_key_sql
from server.core.repo_base import _CHClient, _default_client, query_all_sliced

TABLE: Final = "loom.ontology_code_refs"


class RefRow(FollowRow):
    namespace: str
    kind: str
    name: str
    ref_key: str
    declared: str
    repo_id: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    symbol_kind: str
    def_kind: str
    prints_version: int
    checked_at: datetime
    sig_hash: str
    checked_sig_hash: str
    doc_blind_hash: str
    checked_doc_blind_hash: str
    own_hash: str
    checked_own_hash: str
    members_sig_hash: str
    checked_members_sig_hash: str
    change_kind: str
    shown_state: str
    state_since: datetime
    last_change_commit: str
    baseline_signature: str
    checked_signature: str
    members_before: list[str]
    members_now: list[str]
    confirmed_by: str
    confirmed_at: datetime | None
    confirmed_note: str
    tombstoned_at: datetime | None
    kept_for_restore: int


# the table's sort key
KEY: Final = (
    "org",
    "code_namespace",
    "path",
    "qualified_name",
    "namespace",
    "kind",
    "name",
    "ref_key",
)
_KEY = ", ".join(KEY)
_KEY_TUPLE = f"Tuple({', '.join(['String'] * len(KEY))})"
_AFTER = KEY[2:]  # the key below (org, code_namespace)
_REPO = "org = {org:String} AND code_namespace = {cns:String}"
_LIVE = "tombstoned_at IS NULL"
_KEPT = "tombstoned_at IS NOT NULL AND kept_for_restore = 1"
STALE_SQL: Final = "shown_state IN ('renamed', 'changed', 'missing')"

# the columns whose schema default is not their type's empty value
_DEFAULTS: dict[str, Any] = {
    "agent": "-",
    "user_id": "-",
    "session_id": "-",
    "state": "pending",
    "shown_state": "pending",
}


def _empty(hint: Any) -> Any:
    return [] if get_origin(hint) is list else {str: "", int: 0}.get(hint)


_COLUMNS: dict[str, Any] = {
    name: _DEFAULTS.get(name, _empty(hint)) for name, hint in get_type_hints(RefRow).items()
}
ROW_COLUMNS: Final = tuple(_COLUMNS)
_SELECT = ", ".join(ROW_COLUMNS)


def ref_row(
    base: Mapping[str, Any] | None = None, *, follows: int | None = None, **fields: Any
) -> RefRow:
    """A full row: `base` (a row read back) with `fields` over it. A worker write passes
    the version it read as `follows` and lands one above it; any other write lands at
    `max(time_ns, base version + 1)`. TypeError for a column the table does not have."""
    if unknown := fields.keys() - _COLUMNS.keys():
        raise TypeError(f"no such ref column: {', '.join(sorted(unknown))}")
    read: Mapping[str, Any] = base or {}
    row = {k: read.get(k, d) for k, d in _COLUMNS.items()} | fields
    for k in ("checked_at", "state_since"):
        if row[k] is None:
            row[k] = naive_utc_now_ms()
    stored = int(read.get("version") or 0)
    row["version"] = follows + 1 if follows is not None else max(time.time_ns(), stored + 1)
    return cast(RefRow, row)


def key_of(r: Mapping[str, Any]) -> tuple[str, ...]:
    """The row's key below its (org, code_namespace): a page cursor, and a row's identity
    within one repository."""
    return tuple(str(r[k]) for k in _AFTER)


def tombstones(rows: Sequence[RefRow], at: datetime, *, keep: bool = False) -> list[RefRow]:
    """A tombstone of each of `rows`, every column kept; with `keep`, one a restore of
    the entry brings back as it was."""
    return [ref_row(r, tombstoned_at=at, kept_for_restore=int(keep)) for r in rows]


def revived(rows: Sequence[RefRow]) -> list[RefRow]:
    """Kept tombstones live again as they were: their baseline, follow state, flags and
    confirmation, rechecked from their checked commit by the next catch-up (covered 0)."""
    return [ref_row(r, tombstoned_at=None, kept_for_restore=0, covered=0) for r in rows]


async def insert(rows: Sequence[RefRow], *, ch: _CHClient | None = None) -> None:
    """Write `rows` in one insert, visible to the next FINAL read."""
    if not rows:
        return
    ch = ch or _default_client()
    await ch.insert(TABLE, cast(list[dict[str, Any]], list(rows)), settings={"async_insert": 0})


def _rows(found: Sequence[Mapping[str, Any]]) -> list[RefRow]:
    return [cast(RefRow, dict(r)) for r in found]


async def _by_namespace(
    org: str,
    namespace: str,
    columns: str,
    *,
    where: str = "",
    live: str = _LIVE,
    params: Mapping[str, Any] | None = None,
    ch: _CHClient | None,
) -> list[dict[str, Any]]:
    """The newest version of the rows of an ontology namespace matching `where`, `live`
    judged on it: the keys found without FINAL by the bloom index, then FINAL on them."""
    filters = "org = {org:String} AND namespace = {ns:String}" + where
    return await (ch or _default_client()).query_all(
        f"SELECT {columns} FROM {TABLE} FINAL WHERE {live}"
        f"{keyed_by_index(TABLE, _KEY, filters)} ORDER BY {_KEY}",
        {"org": org, "ns": namespace, **(params or {})},
    )


async def for_entry(
    org: str,
    namespace: str,
    kind: str,
    name: str,
    *,
    kept: bool = False,
    ch: _CHClient | None = None,
) -> list[RefRow]:
    """The entry's live rows, or with `kept` the tombstones a restore brings back."""
    found = await _by_namespace(
        org,
        namespace,
        _SELECT,
        where=" AND kind = {kind:String} AND name = {name:String}",
        live=_KEPT if kept else _LIVE,
        params={"kind": kind, "name": name},
        ch=ch,
    )
    return _rows(found)


async def for_namespace(
    org: str,
    namespace: str,
    *,
    code_namespace: str | None = None,
    kept: bool = False,
    ch: _CHClient | None = None,
) -> list[RefRow]:
    """The namespace's live rows (with `kept`, its kept tombstones), only those of
    `code_namespace` when given."""
    where, params = "", {}
    if code_namespace is not None:
        where, params = " AND code_namespace = {cns:String}", {"cns": code_namespace}
    found = await _by_namespace(
        org, namespace, _SELECT, where=where, live=_KEPT if kept else _LIVE, params=params, ch=ch
    )
    return _rows(found)


async def stale_rows(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The namespace's live rows that read renamed, changed or missing: the worklist's.
    The keys are a superset (any version once stale), each judged on its newest."""
    return await _by_namespace(
        org,
        namespace,
        "kind, name, declared, shown_state, state_since",
        where=f" AND {STALE_SQL}",
        ch=ch,
    )


async def delivery_states(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The namespace's live rows with what the vocabulary build reads of each: where the
    code is now, its shown state and change, and whether an admin confirmed it."""
    return await _by_namespace(
        org,
        namespace,
        "kind, name, declared, path, qualified_name, shown_state, change_kind, confirmed_at",
        ch=ch,
    )


async def in_code_namespace(org: str, cns: str, *, ch: _CHClient | None = None) -> list[RefRow]:
    """Every live row of the repository: one key-prefix range."""
    found = await (ch or _default_client()).query_all(
        f"SELECT {_SELECT} FROM {TABLE} FINAL WHERE {_REPO} AND {_LIVE}",
        {"org": org, "cns": cns},
    )
    return _rows(found)


async def _sliced(
    org: str, cns: str, predicate: str, values: Sequence[Any], ch: _CHClient | None
) -> list[RefRow]:
    """The live rows of the repository whose `predicate` holds for `{values}`, a long list
    bound a slice at a time."""
    found = await query_all_sliced(
        ch or _default_client(),
        f"SELECT {_SELECT} FROM {TABLE} FINAL WHERE {_REPO} AND {predicate} AND {_LIVE}",
        {"org": org, "cns": cns, "values": sorted(set(values))},
        "values",
    )
    return _rows(found)


async def for_paths(
    org: str,
    cns: str,
    paths: Sequence[str],
    *,
    include_former: bool = False,
    ch: _CHClient | None = None,
) -> list[RefRow]:
    """The live rows on `paths`; with `include_former`, also those anchored there or that
    were there before a move. One statement per column, each narrowed by its own index
    (the key, or a bloom index): an OR of them is narrowed by none."""
    predicates = ["path IN {values:Array(String)}"]
    if include_former:
        predicates += [
            "anchored_path IN {values:Array(String)}",
            "hasAny(former.path, {values:Array(String)})",
        ]
    rows: dict[tuple[str, ...], RefRow] = {}
    for p in predicates:
        rows |= {key_of(r): r for r in await _sliced(org, cns, p, paths, ch)}
    return list(rows.values())


async def for_commits(
    org: str, cns: str, commits: Sequence[str], *, ch: _CHClient | None = None
) -> list[RefRow]:
    """The live rows checked at one of `commits`."""
    return await _sliced(org, cns, "checked_commit IN {values:Array(String)}", commits, ch)


async def for_keys(
    org: str, cns: str, keys: Sequence[tuple[str, ...]], *, ch: _CHClient | None = None
) -> list[RefRow]:
    """The live rows of the repository at `keys` (`key_of`): point reads of the key."""
    full = [(org, cns, *k) for k in keys]
    found = await query_all_sliced(
        ch or _default_client(),
        f"SELECT {_SELECT} FROM {TABLE} FINAL WHERE {_REPO}"
        f" AND ({_KEY}) IN {{values:Array({_KEY_TUPLE})}} AND {_LIVE}",
        {"org": org, "cns": cns, "values": sorted(set(full))},
        "values",
    )
    return _rows(found)


async def _page(
    org: str,
    cns: str,
    predicate: str,
    params: dict[str, Any],
    *,
    after: tuple[str, ...] | None,
    limit: int,
    ch: _CHClient | None,
) -> tuple[list[RefRow], tuple[str, ...] | None]:
    """Up to `limit` live rows matching `predicate` in key order after `after`, and the
    next page's start (None at the end): the keys without FINAL, stopping at the limit,
    then FINAL on those keys. The keys decide the next page, so a key whose newest
    version no longer matches is left out, never mistaken for the end."""
    ch = ch or _default_client()
    since = f" AND {after_key_sql(_AFTER, ['String'] * len(_AFTER))}" if after else ""
    where = f"{_REPO} AND {_LIVE} AND {predicate}"
    bound = {"org": org, "cns": cns, **params}
    keys = await ch.query_all(
        f"SELECT {_KEY} FROM {TABLE} WHERE {where}{since} ORDER BY {_KEY} LIMIT {{lim:UInt32}}",
        {**bound, "lim": int(limit), **after_key_params(after or ())},
    )
    if not keys:
        return [], None
    found = await query_all_sliced(
        ch,
        f"SELECT {_SELECT} FROM {TABLE} FINAL WHERE {where}"
        f" AND ({_KEY}) IN {{keys:Array({_KEY_TUPLE})}} ORDER BY {_KEY}",
        {**bound, "keys": [tuple(str(k[c]) for c in KEY) for k in keys]},
        "keys",
    )
    return _rows(found), key_of(keys[-1]) if len(keys) >= int(limit) else None


async def uncovered(
    org: str,
    cns: str,
    head: str,
    *,
    after: tuple[str, ...] | None,
    limit: int,
    ch: _CHClient | None = None,
) -> tuple[list[RefRow], tuple[str, ...] | None]:
    """A page of the baselined rows no pass has covered and not checked at `head`: never a
    pending row, nor one whose baseline is owed."""
    return await _page(
        org,
        cns,
        "covered = 0 AND checked_commit != {head:String} AND state != 'pending'"
        " AND fingerprint_version != ''",
        {"head": head},
        after=after,
        limit=limit,
        ch=ch,
    )


async def owed(
    org: str,
    cns: str,
    version: str,
    prints_version: int,
    *,
    after: tuple[str, ...] | None,
    limit: int,
    ch: _CHClient | None = None,
) -> tuple[list[RefRow], tuple[str, ...] | None]:
    """A page of the rows printed under other rules than this build's: never baselined
    (fingerprint_version ''), or hashed under other fingerprint or symbol-print rules."""
    return await _page(
        org,
        cns,
        "(fingerprint_version != {v:String} OR prints_version != {pv:UInt16})",
        {"v": version, "pv": int(prints_version)},
        after=after,
        limit=limit,
        ch=ch,
    )


async def lost(org: str, cns: str, *, days: int, ch: _CHClient | None = None) -> list[RefRow]:
    """The live rows that became unresolved or missing at most `days` ago, counted from
    when they took that display state (`state_since`), which a recheck never moves."""
    found = await (ch or _default_client()).query_all(
        f"SELECT {_SELECT} FROM {TABLE} FINAL WHERE {_REPO} AND {_LIVE}"
        " AND state IN ('unresolved', 'missing')"
        " AND state_since >= now64(3) - toIntervalDay({days:UInt32})",
        {"org": org, "cns": cns, "days": int(days)},
    )
    return _rows(found)


async def holds_live(org: str, cns: str, *, ch: _CHClient | None = None) -> bool:
    """Whether the repository holds a live row: one key-prefix range, stopped at the
    first."""
    row = await (ch or _default_client()).query_one(
        f"SELECT count() AS n FROM (SELECT 1 FROM {TABLE} FINAL WHERE {_REPO} AND {_LIVE} LIMIT 1)",
        {"org": org, "cns": cns},
    )
    return bool(row and int(row["n"]))


async def code_namespaces(
    *, live: bool = True, ch: _CHClient | None = None
) -> list[tuple[str, str]]:
    """(org, code namespace) of every repository with a row that was live in some version,
    or with `live` False with any row, tombstones included: no FINAL, so a superset each
    listed one confirms with `holds_live`, or the retirement sweep with the registry."""
    where = f" WHERE {_LIVE}" if live else ""
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT org, code_namespace FROM {TABLE}{where}"
    )
    return [(str(r["org"]), str(r["code_namespace"])) for r in rows]


async def held_namespaces(*, ch: _CHClient | None = None) -> list[tuple[str, str]]:
    """(org, ontology namespace) of every namespace with a row that was live or kept for a
    restore in some version: no FINAL, a superset the reconcile pass reads again by key.
    A kept row counts: one whose ref its entry no longer stores loses its keep there."""
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT org, namespace FROM {TABLE} WHERE ({_LIVE}) OR ({_KEPT})"
    )
    return [(str(r["org"]), str(r["namespace"])) for r in rows]


async def code_namespaces_among(
    org: str, cnss: Sequence[str], *, ch: _CHClient | None = None
) -> list[str]:
    """Those of `cnss` that hold any row, tombstones included (the census counts them
    too): the erasure step's probe. No FINAL."""
    if not cnss:
        return []
    rows = await (ch or _default_client()).query_all(
        f"SELECT DISTINCT code_namespace FROM {TABLE}"
        " WHERE org = {org:String} AND code_namespace IN {cnss:Array(String)}",
        {"org": org, "cnss": sorted(set(cnss))},
    )
    return sorted(str(r["code_namespace"]) for r in rows)


async def delete_code_namespace(org: str, cns: str, *, ch: _CHClient | None = None) -> None:
    """Every version of every row of a code namespace whose retirement is persisted, in
    one lightweight delete; the caller holds the repository's lease. The table has no
    projection, so the delete is lightweight."""
    await (ch or _default_client()).execute(
        f"DELETE FROM {TABLE} WHERE {_REPO}", {"org": org, "cns": cns}
    )
