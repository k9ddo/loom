"""Repository for loom.namespace_ontology: a namespace's entity types, relation verbs and
memory-key attributes, one row per version of an entry, the newest `updated_at` current
(`version` is MATERIALIZED from it, at second resolution).

Every statement filters on `(org, namespace)`, a prefix of the table's key, from the
caller's checked input.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Final

from server.core.repo_base import _CHClient, _default_client

TABLE: Final = "loom.namespace_ontology"
# Every column a registration writes.
ROW_COLUMNS: Final = (
    "org",
    "namespace",
    "kind",
    "name",
    "status",
    "description",
    "cardinality",
    "created_by",
    "created_at",
    "updated_at",
    "inverse",
    "direction",
    "authority_class",
    "from_types",
    "to_types",
    "attributes",
    "aliases",
    "usage_notes",
    "code_refs",
    "transitive",
    "ever_accepted",
    "entity_spec",
)
_RELATION = "inverse, direction, authority_class, from_types, to_types, attributes, aliases"
_ENTRY = (
    "kind, name, status, description, cardinality, created_by, created_at, updated_at, "
    f"{_RELATION}, usage_notes, code_refs, transitive, ever_accepted, entity_spec"
)


async def read_entry(
    org: str, namespace: str, kind: str, name: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """The stored entry of the name, any status; None when it was never registered."""
    ch = ch or _default_client()
    row: dict[str, Any] | None = await ch.query_one(
        f"SELECT {_ENTRY} FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND kind = {kind:String} AND name = {name:String} LIMIT 1",
        params={"org": org, "ns": namespace, "kind": kind, "name": name},
    )
    return row


async def read_entries(
    org: str,
    namespace: str,
    *,
    kind: str | None,
    status: str | None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The namespace's entries, by kind and then name. `kind` filters when set, and
    `status` filters every kind but relation verbs, which are read at every status: a
    namespace's pending or retired relation hides the seed relation of its name."""
    ch = ch or _default_client()
    where = "org = {org:String} AND namespace = {ns:String}"
    params: dict[str, Any] = {"org": org, "ns": namespace}
    if kind is not None:
        where += " AND kind = {kind:String}"
        params["kind"] = kind
    if status is not None:
        where += " AND (status = {status:String} OR kind = 'relation_verb')"
        params["status"] = status
    rows: list[dict[str, Any]] = await ch.query_all(
        f"SELECT {_ENTRY} FROM {TABLE} FINAL WHERE {where} ORDER BY kind, name",
        params=params,
    )
    return rows


async def read_live_code_refs(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> list[str]:
    """The code refs of the namespace's entries that are not retired, by kind and then
    name, each entry's in its order: the code its vocabulary is about. Reads only the
    refs."""
    ch = ch or _default_client()
    rows: list[dict[str, Any]] = await ch.query_all(
        f"SELECT code_refs FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND status != 'tombstoned' AND notEmpty(code_refs) ORDER BY kind, name",
        params={"org": org, "ns": namespace},
    )
    return [ref for r in rows for ref in r["code_refs"]]


async def vocabulary_namespaces(*, ch: _CHClient | None = None) -> list[tuple[str, str]]:
    """(org, namespace) of every namespace with an entry that stored code refs in some
    version: no FINAL, a superset the reconcile pass reads again per namespace."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT DISTINCT org, namespace FROM {TABLE} WHERE notEmpty(code_refs)"
    )
    return [(str(r["org"]), str(r["namespace"])) for r in rows]


async def stored_refs(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[tuple[str, str], tuple[str, tuple[str, ...]]]:
    """(kind, name) -> (status, code refs) of each entry of the namespace that stores code
    refs: what keeps a ref row counted (an accepted entry that still stores its ref)."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT kind, name, status, code_refs FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND notEmpty(code_refs)",
        params={"org": org, "ns": namespace},
    )
    return {
        (str(r["kind"]), str(r["name"])): (str(r["status"]), tuple(r["code_refs"])) for r in rows
    }


async def read_snapshot(
    org: str, namespace: str, *, chars: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """What the ontology cache holds: the accepted entries of every kind, an entity
    type's description cut to `chars` (the extraction prompt shows that much) and its
    entity spec, a relation verb's transitive flag, and every relation verb whatever its
    status, so a retired relation still renders stored links."""
    ch = ch or _default_client()
    rows: list[dict[str, Any]] = await ch.query_all(
        "SELECT kind, name, status, cardinality, "
        "if(kind = 'entity_type', leftUTF8(description, {chars:UInt32}), '') AS description, "
        f"transitive, {_RELATION}, entity_spec FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND (status = 'accepted' OR kind = 'relation_verb') "
        "ORDER BY kind, name",
        params={"org": org, "ns": namespace, "chars": chars},
    )
    return rows


async def entity_kind_namespaces(
    org: str, kind: str, *, limit: int, ch: _CHClient | None = None
) -> list[str]:
    """The namespaces of the org whose accepted entity type `kind` carries a spec, by
    name, at most `limit`."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT namespace FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND kind = 'entity_type' AND name = {kind:String} "
        "AND status = 'accepted' AND entity_spec != '' "
        "ORDER BY namespace LIMIT {limit:UInt32}",
        params={"org": org, "kind": kind, "limit": limit},
    )
    return [str(r["namespace"]) for r in rows]


# The rows agents may be told: accepted, with usage notes or code refs.
_DELIVERABLE = "status = 'accepted' AND (usage_notes != '' OR notEmpty(code_refs))"


async def any_vocabulary(org: str, namespace: str, *, ch: _CHClient | None = None) -> bool:
    """Whether the namespace may hold an entry agents are told. No FINAL, so an older
    version of an entry counts too: a yes may compile nothing, a no is always right, since
    the newest version of every entry is in some part."""
    ch = ch or _default_client()
    row = await ch.query_one(
        f"SELECT 1 AS found FROM {TABLE} "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        f"AND {_DELIVERABLE} LIMIT 1",
        params={"org": org, "ns": namespace},
    )
    return row is not None


async def read_vocabulary(
    org: str, namespace: str, *, chars: int, cap: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The entries agents may be told, by kind and then name, at most `cap` of them, each
    description cut to `chars`; `total` on every row counts them all, past the cap too."""
    ch = ch or _default_client()
    rows: list[dict[str, Any]] = await ch.query_all(
        "SELECT kind, name, status, aliases, transitive, usage_notes, code_refs, "
        "leftUTF8(description, {chars:UInt32}) AS description, count() OVER () AS total "
        f"FROM {TABLE} FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        f"AND {_DELIVERABLE} ORDER BY kind, name LIMIT {{cap:UInt32}}",
        params={"org": org, "ns": namespace, "chars": chars, "cap": cap},
    )
    return rows


async def insert_entry(row: Mapping[str, Any], *, ch: _CHClient | None = None) -> None:
    """Write one version of an entry; `row` holds exactly `ROW_COLUMNS`."""
    if set(row) != set(ROW_COLUMNS):
        raise ValueError(f"an ontology row holds {sorted(set(row) ^ set(ROW_COLUMNS))} wrongly")
    ch = ch or _default_client()
    await ch.insert(TABLE, [dict(row)])
