"""The statements a speaker preview reads meetings and chats by: which namespaces and
documents may hold one person's turns (by the speaker keys of their turn maps), what
cannot be checked, the labels people appear under, and the titles that name them
(docs/architecture/speaker-erasure.md, Statements).

Every bound key is a speaker key (`discussion.speaker_key`); a key's kind is read with
`startsWith`, never from its shape. Only `discussion_namespaces` runs without a namespace
list, so it alone carries `not_reserved_sql`: the caller has cleared every other list of
reserved names. `FINAL` only where a read needs a document's head; the turn-map reads that
fold versions themselves (DISTINCT, GROUP BY) go without it.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from server.core.naming import not_reserved_sql
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.knowledge.domain.discussion import DISCUSSION_DOC_SQL, SLACK_ITEM_TYPES, speaker_key

_DISCUSSION = DISCUSSION_DOC_SQL
_NOT_RESERVED = not_reserved_sql("namespace")
# not a setting: 500 namespaces x 200 sources, the most S3m answers
_COUNT_ROWS = 100_000


# S0: namespaces with a turn map, or with a discussion document live, deleted or not yet
# mapped. No FINAL on documents: any stored version names its namespace.
def discussion_namespaces_sql(view: str = "") -> str:
    """S0, with `view` (a WHERE fragment over `namespace` starting with AND) appended."""
    return f"""SELECT namespace FROM (
    SELECT namespace FROM loom.discussion_turns
    WHERE org = {{org:String}} AND {_NOT_RESERVED} GROUP BY namespace
    UNION DISTINCT
    SELECT namespace FROM loom.documents
    WHERE org = {{org:String}} AND {_NOT_RESERVED} AND {_DISCUSSION} GROUP BY namespace
)
WHERE 1{view}
ORDER BY namespace LIMIT {{limit:UInt32}}"""


# S1 / S1d: heads, live or deleted, whose map at the head's revision names a person key.
# No FINAL on the maps (DISTINCT folds versions); the head join keeps a match at an older
# revision out of the cap.
_CANDIDATE_JOIN = f"""FROM (
    SELECT DISTINCT source_uri, revision FROM loom.discussion_turns
    WHERE org = {{org:String}} AND namespace = {{ns:String}}
      AND hasAny(speaker_keys, {{keys:Array(String)}})
) AS t
INNER JOIN (
    SELECT source_uri, revision FROM loom.documents FINAL
    WHERE org = {{org:String}} AND namespace = {{ns:String}}
      AND superseded_at IS {{head}} AND {_DISCUSSION}
) AS d ON d.source_uri = t.source_uri AND d.revision = t.revision"""
_CANDIDATES = f"""SELECT t.source_uri AS source_uri, t.revision AS revision
{_CANDIDATE_JOIN}
ORDER BY t.source_uri LIMIT {{limit:UInt32}}"""
CANDIDATE_URIS = _CANDIDATES.replace("{head}", "NULL")
DELETED_CANDIDATE_URIS = _CANDIDATES.replace("{head}", "NOT NULL")
# S1c / S1dc: how many heads S1 or S1d answers with no LIMIT, read only when its capped
# list is full, so the heads past the cap are counted, not guessed.
_CANDIDATE_COUNT = f"SELECT count() AS n\n{_CANDIDATE_JOIN}"
CANDIDATE_COUNT = _CANDIDATE_COUNT.replace("{head}", "NULL")
DELETED_CANDIDATE_COUNT = _CANDIDATE_COUNT.replace("{head}", "NOT NULL")

# S1m: the namespaces whose maps hold a person key, any revision.
NAMESPACES_MATCHING = """SELECT namespace FROM loom.discussion_turns
WHERE org = {org:String} AND namespace IN {nss:Array(String)}
  AND hasAny(speaker_keys, {keys:Array(String)})
GROUP BY namespace ORDER BY namespace LIMIT {limit:UInt32}"""

# S2: discussion heads, live or deleted, with no map at their revision or one with no
# speaker key. FINAL on the maps: a map rewritten at one revision reads as its last.
PENDING_URIS = f"""SELECT d.source_uri AS source_uri, d.revision AS revision, d.deleted AS deleted
FROM (
    SELECT source_uri, revision, superseded_at IS NOT NULL AS deleted FROM loom.documents FINAL
    WHERE org = {{org:String}} AND namespace = {{ns:String}} AND {_DISCUSSION}
) AS d
LEFT ANTI JOIN (
    SELECT source_uri, revision FROM loom.discussion_turns FINAL
    WHERE org = {{org:String}} AND namespace = {{ns:String}} AND notEmpty(speaker_keys)
) AS m ON m.source_uri = d.source_uri AND m.revision = d.revision
ORDER BY d.source_uri LIMIT {{limit:UInt32}}"""

# S3m: per namespace and source tag, the head counts a preview cannot check by email or
# Slack id. The right side carries its join key and UInt8 flags only, and an unmatched
# row reads every flag 0 (`join_use_nulls = 0`), so `NOT m.mapped` is "no map at the
# head's revision".
UNCHECKED_COUNTS = f"""SELECT d.namespace AS namespace,
       arrayFirst(t -> startsWith(t, 'source:'), d.tags) AS source_tag,
       countIf(NOT m.mapped) AS no_map,
       countIf(m.mapped AND m.no_turns) AS no_turns,
       countIf(d.deleted) AS deleted,
       countIf(m.mapped AND m.timed_meeting AND m.no_parts) AS no_participants,
       countIf(m.mapped AND m.timed_meeting AND NOT m.no_parts AND m.no_emails) AS no_emails,
       countIf(m.mapped AND m.marker) AS names_only,
       countIf(m.mapped AND m.chat) AS chat
FROM (
    SELECT namespace, source_uri, revision, tags, superseded_at IS NOT NULL AS deleted
    FROM loom.documents FINAL
    WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}} AND {_DISCUSSION}
) AS d
LEFT JOIN (
    SELECT namespace, source_uri, revision, toUInt8(1) AS mapped,
           empty(speaker_keys) AS no_turns,
           kind = 'meeting' AND time_precision != 'marker' AS timed_meeting,
           participants = '[]' AS no_parts,
           empty(participant_emails) AS no_emails,
           time_precision = 'marker' AS marker,
           kind = 'chat' AS chat
    FROM loom.discussion_turns FINAL
    WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
) AS m ON m.namespace = d.namespace AND m.source_uri = d.source_uri AND m.revision = d.revision
GROUP BY namespace, source_tag ORDER BY namespace, source_tag LIMIT {_COUNT_ROWS}
SETTINGS join_use_nulls = 0"""

# S4t: the `per_source` most common `name:` keys of each listed source's live heads, the
# suggestions' candidates. It reads `speaker_keys` and the heads' tags only: S4 counts
# and samples the few candidates kept.
TOP_LABELS = """SELECT d.source_tag AS source_tag, label, uniqExact(t.source_uri) AS items
FROM (
    SELECT source_uri,
           groupUniqArrayArray(arrayFilter(k -> startsWith(k, 'name:'), speaker_keys)) AS keys
    FROM loom.discussion_turns
    WHERE org = {org:String} AND namespace = {ns:String}
    GROUP BY source_uri
) AS t
ARRAY JOIN t.keys AS label
INNER JOIN (
    SELECT source_uri, arrayFirst(x -> startsWith(x, 'source:'), tags) AS source_tag
    FROM loom.documents FINAL
    WHERE org = {org:String} AND namespace = {ns:String} AND superseded_at IS NULL
      AND has({tags:Array(String)}, source_tag)
) AS d ON d.source_uri = t.source_uri
GROUP BY source_tag, label
ORDER BY items DESC, label LIMIT {per_source:UInt32} BY source_tag"""

# S4: the item count of each label (a `name:` key) per source, and a sample document. A
# participant's name is a `name:` key too, so the sample is a document where the label
# speaks when one does: `spoken` holds the bound labels a map's turns speak under, its
# distinct turn labels lower-cased and trimmed, which matches the Python normalization
# for most names; a miss only costs the sample. Of several such documents it is the last
# by address, and rows that tie on count and label come in source order, so the same rows
# give the same sample whatever order they are read in. Only bound labels are kept, so
# memory grows with the candidates, not with every label of the maps read. At most one
# row a label and source.
LABEL_COUNTS = """SELECT arrayFirst(x -> startsWith(x, 'source:'), d.tags) AS source_tag, label,
       uniqExact(t.source_uri) AS items,
       argMax(t.source_uri, (has(t.spoken, label), t.source_uri)) AS sample_uri
FROM (
    SELECT source_uri,
           groupUniqArrayArray(arrayFilter(k -> has({labels:Array(String)}, k), speaker_keys))
               AS keys,
           groupUniqArrayArray(arrayFilter(k -> has({labels:Array(String)}, k), arrayMap(
               s -> concat('name:', lowerUTF8(trimBoth(replaceRegexpAll(s, '[[:space:]]+', ' ')))),
               arrayDistinct(turn_speaker)))) AS spoken
    FROM loom.discussion_turns
    WHERE org = {org:String} AND namespace = {ns:String}
      AND hasAny(speaker_keys, {labels:Array(String)})
    GROUP BY source_uri
) AS t
ARRAY JOIN t.keys AS label
INNER JOIN (
    SELECT source_uri, tags FROM loom.documents FINAL
    WHERE org = {org:String} AND namespace = {ns:String} AND superseded_at IS NULL
) AS d ON d.source_uri = t.source_uri
GROUP BY source_tag, label
ORDER BY items DESC, label, source_tag LIMIT {per_source:UInt32} BY source_tag"""

# S5 / S5m: live discussion heads whose title or meeting topic holds a needle's words as
# consecutive words (`title_pattern`), so the LIMIT counts titles that name the person
# and never the ones that only hold a needle inside a longer word. The needles are
# `normalize_name` words (NFKC, casefolded) and `(?i)` folds case one letter at a time, so
# the text is read in NFKC with ß and ẞ as "ss", as casefold spells them. `toValidUTF8`
# first: NFKC refuses invalid UTF-8.
_TITLE_TEXT = (
    "replaceAll(replaceAll(normalizeUTF8NFKC(toValidUTF8(concat(d.title, ' ', m.topic))), "
    "'ß', 'ss'), 'ẞ', 'ss')"
)
TITLES_NAMING = f"""SELECT d.source_uri AS source_uri, d.title AS title, m.topic AS topic,
       d.tags AS tags, d.metadata AS metadata
FROM (
    SELECT source_uri, title, tags, metadata, revision FROM loom.documents FINAL
    WHERE org = {{org:String}} AND namespace = {{ns:String}}
      AND superseded_at IS NULL AND {_DISCUSSION}
) AS d
LEFT JOIN (
    SELECT source_uri, revision, topic FROM loom.discussion_turns FINAL
    WHERE org = {{org:String}} AND namespace = {{ns:String}}
) AS m ON m.source_uri = d.source_uri AND m.revision = d.revision
WHERE match({_TITLE_TEXT}, {{pattern:String}})
ORDER BY d.source_uri LIMIT {{limit:UInt32}}"""
TITLES_NAMING_ORG = f"""SELECT d.namespace AS namespace, d.source_uri AS source_uri,
       d.title AS title, m.topic AS topic, d.tags AS tags, d.metadata AS metadata
FROM (
    SELECT namespace, source_uri, title, tags, metadata, revision FROM loom.documents FINAL
    WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
      AND superseded_at IS NULL AND {_DISCUSSION}
) AS d
LEFT JOIN (
    SELECT namespace, source_uri, revision, topic FROM loom.discussion_turns FINAL
    WHERE org = {{org:String}} AND namespace IN {{nss:Array(String)}}
) AS m ON m.namespace = d.namespace AND m.source_uri = d.source_uri AND m.revision = d.revision
WHERE match({_TITLE_TEXT}, {{pattern:String}})
ORDER BY d.namespace, d.source_uri LIMIT {{limit_by:UInt32}} BY d.namespace"""

# S7: the speaker keys of the map at each owed head's revision, the latest version of
# that revision as FINAL would read it; no other array column is read. At most one row a
# bound pair, so `limit` is the number of pairs.
OWED_MAP_KEYS = """SELECT source_uri, revision, argMax(speaker_keys, version) AS keys
FROM loom.discussion_turns
WHERE org = {org:String} AND namespace = {ns:String}
  AND (source_uri, revision) IN {pairs:Array(Tuple(String, UInt64))}
GROUP BY source_uri, revision
ORDER BY source_uri LIMIT {limit:UInt32}"""

# S8: the member ids the chat maps store beside one of the person's emails on one
# participant: what a preview's resolution takes as found by email. Per chat map it reads
# the latest revision naming one of the emails (`speaker_keys` and its bloom index pick
# them, the participants column unread), then that revision's participants by the primary
# key, and expands only the participants holding one of the emails: a channel day the sync
# rewrote many times is parsed once. DISTINCT folds unmerged versions, so no FINAL. Each
# namespace answers at most `limit_by` rows, so a busy namespace never takes another's
# share.
STORED_IDS = """SELECT DISTINCT namespace, id, email FROM (
    SELECT namespace,
           JSONExtractString(p, 'store_id') AS id,
           lower(JSONExtractString(p, 'email')) AS email
    FROM loom.discussion_turns
    ARRAY JOIN arrayFilter(
        x -> has({emails:Array(String)}, lower(JSONExtractString(x, 'email'))),
        JSONExtractArrayRaw(participants)) AS p
    WHERE org = {org:String} AND namespace IN {nss:Array(String)}
      AND item_type IN {chat_items:Array(String)}
      AND (namespace, source_uri, revision) IN (
          SELECT namespace, source_uri, max(revision) FROM loom.discussion_turns
          WHERE org = {org:String} AND namespace IN {nss:Array(String)}
            AND item_type IN {chat_items:Array(String)}
            AND hasAny(speaker_keys, {keys:Array(String)})
          GROUP BY namespace, source_uri)
)
WHERE id != ''
ORDER BY namespace, id, email LIMIT {limit_by:UInt32} BY namespace"""

# Not a word character, as `person_hash.text_names_person` splits words (`\w`: letters,
# digits and `_`), in re2's syntax.
_NOT_WORD = r"[^\pL\pN_]"


@dataclass(frozen=True, slots=True)
class Pending:
    source_uri: str
    revision: int
    deleted: bool


@dataclass(frozen=True, slots=True)
class LabelCount:
    source_tag: str
    label: str  # a `name:` key
    items: int
    sample_uri: str


@dataclass(frozen=True, slots=True)
class StoredId:
    """A chat member id a chat map stores beside one of the person's emails."""

    namespace: str
    id: str
    email: str  # lower-cased


@dataclass(frozen=True, slots=True)
class TitleHit:
    source_uri: str
    title: str
    topic: str
    tags: tuple[str, ...]
    metadata: str


def _client(ch: _CHClient | None) -> _CHClient:
    return ch or _default_client()


async def discussion_namespaces(
    org: str,
    *,
    limit: int,
    where: str = "",
    params: Mapping[str, Any] | None = None,
    ch: _CHClient | None = None,
) -> list[str]:
    """S0: the org's namespaces with a turn map or a discussion document, by name, never a
    mirror's or a code store's; `where` and `params`, a caller's org-wide view
    (`auth_context.every_namespace_scope`), keep only the namespaces it reads."""
    sql = discussion_namespaces_sql(where)
    rows = await _client(ch).query_all(sql, {**(params or {}), "org": org, "limit": limit})
    return [str(r["namespace"]) for r in rows]


async def _candidates(
    sql: str, org: str, ns: str, keys: Sequence[str], limit: int, ch: _CHClient | None
) -> list[tuple[str, int]]:
    if not keys:
        return []
    params = {"org": org, "ns": ns, "keys": list(keys), "limit": limit}
    rows = await _client(ch).query_all(sql, params)
    return [(str(r["source_uri"]), int(r["revision"])) for r in rows]


async def candidate_count(
    org: str, ns: str, keys: Sequence[str], *, deleted: bool, ch: _CHClient | None = None
) -> int:
    """S1c (S1dc with `deleted`): how many heads S1 (S1d) answers with no LIMIT."""
    if not keys:
        return 0
    sql = DELETED_CANDIDATE_COUNT if deleted else CANDIDATE_COUNT
    rows = await _client(ch).query_all(sql, {"org": org, "ns": ns, "keys": list(keys)})
    return int(rows[0]["n"]) if rows else 0


async def candidate_uris(
    org: str, ns: str, keys: Sequence[str], *, limit: int, ch: _CHClient | None = None
) -> list[tuple[str, int]]:
    """S1: (source_uri, revision) of the live heads whose map names one of `keys`."""
    return await _candidates(CANDIDATE_URIS, org, ns, keys, limit, ch)


async def deleted_candidate_uris(
    org: str, ns: str, keys: Sequence[str], *, limit: int, ch: _CHClient | None = None
) -> list[tuple[str, int]]:
    """S1d: S1 for tombstone heads, which carry the deleted version's revision."""
    return await _candidates(DELETED_CANDIDATE_URIS, org, ns, keys, limit, ch)


async def namespaces_matching(
    org: str,
    namespaces: Sequence[str],
    keys: Sequence[str],
    *,
    limit: int,
    ch: _CHClient | None = None,
) -> set[str]:
    """S1m: the namespaces among `namespaces` whose maps name one of `keys`."""
    if not namespaces or not keys:
        return set()
    params = {"org": org, "nss": list(namespaces), "keys": list(keys), "limit": limit}
    rows = await _client(ch).query_all(NAMESPACES_MATCHING, params)
    return {str(r["namespace"]) for r in rows}


async def pending_uris(
    org: str, ns: str, *, limit: int, ch: _CHClient | None = None
) -> list[Pending]:
    """S2: discussion heads with no map at their revision, or one with no speaker key."""
    rows = await _client(ch).query_all(PENDING_URIS, {"org": org, "ns": ns, "limit": limit})
    return [Pending(str(r["source_uri"]), int(r["revision"]), bool(r["deleted"])) for r in rows]


async def unchecked_counts(
    org: str, namespaces: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, dict[str, dict[str, int]]]:
    """S3m: namespace -> source tag -> its counts, one statement for every namespace."""
    if not namespaces:
        return {}
    rows = await _client(ch).query_all(UNCHECKED_COUNTS, {"org": org, "nss": list(namespaces)})
    out: dict[str, dict[str, dict[str, int]]] = {}
    for r in rows:
        counts = {k: int(v) for k, v in r.items() if k not in ("namespace", "source_tag")}
        out.setdefault(str(r["namespace"]), {})[str(r["source_tag"])] = counts
    return out


async def top_labels(
    org: str,
    ns: str,
    *,
    source_tags: Sequence[str],
    per_source: int,
    ch: _CHClient | None = None,
) -> set[str]:
    """S4t: the `per_source` most common `name:` keys of each of `source_tags`."""
    if not source_tags:
        return set()
    params = {"org": org, "ns": ns, "tags": list(source_tags), "per_source": per_source}
    return {str(r["label"]) for r in await _client(ch).query_all(TOP_LABELS, params)}


async def label_counts(
    org: str, ns: str, labels: Sequence[str], *, ch: _CHClient | None = None
) -> list[LabelCount]:
    """S4: per source tag, the item count of each of `labels` (`name:` keys) and a
    document where it speaks."""
    if not labels:
        return []
    params = {"org": org, "ns": ns, "labels": list(labels), "per_source": len(labels)}
    rows = await _client(ch).query_all(LABEL_COUNTS, params)
    return [
        LabelCount(str(r["source_tag"]), str(r["label"]), int(r["items"]), str(r["sample_uri"]))
        for r in rows
    ]


def _hit(r: dict[str, Any]) -> TitleHit:
    return TitleHit(
        str(r["source_uri"]),
        str(r.get("title") or ""),
        str(r.get("topic") or ""),
        tuple(str(t) for t in r.get("tags") or ()),
        str(r.get("metadata") or "{}"),
    )


def title_pattern(needles: Collection[tuple[str, ...]]) -> str:
    """One re2 pattern that holds when a text has a needle's words as consecutive words,
    case ignored: what `text_names_person` then finds, never a needle inside a longer
    word ("ana" in "Management")."""
    runs = sorted({f"{_NOT_WORD}+".join(map(re.escape, words)) for words in needles})
    return f"(?i)(?:^|{_NOT_WORD})(?:{'|'.join(runs)})(?:{_NOT_WORD}|$)"


async def titles_naming(
    org: str,
    ns: str,
    needles: Collection[tuple[str, ...]],
    *,
    limit: int,
    ch: _CHClient | None = None,
) -> list[TitleHit]:
    """S5: live discussion heads whose title or topic names one of `needles` (token
    sequences)."""
    if not needles:
        return []
    params = {"org": org, "ns": ns, "pattern": title_pattern(needles), "limit": limit}
    return [_hit(r) for r in await _client(ch).query_all(TITLES_NAMING, params)]


async def titles_naming_org(
    org: str,
    namespaces: Sequence[str],
    needles: Collection[tuple[str, ...]],
    *,
    limit_by: int,
    ch: _CHClient | None = None,
) -> dict[str, list[TitleHit]]:
    """S5m: S5 over every namespace of `namespaces`, at most `limit_by` a namespace."""
    if not needles or not namespaces:
        return {}
    pattern = title_pattern(needles)
    params = {"org": org, "nss": list(namespaces), "pattern": pattern, "limit_by": limit_by}
    out: dict[str, list[TitleHit]] = {}
    for r in await _client(ch).query_all(TITLES_NAMING_ORG, params):
        out.setdefault(str(r["namespace"]), []).append(_hit(r))
    return out


async def stored_ids(
    org: str,
    namespaces: Sequence[str],
    emails: Sequence[str],
    *,
    limit_by: int,
    ch: _CHClient | None = None,
) -> list[StoredId]:
    """S8: the member ids the chat maps of `namespaces` store beside one of `emails`
    (lower-cased) on one participant, each map at its latest revision naming one, at most
    `limit_by` a namespace."""
    if not namespaces or not emails:
        return []
    params = {
        "org": org,
        "nss": list(namespaces),
        "chat_items": sorted(SLACK_ITEM_TYPES),
        "keys": [speaker_key("email", e) for e in emails],
        "emails": list(emails),
        "limit_by": limit_by,
    }
    rows = await _client(ch).query_all(STORED_IDS, params)
    return [StoredId(str(r["namespace"]), str(r["id"]), str(r["email"])) for r in rows]


# S6: heads, live or deleted, whose map at the head's revision names one of a person's
# hashed keys (`person_hash`), an upstream id's included: what a speaker saga finds beyond
# the preview's selection.
# The kind is inside the hashed string, so a name key never matches an email hash. Under
# the Postgres authority a head ClickHouse is still owed matches no `d` row: the caller adds
# it from `owed_heads`. (revision, version): a map rewritten at the same revision leaves two
# unmerged rows of one revision until the merge; the later version is the map, as FINAL
# would read it. Read by address after `after`, a page at a time; a `kind` other than ''
# keeps the heads whose map at that revision is of that kind.
MATCHING_BY_HASH = """SELECT t.source_uri AS source_uri, t.revision AS revision,
       arrayExists((k, h) -> startsWith(k, 'email:') AND has({emails:Array(String)}, h),
                   t.keys, t.hashes) AS by_email,
       arrayExists((k, h) -> startsWith(k, 'slack_id:') AND has({slack:Array(String)}, h),
                   t.keys, t.hashes) AS by_slack,
       arrayExists((k, h) -> startsWith(k, 'uid:') AND has({uids:Array(String)}, h),
                   t.keys, t.hashes) AS by_uid,
       arrayExists((k, h) -> startsWith(k, 'name:') AND has({names:Array(String)}, h),
                   t.keys, t.hashes) AS by_name
FROM (
    SELECT source_uri, head_revision AS revision, keys,
           arrayMap(k -> lower(hex(SHA256(concat({p:String}, k)))), keys) AS hashes
    FROM (
        SELECT source_uri, max(revision) AS head_revision,
               argMax(speaker_keys, (revision, version)) AS keys,
               argMax(kind, (revision, version)) AS map_kind
        FROM loom.discussion_turns
        WHERE org = {org:String} AND namespace = {ns:String} AND source_uri > {after:String}
        GROUP BY source_uri
    )
    WHERE {kind:String} = '' OR map_kind = {kind:String}
) AS t
INNER JOIN (
    SELECT source_uri, revision FROM loom.documents FINAL
    WHERE org = {org:String} AND namespace = {ns:String} AND source_uri > {after:String}
      AND (superseded_at IS NOT NULL) = {deleted:Bool}
) AS d ON d.source_uri = t.source_uri AND d.revision = t.revision
WHERE if({name_only:Bool}, by_name AND NOT by_email AND NOT by_slack AND NOT by_uid,
         by_email OR by_slack OR by_uid)
ORDER BY t.source_uri LIMIT {limit:UInt32}"""


async def matching_by_hash(
    org: str,
    ns: str,
    *,
    prefix: str,
    emails: Collection[str],
    slack_ids: Collection[str],
    names: Collection[str],
    name_only: bool,
    deleted: bool,
    limit: int,
    after: str = "",
    kind: str = "",
    uids: Collection[str] = (),
    ch: _CHClient | None = None,
) -> list[tuple[str, int]]:
    """S6: (source_uri, revision) of the heads whose map names the person by email, Slack
    id or upstream id, or (`name_only`) by a name alone, by address after `after`; with
    `kind`, only maps of that kind. `prefix` is `person_hash.key_prefix`."""
    if not (emails or slack_ids or names or uids):
        return []
    params = {
        "org": org,
        "ns": ns,
        "p": prefix,
        "emails": sorted(emails),
        "slack": sorted(slack_ids),
        "names": sorted(names),
        "uids": sorted(uids),
        "name_only": name_only,
        "deleted": deleted,
        "limit": limit,
        "after": after,
        "kind": kind,
    }
    rows = await _client(ch).query_all(MATCHING_BY_HASH, params)
    return [(str(r["source_uri"]), int(r["revision"])) for r in rows]


# S9: the text an address still holds below its head: each `loom.documents` row of a
# revision below `revs` (no FINAL: an unmerged older row is a copy until the merge) and
# each chunk of a version below `vers`, the head's `loom.documents` version. An address
# with no head floors at the top, so every row of it counts. At most `per` rows an
# address, each cut at `cap` characters: `cut` says the text went on.
RETAINED_TEXT = """SELECT source_uri, substringUTF8(text, 1, {cap:UInt32}) AS kept,
       lengthUTF8(text) > {cap:UInt32} AS cut
FROM (
    SELECT source_uri, content AS text FROM loom.documents
    WHERE org = {org:String} AND namespace = {ns:String} AND source_uri IN {uris:Array(String)}
      AND revision < transform(source_uri, {uris:Array(String)}, {revs:Array(UInt64)},
                               toUInt64(0))
    UNION ALL
    SELECT source_uri, content AS text FROM loom.chunks
    WHERE org = {org:String} AND namespace = {ns:String} AND source_uri IN {uris:Array(String)}
      AND doc_version < transform(source_uri, {uris:Array(String)}, {vers:Array(UInt64)},
                                  toUInt64(0))
)
LIMIT {per:UInt32} BY source_uri"""
_TOP = 2**64 - 1


async def retained_text(
    org: str,
    ns: str,
    floors: Mapping[str, tuple[int, int] | None],
    *,
    per: int,
    cap: int,
    ch: _CHClient | None = None,
) -> dict[str, tuple[list[str], bool]]:
    """S9: address -> (the texts its rows below the head hold, whether the read stopped
    short: `per` rows read or a text cut at `cap`), for each address of `floors` (address
    -> the head's (revision, version), None for an address with no head). An address no
    row holds is absent."""
    if not floors:
        return {}
    uris = sorted(floors)
    params = {
        "org": org,
        "ns": ns,
        "uris": uris,
        "revs": [(floors[u] or (_TOP, _TOP))[0] for u in uris],
        "vers": [(floors[u] or (_TOP, _TOP))[1] for u in uris],
        "per": per,
        "cap": cap,
    }
    texts: dict[str, list[str]] = {}
    cut: set[str] = set()
    for r in await _client(ch).query_all(RETAINED_TEXT, params):
        uri = str(r["source_uri"])
        texts.setdefault(uri, []).append(str(r["kept"]))
        if r["cut"]:
            cut.add(uri)
    return {u: (t, u in cut or len(t) >= per) for u, t in texts.items()}


# S6v: live heads whose meeting map names none of a person's hashed email and name keys
# while a version below the head still does: what an attribution opt-out purges once the
# person left the head, by its rewrite, by a meeting write that read the list, or by a
# publication ClickHouse holds since. Each revision's map is its latest version, as FINAL
# would read it; the head is the revision the versions below are purged under. Read by
# address after `after`, a page at a time.
VERSIONS_NAMING = """SELECT v.source_uri AS source_uri, v.head AS revision
FROM (
    SELECT source_uri, max(revision) AS head, argMax(named, revision) AS head_named,
           max(named) AS any_named
    FROM (
        SELECT source_uri, revision,
               argMax(kind, version) = 'meeting' AND arrayExists(
                   k -> (startsWith(k, 'email:') AND has({emails:Array(String)},
                                                         lower(hex(SHA256(concat({p:String}, k))))))
                     OR (startsWith(k, 'name:') AND has({names:Array(String)},
                                                        lower(hex(SHA256(concat({p:String}, k)))))),
                   argMax(speaker_keys, version)) AS named
        FROM loom.discussion_turns
        WHERE org = {org:String} AND namespace = {ns:String} AND source_uri > {after:String}
        GROUP BY source_uri, revision
    )
    GROUP BY source_uri
    HAVING any_named AND NOT head_named
) AS v
INNER JOIN (
    SELECT source_uri, revision FROM loom.documents FINAL
    WHERE org = {org:String} AND namespace = {ns:String} AND source_uri > {after:String}
      AND superseded_at IS NULL
) AS d ON d.source_uri = v.source_uri AND d.revision = v.head
ORDER BY v.source_uri LIMIT {limit:UInt32}"""


async def versions_naming(
    org: str,
    ns: str,
    *,
    prefix: str,
    emails: Collection[str],
    names: Collection[str],
    limit: int,
    after: str = "",
    ch: _CHClient | None = None,
) -> list[tuple[str, int]]:
    """S6v: (source_uri, head revision) of the live heads whose meeting map names the
    person in a version below the head and not at it, by address after `after`. `prefix`
    is `person_hash.key_prefix`."""
    if not (emails or names):
        return []
    params = {
        "org": org,
        "ns": ns,
        "p": prefix,
        "emails": sorted(emails),
        "names": sorted(names),
        "limit": limit,
        "after": after,
    }
    rows = await _client(ch).query_all(VERSIONS_NAMING, params)
    return [(str(r["source_uri"]), int(r["revision"])) for r in rows]


async def owed_map_keys(
    org: str, ns: str, pairs: Sequence[tuple[str, int]], *, ch: _CHClient | None = None
) -> dict[tuple[str, int], tuple[str, ...]]:
    """S7: (source_uri, revision) -> the speaker keys of the map at that revision, for the
    pairs that have a map."""
    if not pairs:
        return {}
    bound = sorted({(u, int(r)) for u, r in pairs})
    params = {"org": org, "ns": ns, "pairs": bound, "limit": len(bound)}
    rows = await query_all_sliced(_client(ch), OWED_MAP_KEYS, params, "pairs")
    return {
        (str(r["source_uri"]), int(r["revision"])): tuple(str(k) for k in r["keys"]) for r in rows
    }


__all__ = [
    "CANDIDATE_COUNT",
    "CANDIDATE_URIS",
    "DELETED_CANDIDATE_COUNT",
    "DELETED_CANDIDATE_URIS",
    "LABEL_COUNTS",
    "MATCHING_BY_HASH",
    "NAMESPACES_MATCHING",
    "OWED_MAP_KEYS",
    "PENDING_URIS",
    "RETAINED_TEXT",
    "STORED_IDS",
    "TITLES_NAMING",
    "TITLES_NAMING_ORG",
    "TOP_LABELS",
    "UNCHECKED_COUNTS",
    "VERSIONS_NAMING",
    "LabelCount",
    "Pending",
    "StoredId",
    "TitleHit",
    "candidate_count",
    "candidate_uris",
    "deleted_candidate_uris",
    "discussion_namespaces",
    "discussion_namespaces_sql",
    "label_counts",
    "matching_by_hash",
    "namespaces_matching",
    "owed_map_keys",
    "pending_uris",
    "retained_text",
    "stored_ids",
    "title_pattern",
    "titles_naming",
    "titles_naming_org",
    "top_labels",
    "unchecked_counts",
    "versions_naming",
]
