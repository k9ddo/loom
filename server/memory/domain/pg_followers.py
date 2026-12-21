"""The Postgres statements both deletions of memories share: an erasure's page
(`server/erasure/store/steps_pg.py`) and the purge of mined decisions
(`server/memory/store/pg_memory.py::delete_pg_memory_keys`). A follower table added here
reaches both, and both keep their evidence alike. A redaction (`pg_memory.redact`) takes
their markers' and late rows' locks too, and it and a user erasure's verifier rewrite
(`steps_pg.scrub_pg_verifier`), which rewrite rows in place, fence the deliveries of those
rows alike. Pure: statement text only."""

from __future__ import annotations

from typing import Final

# The tables whose rows leave with their memories' revisions: each has the columns a
# deletion's predicate on the revisions reads.
FOLLOWERS: Final = ("memory_journal", "memory_vector_stage", "memory_redactions")


def delete_deliveries_sql(where_r: str, bound: str, *, lease_left: str, audit_row: int) -> str:
    """The statement deleting the deliveries of the revisions whose journal rows `where_r`
    (aliased `r.`) selects, found by seq: run before the journal rows that find them go. It
    reads each delivery's lease (`lease_left`, seconds) and moves each audit row ClickHouse
    lacks (its delivery's `audit_row` bit) from the journal row to the outbox, due once the
    lease and the insert bound (`bound`) have passed: the audit trail outlives the memory.
    Each id is kept as deletion evidence and the revisions' unconfirmed markers go. Answers
    the deliveries' leases (`left_s`)."""
    # With no delivery removed, no publisher is left to wait for.
    quiet_at = (
        "coalesce((SELECT now() + make_interval(secs => max(left_s) + "
        f"{bound}) FROM held HAVING count(*) > 0), now())"
    )
    # A carried-forward revision is in the journal twice.
    return (
        "WITH gone AS (SELECT r.org, r.namespace, r.seq, r.memory_id, r.payload->'audit' AS audit "
        f"FROM loom.memory_journal r WHERE {where_r}), "
        "owed AS (SELECT DISTINCT ON (org, namespace, seq) * FROM gone), "
        "held AS (DELETE FROM loom.memory_deliveries d USING owed "
        "  WHERE (d.org, d.namespace, d.seq) = (owed.org, owed.namespace, owed.seq) "
        f"  RETURNING {lease_left} AS left_s, d.targets, owed.org, owed.namespace, "
        f"  owed.audit), {evidence_cte(quiet_at)}, {UNMARKED_CTE}, "
        "outbox AS (INSERT INTO loom.audit_outbox (org, namespace, row_hash, audit, due_at) "
        "  SELECT org, namespace, audit->>'row_hash', audit, "
        f"    now() + make_interval(secs => greatest(left_s, 0) + {bound}) "
        f"  FROM held WHERE targets & {audit_row} <> 0 ON CONFLICT DO NOTHING) "
        "SELECT coalesce((SELECT array_agg(left_s) FROM held), '{}') AS left_s"
    )


def fence_deliveries_sql(where_d: str, *, lease_left: str) -> str:
    """The statement locking the deliveries `where_d` (aliased `d.`) selects, by seq, and
    fencing each, for a writer that rewrites their rows in place: a new token, so a holder
    that claimed one before the rewrite neither renews it nor records an outcome under its
    claim's token, and the next claim reads the row as rewritten; its publish no longer
    held; its lease ended now, the lease it ends kept in `fenced_until`, unless it is
    parked. Answers each delivery's lease as it was locked (`lease_left`, seconds), which
    the writer waits out with the insert bound after its commit."""
    return (
        "WITH locked AS ("
        f"  SELECT d.org, d.namespace, d.seq, {lease_left} AS left_s "
        f"  FROM loom.memory_deliveries d WHERE {where_d} "
        "  ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d), "
        "fenced AS ("
        "  UPDATE loom.memory_deliveries d SET lease_token = d.lease_token + 1, held = false, "
        "    fenced_until = GREATEST(d.fenced_until, NULLIF(d.lease_until, 'infinity')), "
        "    lease_until = CASE WHEN d.lease_until = 'infinity' THEN d.lease_until "
        "    ELSE LEAST(d.lease_until, now()) END FROM locked "
        "  WHERE (d.org, d.namespace, d.seq) = (locked.org, locked.namespace, locked.seq)) "
        "SELECT left_s FROM locked"
    )


def delete_followers_sql(where_r: str) -> str:
    """The statement deleting the rows of `FOLLOWERS` that `where_r` (aliased `r.`)
    selects, keeping each id it removes a row of as deletion evidence: one an erasure finds
    by its redaction rows alone has no other row. How many it removed."""
    deletes = ", ".join(
        f"gone_{t} AS (DELETE FROM loom.{t} r WHERE {where_r} RETURNING org, namespace, memory_id)"
        for t in FOLLOWERS
    )
    gone = " UNION ALL ".join(f"SELECT * FROM gone_{t}" for t in FOLLOWERS)
    return f"WITH {deletes}, gone AS ({gone}), {evidence_cte()} SELECT count(*) FROM gone"


def lock_markers_sql(where_r: str) -> str:
    """The statement locking the unconfirmed markers of the revisions whose journal rows
    `where_r` (aliased `r.`) selects, after the deliveries' lock and before the journal's
    delete (`delete_followers_sql`) or a redaction's scrub (`pg_memory.redact`). A drop
    copies a marked revision that has no delivery left under a share lock on its markers
    (`pg_journal._lock_marked`). A copy that commits first is found by the delete or the
    scrub, which reads the journal after this lock. A copy that starts later waits for that
    commit and copies what it left."""
    return (
        "SELECT 1 FROM loom.memory_unconfirmed u WHERE (u.org, u.namespace, u.seq) IN ("
        f"SELECT r.org, r.namespace, r.seq FROM loom.memory_journal r WHERE {where_r}) "
        "ORDER BY u.org, u.namespace, u.id FOR UPDATE OF u"
    )


def lock_late_sql(where_r: str) -> str:
    """The statement locking the journal rows stamped delivered late that `where_r` (aliased
    `r.`) selects, after `lock_markers_sql` and before the journal's delete
    (`delete_followers_sql`) or a redaction's scrub (`pg_memory.redact`). A drop copies a
    late row, which may have no delivery or marker left, under a share lock on it
    (`pg_journal._lock_late`), so the copy either commits before the delete or the scrub
    reads the journal, which then reaches it too, or waits for that commit and copies what
    it left."""
    return (
        f"SELECT 1 FROM loom.memory_journal r WHERE r.delivered_at IS NOT NULL AND ({where_r}) "
        "ORDER BY r.org, r.namespace, r.seq, r.committed_at FOR UPDATE OF r"
    )


# The content keys of the deleted memories ($2 namespaces, $3 ids) that no head or revision
# holds any more, a shared head included: a pair's rows of another identity, which a user's
# page leaves, keep theirs, and a live shared head keeps the key its row may be sealed
# under. `NOT EXISTS` is safe for both callers because each keeps every write of its pairs
# out until its commit: the erasure page by its exclusive refusal locks, the decision purge
# by the rule-256 fence and its `FOR UPDATE` head locks.
DELETE_CONTENT_KEYS_SQL: Final = (
    "DELETE FROM loom.content_keys k USING unnest($2::text[], $3::uuid[]) AS p(namespace, id) "
    "WHERE k.org = $1 AND k.namespace = p.namespace AND k.key_id = p.id "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_current c WHERE c.org = $1 "
    "AND c.memory_id = p.id AND c.namespace = p.namespace) "
    "AND NOT EXISTS (SELECT 1 FROM loom.memory_journal r WHERE r.org = $1 "
    "AND r.memory_id = p.id AND r.namespace = p.namespace) "
    "AND NOT EXISTS (SELECT 1 FROM loom.shared_current s WHERE s.org = $1 "
    "AND s.memory_id = p.id AND s.namespace = p.namespace)"
)


# The CTE deleting the unconfirmed markers of the revisions `gone` removed
# (`server.core.unconfirmed`): a marker names its revision's row, which is gone.
UNMARKED_CTE: Final = (
    "unmarked AS (DELETE FROM loom.memory_unconfirmed u USING gone "
    "  WHERE (u.org, u.namespace, u.seq) = (gone.org, gone.namespace, gone.seq))"
)


def evidence_cte(quiet_at: str = "now()") -> str:
    """The CTE keeping each id `gone` removed as deletion evidence, with `quiet_at`: when
    no publisher of what it removed can still land a row. Each column keeps the later of
    what is stored and what this statement stamps, so the heads' statement never moves
    the revisions' back, and an id erased again later restarts its evidence."""
    return (
        "evidence AS (INSERT INTO loom.erased_memories AS e (org, namespace, memory_id, "
        f"quiet_at) SELECT DISTINCT org, namespace, memory_id, {quiet_at} FROM gone "
        "ON CONFLICT (org, namespace, memory_id) DO UPDATE SET "
        "erased_at = GREATEST(e.erased_at, EXCLUDED.erased_at), "
        "quiet_at = GREATEST(e.quiet_at, EXCLUDED.quiet_at) "
        "WHERE e.erased_at < EXCLUDED.erased_at OR e.quiet_at < EXCLUDED.quiet_at)"
    )
