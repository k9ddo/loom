# Upgrades

An upgrade replaces the image (and the document extractor's, which holds no state) and
applies the migrations the new build carries. No other state moves: everything durable
is in ClickHouse (and in the document bucket, for originals written with
`LOOM_DOCUMENT_OBJECT_STORE=s3`), and the code mirrors are mounted unchanged. This page
is the operator side. How a client sees unknown and removed fields is in the [HTTP API
reference](../reference/http-api.md#unknown-and-removed-fields). Which releases get fixes, and which
SDK works with which server: [supported versions](./supported-versions.md).

## How migrations run

The journal, numbering, runner directives and the rules for writing a migration are in
[migrations](../development/migrations.md). What an operator needs:

- **At boot.** The server applies pending files before it reports ready or starts workers
  (`LOOM_BOOT_MIGRATE=true`, the default). Every process, in any container, takes the
  `KeeperMap` lock in `loom._migration_lock`, so each file applies once. A server without a
  Keeper is refused. Under the Postgres authority, the boot and `loom migrate` apply
  Postgres's files after ClickHouse's preflight and before its files, on every run that
  applies files (not `--status` or `--dry-run`), whether ClickHouse has files pending or
  not: the provider configuration lock below is a row of its `loom.leases` table. Before
  those files, they refuse a `LOOM_PG_DSN` that names another database than the deployment
  ClickHouse records; a fresh install records none.
- **Provider rebuilds.** No file applies while a model change is pending. A boot or
  `loom migrate` with files pending takes the provider configuration lock (one Keeper key,
  or a `loom.leases` row under the Postgres authority) and refuses while a change is
  pending, a failed one included, naming the build to settle it on. A boot refuses a
  pending change before it enrolls, so it leaves no participant behind; otherwise it
  enrolls as a provider participant and holds the lock for the check only. The files then
  apply under the migration lock alone, and a reconfiguration started meanwhile waits
  until the booting process acknowledges it. `loom migrate` is not a participant: it holds
  the lock until its files end, so no change starts or advances beside them. Ctrl-C waits
  for the files to end, and further interrupts are ignored until they do, a lost lock
  included.
- **A failed model change** counts as pending until it is retried to the end or
  discarded, so settle it on the running build before upgrading. One that stopped
  before publication (Admin › Models shows the step: drain, snapshot, rebuild or
  verify) can instead go with the upgrade: `loom migrate --discard-failed-model-change`
  applies every pending file and then discards it under the same lock, so no retry
  runs between the two. It goes without `--status`, `--dry-run`, `--target` and
  `--migrations-dir`, and runs the CLI write gate before it takes the lock: with
  `LOOM_CELL` set, it refuses stores another cell holds. One that stopped at publish or later
  is retried to the end first.
- **A container killed while it migrates or reconfigures** blocks the others only for a
  while. The migration lock is taken over once its holder stops renewing it (`ttl_s`).
  The provider lock (TTL 60 s, renewed every 10 s) is taken over once it expired and its
  holder's participant row expired too: no heartbeat for 60 s (one every 10 s) and no
  query tagged with its id in `system.processes` on any node. A boot or `loom migrate`
  waits for the provider lock up to `LOOM_BOOT_MIGRATE_LEASE_WAIT_S` (default 900 s)
  instead of failing, and names each holder it waits on; `loom migrate`'s refusal when the
  wait runs out names the last. A lock whose holder has no participant row, such as a killed
  `loom migrate`, is freed with `loom provider-lock clear --holder <holder>` once that
  process is confirmed stopped; the command refuses while the holder renews, heartbeats
  or has a query running.
- **Mutations.** A file is recorded only once its mutations are done. A failed mutation,
  or one running past `LOOM_MIGRATE_MUTATION_WAIT_S` (default 600), fails the file and
  stops the boot with the file named in the log. The next boot finds a mutation still
  running in `system.mutations` and waits on it instead of issuing its statement again
  ([migrations](../development/migrations.md)).
- **Key changes.** A migration that changes a sort or partition key rebuilds an empty table
  itself and fails the boot on one with rows. Run `scripts/ops/table_rebuild.py` for that
  table before the deploy ([upgrade procedure](#upgrade-procedure), step 2); the strict dry
  run catches it. Loom Lite copies the rows at boot instead: the boot takes time in
  proportion to the table and needs free disk about its size
  ([Loom Lite](../architecture/loom-lite.md#one-code-path)).
- **Postgres files under a vacuum or a dump.** Under the Postgres authority each file of
  `schemas/pg_migrations/` applies in one transaction under a 5 s `lock_timeout`, tried
  five times, about 35 s in all. Every schema change a file makes to an existing table
  waits for an anti-wraparound or manual vacuum, a `VACUUM FULL`, a `CLUSTER` or a
  manual `ANALYZE` of that table, none of which yields to it. A running `pg_dump` holds
  every table it dumps until it ends, so an `ALTER TABLE` other than a storage-parameter
  change (`023` to `026` change only those) waits for it too. A process that boots
  during any of them fails its Postgres migrate after about 35 s, naming the file, and
  exits; it restarts and fails the same way until the holder ends. The files before it
  stay applied, so the next boot resumes at the one that failed, and the old build keeps
  serving. While it waits, a `CREATE INDEX`, a `CREATE TRIGGER` or an `ALTER TABLE`
  other than a storage-parameter change holds back the table's writers too, which answer
  503 after `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS`, and an `ALTER TABLE` its readers as well.
  A concurrent index build (`CREATE INDEX CONCURRENTLY`) does not fail: it waits for
  any of these holders without a limit. Step 3 of the
  [upgrade procedure](#upgrade-procedure) checks for them before the deploy.
- **Fresh install.** A fresh install and an upgrade are one path: the server replays
  whatever the ledger lacks. On an empty database that is the whole journal and takes a
  few minutes.
- **Stranded ledger.** A database whose ledger stopped partway through the files a
  baseline replaces is refused (`stranded`): migrate it with a build from before that
  baseline first.
- **Renumbered files.** A ledger row whose file the repository no longer has is
  `ledger-only`, and `--strict` exits 1 on it, except when its recorded SHA-256 is a
  current file's: that is the same file under a new number. The runner reports it as
  renamed, records the new name without running it again if it is pending, and
  `--strict` passes. A file edited after it ran under its old name has another SHA-256,
  so it stays ledger-only: its new name runs as a pending file, and the old row is
  removed by hand ([troubleshooting](./troubleshooting.md#migrations-pending-or-checksum-drift)).
  `/v1/health` lists the old row under `schema.ledger_only` until then.

The CLI runs the same runner by hand:

```bash
loom migrate --status              # applied and pending; changes nothing
loom migrate --dry-run --strict    # pending files; exit 1 on ledger-only rows (not renames) or checksum drift
loom migrate                       # apply pending migrations
loom migrate --target N            # apply through file number N only
```

`make migrate`, `make migrate-status` and `make migrate-dry` run the same module from a
checkout.

## The ClickHouse floor

Loom runs on ClickHouse 26.8.66.20 or later: the 26.8 line from that patch, and any later
line from its first patch ([ClickHouse requirements](./deployment.md#clickhouse-requirements)).
Upgrade ClickHouse on every replica first, then roll Loom. While any replica is below the
floor, a server refuses to start and `loom migrate` and `loom ch-setup` refuse to run, each
naming the version and the floor; the build already running keeps serving meanwhile.
`loom doctor` compares the oldest replica's version with the floor on its
`clickhouse_version` line, and the dashboard's Deployment settings page shows both. A
replica that falls below the floor after a server started, a downgraded one or one that
joined later, turns that server's `clickhouse_floor` readiness check unready within five
minutes. A managed service on line 26.8 below the floor's patch is refused even where it
carries the fixes: move it to a later line.

## Memory writer fence cutover

For the ClickHouse authority, moving from a build without memory insertion fences to
one that takes them requires a write pause. Schema compatibility during a rolling
upgrade does not make older writers participate in those fences
([storage authority](../architecture/storage-authority.md)).

1. Pause memory write ingress, scheduled jobs and maintenance commands. Inventory
   every process that can insert memory versions: serving replicas, their background
   workers, standalone workers, CLI jobs and scripts. Prevent older images or jobs
   from restarting. Keep replacement writers stopped while earlier sends settle.
2. Stop those older writers gracefully, allowing active requests and background work
   to drain, and confirm that every older process has exited. Removing a replica from
   the load balancer alone does not stop its background workers. Record when the last
   older writer stops and the carried query-id prefixes of the retired processes.
3. From that last stop, wait at least `15 + W + 5` seconds: the guarded insert's transit
   allowance, its largest server execution bound `W`, and the settlement margin.
   Use the largest effective `max_execution_time` among retired writers, including
   per-statement overrides; the write class uses `LOOM_CH_TIMEOUT_WRITE_S`, or 60
   seconds when that setting is zero. These bounds are defined by
   `server/core/rmt_carry.py` (`send_bound_s`) and `server/core/ch.py`
   (`write_limit_s`). A successful client response or an early empty process list
   does not replace this wait: a timed-out send may still start within its allowance.
4. After the bound, inspect `system.processes` on every ClickHouse replica for the
   retired processes' `loom-carry/<process-id>/` query-id prefixes. None may remain.
   If a replica cannot be checked, a writer's execution bound is unknown, or a writer
   bypasses guarded inserts, keep writes paused until its queued and running work is
   accounted for; elapsed time alone does not establish settlement for that writer.
5. Deploy only fence-aware serving and background writers, check their image versions
   and readiness as in the upgrade procedure, and then resume jobs and write ingress.
   The source-head guarantee starts only after all earlier sends have settled and
   every active writer takes the fences. Configure optional
   `LOOM_CH_WRITE_FENCE_CONCURRENCY` and `LOOM_CH_RESTORE_BATCH_ROWS` only on that fleet.
   A rollback to writers without fences loses this guarantee; remove settings those
   builds do not accept before starting them.

## The org registry

On a [cell](../architecture/cells.md#the-org-directory) of a router, the router migrates
first (`loom router migrate`), then the cells. Until every router replica runs the new build
the org ops answer 503, and a name that is another spelling of a placed org can still be
placed. Setting `LOOM_ORG_REGISTRY_REQUIRED=true` makes the registry required once every
live process of the cell runs its gate and the `org_backfill` worker has registered the orgs
placed there; `loom doctor`'s `org_registry_switch` line says when `backfilled_at` is set.
Between the switch and that line's `required and backfilled`, run no org-writing CLI
command: a CLI connected before `required_at` is not covered by the closing pass's wait.
Once required, the registry stays required, and a build below the gate's migration (166)
must not start again on the cell: `loom doctor` names such a process.

## The chart's workers StatefulSet

On the [Helm chart](./kubernetes.md#separate-workers) the workers run as a StatefulSet, each
pod on a claim of its own. The upgrade from a chart that ran them as a Deployment:

- Helm deletes the workers Deployment and creates the StatefulSet under the same name,
  without waiting for its pods. The old leader stops and gives up the lease while the new
  pods provision their claims and boot, so no workers pass runs for a pod start, and the
  compiler tiers then wait while the empty claims clone the mirrors. One leader holds the
  lease throughout ([rolling upgrades](../architecture/rolling-upgrades.md), rule 6).
- A `workers.cache` value is refused: move it to `workers.claim` (`storageClassName`,
  `size`). An upgrade with `--reuse-values` keeps no `workers.claim` and no
  `podSecurityContext.fsGroupChangePolicy`: upgrade with `--reset-then-reuse-values`, or set
  both. Both flags keep a `workers.cache` the release was installed with (an earlier
  `values-eks.yaml` set one), and `--reuse-values` keeps it even past
  `--set workers.cache=null`: upgrade such a release with
  `--reset-then-reuse-values --set workers.cache=null`.
- `values-eks.yaml` now runs two workers pods of 13 CPUs and 64Gi, each on a 1Ti claim
  ([on EKS](./kubernetes.md#on-eks)): give the node pool room for them first, or the pods
  stay `Pending`.
- With `workers.claim.storageClassName` unset the claims take the cluster's default
  StorageClass. On a cluster without one they stay `Pending`, no workers pod starts, and
  Helm still reports the upgrade done: name a class first.
- The claim template is fixed from then on: grow a claim through its PVC
  ([the workers' claims](./kubernetes.md#the-workers-claims)).
- With `workers.replicaCount: 1` every later rollout stops the workers while the pod is
  replaced: run 2.
- With `postgres.connectionBudget` set, this upgrade also counts the workers Deployment's
  figure ([connection budget](./postgres.md#connection-budget)).
- A workers claim the operator made for the Deployment stays where it is: the chart did not
  create it and does not delete it. Once the StatefulSet's pods are ready it is unused, and
  it still holds mirrors and transfer scratch: delete it.

A `helm rollback` to a revision before this chart creates the Deployment again and deletes
the StatefulSet, and with it every workers claim. The rolled-back pods start on their
pod-lived cache, and the next upgrade makes new claims, which clone again. No data is lost:
a claim holds only what a pod derives again from the remotes and ClickHouse
([rolling upgrades](../architecture/rolling-upgrades.md), rule 9).

## The stub index on memory_embeddings

Migration 173 adds a minmax index on `memory_embeddings.embedding_dim` and builds it for
the parts the table already has, so the `embedding_worker`'s stub read skips every granule
whose rows all carry a vector. Below ClickHouse 26.12, where Loom turns the query condition
cache off, the read otherwise takes the column of the whole table on every pass. From 26.12
the cache skips those granules on a repeated pass over unchanged parts, and the index
covers what the cache does not: the first pass after a restart, every part written or
merged since the last pass, and entries the cache has evicted.

The build reads the two-byte `embedding_dim` column of each part and rewrites no column.
On 50 million rows in five parts of 10 million, with the data in memory, it took about 3 s
and read 95 MiB before compression: about 15 s and 480 MiB for 250 million rows. A build
that runs past `LOOM_MIGRATE_MUTATION_WAIT_S` fails the boot and the next boot waits on it;
during a rolling upgrade the old build keeps serving
([how migrations run](#how-migrations-run)). Raise the setting for this upgrade when a
slower store or many more parts make that likely. The build is the
`MATERIALIZE INDEX embedding_dim_minmax` row in `system.mutations`: `parts_to_do` shows how
far it has got, and `is_done` is 1 once it has run.

## The spelling roll-up

Migration 217 adds `loom.memory_spelling_freq`, the spelling counts a whole-namespace
`memory.search` reads for its query spelling, and its refresh view. The view's first pass, a
minute after the migration, folds every served row `memory_embeddings` already holds: it
reads `content_excerpt` of each row once, and later passes read only the rows written since.
Until that first pass commits, such a search finds no spelling and embeds its query as
typed. `SYSTEM WAIT VIEW loom.memory_spelling_freq_refresh` returns once a running pass has
finished, and `system.view_refreshes` shows the view's last success.

The same migration drops the word columns and text indexes migration 185 added to
`memory_embeddings` (`content_excerpt_cased`, `content_excerpt_plain`), which no release
reads.

## Memory search's text indexes

Migration 275 adds a text index on each of the lowercase, stem and lemma excerpt columns
of `loom.memory_embeddings` (`content_excerpt_text`, `content_excerpt_stem_text`,
`content_excerpt_lemma_text`), which `memory.search`'s lexical pool reads
([text indexes](../architecture/clickhouse.md#text-indexes-and-lexical-search)). It changes
metadata only: inserts and merges build the indexes into every new part, whichever build
writes it. Parts written before it stay without them until they are built, out of band, a
partition at a time, all three in one mutation per partition; until then the pool reads
those parts whole, and the `memory_text_indexes` check of `ops.health` warns with the
count of those parts per index and this command:

```bash
python -P -m scripts.ops.materialize_partitions --table memory_embeddings \
  --index content_excerpt_text --index content_excerpt_stem_text \
  --index content_excerpt_lemma_text --yes
```

Each build reads the partition's three excerpt columns once and writes only the index
files.

## The conflict check's vector method

A write's conflict check reads its candidate vectors on the namespace's memory vector
method: the namespace's memory `method` row, or `LOOM_VECTOR_METHOD_DEFAULT_MEMORY` where
it has none. No other read takes that method or that setting. On `exact`, every write
reads its candidates at full precision, which on a large namespace costs several times
the CPU of a codes-first read. An install that set the setting to `exact` sets it to
`codes_first` before the upgrade unless it wants that cost on every write.

## Session search's word indexes and statistics

Two migrations add what `conversation.search` ranks words with
([searching past sessions](../features/conversations-and-sessions.md#searching-past-sessions)).

The first adds a text index on `loom.conversations` (`content_text`, on
`lowerUTF8(content)`) and one on `loom.memory_evidence` (`content_lc_text`), and creates
`loom.session_term_freq` with the two views that fill it on insert. It changes metadata
only. Parts written before it stay without the indexes until they are built, out of band,
a partition at a time; until then the search reads those parts by scan, and `loom doctor`
and `ops.health` print a `partial: session word search` line with the count of those parts:

```bash
python -P -m scripts.ops.materialize_partitions --table conversations --index content_text --yes
python -P -m scripts.ops.materialize_partitions --table memory_evidence --index content_lc_text --yes
```

Each build reads the partition's text once and writes only the index files.

The second fills the statistics of the turns written before the views, in two
statements that each stop after 240 seconds. Before it runs, the migration runner counts
the rows of both tables from part metadata (every row, deleted and tool turns included).
Past one million it refuses the boot with a message naming the command below, and the
previous build keeps serving. Run it with this build's CLI against the same database:

```bash
loom lexical-stats-rebuild --backfill
```

It fills one namespace and month at a time, prints `k/N namespaces` as it goes, and
marks each namespace when it is done, so a stopped run resumes where it stopped. It ends
by writing the mark the migration reads; migrate again, and the migration then reads
nothing and is recorded.

## Text indexes on document chunks through merges

`loom.chunks` carries two text indexes, `content_text` and `context_text`, which a
`knowledge.search` literal filter (`contains`, `match: "all"`) and its ranked lexical leg
read. By default merges leave both out, so a merged part has neither and both read all of
its rows in scope.
`LOOM_KNOWLEDGE_TEXT_INDEX_MERGES=true` keeps both through merges
([merges and skip indexes](../architecture/clickhouse.md#merges-and-skip-indexes)). Each
merge then builds the two indexes, which costs merge CPU and disk writes in proportion to
the text it merges.

To turn it on:

1. Set `LOOM_KNOWLEDGE_TEXT_INDEX_MERGES=true` on every process, the server and the
   workers alike. A process with the other value flips the table back at its next
   `loom migrate`.
2. Run `loom migrate`. After the files it removes the two indexes from the table's
   `exclude_materialize_skip_indexes_on_merge` with one `ALTER TABLE ... MODIFY SETTING`,
   keeping any other index the setting names, and prints that merges keep them; a rerun
   sends nothing. A boot applies it only when it applies migration files, and
   `loom migrate --dry-run` prints the statement it would send.
3. Build the indexes into the parts merged before the change, out of band, a partition at
   a time:

   ```bash
   python -P -m scripts.ops.materialize_partitions --table chunks --index content_text --yes
   python -P -m scripts.ops.materialize_partitions --table chunks --index context_text --yes
   ```

   Each build reads the partition's text once and writes only the index files. Until a
   part has both indexes, a literal filter reads it by scan.

4. Watch `system.part_log` for failed `MergeParts` events on `chunks`
   ([merges are failing](troubleshooting.md#writes-fail-with-too_many_parts-or-merges-are-failing)).

To turn it off, set `LOOM_KNOWLEDGE_TEXT_INDEX_MERGES=false` on every process and run
`loom migrate`: it adds both indexes back to the exclusion. Parts merged
from then on carry neither index, and the parts that have them keep them until their next
merge. This is also the repair when merges on `chunks` fail on one of the two indexes.

Either way the change is a table setting: builds N-1 and N read the same columns whatever
it is, and a build without the setting never changes it.

## The refresh grant at boot

Every Loom process refuses to boot when its ClickHouse user lacks `SYSTEM REFRESH VIEW` on
the Loom database ([deployment](./deployment.md)): an erasure waits on the refresh of the
spend rollup and of the spelling roll-up. Before the upgrade, check the grant as
that user: `CHECK GRANT SYSTEM REFRESH VIEW ON loom.*` must answer 1 (name the database
`LOOM_CH_DATABASE` sets), or run `loom doctor` from the new image with the deployment's
settings, whose `clickhouse_preflight` line fails with the `GRANT` to run. A
`GRANT CURRENT GRANTS ON loom.*` from an admin covers it.

Without it, the new pods stop at their preflight:

- A rolling update of the web Deployment stalls while the old pods keep serving, until its
  `progressDeadlineSeconds` marks the rollout failed.
- With `cache.volume: existingClaim` the web Deployment uses the `Recreate` strategy: the
  old pod stops first, and no op is served until an admin grants it.
- With `workers.enabled` the workers StatefulSet has no progress deadline. Its pods are
  replaced one at a time and the first new one stops, and with `workers.replicaCount: 1`
  no background loop runs (erasure recovery, retention, embeddings, code indexing) until
  an admin grants it.

## The document extractor

The extractor holds no state, and a server reads only the capabilities and artifact fields it knows. When a release
adds an extractor capability, such as hidden-text detection (`hidden_text`), upgrade the Loom servers first and the
extractor after them, so every server that reads what the extractor writes knows it. The Helm chart rolls both images
in one upgrade: pin `extractor.image.tag` to the running version for the server rollout, then raise it.

Documents extracted before the extractor checked for hidden text stay not checked until they are checked again from
their stored originals. Once every server and the extractor run the new release, run
`loom docs recheck-hidden --org <org>` to count them and add `--apply` to check them
([hidden text](../features/knowledge.md#hidden-text)); before the rollout ends the server refuses it with 503
`rollout_incomplete`.

## Document protection

Migration 238 adds the columns that hold a document's protection and a namespace's
protected prefixes ([protected documents](../features/living-documents.md#protected-documents)).
A build without them writes past protection, so a person can turn protection or a
prefix on only once every live replica runs the migration: until then the call answers
503 `rollout_incomplete` with `retry_after_s: 30`. Finish the rollout, then protect.
Protection also needs sign-in, or a single-user server: on a server that requires no
sign-in, turning it on answers 422 `signed_out`.

## Agent drafts

Migrations 241 and 242 add a namespace's Agent drafts setting, the drafts table and a
revision's change note ([Agent drafts](../features/living-documents.md#agent-drafts)).
A build without them publishes agents' writes, so a person can turn Agent drafts on only
once every live replica runs migration 241: until then the call answers 503
`rollout_incomplete`. A revision an older replica writes keeps the previous revision's
change note until the next write by the newer build.

## Access lists on a worker's uploads

Migration 306 marks the first release that stores the access list a source worker sends
with each upload ([access lists on worker uploads](../architecture/access-lists.md)). A
build without it would serve such a copy to nobody, and its rewrite of the copy would
drop the list, so `knowledge.source.worker_assign` with `access: mirrored` answers 503
`rollout_incomplete` with `retry_after_s: 30` until every live replica runs migration
306, and `ops.capabilities` reports `access_lists: pending` until then. A rollback keeps
a mirrored source listed; the older build offers it no turn and serves its copies to
nobody. Under the Postgres authority, Postgres migration 132 builds the index the walk
of the assigned sources reads, concurrently; the index migration 102 built stays for the
older build's walk.

Upgrade the source workers before switching a source to mirrored. A worker that sends
lists does so only to a server whose claim answer lists `access_lists` among its
`server_features`, and only on a mirrored turn; against a server without the word it
uploads no document that carries a list and counts it `withheld_n1`, so no copy every
reader of the namespace reads is made of it. A worker release that sends no list stops
a mirrored source's turn at its first upload, which the server answers
`access_missing`, and stores nothing.

## The permission bound's cap

`LOOM_KNOWLEDGE_SOURCE_PERMISSION_LAG_MAX_SECONDS`, the cap on how long a mirrored
source assigned to a worker trusts a copy's access list, defaults to 21,600 seconds (6
hours). A deployment that does not set it reads every source stored with a longer
`permission_lag_bound_s` at 6 hours from the upgrade: a copy whose list is older admits
nobody until the worker's next turn lists it again. Each source keeps its stored bound,
so no migration runs and nothing is rewritten. `loom doctor` counts these sources
(`sources_capped`), and inspect answers `access_rule.capped: true` for each. To keep the
longer bounds, a platform admin raises the cap (`loom settings set
knowledge_source_permission_lag_max_seconds <seconds>`, at most 604,800), which the
governance journal records as a widening; the stored bounds apply again at once. The
least bound an assignment may set is twice `LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS`:
a deployment whose sync interval is above 10,800 seconds (3 hours) raises the cap to at
least twice the interval, or every bound sent is refused and an access list can expire
before the turn that reads it again. `sources_capped` warns while the cap is below that
floor. During the rollout a replica of the previous build reads its own default until it
is replaced.

## Org-wide and link-shared copies leave search

From the release with migration 309, search and `knowledge.list` show a mirrored copy
shared with a whole domain or by link only to a reader its access list names by owner,
email or group ([who discovers a copy](../architecture/access-lists.md#who-discovers-a-copy)).
This changes what existing sources show from the deploy on, without waiting for the
rollout: a Drive source read with a connected account or a crawl keeps a domain share
only when the file is discoverable in its domain, and such a copy is now left out of
search and listing for a reader the domain alone admits. A link-shared copy a source
worker uploads is left out the same way. `knowledge.get` of a copy's address is
unchanged. An administrator of the namespace who wants a source's earlier behaviour
turns it back on once every replica runs the release:

```bash
loom call knowledge.source.update --namespace <ns> name=<source> discover_org_wide:=true
```

Until every live replica runs migration 309 that call answers 503 `rollout_incomplete`
with `retry_after_s: 30`, and a source worker's list is stored without its class, which
the claim does not name in `server_features` until then. A replica of the previous build
names the switch in `ignored_args` and finds no change in the call: it answers 422
(`BAD_CONFIG` for most sources), or registers a crawl source again as it stands. Either
way the switch stays off, so send the call again once every replica runs the release.

Before a rollback below migration 309, turn the switch off on each crawl source that
holds it, which `knowledge.source.list` answers as `discover_org_wide: true`: the older
build reads that source's selectors as unavailable, and its crawl stops. A row the older
build rewrites loses the switch, which hides the copies again.

## Outbound host enforcement

Migration 274 marks the first release whose every outbound client checks the
[outbound host allowlist](../architecture/security.md#outbound-hosts). An older replica
sends to any host, so `loom settings set outbound_hosts_mode enforce` answers 409
`PRECONDITION_FAILED` with reason `fleet_not_ready` until every live replica runs
migration 274; `report` saves at any time. `enforce` set in the environment is not
gated: Health raises `egress_pending` while an older replica serves, and
`ops.capabilities` reports `egress: pending` until the rollout ends. Until then an older
replica's `fleet.cost`, deploy delta and analytics export also count the refusal rows the
newer replicas write under `report` or `enforce`
([rolling upgrades](../architecture/rolling-upgrades.md), rule 491). A rollback below
migration 274 turns the check off on the rolled-back replicas, which ignore the stored
setting; any replica of the newer release still running raises `egress_pending`.

## Tracker audiences

A restricted tracker namespace reads only the private rows its declared audience reaches,
and nothing without one ([public and private](../features/tracker/record-contract.md#public-and-private)).
Before upgrading, add an `audience` to each restricted namespace of
`LOOM_TRACKER_SOURCES_JSON`; until then the namespace serves nothing: `tracker.answer`
sections answer `not_provided` with `lacking: ["audience"]`, every other read answers as
for a source that cannot serve (`tracker_unavailable: true` on `tracker.item`), and
`loom tracker-contract-check` exits 1 naming it. No migration is involved. During the
rollout an older replica still serves restricted namespaces without an audience, and a
newer one serves only declared audiences. For a registered source, a namespace admin
declares the audience (`tracker.source.set_audience`) once every replica runs the new
release: an older replica that rewrites the source's row (a rotate or a mapping change)
drops the audience, and the namespace then serves nothing until it is declared again.

## Tracker bindings per org

Each tracker namespace of `LOOM_TRACKER_SOURCES_JSON` names the org it belongs to
(`"org"`), and `LOOM_TRACKER_ORG` is gone ([configuration](../features/tracker/record-contract.md#configuration)).
A namespace entry without `org` serves nothing and is logged once. No migration is
involved. Upgrade in this order:

1. Before the upgrade, add `"org": "<the current LOOM_TRACKER_ORG>"` to every namespace
   entry. An older replica ignores the key.
2. On a cell, stage the new configuration fingerprint before the rollout. A cell's
   configured orgs count the orgs operator namespace entries name in place of
   `LOOM_TRACKER_ORG`, so the fingerprint changes when no entry or other setting names
   the former tracker org, as with self-service sources alone. Run the new release's
   `loom doctor` with the new configuration. When it reports a changed fingerprint,
   reserve it as the cell's next value with that release's `loom cell update --config`
   ([update a cell's configuration](cell-update.md)): a replica whose fingerprint
   matches neither of the cell's values answers 503 to every request but its health
   probes. A later cell's configured orgs are fixed at registration, so there keep the
   former tracker org named by an operator namespace entry, which may read that org's
   self-service source by its name.
3. Roll out the release. Until `LOOM_TRACKER_ORG` is removed, every replica of the new
   release logs it as an unknown setting.
4. Remove `LOOM_TRACKER_ORG`, and `tracker_org` from a settings file. When step 2 reserved
   a fingerprint, run `loom cell update --finish` once every replica runs the new
   release.
5. Add namespace entries of other orgs only once no older replica runs: an older replica
   serves every entry under its `LOOM_TRACKER_ORG` and registers its directory rows
   there.

A rollback stages the reverse: set `LOOM_TRACKER_ORG` again, reserve the older release's
fingerprint with its `loom cell update --config` before the rollback when it differs, and
run `loom cell update --finish` once no replica of the new release runs.

During the rollout an older replica serves only its former tracker org's self-service
sources; a call for another org's source that lands on it answers as for an unknown name.
`loom tracker-*` and `loom tracker-feed` commands take `--org`, which defaults to the one
org the tracker sources name, the operator's and the self-service ones. They read the
self-service sources from the deployment's ClickHouse, `loom tracker-contract-check`
included, which checks them with the operator's.

## Tracker item ids

An issue's or pull request's id follows the source's `upstream_id`, else its `source_id`,
with no visibility in it ([item ids](../features/tracker/record-contract.md#item-ids)): a
mapped source and the tracker feeds derive it so, and an edge end is the id over the end's
`source_id`. No migration is involved. Upgrade in this order:

1. Run a release whose `tracker.source.check` reports `id_basis` on every replica first.
   Such a replica reads an item's edges under every form of its id, the `source_id` form
   included; an older one reads them under the earlier formula alone and drops the links
   of a mapped source or an upgraded feed record.
2. Roll out this release. During the rollout each replica derives a mapped source's ids
   in its own process, so a replica of either release reads a mapped source whole.
3. For each [feed record](../features/tracker/github-feed.md#item-ids), once every
   scheduled feed job runs this release, grant the writer `DROP VIEW` and
   `ALTER ADD COLUMN` on the record's database, then run `loom tracker-feed init` once
   with the record's usual flags. A feed job of the earlier release refuses a writer that
   holds either grant, as it refuses the upgraded record, and its repositories drop out of
   the record's views once their visibility observation expires. Until `init` runs,
   `sync` writes items without their upstream id, and their ids keep the earlier
   `source_id` form.
4. A team whose own views write the earlier id formula may move them to the templates
   `tracker.contract` returns only once every replica runs this release: an earlier
   replica resolves an edge's far end by row id, and drops it when the row's id follows
   `upstream_id`.

## The speaker erasure request

`erasure.request` with `scope_type` `speaker` (the speaker erasure) changes in a later minor
release, never in the release that first carries this notice
([removing something](./supported-versions.md#removing-something)). Its other scopes stay as they
are. In that release:

- MCP refuses the `speaker` scope, naming the dashboard's Erasures tab and
  `loom erasure speaker erase`; the `user_id`, `namespace`, `namespace_list` and `session`
  scopes stay callable over MCP.
- A request carries the preview's `preview_id`, a `selection` holding only the documents left out
  and the names deselected, `mirrors`, which includes or leaves each source line of mirrored items
  the preview lists, and `added_left_out`; `preview_turns` is ignored and named in `ignored_args`.
- A request is confirmed only from a preview Loom holds that is at most 89 days old: Loom keeps
  a preview 90 days, and its erasure needs a day of them. Any other preview answers
  `preview_stale`: one taken by an earlier release (one saved with
  `loom erasure speaker preview --save` included), or one more than 89 days old. Preview again.
- A request also removes the person's words from the code-host, issue-tracker and wiki items and
  the code index rows the preview lists, which `selection` narrows as it narrows meeting and chat
  documents, and from the mirrored items of each source line that `mirrors` includes.
- A request also acts on the rows its requester added to the preview from a search for the
  person's identifiers, other than those `added_left_out` names, as the preview's label for each
  says: a row is erased whole, loses only the person's words, or, for a repository document, keeps
  its current text and loses its earlier versions. A row matched by name only, or one outside what
  the requester may erase, is left, and a held one waits for its hold's release. An added row whose
  matched line changed since the preview answers `preview_stale`, unless the row was deleted since
  or is a repository document.
- A request also erases the derived documents and memories that quote the person, judged against
  the person's words in the items they record as their sources, and removes the earlier versions
  that quote the person from the derived records it keeps.
- `include_naming_decisions` also erases the derived documents and memories that only name the
  person, not only decisions, and removes the earlier versions that name the person from the
  derived records the erasure keeps.
- A previewed turn removed since the preview refuses nothing unless its words moved into another
  author's turn: the receipt reports it `already_removed`, or `erased` where a stored version
  still held its words. Any other change to the person's previewed turns still answers
  `preview_stale`.
- No request is refused, and no erasure stops, for the number of the person's items.

Two changes to the same flow in that release need no notice, and are listed here for its readers:

- MCP stops serving `erasure.speaker_preview`, an experimental op: a person previews on the
  dashboard's Erasures tab or with `loom erasure speaker preview`.
- `erasure.export` takes a `speaker` scope, which MCP refuses from its first release.

A client that builds the `speaker` request itself, and the SDK and CLI of an earlier release, send
the old form, which that release refuses; the SDK's `speaker_request_from_preview`, the CLI and the
dashboard of that release send the new one.

## Upgrade procedure

Upgrading to the first release after 1.4 does not roll: it is
[a full stop](#the-full-stop-from-14), which replaces the deploy of steps 3 and 4.

1. Read the release's [GitHub Release](https://github.com/ClickHouse/loom/releases) notes
   for operator steps (new settings, backfills a deployment must run) and the
   client-visible wire changes.
2. From the new build's checkout, or a container of the new image with the deployment's
   settings, against the production ClickHouse, run `loom migrate --dry-run --strict`. It
   lists what the boot will apply and stops on ledger problems
   ([troubleshooting](./troubleshooting.md#migrations-pending-or-checksum-drift)) and at
   the first file that fails. If it refuses a table rebuild, run the tool it names for that
   table now, the same way:

   - `python -P -m scripts.ops.table_rebuild --table <t> --dry-run`, then again with
     `--yes` in place of `--dry-run`.
   - A `--yes` run stopped part way ends with a `next:` line; for a killed run, `--dry-run`
     prints it. Follow it, except after the exchange: when it reads `swapped:` or asks for
     the rename the exchange left undone, and the run's log does not show both of its
     `post-swap delta rows:` lines, rows written during the exchange may be only in the old
     table. Run that rename first, then `--rollback --yes`, which copies the rows written
     since the swap back, then `--drop-pre-rebuild --yes` and `--yes` again. A rollback
     stopped part way names `--rollback --since <v> --yes` in its `next:` line, with the
     version its `rollback:` line printed: run it before the drop and before an erasure.
     After a rollback's exchange the drop runs the rollback's checks first: it keeps the
     copy, and names what to run, while the copy holds a key the live table lacks or holds
     at an older version, or a delete or update reached one of the two tables alone. Most
     erasures after the rollback reach the live table alone, so each of those blocks the
     drop until the statement its `next:` line names runs on the copy too. While a mutation
     listing may be cut, the drop refuses as the rollback does, until the check by hand
     below and `--drop-pre-rebuild --history-checked --yes`.
   - Some refusals wait for an earlier pending file. A `--yes` that stops on
     `does not restate its columns (differs on [...])` can need a column that file adds,
     as migration 272's rebuild of `operator_edges` needs migration 257's. A precheck can
     name a command that reads a table that file creates, as migration 200's names one
     that needs migration 199's. Apply the files before the refused one with
     `loom migrate --target <n>`, `<n>` the number of the file before it, then run
     `--restart --yes` or the precheck's command. From 1.4, do that only after step 5 of
     [the full stop](#the-full-stop-from-14). Under the Postgres authority it applies the
     release's Postgres files too: first run the lock check of step 3 until it lists no
     holder. A column changed by hand, such as its codec or default, stops `--yes` on the
     same `differs on`, and `--target` does not clear that: set the column back to what the
     migrations declare, then run `--restart --yes`.

   Then run the dry run again, the same way, until it passes: a later file's refusal shows
   only once the files before it pass. With the installer, `X.Y.Z` being the new release:

   ```bash
   dir=${LOOM_INSTALL_DIR:-$HOME/.loom}
   new_image() {
     LOOM_VERSION=X.Y.Z docker compose --project-directory "$dir" run --rm --no-deps loom "$@"
   }
   new_image loom migrate --dry-run --strict
   # If it refuses a table rebuild, run these two for that table, then the dry run again:
   new_image python -P -m scripts.ops.table_rebuild --table <t> --dry-run
   new_image python -P -m scripts.ops.table_rebuild --table <t> --yes
   ```

   With `compose.yaml` from a checkout, the same there without `--project-directory`. On
   Helm, with release `loom` in namespace `loom`, run each in a Job made from the web pod's
   spec, as [restoring one store](./backup-and-recovery.md#restoring-one-store) runs the
   reconcile, with `image` set to the new tag of the release's own `image.repository`,
   which names its mirror or private registry if it pulls from one. The `reconcile` label
   keeps the Job out of the Service while the web pods serve, and the Job's `cache` volume
   is an empty one: with `cache.volume: existingClaim` the serving pod holds that
   ReadWriteOnce claim, and with `ephemeral` the Job would provision a claim it never reads.

   ```bash
   image=ghcr.io/clickhouse/loom:X.Y.Z
   # new_job NAME COMMAND: COMMAND in a Job from the web pod's spec at $image, split on
   # spaces and run with no shell, so the Job's SIGTERM reaches it. It refuses while a Job
   # of that name exists, deletes the Job once `wait` reads it complete, and otherwise
   # returns 1.
   new_job() {
     if kubectl -n loom get job "$1" >/dev/null 2>&1; then
       echo "job/$1 exists: delete it once it is not active or its pod never started" >&2
       return 1
     fi
     kubectl -n loom get deploy/loom -o json |
       jq --arg name "$1" --arg cmd "$2" --arg image "$image" '
       {apiVersion: "batch/v1", kind: "Job", metadata: {name: $name}, spec: {
         backoffLimit: 0, template: {metadata: {labels: (.spec.selector.matchLabels
           | .["app.kubernetes.io/component"] = "reconcile")},
         spec: (.spec.template.spec | .restartPolicy = "Never"
           | .volumes |= map(if .name == "cache" then {name: "cache", emptyDir: {}} else . end)
           | .containers |= [.[0] | del(.livenessProbe, .readinessProbe, .startupProbe)
             | .image = $image | .command = ($cmd | split(" "))])}}}' |
       kubectl -n loom apply -f -
     kubectl -n loom logs -f --pod-running-timeout=10m "job/$1"
     kubectl -n loom wait --for=condition=complete --timeout=10s "job/$1" || return 1
     kubectl -n loom delete job "$1"
   }
   new_job loom-migrate-check 'loom migrate --dry-run --strict'
   # If it refuses a table rebuild, its failed Job is kept: read its log, delete it, run
   # these two for that table, then the dry run again:
   kubectl -n loom delete job loom-migrate-check
   new_job loom-table-rebuild 'python -P -m scripts.ops.table_rebuild --table <t> --dry-run'
   new_job loom-table-rebuild 'python -P -m scripts.ops.table_rebuild --table <t> --yes'
   new_job loom-migrate-check 'loom migrate --dry-run --strict'
   ```

   A dropped log stream ends `logs -f` early, so read the Job's status, not its log. When
   `wait` fails and `kubectl -n loom get job <name> -o jsonpath='{.status.active}'` reads
   `1`, its pod is pending or running. When
   `kubectl -n loom describe pod -l job-name=<name>` shows a pull or scheduling failure,
   the Job ran nothing: delete it, fix the cause, such as `image`, and run it again.
   Otherwise follow its logs again, and delete it only once
   `kubectl -n loom wait --for=condition=complete job/<name>` passes. When
   `.status.failed` reads `1`, the Job exited non-zero, as a dry run that refuses does.
   Read its log, then run `kubectl -n loom delete job <name>`. Until then `new_job` refuses
   that name.

   The swap keeps the old table as `loom.<t>_pre_rebuild`, which step 5 drops. A namespace
   erasure does not reach `loom.operator_edges_pre_rebuild`, which holds link explanations
   and evidence, and an org deletion's delete waits there on the copy's stopped merges:
   drop that one with `--drop-pre-rebuild --yes` once the result is checked, before an
   erasure runs
   ([rolling upgrades](../architecture/rolling-upgrades.md#the-rules), rule 481).

   A `--rollback` copies back the rows of the new layout at or above the old table's
   newest version at its exchange, which its `rollback:` line prints. It then copies back
   each old key the new-layout copy holds at a newer version than the live table, or that
   the live table lacks: a row written after the swap at an older version, as an edge that
   `memory.move` carries to a new key keeps its `created_at`. It reads both tables for
   that, and logs `ROLLED BACK:` only when no such key is left. A row written after the
   swap below that version and at exactly the version the live table holds for its old key
   stays in the copy.

   Most erasures reach one of the two tables alone, while an org deletion and a `code_*`
   namespace purge reach both, so before its exchange, before each copy and after its last
   read the rollback checks that each delete or update `system.mutations` lists on one
   table ran on the other too, and that none still runs on the new layout. One erasure
   saga's delete on both tables reads as one, and a later erasure of the same rows as
   another; an org deletion's runs outside a saga, so the rollback names each table's for
   the other, which deletes nothing more there. On the old table it reads those since the
   new layout's metadata time: its creation, or a later `ALTER` of it (an index, a setting,
   a TTL), which leaves a delete on the old table before that `ALTER` uncompared. These
   times come from the replicas' clocks, which it takes to agree.

   A table keeps its last `finished_mutations_to_keep` finished mutations (100 by
   default, 0 keeps all), so the rollback refuses once the new layout lists that many,
   or the old table that many since. It refuses too once the new layout's setting changed
   since its creation, since raising it does not bring back what a lower value dropped
   (one lowered and then reset to its default reads as unchanged), when a Replicated
   new layout's oldest listed mutation id is not `0000000000` (one dropped or killed),
   and when the old table was altered since that creation, as a setting lowered and
   raised again leaves it. Check by hand that each erasure since the time the swapping
   run's `swap:` line says its checks cover from reached both tables (`system.query_log`
   lists the statements while its TTL keeps them, each under the name its table had
   when it ran, which the exchange swapped, and each node its own: on a cluster read
   `clusterAllReplicas('<cluster>', system.query_log)`, with `--session_timezone=UTC`, the
   zone of every time the tool prints), then run the command its `next:` line names with
   `--history-checked`, or restore a backup taken before the upgrade. A resume that command
   names later keeps the flag once the command read its start or when it was given a time.
   The check covers each erasure until the command starts, or until the earlier of that
   start and the time the flag is given, in UTC as one word, as a `next:` line names it for
   the time its run's check covered to (`--history-checked 2000-01-31T23:59:59Z`; `new_job`
   passes it as it is). Past that flag a listing that may have dropped a mutation created
   since that time, or a table altered since, refuses, naming a new check by hand and the
   flag bare, and a listing cut before it cannot show that its table lacks a delete the
   other took, so the command leaves one from before that time to the check and names one
   since to run only if the query log shows the table lacks it.

   When a delete or update reached one table alone or still runs on the new layout, or a
   listing may be cut, the rollback's first check refuses (exit 3), on a `--since` resume
   too, and a later one stops it (exit 6). After a stop past its exchange keep the rollback
   copy, which alone holds the rows written since the swap. For a delete or update its
   `next:` line names the `ALTER TABLE` statements to run (once it has exchanged, a
   delete on the live table again too, for the rows a copy back wrote after it) and, for
   a lightweight update the old layout took since the run started (a `--since` resume does
   not see one from before it started), the `UPDATE` to run on the copy, found in the query
   log; then the wait for the new layout's mutations, and the command to run after it. For
   a cut listing it names the check by hand above and the command with `--history-checked`.
   A statement on the old-layout table is accepted while its merges are stopped and runs
   once the rollback starts them; a rollback that could not start them exits 7 and names
   the `SYSTEM START MERGES` to run before its `--since`, as a later stop's `next:` line
   does first. A delete run again removes every row its condition matches then, so run it
   before the application writes to that scope again.

   A rebuild stops after the swap (exit 6) when its old table took a delete after the
   run's last check that the live table did not, or when the live table took one from the
   exchange on, before the post-swap copies and steps brought rows from the old table. Its
   `next:` line names each statement to run on the live table, and a lightweight update to
   run again by hand, then what the swap leaves. An org deletion in that window reaches
   both tables under a tag of its own on each and is named too. A `--yes` run that exited
   6 made that check: run the statements its `next:` line names, not `--yes`. Once the
   live table lists as many finished mutations as it keeps, its listing may be cut: the
   stop then names the run again by hand of each delete the live table took since the
   exchange that its `next:` line does not name, and an old-table delete the listing does
   not name only to run if the live table took no such statement, unless the old table had
   not finished it when the steps began.

   A run interrupted after its exchange, before the check, leaves it to `--yes` again,
   which compares the old table from the new layout's metadata time: its creation, unless
   an ALTER since the swap moved it. On a table with steps it runs them again and names
   each delete the live table took since its creation too, which its `system.mutations`
   listing starts at. On a table without steps it checks the old table alone: run again by
   hand each delete the live table took between the exchange time on the swapping run's
   `swap:` line and the interruption.

   The resume refuses when the two tables differ on a column, as after an ALTER that
   added, dropped or changed one; while the old table's listing may have dropped a delete
   since the new layout's metadata time, as the rollback checks; or, with steps, while
   `system.mutations` may have dropped one of the live table's deletes.
   `--history-checked` then runs it: after a column difference or an old-table cut once
   the old table's deletes are checked by hand, from the times on the swapping run's
   `swap:` line (the server's, in UTC with the date), and with a cut live listing on the
   understanding that each live delete its `next:` line does not name is run again by hand
   after it, as that line says. A listing found cut after the resume's first check stops
   the run (exit 6): the live table's, on a table with steps, with the same step, and the
   old table's, with steps or without, naming the check by hand of both tables.

   With a cut live listing, on a table with steps or without, a delete the old table took
   that the live table's listing does not name is named to run only if the query log shows
   the live table took no such statement (the same condition: an erasure step's carries
   the same `erasure:<saga>:` tag with a digest of its own, and a lightweight one reads
   `DELETE FROM`), unless the old table had not finished it when the steps began, which
   brought its rows back.

   Another ALTER since the swap (an index, a setting, a TTL, a column's comment) moves the
   new layout's metadata time with no column difference, and the run does not refuse: its
   `next:` line names the time it read from, and when that is later than the exchange time
   on the `swap:` line, check by hand that each delete or update since the time that line
   says its checks cover from is on both tables.

   A deployment of the Postgres authority moving to a build that keeps
   knowledge document heads in Postgres unsets `LOOM_RETENTION_DOCUMENTS_DAYS` now, by
   hand: the newer build refuses to boot with it set, and under that authority no
   retention TTL reaches `loom.documents`, and a namespace's `retention_days` does not
   reach `loom.chunks` either
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 38). A
   [cell](../architecture/cells.md) moving to a build that marks its sessions and
   carries the org triggers (rule 47) first points its `LOOM_PG_DSN` straight at
   Postgres, past any pooler ([Postgres](./postgres.md)), and a later cell prepared and
   then backed out by unsetting `LOOM_CELL` is cleared first
   ([troubleshooting](./troubleshooting.md#a-process-with-loom_cell-unset-is-gated)):
   the newer build gates its processes on its state. On a later cell already prepared,
   the newer build's first migrating boot creates the org triggers, so an older pod
   still running there has every insert of a tenant org's row refused (an unmapped
   error to its callers) until it is replaced: roll the cell out in one step.

3. Complete the write pause and settlement steps of the
   [memory writer fence cutover](#memory-writer-fence-cutover) before starting a
   fence-aware build over writers that do not take those fences.

   A deployment of the Postgres authority checks, just before the deploy, that no vacuum,
   analyze or `pg_dump` holds a lock the new build's Postgres files wait for
   ([Postgres files under a vacuum or a dump](#how-migrations-run)). The pending files
   are those of the new build's `schemas/pg_migrations/` that
   `SELECT filename FROM loom.pg_migrations` does not list; note every `loom.<table>`
   they name, whatever the statement. Run the check as a role with the privileges of
   `pg_read_all_stats`, for which
   `SELECT pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')` returns true. Without
   them the query lists no vacuum or analyze at all: Postgres hides the table of another
   role's progress row, and every autovacuum runs as another role:

   ```sql
   WITH progress AS (
     SELECT pid, relid, 'vacuum' AS command, phase,
            heap_blks_scanned AS blks_done, heap_blks_total AS blks_total
     FROM pg_stat_progress_vacuum WHERE datname = current_database()
     UNION ALL
     SELECT pid, relid, lower(command), phase, heap_blks_scanned, heap_blks_total
     FROM pg_stat_progress_cluster WHERE datname = current_database()
     UNION ALL
     SELECT pid, relid, 'analyze', phase, sample_blks_scanned, sample_blks_total
     FROM pg_stat_progress_analyze WHERE datname = current_database()
   )
   SELECT p.pid,
          CASE WHEN a.backend_type = 'autovacuum worker' THEN 'anti-wraparound vacuum'
               ELSE 'manual ' || p.command END AS holder,
          c.relname, p.phase, p.blks_done, p.blks_total, a.xact_start
   FROM progress AS p
   JOIN pg_class AS c ON p.relid IN (c.oid, c.reltoastrelid)
   JOIN pg_namespace AS n ON n.oid = c.relnamespace AND n.nspname = 'loom'
   JOIN pg_stat_activity AS a ON a.pid = p.pid
   WHERE a.backend_type <> 'autovacuum worker'
      OR a.query LIKE '%(to prevent wraparound)'
   UNION ALL
   SELECT pid, 'pg_dump', NULL, NULL, NULL, NULL, xact_start
   FROM pg_stat_activity
   WHERE datname = current_database() AND application_name = 'pg_dump'
   ORDER BY holder, relname;
   ```

   Deploy once it lists no holder of a noted table and no `pg_dump`. A vacuum of a
   table's TOAST data is listed under the table's name, since a migration of the table
   can wait for it too. A regular autovacuum or auto-analyze yields to a migration's
   lock request, so the query leaves it out. If a boot fails with
   `LockNotAvailableError` after its five tries, or stays unready in a concurrent index
   build while the query lists a holder of that index's table or a `pg_dump`, take the
   new build out and start again once the holder has ended: `helm rollback` on the
   chart, or on the pair
   `docker stop -t 75 loom-<new colour> loom-<new colour>-workers`, since `redeploy.sh`
   did not swap and the new colour's containers restart and retry until stopped. The four
   `canceling statement due to lock timeout; trying again` lines before that error are
   retries: a boot whose wait clears on a later try is a normal boot. A concurrent build
   waits without a limit and logs nothing until the startup probe stops the pod; the next
   boot waits until Postgres has ended the stopped boot's session (its dead-client checks,
   [Postgres](./postgres.md#connection-budget)), then drops the invalid index it left and
   builds it again. The old pods keep serving meanwhile.

   Deploy the new image. The first container to boot applies the migrations; the others
   wait for it and then find nothing pending.

4. Wait for `/v1/health` to report `status: ok` and an empty `schema.pending` before routing
   traffic to it. The [zero-downtime pair](./deployment.md#zero-downtime-pair) does steps 2
   to 4 for you except the by-hand actions in steps 2 and 3 that apply to your deployment,
   which you do before `./redeploy.sh`. Its preflight runs only the strict dry run, and it
   swaps only after the new colour is ready.

   Across a [memory writer fence cutover](#memory-writer-fence-cutover) the old colour may
   not serve while the new one starts, so nothing serves until the new colour is ready.
   Build the target first, while the old colour serves, from the target's clean checkout,
   for the colour `./redeploy.sh --status` does not mark serving (blue on port 7781, green
   on 7782):

   ```bash
   LOOM_COLOUR=<idle> LOOM_COLOUR_PORT=<idle port> LOOM_BUILD_COMMIT=<full sha> \
     docker compose -p loom-<idle> --env-file .env -f dev/docker-compose.colour.yml build
   ```

   Then, as the cutover's steps 1 and 2, stop `loom-proxy` and both colours' web and workers
   containers (`docker stop -t 75`), finish its steps 3 and 4, and run
   `./redeploy.sh --target-commit <full sha>` as its step 5. Its build reuses the image just
   built, so the pause lasts the cutover's steps and the new colour's boot. With `:7777`
   free its preflight passes the port check, and it starts only the new colour, waits for it
   to be ready, then starts the proxy and points it at that colour, which resumes ingress.
   Resume scheduled jobs and maintenance commands once it exits 0. If it exits non-zero,
   keep the old colour stopped and do not run `--rollback`, which starts it; stop
   `loom-proxy` if it is running, fix the cause and run it again.

5. Run the release's backfills, if any ([maintenance](./maintenance.md#backfills-and-repairs)).
   Where `LOOM_CH_USER` cannot manage access entities, also run
   `loom ch-setup --apply-analyst-sql` in the environment of a server running the new
   build, with `LOOM_CH_USER` and `LOOM_CH_PASSWORD` set to a user with access
   management, so the new build's entities and its `insights.query` caps are written:
   that server never writes the analyst user, and the probe does not flag an older
   stored version, so an upgrade can need it with no finding
   ([provisioning](../architecture/assistant.md#provisioning)).

   If step 2 rebuilt a table, drop its rollback copy, `loom.<t>_pre_rebuild`, once the
   result is checked. It is a second full copy whose merges are stopped. An org deletion
   waits on it, as its delete reaches every table with an `org` column, and for a `code_*`
   table so do a namespace's erasure and a repository retirement: their purge reaches every
   `code_*` table keyed by org and namespace. The tool's `--rollback` holds only until
   a later file of the release alters the table, as migration 234 does `code_chunks` from
   1.4; after that, do not run `--rollback`: restore a backup taken before the upgrade.
   A `--rollback` there refuses over the column the file added and says the same. Drop it
   from a serving container:

   ```bash
   # The installer; with compose.yaml from a checkout, the same without --project-directory:
   docker compose --project-directory "${LOOM_INSTALL_DIR:-$HOME/.loom}" exec loom \
     python -P -m scripts.ops.table_rebuild --table <t> --drop-pre-rebuild --yes
   # Helm:
   kubectl -n loom exec deploy/loom -- \
     python -P -m scripts.ops.table_rebuild --table <t> --drop-pre-rebuild --yes
   # The zero-downtime pair, in the serving colour's container:
   docker exec loom-<colour> \
     python -P -m scripts.ops.table_rebuild --table <t> --drop-pre-rebuild --yes
   ```

6. Update client plugins when the release mentions a plugin change: hooks run on the
   client machine and change only through the client's plugin manager
   (`claude plugin update clickhouse-loom@loom` for Claude Code; an install listed as `loom@loom`
   gets no updates and is replaced as [the Claude Code page](../features/integrations/claude-code.md)
   says), never through a server deploy.
7. Once the last old replica has stopped, re-verify the erasures completed during the
   rollout: `loom erasure-re-verify --completed-since <when step 3 began> --resume`. An
   old replica's saga does not know the tables the new build added
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 14). The command
   deletes five things in each erasure's scope: orphan row links (rows of
   `entity_triple_rows`, `entity_edge_rows` and `entity_type_rows` whose memory has no
   live row and no row written since the erasure's census), read receipts that landed
   after that census ([read receipts](../architecture/read-receipts.md#erasure)), the
   rows of the history of shared copies stamped before that census
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 158), the parse
   records and anchors of documents written before it, which an old replica's erasure
   left (rule 247), and the lineage edges of mined decisions written before it, which it
   deletes or stamps (rule 296). Without `--resume` it counts them and exits 1 if any are
   left. Data
   written after the erasure stays. A run that stops on a store error has not checked
   the erasures after it ([maintenance](./maintenance.md#erasure)).
8. Turn on a feature the previous build cannot honour only once every replica runs
   the new build: `memory_extract_agent_learnings`, since the previous build does not
   erase `loom.learnings_supporters`
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 23);
   `LOOM_DOCUMENT_OBJECT_STORE=s3`, since the previous build reads a bucket row's empty
   `data` and answers its download `410 BLOB_GONE` (rule 9); and
   `LOOM_CODE_COMPILER_SHARE_MIRROR_PACKS`, since the previous build's git jobs could write
   the mirror's packs through a tier checkout (rule 64). Wait until then to save a local
   embedder, a local LLM or an embedding-only configuration in Settings › Models & keys
   if the previous build cannot read that choice. A process of that
   build refuses to start on one, and one already running stops applying model changes
   (rule 177).
9. A deployment with `LOOM_CODE_ASK_MEMORY_NAMESPACE` set, now or at any time before,
   that moves from a build whose cached `code.ask` answers do not name the memory they
   quoted (one before `086_code_answer_memory_scope.sql`) to one that does, a roll
   forward after a rollback included: once the newer build serves alone, with no
   provider rebuild running, clear the answer cache with
   `TRUNCATE TABLE <LOOM_CH_DATABASE>.code_answers` (`loom.code_answers` by default). The
   old build's answers and tombstones name no memory, and an erasure or redact it ran
   during the rollout did not know the table
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 36), so no saga can find
   what they hold. A rebuild publishes its copy of the table over it, so one running
   across the truncate brings the rows back. A truncate drops the parts at once, on every
   replica of a replicated table, with no mutation to wait for, and the loom user holds
   the grant. Each cleared question costs one synthesis on its next ask.
10. Moving to a build whose user erasure reaches what a consolidated summary of the
    user's memories fed, a roll forward after a rollback included: once the newer build
    serves alone, request again each user erasure without `purge` requested before then
    (the `user_id` rows of `loom.erasure_requests`, kept 90 days), including one the newer
    build finished: an older build's saga left the summary's history, chunks, vectors,
    graph rows and shared copies ([rolling upgrades](../architecture/rolling-upgrades.md),
    rule 37).
    The new saga also erases what the user wrote since: request it for a user with no
    live memory row, or only where that is wanted. A user purge an older build completed
    left the same rows, and no later user erasure finds them: the user's keys are gone.
    One it ran past `shared.tombstone` also left the search rows of shared copies of the
    user's own memories, whichever build finished it. A shared copy an older build
    promoted with `agent="*"` names `*` for its source agent, and no erasure of the
    user it copied may find it. List them, and review each, with `memory.demote` for one
    that holds an erased user's text:

    ```sql
    SELECT org, namespace, memory_key FROM loom.shared FINAL
    WHERE tombstoned_at IS NULL AND arrayExists(x -> splitByChar('/', x)[3] = '*', promoted_from)
    ```

11. A deployment of the Postgres authority that moves to a build keeping knowledge
    document heads in Postgres (`002_knowledge_documents.sql`), a roll forward after a
    rollback included: once the newer build serves alone, run again every erasure that
    completed while a replica of an older build served since the newer build first
    served. An older build's erasure removes no head or delivery: an erased document's
    text stays in `loom.knowledge_heads` until the erasure runs again, and a delivery it
    left is published again by the delivery worker
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 38). Do it before
    retrying a parked delivery.
12. A deployment of the Postgres authority that moves to a build keeping knowledge
    ingestion jobs (`005_knowledge_jobs.sql`) or the dataset catalog
    (`007_knowledge_datasets.sql`) in Postgres, a roll forward after a rollback
    included: once the newer build serves alone, run again every erasure that completed
    while a replica of an older build served since the newer build first served. An
    older build's erasure removes no job from `loom.knowledge_jobs` and no catalog row
    from `loom.knowledge_datasets`: the newer build's worker projects such a job back
    into `loom.knowledge_ingestions` and runs it, and the catalog rows stay until the
    erasure runs again ([rolling upgrades](../architecture/rolling-upgrades.md), rules
    40 and 42). Step 11's runs cover the heads, the jobs and the catalog rows alike; one
    run per erasure is enough. Ask again, too, each `knowledge.delete` and
    `knowledge.bulk_delete` an older build answered in that window: it removed the
    sources' datasets from `loom.datasets` alone.
13. Moving to a build that keeps document sources on any namespace, a roll forward
    after a rollback included: once the newer build serves alone, retire the sources an
    older build's `namespace.delete`, `collection.delete` or namespace erasure left
    active ([rolling upgrades](../architecture/rolling-upgrades.md), rule 44). The
    sources on a deleted namespace:

    ```sql
    SELECT s.org, s.namespace, s.name
    FROM (SELECT org, namespace, name FROM loom.knowledge_sources FINAL WHERE active) AS s
    INNER JOIN (SELECT org, namespace FROM loom.namespaces FINAL WHERE NOT active) AS n
        ON s.org = n.org AND s.namespace = n.namespace
    ```

    and the sources registered before a namespace erasure completed that it did not
    retire (one an older build ran, or one an older build added while a newer build's
    erasure ran):

    ```sql
    SELECT s.org, s.namespace, s.name, e.id
    FROM (
        SELECT org, namespace, name, active, created_at, updated_at
        FROM loom.knowledge_sources FINAL
    ) AS s
    INNER JOIN (
        SELECT id, org, completed_at,
               arrayJoin(if(scope_type = 'namespace', [scope_value],
                            if(JSONType(scope_value) = 'Array',
                               JSONExtract(scope_value, 'Array(String)'),
                               JSONExtract(scope_value, 'namespaces', 'Array(String)')))) AS namespace
        FROM loom.erasure_requests FINAL
        WHERE scope_type IN ('namespace', 'namespace_list') AND status = 'completed'
    ) AS e ON s.org = e.org AND s.namespace = e.namespace
    WHERE s.created_at <= e.completed_at AND (s.active OR s.updated_at > e.completed_at)
    ```

    For the first query, remove each listed source (`knowledge.source.remove`), or
    delete its namespace again with the newer build, which retires it. For the second,
    remove each listed source with `knowledge.source.remove` and
    `delete_documents=true`, which removes the documents it wrote back for good (it accepts a
    source already retired, by a later delete of its namespace for one), and delete with
    `memory.delete` the decision rows mined from them. A namespace erasure with the
    newer build does both, but it also erases everything written to the namespace since
    the first erasure; request it again only for a namespace nobody has written to
    since. A source registered after the erasure is not listed: the erasure never
    covered it. The second list is a worklist to act on once: a source removed as above
    stays listed, since its removal row is newer than the erasure.

    A namespace erasure an older build started and the newer build finished needs
    nothing here: its final census finds the documents and decisions its source wrote
    back and reopens their steps, so the saga completes only once they are gone.

14. Moving to a build whose namespace erasure reaches `loom.shared`, a roll forward after a
    rollback included: once the newer build serves alone, clear the promoted rows an older
    build's namespace erasure left ([rolling upgrades](../architecture/rolling-upgrades.md),
    rule 45). The query below lists each namespace that a `namespace` or `namespace_list`
    erasure in the ledger (kept 90 days) reached and that holds a promoted row, with the
    time the last one without a purge (`erased_at`) and with one (`purged_at`) ran its
    census. The statements below take rows promoted before that second, so a row promoted
    after the census stays, and so may one promoted earlier in the census's own second,
    which `promoted_at`'s whole seconds cannot tell apart; the newer build's step already
    took such a row in an erasure it ran.
    Only a `namespace_list` purges, and an older build's `namespace` row may hold the flag
    it was asked for.

    ```sql
    SELECT org, namespace,
           maxIf(counted_at, NOT purged) AS erased_at,
           maxIf(counted_at, purged) AS purged_at
    FROM (
        -- The census's time: a row promoted after it was never in the erasure's reach.
        SELECT org, ifNull(verified_at, completed_at) AS counted_at,
               scope_type = 'namespace_list' AND purge AS purged,
               arrayJoin(if(scope_type = 'namespace', [scope_value],
                            if(JSONType(scope_value) = 'Array',
                               JSONExtract(scope_value, 'Array(String)'),
                               JSONExtract(scope_value, 'namespaces', 'Array(String)')))) AS namespace
        FROM loom.erasure_requests FINAL
        WHERE scope_type IN ('namespace', 'namespace_list') AND status = 'completed'
    )
    -- Only a namespace that holds a promoted row has anything to clear.
    WHERE (org, namespace) IN (SELECT org, namespace FROM loom.shared)
    GROUP BY org, namespace
    ```

    For each, run what the newer build's step runs, over every version promoted before the
    erasure's census, a version a later promotion of the same key hides from `FINAL`
    included. Where `purged_at` is set, delete them:

    ```sql
    ALTER TABLE loom.shared DELETE
    WHERE org = '<org>' AND namespace = '<namespace>' AND promoted_at < '<purged_at>'
    SETTINGS mutations_sync = 2
    ```

    and where `erased_at` is set, tombstone the live ones left:

    ```sql
    ALTER TABLE loom.shared UPDATE tombstoned_at = toDateTime('<the time you run it>')
    WHERE org = '<org>' AND namespace = '<namespace>' AND tombstoned_at IS NULL
      AND promoted_at < '<erased_at>'
    SETTINGS mutations_sync = 2
    ```

    The setting waits for each statement on every replica. The time is written as a
    literal, as the step binds it, because a replicated table refuses a mutation that calls
    a non-deterministic function such as `now()`. A namespace erasure requested
    before the ledger's 90 days is not listed, and the promoted rows it left cannot be told
    apart from a live namespace's; they stay as the older build left them.

15. Moving to a build where every CLI command declaring an org (a code-index command, an
    import) checks its deployment: under either authority its ClickHouse user needs
    `SELECT` on `loom.storage_authority`, and the command refuses against a deployment that
    records another authority. Under the Postgres authority it also needs `LOOM_PG_DSN`
    and reads the cell state (with `LOOM_CELL` unset, on a session of its own). With
    `LOOM_CELL` set, a command that writes for no org but changes the cell's stores
    (`loom settings set`, `loom secrets reseal`, `loom code compact` and the rest) or
    revokes access checks its deployment the same way and reads the cell's `first` row on
    a session of its own. Grant the Postgres role it connects as:
    - with `LOOM_CELL` unset, `USAGE` on schema `loom`, `SELECT` on `loom.cell_first`,
      `loom.tenancy_mode` and `loom.authority`, `SELECT (updated_at)` on `loom.cell_self`
      and `SELECT (since)` on `loom.tenancy` (the column grants keep the fingerprints and
      the orgs out of its reach), and a `CONNECTION LIMIT` at least what one process can
      open ([connection budget](postgres.md#connection-budget)) times the number of such
      commands that run at once, since each opens its own pool and sessions for its writes
      (the state read retries a full limit briefly, then refuses);
    - with `LOOM_CELL` set, the same with `SELECT` on `loom.cell_self` and `loom.tenancy`
      in full, and, to record a new org while the first cell is `recording`, `INSERT` on
      `loom.tenancy` and `UPDATE (since)` on `loom.tenancy_mode`; revoke both with
      `LOOM_CELL_ROUTER_TOKEN` when the cell attaches. Its document bucket settings
      (`LOOM_DOCUMENT_S3_BUCKET`, `LOOM_DOCUMENT_S3_PREFIX`) equal the servers'.

    A write that a role holding only the column grants makes on a cell past `recording` is
    refused as a permission error (SQLSTATE 42501) rather than `LT001`.

16. Before a first cell's attach, every CLI and CI image runs a build with that state read,
    and every CLI that writes for an org has `LOOM_CELL` set. A CLI publishes no instance
    or cell heartbeat for attach to read, so attach cannot check either, and a CLI of an
    older build is not refused on an `enforced` cell
    ([cells](../architecture/cells.md#failure-modes)).

17. Moving to a build whose first-cell processes read their cell's state from the router on
    a timer: every router replica (`loom router serve`) runs this build before any cell's
    processes do. Each process of a prepared first cell asks the router's state route from
    its first cell-state read until it reads `serving`, and a router of an earlier build
    reads the directory on every such call: about one read per server process per
    `min(LOOM_INSTANCE_HEARTBEAT_SECONDS, LOOM_TENANCY_MODE_CACHE_S)`, so 1,600 reads a
    second for a thousand pods of eight workers at the defaults; a router of this build
    answers them from one read per replica per `LOOM_ROUTER_DIRECTORY_CACHE_S`
    ([cells](../architecture/cells.md#the-heartbeats-keys)).

18. Before a first cell's attach, once `LOOM_CELL` is set on every process and every CLI and
    CI configuration of the cell (step 16), rotate the ClickHouse credential they write
    with: a new user or password for the cell's servers and CLIs, the old one dropped. A
    CLI publishes no instance or cell heartbeat for attach to read, so attach cannot see a
    job still configured with `LOOM_CELL` unset; the rotation cuts off any the rollout
    missed before it can write an org's rows
    past attach's last scan. Name the new user with `--ch-allow-user`
    ([attaching a cell](./cell-attach.md)).

19. Moving to a build whose erasure reaches the usage labels' principal and run
    (`120_usage_label_provenance.sql`), a roll forward after a rollback included: once the
    newer build serves alone, run again each erasure that completed while a replica of an
    older build served since the newer build first served. An older build's saga does not
    know the label columns and its census does not count them, so it verifies clean while a
    user erasure leaves the user's principal and run on the labels the newer build stamped
    in `loom.memory_usage_events`, and a namespace erasure leaves the namespace's events
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 72). As in step 10, a
    user erasure requested again also erases what the user wrote since. This counts the
    labels one user's principal is still on, for each spelling the erasure covers, where
    `<person>`, `<end user>` and `<service account>` are `human:<spelling>`,
    `human:user:<spelling>` and `process:<spelling>` (a service-account token under the
    user's spelling, such as a trusted caller acting for the user or a
    `loom mint-token --subject <spelling>` token), case-folded as a label stamps them
    (`python3 -c 'print("human:<spelling>".casefold())'`). ClickHouse's `lowerUTF8` is not
    case folding: it keeps `ß`, and lowers a capital sigma at a word's end to `ς`.

    ```sql
    SELECT count() FROM loom.memory_usage_events
    WHERE org = '<org>' AND actor IN ('<person>', '<end user>', '<service account>')
    ```

20. Moving to a build whose SCIM user delete erases the user's worker sources: once the
    newer build serves every replica, send again each delete an older replica answered
    409 ([rolling upgrades](../architecture/rolling-upgrades.md), rule 73). The older
    build answers it for a user who owns worker sources and finishes none of the user's
    source erasure, and the 409 is not retryable, so a provider does not send it again.
    Send `DELETE /scim/v2/Users/<id>` again with the SCIM token for every delete the
    older build answered 409. The query below lists the deleted users whose recorded
    subject itself owns a worker source; an owner a verified alias ties to a deleted
    user is found only from those refused deletes. A delete sent again for a deleted user
    finishes the erasure and answers 404.

    ```sql
    SELECT DISTINCT u.id FROM loom.scim_users AS u FINAL ARRAY JOIN u.subjects AS subject
    WHERE u.deleted = 1 AND subject IN (
        SELECT owner_subject FROM loom.knowledge_sources
        WHERE source_kind = 'mcp' OR kind = 'mcp' OR credential_mode = 'worker')
    ```

21. Moving to a build whose first cell lets the router place created orgs on later cells:
    every `loom router serve` replica runs it before any first cell's processes do. A first
    cell of that build sends `any_cell` on every create, which a router of the build before
    answers 400, so out of order every `org.create` and every verified self-service sign-up
    on that first cell answers 400 until the last router replica runs it, and nothing is
    written. Every later cell runs it before the first cell too: a later cell of the build
    before refuses `org.update(remove_org_admin)` as not the first cell, while the first
    cell of this build answers 409 and names the org's own cell, so out of order no cell
    revokes an org admin of a created org placed on that later cell until it runs this
    build. A first cell of the build before sends no `any_cell`, and the router keeps its
    creates on the first cell. The next release treats every create as `any_cell` and
    ignores the key, and requires every first cell on this build first; the release after it
    drops the key ([where new orgs go](../architecture/cells.md#where-new-orgs-go)).
22. A deployment of the Postgres authority that moves to a build writing the `unmarked`
    hint rows of `loom.memory_refusals` (`031_memory_refusals_unmarked.sql`) upgrades
    from v1.4.2 or later, and never rolls back to v1.4.1 or older afterwards. Those
    builds store a deleted text longer than eight tokens without its `anchored` mark,
    and the migration that gives each such row its hint runs once, before the newer
    build serves: a row an older build stores after it has no hint
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 185). From v1.4.1 or
    older, upgrade to v1.4.2 first, except by [the full stop](#the-full-stop-from-14).
23. Moving to a build whose every erasure deletes its scope's rows: once the newer build
    serves alone, a roll forward after a rollback included, run
    `loom erasure-re-verify --purge` and then `loom erasure-re-verify --purge --resume`
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 249). An older build
    tombstoned the rows of an erasure that did not ask for `purge`, and of every
    single-namespace erasure, so the rows' content stayed in the tables. The run counts
    the rows each such saga stamped and deletes them, and nothing written since
    ([maintenance](./maintenance.md#erasure)).
24. Moving to a build with the document anchor worker (`code_doc_anchors` and
    `code_doc_anchors_reconcile`, on by default with `LOOM_CODE_DOC_ANCHORS_ENABLED`;
    migration `222_document_marks.sql`): once it serves, its reconcile parses again every
    document that has no parse record or an older one, one page of each org at a time,
    and raises no mark while doing so. Plan on about 2 hours at 500,000 documents and 35
    hours at 10 million; a large org's anchor baselines finish some hours after. Each
    org's first cycle pages on its own, its trunks' namespaces first, so a large org's
    backfill holds no other org back.
    The `document_anchors_behind` health problem and the
    `loom.knowledge.anchor_repos_behind`, `anchor_repos_failing` and
    `anchor_mark_lag_p95_seconds` gauges start with it. The previous build has no erasure
    step for the three mark tables: step 7's re-verify deletes their rows in each
    erasure's scope with the parse records and anchors
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 253).
25. Moving to a build with the content checks (`near_duplicate_sections`,
    `document_over_budget`, `section_over_budget`; migration
    `232_document_check_columns.sql`): its reconcile parses every document again to store
    its sizes, as in step 24, and until then the budget findings count it as not checked.
    Under the Postgres memory authority, a write the previous build commits during the
    rollout drops a document's `check: false`: once every process runs the new build, set
    it again with `knowledge.update_metadata` on the documents that need it
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 279).
26. Moving to a build with the vector index memory budget: the settings
    `knowledge_vector_index_max_namespaces_per_org`,
    `memory_vector_index_max_namespaces_per_org` and `memory_vector_index_min_rows` are
    gone, and an override of one is logged and ignored. A cap of 0 turned its index off.
    A deployment that kept the document index off with
    `knowledge_vector_index_max_namespaces_per_org: 0` sets
    `vector_index_memory_budget_bytes` to 0 in its configuration before the upgrade,
    which turns both indexes off (the build before logs and ignores the key); otherwise
    the new build builds every document namespace whose method row says `hnsw`, while the
    build before copies no vector into that index and drops it again. The memory cap was
    0 by default, so by default the memory index built nothing: a deployment that kept
    only the memory index off leaves the budget alone and runs the `brute_force`
    statement below. One budget,
    `vector_index_memory_budget_bytes` (unset: 80% of each replica's
    `vector_similarity_index_cache_size`), bounds every graph of both indexes, counted at
    its loaded bytes, which are larger than the bytes on disk the build before counted.
    Indexes that are ready keep serving, but a build that fit before may now be `held`
    until there is room: read `loom.vector_index.budget_used_bytes` against
    `loom.vector_index.budget_bytes` after the first pass, and raise the budget or the
    cache, or set a namespace to `brute_force`. At most two builds of an index that has
    never been ready run at once, one per org (`vector_index_builds_in_flight` and
    `vector_index_builds_in_flight_per_org`); the others wait `queued`. The memory index
    no longer picks its namespaces: those it indexed keep their index, and no other is
    indexed. Set the new settings on a replica of the new build: the build before
    refuses a setting it does not know
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 507).

    A memory cap of 0 left the method rows of the namespaces it had indexed at `hnsw`:
    the new build builds them again, and their graphs take room in the budget though no
    search reads the memory index. To keep the document index on and the memory index
    off, write `brute_force` over every memory method row, before the upgrade while the
    memory cap is 0, or once no process runs the build before (which writes method rows
    while its cap is above 0; the new build writes none):

    ```sql
    INSERT INTO loom.memory_vector_state
        (org, namespace, slot, value, detail, actor, written_at)
    SELECT org, namespace, 'method', 'brute_force', '{}', 'operator',
           greatest(now64(3), written_at + toIntervalMillisecond(1))
    FROM loom.memory_vector_state FINAL
    WHERE slot = 'method' AND value = 'hnsw'
    ```

    Each row is newer than the one it replaces. Once every writer and search has read
    them, the `memory_vector_index` worker drops each memory index, as for a document
    namespace set to `brute_force`; `SELECT count() FROM loom.memory_vectors` then
    answers 0.

27. Moving to a build that follows vocabulary code refs (`ontology_code_refs` and
    `ontology_code_refs_reconcile`, on by default with `LOOM_ONTOLOGY_CODE_REFS_ENABLED`;
    migration `316_ontology_code_refs.sql`): within an hour of the first replica serving
    it, the reconcile pass resolves each code ref an accepted entry stores at its
    repository's indexed head and writes its row, and the next slice of the follow takes
    its baseline there. A change made to the code before the upgrade flags nothing; one
    made after flags the entry as possibly stale in `loom ontology stale` and the
    `stale_term` worklist kind. Until every live replica runs the migration, a register
    that sends `code_refs` answers 503 `rollout_incomplete`
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 588).

While a migration applies, the old build keeps serving: every migration is additive.
The rules that let the two builds serve side by side are in
[rolling upgrades](../architecture/rolling-upgrades.md).

## The full stop from 1.4

Upgrading from 1.4 to the first release after it stops every process of the old build before
any process of the new one starts, under the ClickHouse authority and the Postgres authority
alike. A patch carries no migration, so every 1.4 build, v1.4.0 to v1.4.2, ends at migration
119, the `schema_version` its processes write into `loom.instances`, and the release after
the line starts at 120. The new build's first boot applies the migrations, as on any
upgrade. The rolling-upgrade
[rules](../architecture/rolling-upgrades.md#the-first-release-after-14-needs-a-full-stop)
spread some changes over several releases, and that release ships them whole, so a 1.4
process serving beside it would read tables the new build no longer writes. Nothing serves
from the stop until the first new process is ready. Later releases roll again.

The full stop starts from any 1.4 build. Step 22 of the upgrade procedure, which asks a
deployment of the Postgres authority to start from v1.4.2, does not apply to it: that step
guards against rows a v1.4.1 or older process stores after its migration, none runs then,
and the rollback below returns to a backup taken before it. From a release before 1.4,
upgrade to v1.4.2 first with the [upgrade procedure](#upgrade-procedure), which runs the
[memory writer fence cutover](#memory-writer-fence-cutover) these steps leave out.

1. While the old build serves, run steps 1 and 2 of the
   [upgrade procedure](#upgrade-procedure). Leave a refusal that waits for a pending file,
   as step 2 there describes, until after step 5: no 1.4 process may serve on the new
   build's schema. From 1.4, migration 272's rebuild of `operator_edges` needs the column
   migration 257 adds, and the command migration 200's check names past a million turns
   needs the table migration 199 creates. After step 5, clear each with step 2's
   `loom migrate --target` from the new build, then run the dry run again until it passes.
   Size the stop first: past a million turns, which this counts as migration 200's check
   does (name the database `LOOM_CH_DATABASE` sets), the stop also lasts
   `loom lexical-stats-rebuild --backfill`, about 180 minutes per 100 million turns:

   ```sql
   SELECT sum(rows) FROM system.parts
   WHERE active AND database = 'loom' AND table IN ('conversations', 'memory_evidence')
   ```

   Under the Postgres authority, also list the unfinished erasures whose scope is a
   namespace list or of a type the new build does not know:

   ```sql
   SELECT org, id, scope_type, scope_value
   FROM loom.erasure_ledger
   WHERE completed_at IS NULL
     AND scope_type NOT IN ('user_id', 'namespace', 'session', 'speaker')
   ```

   A `namespace_list` value is a JSON array of namespace names, or an object with a
   `namespaces` array. While an unfinished row holds a scope type the new build does not
   know, or a namespace list that does not read so, the new build's first boot stops before
   its first copy, its log naming the row's org, and nothing serves until the row is
   corrected: correct it before step 3.

   Under the Postgres authority with `LOOM_DOCUMENT_S3_BUCKET` set, give the server's
   credentials `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject` and `s3:ListBucket` on
   `<document_s3_prefix>-offloads/` and `<document_s3_prefix>-scip/` too, beside
   `<document_s3_prefix>/`: with `LOOM_DOCUMENT_OBJECT_STORE=s3` the new build keeps context
   offloads' bytes and compiler-tier upload parts there ([where originals are
   stored](../features/knowledge.md#where-originals-are-stored)), and with either store it
   lists and deletes under both roots. Without them every user or namespace erasure, org
   deletion and `loom cell prepare` fails, and with `s3` every `context.offload` answers 503
   and a compiler-tier upload fails.

   With cells, a 1.4 router refused only two cells' prefixes that nest in a bucket of the
   same name, and the new build's cells also write under `<prefix>-scip/` and
   `<prefix>-offloads/`. List the pairs that then share objects, against the router's
   database:

   ```sql
   SELECT a.cell, a.is_first, a.state, a.placed, a.bucket_prefix,
          b.cell, b.is_first, b.state, b.placed, b.bucket_prefix
   FROM loom_router.cells a
   JOIN loom_router.cells b ON a.bucket = b.bucket AND a.cell <> b.cell
   CROSS JOIN unnest(ARRAY['-scip', '-offloads']) AS s(suffix)
   WHERE a.bucket <> ''
     AND (a.bucket_prefix = b.bucket_prefix || s.suffix
          OR starts_with(a.bucket_prefix, b.bucket_prefix || s.suffix || '/'))
   ```

   The two cells of a pair then share a root, where one of them can delete the other's
   objects as its own. While a later cell (`is_first` false) of a pair is `attaching` with
   no placement (`placed` 0), back that cell out ([fenced state
   cleanup](cell-control.md#clear-a-registered-unattached-cells-state), then
   `loom cell remove --cell <cell>`) and prepare it again under a prefix the query then no
   longer lists. Any other pair has no fix, since a cell's prefix never changes after
   prepare: keep that router and its cells on 1.4.

   Deployments in one bucket that no one router compares (two without a router, cells of two
   routers, or a cell and a deployment outside its router) pair the same way when one's
   prefix equals, or lies under, the other's `<prefix>-scip` or `<prefix>-offloads`, unless
   both run ClickHouse-only, which lists and writes neither root until it moves to the
   Postgres authority. Which of the two can then delete the other's objects depends on the
   case and on each one's document store; treat every such pair as sharing objects, though
   not every one does. Check those by hand. Back out a later cell of such a pair that is
   still `attaching` with no placement, as above, and prepare it again under a prefix that
   pairs with no other deployment (a first cell's prefix holds its deployment's objects,
   which a new prefix does not move). Otherwise, keep the deployment whose `<prefix>-scip`
   or `<prefix>-offloads` holds the other's prefix on 1.4, and for a cell its router and
   that router's cells. The other may upgrade: 1.4 writes nothing under either root, so the
   new build's sweeps, erasures and lifecycle rules find nothing of the deployment kept on
   1.4 there.

2. Pause the scheduled jobs and maintenance commands that run `loom` (cron jobs, CI,
   scripts), and keep the old image from starting again.
3. Stop every process of the old build, each with its grace period so it drains:
   - **Helm**, with release `loom` in namespace `loom`: scale the web Deployment to zero,
     and with `workers.enabled` the workers Deployment too (a 1.4 chart runs the workers as
     a Deployment). With the analytics export on, suspend it and delete its Jobs: a running
     export reads the tables the new build migrates, for up to three hours, and step 6
     exports again the days the stop skips. With `autoscaling.enabled` the HPA leaves a
     Deployment at zero alone, and the upgrade sets it back to `minReplicas`.

     ```bash
     kubectl -n loom scale deploy/loom --replicas=0
     # With workers.enabled:
     kubectl -n loom scale deploy/loom-workers --replicas=0
     # With analyticsExport.enabled:
     kubectl -n loom patch cronjob loom-analytics-export -p '{"spec":{"suspend":true}}'
     kubectl -n loom delete job -l app.kubernetes.io/instance=loom,app.kubernetes.io/component=analytics-export

     # Then:
     kubectl -n loom get pods -l 'app.kubernetes.io/instance=loom,app.kubernetes.io/component in (web,workers,analytics-export)'
     ```

     The last command lists no pod once every one has exited, within
     `terminationGracePeriodSeconds` (95 s by default).

   - **The installer**:

     ```bash
     docker compose --project-directory "${LOOM_INSTALL_DIR:-$HOME/.loom}" stop loom
     ```

     With `compose.yaml` from a checkout, `docker compose stop loom` there.

   - **The zero-downtime pair**: build the target for the idle colour while the old one
     serves, as step 4 does across a
     [memory writer fence cutover](#memory-writer-fence-cutover), then stop `loom-proxy` and
     both colours' web and workers containers (`docker stop -t 75`).
   - **A router**: stop its `loom router serve` replicas with the cells.
   - Any other Loom process on the same ClickHouse, such as a server run from a checkout.
4. Confirm that nothing of the old build runs. Every server and workers process beats into
   `loom.instances` every `LOOM_INSTANCE_HEARTBEAT_SECONDS` (10 s by default) and marks its
   row stopped as it exits; a row not renewed for three beats is not live. Three beats after
   the last stop this answers no row. Its interval is three default beats: with another
   `LOOM_INSTANCE_HEARTBEAT_SECONDS`, write three times that value there.

   ```sql
   SELECT host, label, build_commit, schema_version
   FROM loom.instances
   WHERE stopped = 0 AND heartbeat_at > now64(3) - INTERVAL 30 SECOND
   ```

   Under the Postgres authority, every Loom process names its sessions
   `loom-participant/<id>`, a `loom` command's included, and a build without those names
   uses `loom`. This answers no row once they are all gone:

   ```sql
   SELECT pid, usename, application_name
   FROM pg_stat_activity
   WHERE datname = current_database()
     AND (application_name LIKE 'loom-participant/%' OR application_name = 'loom')
   ```

   A router's sessions on the directory's database (`LOOM_ROUTER_PG_DSN`) are named
   `loom-router`: run the same check there for that name.

5. Take a backup of ClickHouse, of Postgres under the Postgres authority, and of a router's
   directory database (`LOOM_ROUTER_PG_DSN`)
   ([backup and recovery](./backup-and-recovery.md)). A rollback restores them.
6. Start the new build. Under the Postgres authority, first run the lock check of step 3 of
   the upgrade procedure until it lists no holder, then the new build's `loom migrate`: it
   also copies the document sources' sync states into Postgres and runs the first boot's
   one-time steps, which carry every ClickHouse table this release moves to Postgres, the
   learnings queue, the conversation threads, the messages' saved state, the knowledge
   reports and the corrections among them; a boot would do both under the startup probe's
   budget, and refuses to copy more than 1,000,000 conversation thread rows or saved
   messages, naming `loom migrate`. No sync state is read before their copy ends (rules 322,
   370, 561 and 572 of [rolling upgrades](../architecture/rolling-upgrades.md#the-rules)
   give the queries that size the sync states, the learnings queue, the knowledge reports
   and the corrections). The copy of the working-memory blocks and the conflict allowlist
   pairs takes about five minutes for a million live rows, and that of the similarity
   calibrations seconds; count the blocks and pairs on ClickHouse with
   `SELECT count() FROM loom.conflict_allowlist FINAL WHERE tombstoned_at IS NULL` and
   `SELECT count() FROM loom.working_memory FINAL WHERE tombstoned_at IS NULL`. The copy of
   the shared copies takes about 8.5 minutes for a million keys of `loom.shared` (an
   estimate), and the rebuild of `loom.shared` without its partition key after it about 16 s
   for a million rows, which `SELECT count() FROM loom.shared FINAL` counts. The thread copy
   prints a line per million rows, `SELECT count() FROM loom.conversation_threads` gives
   their number, and with both stores on one host it copied 1,000,000 rows in 34 seconds; a
   network between them slows it, and its first lines give the rate. The copy of the saved
   messages prints a line per million too, and
   `SELECT count() FROM loom.conversations WHERE is_saved AND tombstoned_at IS NULL` gives
   their number. A boot runs a step still open, as after a `--target` migrate, before it is
   ready, and resumes one stopped by its startup probe or a timeout from the last page it
   recorded ([how a table moves](../architecture/storage-layout.md#how-a-table-moves) says
   which steps record one). If a step fails, `loom migrate`'s error names it. The step that
   copies the originals' catalog rows and upload records ([rolling
   upgrades](../architecture/rolling-upgrades.md#the-rules), rule 417) writes one row per
   namespace and original and one per uploader of each, at about 25,000 rows a second. The
   steps that copy the document sources' registry, their push setups and the mirrors
   ([rolling upgrades](../architecture/rolling-upgrades.md#the-rules), rule 454) write one
   row per source name, push setup and mirror, and the steps of rule 460 write one row per
   pending retirement and one per exclusion list. The steps of rule 553 write the newest
   active record of each typed record key, and of each writer of a requirement, hypothesis
   or experiment key, as its head, then those records' field rows, measured at about 20,000
   heads and 28,000 field rows a second: about two minutes for a million keyed records of
   two fields each. A router runs `loom router migrate` and starts on the new build before
   the cells ([the org registry](#the-org-registry)). Then, before any process of a cell
   with `LOOM_JWT_END_USER_ISSUERS_JSON` set starts, stage the new build's fingerprint of
   its unchanged configuration, which no longer lists its end-user issuers: run the new
   build's `loom cell update --cell <cell> --config <file>` with the cell's settings and a
   file of `version: 1` alone ([rolling
   upgrades](../architecture/rolling-upgrades.md#the-rules), rule 254). Without it the
   cell's processes stay unready, their reason naming that command. A platform end-user
   issuer's token for an org placed nowhere now goes to the first cell, which places the org
   on itself, where a later cell that alone listed the issuer placed it before: set every
   platform end-user issuer on the first cell too, with the value the other cells have,
   before its processes start, or such an org's first sign-in answers 401. If the first boot
   fails or stalls, never start the old build to take the new one out, as step 3 of the
   upgrade procedure does on a rolling upgrade: the old build would serve on a partly
   migrated schema. Stop the new build as rollback step 2 does, then start it again once the
   cause is fixed, or roll back (below). Under the Postgres authority the first boot also
   copies the live tasks into Postgres before any process serves (the one-time step
   `tasks_copied`): the processes booting together share the copy, an inbox at a time and an
   inbox of more than a million row versions in 16 parts. In a local test one process copied
   about 15,000 tasks a second and four together about 35,000. Count the tasks while the old
   build serves:

   ```sql
   SELECT count() FROM loom.tasks FINAL WHERE is_deleted = 0
   ```

   Above about 5 million, raise `probes.startup.failureThreshold` and the `--timeout` below
   so the startup budget covers the copy at the rate of one process.

   Until the one-time steps that copy the service-account tokens, bots, token revocations
   and SCIM users have passed, a command that reads or writes them refuses and names
   `loom migrate`, rather than miss a row not yet copied.

   The largest copy is usually the live session refresh grants of `loom.oauth_state`. Count
   them on ClickHouse before the stop to size the startup budget:

   ```sql
   SELECT count() FROM loom.oauth_state FINAL
   WHERE record_type = 'session_refresh' AND expires_at > toUnixTimestamp(now())
   ```

   The copy reads them 5,000 a page and checks each page landed in Postgres: 400,000 took 24
   seconds, about a minute a million, on one RAM-backed Postgres and ClickHouse, so allow
   several times that on disks under load. Once Postgres holds them the boot drops their
   ClickHouse partition, so they are not left there. The SCIM users are copied whole,
   deactivated and deleted ones too, each page checked the same way: 200,000 took 8 seconds
   on the same stores.

   The one-time step that copies the repository registry into Postgres
   (`head_copied:code_repos`) rebuilds `loom.code_repos` in ClickHouse without its sealed
   fetch tokens, which only step 5's ClickHouse backup holds afterwards.

   The full stop publishes nothing: keep `LOOM_JWT_SECRET` as it is, run no
   `loom deployment publish`, and on Helm leave `mustMatchChange.publish` unchanged. Under
   the Postgres authority `loom secrets reseal` (with `--dry-run` and `--check`) refuses
   until the first boot, or `loom migrate`, has copied the signing keys, the sessions'
   refresh grants and the model provider configurations, and `loom signing-key record-root`
   until it has copied the signing keys, so a publish run before that fails. Publish a root
   change with a later upgrade, once the new build serves ([the root
   secret](./deployment.md#identity-and-authentication)).

   Under the Postgres authority, an administrator creates the `pg_repack` extension in the
   database before the first process starts ([requirements](./postgres.md#requirements)):
   the first boot seals every stored memory row under its content key and rewrites the three
   tables that hold them before it serves, which lengthens that boot by the time a
   `VACUUM FULL` of them takes
   ([content keys](../architecture/storage-authority.md#content-keys)). Raise the startup
   probe's budget (`probes.startup.failureThreshold`) to cover it where that may pass 15
   minutes: a pod stopped mid-seal keeps the pages it sealed, but starts the rewrite over.
   The volume needs room for it: the seal writes each row again, larger (the ciphertext is
   base64), beside the old row it leaves dead, and `VACUUM FULL` then writes each of
   `loom.memory_current`, `loom.memory_journal` and `loom.shared_current` anew, with its
   indexes, before it drops its old files. Plan free space of about twice the largest of the
   three tables with its indexes, plus the size of the other two; a volume that runs out
   fails the boot mid-`VACUUM FULL`.
   - **Helm**: `helm upgrade` with the new `image.tag`, `--wait` and a `--timeout` above the
     startup budget (15 minutes) plus `minReadySeconds` (the grace period, with
     `postgres.connectionBudget` set), and never with `--atomic` or a deploy tool's
     automatic rollback: like a `helm rollback`, they start old pods on that schema. The
     upgrade scales the web Deployment back and replaces the workers Deployment with a
     StatefulSet whose pods each get a claim: first set what
     [the chart's workers StatefulSet](#the-charts-workers-statefulset) asks for. Then
     resume the analytics export:
     `kubectl -n loom patch cronjob loom-analytics-export -p '{"spec":{"suspend":false}}'`.
     Export again, with `--day`, each day whose run step 3 deleted or whose scheduled time
     passed more than an hour before this resume: the CronJob skips a run that misses its
     start window (`startingDeadlineSeconds`) and does not run it later
     ([analytics export](./analytics-export.md#on-kubernetes)).
   - **The installer**: run the new release's installer. With `compose.yaml`,
     `docker compose up -d` with the new `LOOM_VERSION`.
   - **The zero-downtime pair**: `./redeploy.sh --target-commit <full sha>`. With `:7777`
     free it starts only the new colour, then the proxy pointed at it. Run
     `./redeploy.sh --rollback` only after the restore of a rollback (below): it starts the
     old colour.

7. Wait for `/v1/health` to report `status: ok` and an empty `schema.pending`, resume what
   step 2 paused, and run the steps after step 4 of the upgrade procedure that apply. A step
   that waits for the newer build to serve alone runs now. On each cell step 6 staged, run
   `loom cell update --cell <cell> --finish --wait 600`
   ([finish or revert](./cell-update.md#finish-or-revert)).

A rollback returns the stores to step 5's backups. Every write the new build accepted is
lost, and every removal it made comes back: a `memory.delete` or `memory.clear`, a
`blacklist.add`, an erasure, a `grants.revoke`, a token revocation, a subject cutoff (a bot
disable or replace, an SSO adopt, an admin revoke, an org admin removal), a SCIM
deactivation, a signing key's retirement, and the connections and crawl sources owners
removed. 1.4 has no org suspension, so an org the new build suspended serves again. Under
the Postgres authority the new build's first boot moved sign-in state out of the KeeperMap
and emptied it: a ClickHouse backup brings it back only if it carries Keeper's data, which a
`dev/backup_loom.py` dump does not (it holds MergeTree tables alone), so after a rollback
restored from one every session signs in again. Starting the old build on the new build's
schema is not a rollback for this upgrade: the release's migrations change tables 1.4 reads,
and the rules that let an older build serve on a newer schema do not hold across it. To roll
back:

1. While the new build still serves, record the removals made since step 5 of the full stop,
   to issue them again, as
   [step 1 of restoring Lite](./backup-and-recovery.md#restoring-lite) does.
2. Pause the jobs and keep the new image from starting, as step 2 of the full stop does,
   then stop every process of the new build as its step 3 does, except on Helm and the pair:
   - **Helm**: the new chart runs the workers as a StatefulSet. Scale the web Deployment to
     zero, delete the StatefulSet without its pods and claims, then its pods, and stop the
     analytics export as step 3 of the full stop does. Orphaning keeps the claims, so the
     new build's next start finds its mirrors; a scale-down would delete them
     ([the workers' claims](./kubernetes.md#the-workers-claims)). Rollback step 4 keeps them
     or frees their disks.

     ```bash
     kubectl -n loom scale deploy/loom --replicas=0
     # With workers.enabled:
     kubectl -n loom delete statefulset loom-workers --cascade=orphan
     kubectl -n loom delete pod -l app.kubernetes.io/instance=loom,app.kubernetes.io/component=workers

     # Then:
     kubectl -n loom get pods -l 'app.kubernetes.io/instance=loom,app.kubernetes.io/component in (web,workers,analytics-export)'
     ```

     The last command lists no pod once every one has exited, within
     `terminationGracePeriodSeconds` (95 s by default); start rollback step 3 only then.

   - **The zero-downtime pair**: stop only the new colour's web and workers containers
     (`docker stop -t 75 loom-<new colour> loom-<new colour>-workers`) and leave
     `loom-proxy` running: `./redeploy.sh --rollback` reloads it.
3. With every process stopped, as the checks of step 4 of the full stop confirm, and with
   sign-in on, record with the new build the token revocations, the signing keys and the
   bots: `loom revoke-token --list --json`, `loom signing-key list` and `loom bot list`
   ([after a restore](./backup-and-recovery.md#connected-account-authority-after-a-restore)),
   and keep the output until the server below has issued them again. Restore the backups of
   step 5 of the full stop. Run every command after that with the old build:
   - For cells behind a router, start the 1.4 router on its restored directory before any
     cell. For each cell, close it if it is open (`loom cell limit --cell <cell> --closed`)
     and run `loom cell restore --cell <cell>` with the router operator credential, as
     [step 3 of restoring one store](./backup-and-recovery.md#restoring-one-store) does: it
     checks the cell's stores against the directory and copies its placements back.
   - End the connected-account authority the backups bring back:
     `python dev/restore_connected_accounts.py`, then the same with `--apply`, under either
     authority, since `loom reconcile`, which runs it after a restore of one store, refuses
     `--restored both`.
   - Start the server with its workers off (`LOOM_BACKGROUND_WORKERS=off`) on an address no
     client uses, issue again what rollback steps 1 and 3 recorded, as
     [after a restore](./backup-and-recovery.md#connected-account-authority-after-a-restore)
     says, and stop it. 1.4 has no org admin removal: send an `org_admin` row as a `scim`
     row is sent, by `POST /v1/admin/revoke_subject` with `issued_before` set to now.

   Each path runs those commands so:
   - **Helm**: each in a Job made from the web pod's spec, as
     [restoring one store](./backup-and-recovery.md#restoring-one-store) runs the reconcile:
     the record while the release is on the new build, the rest after a `helm upgrade` to
     the old release's chart, `image.tag` and values, with the restored services' hosts if
     the restore made new ones, and with
     `--set replicaCount=0 --set workers.replicaCount=0 --set autoscaling.enabled=false`, so
     no pod starts. `loom cell limit` and `loom cell restore` also need
     `LOOM_ROUTER_OPERATOR_TOKEN`, as there: pass its Secret and key after the command. With
     no command, the Job runs the server, which the Service does not select:

     ```bash
     # job NAME [COMMAND [SECRET KEY]]: the web pod's spec with its workers off, plus
     # LOOM_ROUTER_OPERATOR_TOKEN from KEY of SECRET if given; no COMMAND runs the server.
     job() {
       kubectl -n loom get deploy/loom -o json | jq --arg name "$1" --arg cmd "${2-}" \
           --arg secret "${3-}" --arg key "${4-}" '
         {apiVersion: "batch/v1", kind: "Job", metadata: {name: $name}, spec: {
           backoffLimit: 0, template: {metadata: {labels: (.spec.selector.matchLabels
             | .["app.kubernetes.io/component"] = "reconcile")},
           spec: (.spec.template.spec | .restartPolicy = "Never" | .containers |= [.[0]
             | del(.livenessProbe, .readinessProbe, .startupProbe)
             | .env = ([(.env // [])[] | select(.name != "LOOM_BACKGROUND_WORKERS")]
                 + [{name: "LOOM_BACKGROUND_WORKERS", value: "off"}])
             | if $secret == "" then . else .env += [{name: "LOOM_ROUTER_OPERATOR_TOKEN",
                 valueFrom: {secretKeyRef: {name: $secret, key: $key}}}] end
             | if $cmd == "" then . else .command = ["sh", "-c", $cmd] end])}}}' \
         | kubectl -n loom apply -f -
     }
     job loom-rollback-record 'loom revoke-token --list --json && loom signing-key list && loom bot list'
     kubectl -n loom logs -f --pod-running-timeout=10m job/loom-rollback-record
     kubectl -n loom wait --for=condition=complete --timeout=10s job/loom-rollback-record
     kubectl -n loom logs job/loom-rollback-record > rollback-record.txt
     # After the restore and the helm upgrade to the old release, for each cell:
     job loom-cell-restore 'loom cell restore --cell <cell>' <operator-secret> <key>
     kubectl -n loom logs -f --pod-running-timeout=10m job/loom-cell-restore
     # Then:
     job loom-rollback-cleanup 'python dev/restore_connected_accounts.py'
     kubectl -n loom logs -f --pod-running-timeout=10m job/loom-rollback-cleanup
     job loom-rollback-serve
     kubectl -n loom port-forward job/loom-rollback-serve 7799:7777
     ```

     Follow each Job and delete it once it is done, as the reconcile Job's notes there say,
     before a second run under its name, such as the cleanup's with `--apply`. Deleting the
     record's Job deletes its log: save it to `rollback-record.txt` first, once the `wait`
     shows the Job complete. The server answers on `localhost:7799` until it is deleted
     (`kubectl -n loom delete job loom-rollback-serve`).

   - **The installer**: the record runs in the new image, before the old installer, and
     exits non-zero if one listing fails:

     ```bash
     dir=${LOOM_INSTALL_DIR:-$HOME/.loom}
     docker compose --project-directory "$dir" run --rm --no-deps -T loom \
       sh -c 'loom revoke-token --list --json && loom signing-key list && loom bot list' \
       > rollback-record.txt
     ```

     After the restore, follow
     [downgrading an installer install](#downgrading-an-installer-install), with
     `LOOM_SKIP_START=1` in front of `sh`, so the old installer writes its stack files and
     starts nothing. The old image ships `dev/`: run the cleanup with
     `docker compose --project-directory "$dir" run --rm --no-deps loom python dev/restore_connected_accounts.py`.
     For the server, add `LOOM_BACKGROUND_WORKERS=off` and a `LOOM_PORT` no client uses to
     `.env`, in place of any `LOOM_PORT` line there, and run
     `docker compose --project-directory "$dir" up -d`. With `compose.yaml` from a checkout,
     run the same in the old release's checkout, with its `LOOM_VERSION` in `.env`.

   - **The zero-downtime pair**: in the checkout, run the record in the new colour's image,
     saved to `rollback-record.txt` as on the installer, and the cleanup in the old
     colour's, as `redeploy.sh` starts a colour:

     ```bash
     LOOM_COLOUR=<colour> LOOM_COLOUR_PORT=<its port> docker compose -p loom-<colour> \
       --env-file .env -f dev/docker-compose.colour.yml run --rm --no-deps -T loom <command>
     ```

     For the server, `docker start loom-<old colour>`: that web container runs with its
     workers off, on a loopback port the proxy does not point at.

4. Start the old build. On Helm, run the `helm upgrade` of rollback step 3 again without its
   three `--set` overrides, then resume the analytics export and export again the days it
   skipped, as step 6 of the full stop does. The old chart's workers keep their cache on pod
   storage, so the claims that rollback step 2 kept stay unused until a later upgrade's
   StatefulSet adopts them. To free their disks (`workers.claim.size` each), delete them:
   `kubectl -n loom delete pvc -l app.kubernetes.io/instance=loom,app.kubernetes.io/component=workers`.
   That frees the disks only on a StorageClass with `reclaimPolicy: Delete`. With `Retain`,
   the released volumes keep the mirrors and the transfer scratch, which nothing sweeps,
   until they and their disks are deleted too
   ([the workers' claims](./kubernetes.md#the-workers-claims)). On the installer, put back
   the `.env` lines rollback step 3 changed and run
   `docker compose --project-directory "$dir" up -d`. On the pair,
   `./redeploy.sh --rollback` starts the stopped old colour. Once it serves, reopen each
   cell that rollback step 3 closed (`loom cell limit --cell <cell> --open`, on Helm in a
   `job` with the operator Secret), and resume what rollback step 2 paused, on the old
   image.

## Proposals stored as active rows

A build that holds every [proposal](../features/memory/writing.md#proposals) for review
stores each `memory.set(proposed=true)` as `proposed`, whatever its type or sensitivity. A
build without that hold stores such a write as an ordinary active row when its type is
`episodic` or `profile`, or when its value is labelled `high`: `status = 'active'`,
`requires_review = 0`, served with no review. An upgrade rewrites no stored row, so those
rows stay served. This procedure lists them in one namespace after an upgrade.

No store holds the `proposed` argument as a column. A request event keeps a digest of the
whole argument object (`args['_sha256']`, `server/observability/event_args.py`), which
proves the argument only for a write whose arguments can be rebuilt exactly. So the
statements list candidates: the served rows of those kinds that a write of such a build
created. They read keys, ids, types, labels and writers, never a value, and write nothing.
They are an operator's read on the database, outside Loom's API and its tenant check: bind
`org` and `ns` every time.

### Which builds hold every proposal

One write tells the builds apart. In a namespace made for the check:

```bash
loom call memory.set memory_key=review-probe memory_type=episodic value=probe proposed:=true --namespace <scratch>
loom call memory.delete memory_key=review-probe --namespace <scratch>
```

The write answers `"status": "proposed"` on a build that holds every proposal for review
and `"status": ""` on one that does not. `/v1/health` reports the serving build's
`build_commit`, and every request event records it.

### The oldest event and the builds

The first statement answers one row for each build commit the namespace's events name.
The first row's `first_event` is the oldest event the namespace still holds:

```sql
SELECT build_commit,
       min(ts) AS first_event,
       max(ts) AS last_event,
       count() AS events
FROM loom.agent_events
WHERE org = {org:String} AND namespace = {ns:String}
GROUP BY build_commit
ORDER BY first_event
```

Take two values from it for the next statement:

- `fixed_builds`: the commits that pass the check above. Every other recorded commit
  counts as a build that does not hold every proposal, and an empty list counts every
  recorded commit so.
- `fixed_since`: for events whose build was not recorded (`build_commit = ''`), the time
  from which only builds that pass the check served writes, in UTC. Bind any time when no
  such row is listed.

The statements answer `first_event`, `last_event`, `created_at` and `updated_at` in the
ClickHouse server's time zone. Run each with `--session_timezone=UTC` on the command line
to read them in UTC, the zone the time parameters are bound in.

### Candidates the events name

A write's event names the row it wrote in `args['out_memory_id']`. `memory.pin` is read
beside `memory.set` because it shares the write path and takes `proposed` too:

```sql
SELECT agent, user_id, session_id, memory_key,
       toString(memory_id) AS memory_id,
       memory_type, sensitivity, actor, created_at, updated_at
FROM loom.memory FINAL
WHERE org = {org:String} AND namespace = {ns:String}
  AND tombstoned_at IS NULL
  AND status IN ('active', 'conflicted')
  AND requires_review = 0
  AND (memory_type IN ('episodic', 'profile') OR sensitivity = 'high')
  AND ({any_writer:UInt8} = 1 OR actor IN (
        SELECT actor FROM loom.memory_versions
        WHERE org = {org:String} AND namespace = {ns:String}
          AND status = 'proposed' AND actor != ''))
  AND toString(memory_id) IN (
        SELECT args['out_memory_id'] FROM loom.agent_events
        WHERE org = {org:String} AND namespace = {ns:String}
          AND operation IN ('memory.set', 'memory.pin') AND success
          AND build_commit NOT IN {fixed_builds:Array(String)}
          AND (build_commit != '' OR ts < {fixed_since:DateTime64(3, 'UTC')}))
ORDER BY created_at, memory_key
```

`any_writer = 0` keeps the rows of writers that hold a proposed version in the namespace,
from any time: a writer that never proposes did not send `proposed`, and its plain writes
are left out. A writer whose every proposal was of the kinds above, and which stopped
writing before the upgrade, holds no proposed version; `any_writer = 1` lists every
writer and finds it. The writer compared is the one that wrote the row's newest version
(`memory.set` and `memory.pin` stamp their caller), so a row that a principal with no
proposed version has set or pinned since is also found only with `any_writer = 1`. Save
the statement to a file and bind its parameters on the command line:

```bash
clickhouse-client --session_timezone=UTC --param_org='<org>' --param_ns='<namespace>' \
  --param_fixed_builds="['<commit>']" --param_fixed_since='<YYYY-MM-DD hh:mm:ss>' \
  --param_any_writer=0 --queries-file stored-active.sql
```

### Candidates by time and writer

The statement above cannot see a period whose events are gone, nor a write that made no
request. Events are kept `LOOM_RETENTION_AGENT_EVENTS_DAYS` days, or the namespace's
`retention_days` when it sets one (with neither, for good), and an erasure scrubs them.
The server's own steps that propose make no request event:
the session contrast step writes as `process:session_contrast`. A mirror's events are
kept in `loom.agent_events_private` and name no key or id. For those, the third statement
replaces the event condition with the versions written in a period, `since` to `until` in
UTC:

```sql
SELECT agent, user_id, session_id, memory_key,
       toString(memory_id) AS memory_id,
       memory_type, sensitivity, actor, created_at, updated_at
FROM loom.memory FINAL
WHERE org = {org:String} AND namespace = {ns:String}
  AND tombstoned_at IS NULL
  AND status IN ('active', 'conflicted')
  AND requires_review = 0
  AND (memory_type IN ('episodic', 'profile') OR sensitivity = 'high')
  AND ({any_writer:UInt8} = 1 OR actor IN (
        SELECT actor FROM loom.memory_versions
        WHERE org = {org:String} AND namespace = {ns:String}
          AND status = 'proposed' AND actor != ''))
  AND memory_id IN (
        SELECT memory_id FROM loom.memory_versions
        WHERE org = {org:String} AND namespace = {ns:String}
          AND updated_at >= {since:DateTime('UTC')} AND updated_at < {until:DateTime('UTC')}
          AND status IN ('active', 'conflicted') AND requires_review = 0
          AND (memory_type IN ('episodic', 'profile') OR sensitivity = 'high'))
ORDER BY created_at, memory_key
```

It takes `--param_since` and `--param_until` in place of `--param_fixed_builds` and
`--param_fixed_since`. A row pinned or tagged after the period still matches by its
version written in the period; `any_writer = 0` then compares the writer of the newer
version.

### What the lists hold and prove

- Every row of the shape above that the events (second statement) or the period (third
  statement) cover is listed, and no proposal held for review is: a held proposal has
  `requires_review = 1`.
- A plain write of the same kind, by a listed writer, from a build that does not hold
  every proposal, is listed too. So is a row that a sensitivity sweep labelled `high`
  after it was written, and a row that was rejected, proposed again and accepted since;
  `memory.history` shows the acceptance.
- An empty list from the second statement proves nothing before the oldest event of the
  first statement. For that time the third statement is the read, and its list is wider.
- The second statement does not see a write that made no request event. Run the third
  over the whole time before `fixed_since` to include the server's own proposing steps.
- Under the Postgres memory authority the statements read ClickHouse's copy of the
  committed rows. Run them when `/v1/health?include=postgres` reports no parked delivery:
  a parked revision is missing from the copy ([Postgres](./postgres.md)).

### What to do with each row

Keep it when the fact is one the namespace would have accepted: it stays served and
nothing is written. Otherwise put it back under review, as
[independent proposal approval](../architecture/rolling-upgrades.md#independent-proposal-approval)
describes:

1. Read the complete value with `memory.get`, under the row's `agent`, `user_id`,
   `session_id` and `memory_key`. The read of a `high` row is
   [audited](../architecture/security.md#sensitivity).
2. Mark the row rejected with `memory.reject`, under the row's `agent`, `user_id` and
   `memory_key`. The reject covers the key's live rows in every session of that agent and
   user: read each of them first (step 1) and propose each again (step 3).
3. Write the complete value as a proposal with `memory.set(proposed=true)`, under the same
   identity and key. A key that another identity of the namespace holds as an accepted
   fact answers 409 `KEY_HOLDS_FACT`: write the proposal under a new key.

The proposal then waits for an administrator other than the one who proposed it. Do not
clear the review bit by hand, and do not treat a passing grade as approval. The statements
change no row: each of these steps is a person's call through an operation, with its
audit.

## Rollback

From the first release after 1.4 back to 1.4, roll back as
[the full stop](#the-full-stop-from-14) says: restore the backup taken during the stop.

Redeploy the previous image; with the pair, `./redeploy.sh --rollback`. Before rolling
back to a build without the document vector index, turn the indexes off and wait until
their tables are empty: an erasure that build runs does not reach the index's rows. Set
`vector_index_memory_budget_bytes` to `0` (`loom settings set`, or
`LOOM_VECTOR_INDEX_MEMORY_BUDGET_BYTES=0` and a restart), then run
`SELECT count() FROM loom.chunk_vectors` and `SELECT count() FROM loom.memory_vectors`
until both answer 0; the index builds drop each index about 90 seconds after they read
the setting, and need the `knowledge_vector_index` and `memory_vector_index` workers
running. The chosen methods stay stored, and each index is built again once the newer
build serves alone and the budget is unset
([rolling upgrades](../architecture/rolling-upgrades.md), rules 141 and 173). A rollback
to a build that has the indexes but not the memory budget needs no step: that build
reads its own namespace caps, ignores the budget's settings, and begins every `queued`
or `held` build again under its cache check (rule 507). A build held under the budget
may then be built, or fail for the cache, there. Before rolling back to a build without
`LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS` while it is above 0, set it to 0 on every
running process and wait until the table carries no TTL (rule 231):

```sql
SELECT position(engine_full, ' TTL ') > 0 AS has_ttl FROM system.tables
WHERE database = 'loom' AND name = 'memory_usage_events'
```

Then delete the rows the readers had left out, with `<days>` the value it had, and roll
back once the delete has finished:

```sql
DELETE FROM loom.memory_usage_events
WHERE credited_at < now() - INTERVAL (<days> - 1) DAY
```

Before rolling back to a build that cannot read a saved local embedder, local LLM or
embedding-only configuration, reset the model settings to the
environment (Admin › Models, or `POST /v1/admin/models/reset`), once any model change in
progress has finished: a queued, validating, rebuilding or failed change refuses the
reset. A failed one is retried (Retry rebuild in Admin › Models, or
`POST /v1/admin/models/retry`) until it commits, or discarded when it never switched
stored vectors (Discard change, or `POST /v1/admin/models/discard`). The reset compares the saved model with
the environment each process started with, not an edited `.env` file. Where that
environment already names the saved local model and its width (the standalone stack's
`LOOM_EMBEDDING_MODEL=local`), the reset rebuilds nothing; otherwise it queues a rebuild
to the environment's embedder, and the rollback waits for it to finish. The reset drops
the keys saved with the configuration, so the environment's LLM keys apply. Until it
commits, a process of the previous build refuses to start (rule 177). A rollback to a
build that does not know a curator's drafted answers is not supported while a
`curator_draft` row is in `loom.learnings_queue`: set `curator_mode` to `off` in every
namespace and delete those rows first
([drafted answers](../architecture/curator.md#rolling-back)). Before rolling
back to a build without assistant-turn learnings, turn `memory_extract_agent_learnings`
off and delete the rows of `loom.learnings_supporters` and the `assistant_turn` rows of
`loom.learnings_queue`
([extraction](../features/memory/extraction.md#rules-the-assistant-states-about-itself)).
The previous build serves a promoted bot rule to every agent in the namespace, not only
its bot. To prevent that, delete the documents tagged `source-kind:assistant_turn` with
`knowledge.delete` before rolling back; otherwise accept the wider serving.
A namespace erasure the previous build runs once namespace guides exist leaves that
namespace's guide; run the erasure again once the newer build serves
([rolling upgrades](../architecture/rolling-upgrades.md), rule 24). A namespace erasure
the previous build runs once skills exist leaves that namespace's skills; run the
erasure again once the newer build serves alone (rule 84). A rollback to a
build without regression suites leaves the suites stored and unserved, and a namespace
erasure that build runs leaves the namespace's suites; run the erasure again once the
newer build serves (rule 86). The same holds for the result sets recorded for a suite's
cases, when the rollback is to a build without `knowledge.suites.submit_results`
(rule 91), and for the draft cases filed for a suite, when the rollback is to a build
without `knowledge.suites.add_draft` (rule 86). A build that does not check a required
suite accepts proposals on its keys unchecked; nothing is turned off before the
rollback, and the stored requirement applies again once the newer build serves
(rule 102). A publish that build serves writes no `knowledge.suites.requirement` audit
row: a key, a prefix or a case it removes from a required suite shows only in the
counts of its `knowledge.suites.publish` row. A namespace erasure the previous build
runs once session word search exists leaves the namespace's rows of
`loom.session_term_freq`, hashed terms and counts; run the erasure again once the
newer build serves (rule 212). The previous build leaves the contract facts of the
files it re-indexes, deletes or renames as they were; run
`loom code backfill --contract-facets` per namespace once the newer build serves
(rule 214). Before rolling back to a build without session erasure, let
every session erasure finish: the previous build reads an unfinished one as an erasure of
every namespace, so the org's memory intake waits, and its conflict resolution and
projection repair pause, until its recovery worker abandons the saga. Run
`loom reconcile` and `loom erasure-re-verify` for a session erasure on the newer build,
and request again each session erasure the previous build abandoned once the newer build
serves (rule 219). A namespace erasure the previous build runs leaves the
namespace's promoted rows live; step 14 of the upgrade procedure lists them once the newer build serves again (rule 45).
After a rollback to a build without bot token maximums, every bot's tokens last an hour,
and a bot that build saves keeps 3600 as its maximum; reapply a shorter or longer one
once the newer build serves
([rolling upgrades](../architecture/rolling-upgrades.md), rule 26).
A user erasure the previous build runs leaves what a summary of the user's memories
fed; request again each one run without `purge` once the newer build serves, as in step
10; a purge it completed is not found again (rule 37).
An erasure the previous build runs leaves the user's principal and run on the usage
labels, or the namespace's usage events; run it again once the newer build serves, as in
step 19 (rule 72).
An erasure the previous build completes once entity types exist leaves the type rows in
its scope, which hold entity names from the erased memories; once the newer build serves
again, run `loom erasure-re-verify --completed-since <rollback start> --resume`
(rule 206).
The knowledge gaps, read receipts, knowledge reports and corrections steps below delete
a table's rows twice: before the rollback, and again once every process of the newer
build has exited and the send bound has passed since the last one exited. Removing a
replica from the load balancer alone does not stop its background workers, and a
process leaves the list of live replicas before its shutdown drains send their last
rows, so record when the last newer process exits. The send bound is 15 s plus the
largest write limit among the newer processes (`LOOM_CH_TIMEOUT_WRITE_S`, or 60 s when
that setting is zero) plus 5 s, 80 s by default (`send_bound_s` in
`server/core/rmt_carry.py`). Knowledge-gap rows and read receipts are not guarded
inserts, so elapsed time alone does not settle them, and a waited async insert whose
query timed out or was killed leaves `system.processes` while its rows stay queued.
Before the second delete of those tables, confirm that on every ClickHouse replica
neither `system.processes` nor `system.asynchronous_inserts` shows an insert into the
table, and wait for one that does to end: killing it leaves its rows queued, and
`SYSTEM FLUSH ASYNC INSERT QUEUE` on that replica (or `ON CLUSTER <LOOM_CH_CLUSTER>`)
sends the queued ones at once.
Before rolling back to a build without knowledge gaps (one before
`095_knowledge_gaps.sql`), turn `LOOM_KNOWLEDGE_GAPS_ENABLED` off where it is on (read at
startup: restart each newer process) and run
`TRUNCATE TABLE <LOOM_CH_DATABASE>.search_misses SETTINGS max_table_size_to_drop = 0`
and the same for `knowledge_gaps`, then run both again once every process of the newer
build has exited, the send bound (80 s by default) has passed since the last one exited
and the check above finds no insert into either table: that build's erasure has no step
for either table
([knowledge gaps](../architecture/knowledge-gaps.md#rolling-upgrades), rule 48).
Before rolling back to a build without read receipts, turn `read_receipts_enabled` off
for the deployment (`loom settings set read_receipts_enabled false`, which every replica
applies within `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS` and which wins over a replica's
environment) and run
`TRUNCATE TABLE <LOOM_CH_DATABASE>.read_receipts SETTINGS max_table_size_to_drop = 0`
(`loom.read_receipts` by default; without the setting ClickHouse refuses to truncate a
table above its `max_table_size_to_drop`, 50 GB by default) and the same for
`read_receipts_private`, then run both again once every process of the newer build has
exited, the send bound (80 s by default) has passed since the last one exited and the
check above finds no insert into either table, for the rows written in between. An
older build's erasure has no step for the tables, or none for the private one and its
person and audience columns
([read receipts](../architecture/read-receipts.md#rolling-upgrades), rules 75 and 478).
Once the newer build serves alone again, `loom settings reset read_receipts_enabled` turns
receipts back on.
Before rolling back to a build without knowledge reports, delete the rows of
`loom.knowledge_reports`
(`TRUNCATE TABLE <LOOM_CH_DATABASE>.knowledge_reports SETTINGS max_table_size_to_drop = 0`),
then again once every process of the newer build has exited and the send bound (80 s by
default) has passed since the last one exited, for the rows written in between: that
build's erasure has no step for the table, so an erasure it completes leaves the erased
user's or namespace's rows in the table
([knowledge reports](../architecture/knowledge-reports.md#rolling-upgrades), rule 101).
Before rolling back to a build without corrections, do the same for `loom.corrections`
([corrections](../architecture/corrections.md#rolling-upgrades), rule 122). The deletes
are permanent: once the newer build serves again, every org's reports and corrections
are gone, open reports and plans awaiting review included.
An erasure a build without stewardship runs leaves the namespace's rows in
`loom.stewardship_events`, or the user as steward and actor on them: that build's
erasure has no step for the table. Run again each erasure that completed while it
served, once the newer build serves alone
([stewardship](../architecture/stewardship.md#rolling-upgrades), rule 87).
An erasure a build without schema checks runs leaves the namespace's rows in
`loom.knowledge_schema_checks`, or the user as actor on them: that build's erasure has
no step for the table. Run again each erasure that completed while it served, once the
newer build serves alone
([schema checks](../architecture/schema-checks.md#rolling-upgrades), rule 135).
A build without the `query_log` column drafts from every stored query-history
registration, a source registered for schema checks only included. Before a rollback to
it, remove those registrations with `knowledge.query_history.remove`; `.list` names
them with `query_log` false (rule 136).
After a rollback to a build without copy rules, the stored rules stay and nothing reads
them. A namespace erasure the previous build runs leaves the rules stored in that
namespace or reading from it: namespace names, conditions and the owner's subject, no
memory value. Run the erasure again once the newer build serves
([copy rules](../architecture/copy-rules.md#rolling-upgrades), rule 92).
Do not roll back past the build that adds the document bucket while any catalog row
names an object in it: an older build answers those downloads `410 BLOB_GONE`, its
erasure deletes the rows and cannot reach their objects, and its sweep never walks the
bucket ([where originals are stored](../features/knowledge.md#where-originals-are-stored)).
After a rollback to a build before `086_code_answer_memory_scope.sql` with a memory
namespace bound to `code.ask`, clear the answer cache as in step 9 twice: once the older
build serves alone, and again once the newer build serves again. The migration is already
in the ledger, so the roll forward applies nothing that would prompt the second.
Before rolling back to a build without `LOOM_CODE_COMPILER_SHARE_MIRROR_PACKS`, turn it
off and remove the compiler tiers' checkouts; the previous build recreates them with
their own objects (rule 64).
A build that does not read an entry's `indexer` treats an entry of
`LOOM_CODE_REPOS_JSON` that another Loom instance indexes as its own: it clones the
remote, and indexes the entry from its indexed commit once it has one, or reports its
fetch tier failing where it cannot reach the remote. Remove such an entry before the
rollback to avoid the clone (rule 152).
Before rolling a prepared cell (one with a `loom.cell_first` row) back to a build
without the [cell](../architecture/cells.md) org triggers, stop every pod of the newer
build, then run only the trigger drop of
[A process with LOOM_CELL unset is gated](troubleshooting.md#a-process-with-loom_cell-unset-is-gated),
not its state transaction (the cell stays prepared), and run it again if a newer pod
boots with migrations on before the rollback ends: the older build's sessions send no
tenancy marker, so once the newer build has created the triggers and the `loom.tenancy`
guard, each of its writes for an org the cell holds no tenancy row for is refused (on a
later cell before attach, every tenant org), as is its tenancy row for each newly placed
org, and its other writes pay the triggers' state read.
There is no migration to undo: the previous build reads and writes the newer schema.
Its version writes to `loom.memory` and the other `ReplacingMergeTree` memory tables
keep the columns it does not know
([rolling upgrades](../architecture/rolling-upgrades.md)).

A build without [document protection](#document-protection) enforces none of it: an
agent's write through it passes. Under the ClickHouse authority the documents it
rewrites keep their protection, as the memory tables keep their columns, except the
copy a move makes; under the Postgres authority a document it rewrites while a newer
build still serves can lose it (rule 285 of
[rolling upgrades](../architecture/rolling-upgrades.md)). Before rolling back to one,
list what is protected in each org, so a person can check those documents and protect
them again after the next upgrade; the namespaces with protected prefixes:

```sql
SELECT namespace FROM loom.document_rules FINAL
WHERE org = {org:String} AND notEmpty(protected_prefixes)
```

and the protected documents:

```sql
SELECT namespace, source_uri FROM loom.documents FINAL
WHERE org = {org:String} AND protected_by != ''
```

A build without [Agent drafts](#agent-drafts) publishes agents' writes again and serves
none of the stored drafts. Before rolling back to one, list the namespaces with Agent
drafts on, and the drafts waiting for review:

```sql
SELECT namespace FROM loom.document_rules FINAL
WHERE org = {org:String} AND document_review != 'off'
```

```sql
SELECT namespace, source_uri, draft_id, actor FROM loom.document_drafts FINAL
WHERE org = {org:String} AND state = 'open'
```

A build that keeps no links on drafts publishes a draft's text without the links it
carries ([rolling upgrades](../architecture/rolling-upgrades.md), rule 308). Before
rolling back to one, publish or reject the open drafts that carry links:

```sql
SELECT namespace, source_uri, draft_id, replaces, derived_from FROM loom.document_drafts FINAL
WHERE org = {org:String} AND state = 'open' AND (notEmpty(replaces) OR derived_from != '')
```

Such a build's revision history also gives the change note and publisher of each
published draft that applied links alone to the revision it linked, which an earlier
write made, until the draft is deleted 30 days after its decision. These are the rows it
misattributes:

```sql
SELECT namespace, source_uri, draft_id, published_revision FROM loom.document_drafts FINAL
WHERE org = {org:String} AND state = 'published' AND published_revision = base_revision
```

Nothing is turned off before or after rolling back to a build without decision review
records ([rolling upgrades](../architecture/rolling-upgrades.md), rule 318). Once the
newer build serves alone, repeat the revokes, the `correction_requested` and
`needs_evidence` stewardship reviews, and the confirmations a later attestation
overwrote, that the previous build made on decisions that have review records: its audit
log's `memory.verify` and `stewardship.review` rows since the rollback name them. Run
`loom erasure-re-verify --completed-since <rollback start> --resume` for the namespace and
user erasures it ran. Then delete the records of the decisions it purged. A decision keeps
its records while any row of it is left, and a deleted one keeps its tombstoned head, so
only the records of a decision purged whole match:

```sql
DELETE FROM loom.decision_reviews
WHERE agent = 'loom-decisions' AND user_id = '-' AND session_id = '-'
  AND (org, namespace, memory_id) NOT IN (
      SELECT org, namespace, memory_id FROM loom.memory
      WHERE agent = 'loom-decisions' AND user_id = '-' AND session_id = '-'
      UNION ALL
      SELECT org, namespace, memory_id FROM loom.memory_versions
      WHERE agent = 'loom-decisions' AND user_id = '-' AND session_id = '-')
```

A rollback to a build without the review's extractor guards (before rule 318) can let its
extractor revive a decision a person marked wrong, or delete it, while it serves alone.
Once the newer build serves again, its review worker rejects a revived decision again
within six hours, and a deleted one stays deleted with its quote refused. Nothing is done
by hand ([rolling upgrades](../architecture/rolling-upgrades.md), rule 332).

Before rolling back to a build that does not enforce an end-user issuer's required claims,
take them out of service: a previous build ignores them and would accept a token they
refuse ([rolling upgrades](../architecture/rolling-upgrades.md), rule 473). List the org
issuers that name any, under the Postgres memory authority, and disable each with
`org.issuers.set enabled=false` (or clear its conditions with `required_claims:='{}'` when
accepting every token of the issuer is acceptable):

```sql
SELECT org, issuer FROM loom.org_token_issuers WHERE required_claims <> '{}'::jsonb
```

Remove the `required_claims` key from every entry of `LOOM_JWT_END_USER_ISSUERS_JSON` too,
or the entry itself when the issuer's tokens for other applications must stay refused: a
previous build refuses to start with the key. Set the conditions again once the newer build
serves alone.

There are no down-migrations. To return to an earlier schema, restore a backup taken
before the upgrade ([backup and recovery](./backup-and-recovery.md)).

### Downgrading an installer install

Each installer bundle names the ClickHouse release it was built with, so installing an
earlier Loom version also runs an earlier ClickHouse on a volume the newer one wrote,
which it may not read. To roll back Loom alone, keep the newer ClickHouse: before running
the earlier installer (it starts the stack at once), pin the image ClickHouse runs now
in the install directory's `.env`. This prints the line to put there, replacing any
earlier `LOOM_CLICKHOUSE_IMAGE` line:

```bash
dir=${LOOM_INSTALL_DIR:-$HOME/.loom}
echo "LOOM_CLICKHOUSE_IMAGE=$(docker inspect -f '{{.Config.Image}}' \
  "$(docker compose --project-directory "$dir" ps -q clickhouse)")"
```

Then run the earlier release's installer naming its version, as an older installer over a
newer install refuses otherwise:

```bash
curl -fsSL https://github.com/ClickHouse/loom/releases/download/vX.Y.Z/install.sh -o loom-install.sh && LOOM_VERSION=X.Y.Z sh loom-install.sh && rm loom-install.sh
```

Run it from your home directory, or another
[directory only you can write to](../getting-started/quickstart.md#fast-path-released-image-no-clone).

The installer keeps `.env`, so the pin holds ClickHouse through later upgrades too:
delete the `LOOM_CLICKHOUSE_IMAGE` line before installing a newer Loom version, and do not
leave `LOOM_CLICKHOUSE_IMAGE` exported in the shell, since the installer writes a value it
is given back into `.env`. To go
back on both, restore a backup taken before the upgrade.

## What stays the same across an upgrade

Across the upgrade to the first release after 1.4, [a full stop](#the-full-stop-from-14),
the previous build neither runs on the new schema nor serves beside the new build: the first
and last rows below do not hold there.

| Across an upgrade                           | What holds                                                                                                          | Enforced by                               |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| The previous build against the new schema   | keeps reading and writing every table it knew, so a rollback needs no schema step                                   | `tests/unit/test_migrations_additive.py`  |
| An applied migration file                   | never edited or deleted; a correction is a new file                                                                 | the ledger checksum; `--dry-run --strict` |
| A client sending a field the server dropped | served; the field is named in `ignored_args`                                                                        | `server/transport/arg_check.py`           |
| The previous and new build serving together | each reads what the other wrote, new columns included, except a feature switched on only after the rollout (step 8) | `make test-mixed-version`                 |

An upgrade can change or remove operations and fields. Check what a deployment serves
with the capability catalogue
([HTTP API](../reference/http-api.md#discovering-what-a-deployment-serves)), and list what
changed between two builds with `scripts/codegen/wire_changelog.py <previous> <new>`
([code generation](../development/code-generation.md#wire-changelog)).

## Related

- [Deployment](./deployment.md#zero-downtime-pair): the pair that makes an upgrade a swap
- [Migrations](../development/migrations.md): the rules a new migration follows
- [Rolling upgrades](../architecture/rolling-upgrades.md): the rules for builds N-1 and N
- [Troubleshooting](./troubleshooting.md#migrations-pending-or-checksum-drift)
