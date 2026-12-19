# Provider reconfiguration

Loom stores dashboard model configuration as encrypted, versioned rows in
`loom.provider_configuration`, a Postgres table under the Postgres authority. A
configuration has one committed predecessor; stale saves are rejected. Dashboard overrides
take precedence over the server's startup environment. Resetting to the environment restores
that startup snapshot, not a newly edited dotenv file.

Omitting `llm` from `POST /v1/admin/models` saves the embedder and keeps the LLM at
each process's startup settings. Applying the row restores those settings even if a
prior dashboard save selected another LLM. The connection check skips the inherited
LLM. Its local API root follows live changes to `LOOM_LOCAL_LLM_BASE_URL`.
Status reports `llm_source` separately from the configuration's `source`.
An explicit `local` LLM stores its model and API root. The probe uses that root on
its own client. Save and load both check the proposed root against the deployment's
allowed hosts and inference gateway.

Every process refreshes the rows every 3 s. Under the Postgres authority a write applies
only above the stored row's version and bumps the `providers` generation in its transaction,
and a refresh reads that one row and reads the configurations again only when it moved; the
rows it holds are applied and coordinated every pass all the same ([cache
generations](storage-layout.md#cache-generations)). The first boot under that authority, or
a `loom migrate` before it that the migration fence admits, copies the ClickHouse rows once,
in the one-time step `table_copied:provider_configuration`, and the ClickHouse table stays
as it was.

## Activation and admission

Key rotation and LLM-only changes can activate without rebuilding vectors.
Changing an embedding provider, endpoint, model or dimensions creates a queued
transition. It must not activate against vectors from the previous space.

The runtime closes its local model-work admission gate when it observes an
unfinished transition, including a failed transition. Existing admitted work can
finish; new data-plane requests receive a retryable maintenance response, and
worker passes wait without consuming their execution deadline. Health, model
configuration and dashboard control routes remain reachable. A committed matching
transition permits recalibration and reopening admission. A later key-only revision
can satisfy this check through its committed predecessor chain.

This gate counts work within one process. It is **not a distributed writer barrier**
and does not prove that deferred writes or another replica have drained.

The refresh loop runs the coordinator outside that gate. Every server process and
native data-plane CLI command enrolls in `loom._provider_participants` before
loading committed settings or admitting work. A transition requires each existing
participant to acknowledge the same configuration ID after requests, worker
passes, registered finite child tasks and buffered writes have drained. A newborn
loads either the pending closed gate or the committed replacement before serving.

On [Loom Lite](loom-lite.md#process-model) chDB holds the data directory exclusively.
Only the current process can write to its engine. The transition and the health
check therefore count only that process. It must have registered and acknowledged
the same configuration ID. A registration copied from another directory or left
by a stopped process stays in the ledger until certified retirement and pruning.

On a shared server, each participant writes its row every 10 s from a thread of its own, and every
ClickHouse client it opens names its id in the User-Agent. A participant counts as
stopped only once it retired itself (a graceful shutdown), a later process on its
host proved it gone, or an operator retired it. An expired heartbeat is no proof: a
paused process can hold admitted work outside ClickHouse and write it with the old
configuration once it resumes, so the transition waits for it to beat again and
drain. Each row carries its host name, kernel boot, container identity, pid namespace,
pid and start time. A later process on the same trusted host and pid namespace can
prove that the exact PID exited or was reused. A changed namespace, a missing pod
object, another pod UID or a terminal API phase does not prove physical termination.
`loom participant retire --participant <id>` performs that exact local verification
and refuses when evidence is unavailable or any cross-replica query remains.
The workers
leader's `/v1/health` lists every participant a transition would wait on as
`provider_participants_stale` (`heartbeat_expired` or `queries_running`).
`system.processes` is read over `clusterAllReplicas(LOOM_CH_CLUSTER)`; a server
without that cluster answers for itself, and any other failure of the read
counts the participant as running.

Permanent retirement uses a separate process gate that never reopens. The outer
HTTP/WebSocket scope covers request-tail settlement; an inner scope covers actual
application tasks across middleware child-task boundaries, including OAuth and
control handlers. Worker passes and native command bodies use the same counter.
Shutdown closes admission, stops producers, waits for actual scope and registered
descendant completion, flushes buffers and checks carried and server-side writes.
Canceling a coroutine or exhausting the shutdown budget leaves its row nonretired.
A failed startup likewise cannot certify unfinished producers. Model-transition
`drained` is reversible and does not certify permanent retirement.

A process cannot certify its own retirement on a host that gives no process identity
(neither a readable `/proc` nor macOS, whose kernel gives its boot session and each
process's start), or under ClickHouse storage authority before the deployment has
recorded that authority (a boot with `LOOM_BOOT_MIGRATE` on records it). The process can
supply neither itself, so it stops retrying once its writes have settled: a `loom`
command logs one warning and exits with the status of its work, a server's shutdown logs
the reason, and the row stays nonretired. A transition on a shared server waits for it. No command can
retire a row written without a process identity, because nothing proves its process
stopped, and Loom has no other recovery for that row. A shared deployment that will run a
transition runs its servers and native commands only on Linux hosts with a readable
`/proc` or on macOS. A command that returned, and whose writes or retirement then do not
settle within `LOOM_NATIVE_COMMAND_DRAIN_TIMEOUT_S`, exits 1 with one line that names its
participant.

The ninth `host_proof` field, `cell-retirement-v1`, identifies this lifecycle.
Only the guarded shutdown or verified-death writer publishes certified retirement.
The generic heartbeat writer cannot retire or reopen a retired identity; a
replacement process draws a fresh UUID. Pruning checks the latest certified row
before deleting all versions. Uncertified legacy retired rows stay visible and
cannot disappear through an age-based prune. Old reapers fail closed on the ninth
field, but old manual/pruning binaries must be stopped before the
[cells lifecycle baseline](cells.md#participant-lifecycle-baseline) is eligible.

Each bounded rebuild step holds the shared configuration Keeper key (a `loom.leases`
row under the Postgres authority), renewed every 20 s (TTL 60 s). A contender takes
over an expired key only when its holder's participant counts as stopped; an elapsed
TTL alone is no proof. `loom provider-lock clear --holder <holder>` frees a key
whose holder has no participant row, and refuses while the holder renews, heartbeats
or has a query running. Boot migrations never run under this key: a boot holds it
only to check that no rebuild is unfinished, after enrolling, so a reconfiguration
started while it migrates waits for it. A boot checks once before it enrolls too, so
a refused boot leaves no participant behind. `loom migrate` makes the same check and
holds the key until its files end instead of enrolling. A boot or `loom migrate`
waiting on the key names its holder. A participant frozen for over 60 s may count as
stopped; it re-enrolls with its next heartbeat and closes its gate on its next
refresh.

The first coordinator checkpoint freezes endpoint/model identity and valid
configured prefix widths. Restarting does not adopt changed prefix settings.
Rebuild clients use raw provider requests with explicit credentials, bypassing
both process and shared serving caches. Each table keeps its purpose: `code_answers`
and `query_nodes` are re-embedded as queries, every other table as documents, and each
text is cut to the target's limit as its write path cuts it (a code row on the `code`
path, a document chunk on `span`), so a text sized for the old embedder does not fail
the batch; a search's stored query (`query_nodes`) is cut as a search cuts its query,
to a local pin's query lane where the pin sets one. A node stores only the query as
typed, not the dates, HyDE passage or respelling its search may have embedded with it,
so the rebuild gives such a node the vector of the bare query. Sibling requests finish
cancellation before a failed batch releases ownership. Activation clears process-cache
vectors and the old probed width before rebuilding serving calibration.

### Where a stopped participant can be retired

`loom participant retire` verifies a stopped process in one of two ways. From the
participant's recorded PID namespace, with the same host name and kernel boot, it checks
that the exact PID exited or was reused. On macOS the boot session id alone names the
boot, since a Mac's host name follows its network. From the host's initial PID namespace,
for a participant that ran in a container, it takes a census of every process on the host:
on the recorded kernel boot, no process may be left in the container's recorded PID
namespace or in one nested under it. A process never leaves its PID namespace and its
children are born in it or below it, so the census proves that the whole run and its
descendants exited, whether or not the container still exists; where the namespace number
was reused, it proves that the participant and every process on its clock exited (see the
clock assumption below). A paused container keeps its frozen processes in that namespace,
so it still blocks. The kernel gives a new namespace the lowest free inode number, so a
container that replaces a removed one usually gets the removed one's PID namespace number.
A number names one live namespace at a time, and a namespace's init starts no later than
any process in it: when the init of the live namespace with the recorded number started
after the recorded participant, the recorded namespace is gone and the census does not
count the live one's processes. A process reads start times on its own clock, the boot
time shifted by its time namespace's boottime offset, and the participant read its start
on its own clock. So the init and every process left in or under the namespace, a live
participant among them, must be on the command's clock (a container runtime may give each
container its own time namespace on the host's clock). A process with no time namespace
counts as exited only when it has one thread: a leader that exits before its threads
loses its time namespace while they run on. An init the census cannot find or read, one
that started in the participant's clock tick or earlier, and any process there on another
clock keep the refusal. What stays assumed: a participant on a clock that no process left
in or under its namespace shares has exited, along with every process on its clock. Such
a clock takes a time namespace created inside the container, which needs `CAP_SYS_ADMIN`
in the user namespace that owns it; Docker's default seccomp profile does not let a
container create either namespace. The retired row keeps the census result
(`pidns-census-v1`, the boot, the namespace and the number of processes read) in
`exit_evidence`, next to its unchanged certificate.

| The recorded context                                                                                                                      | Where the command can verify the process                                                                                             |
| ----------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| The PID namespace still exists: the container still runs, or a pod sandbox with `shareProcessNamespace` survived an app-container restart | from a process in that namespace, for example `docker compose exec loom loom participant retire --participant <id>`                  |
| A Docker Compose container that was killed, removed or recreated, before the host reboots                                                 | from the host's initial PID namespace as root, with the Compose override in [docs/operations/replicas.md](../operations/replicas.md) |
| A process on a host, outside any container, before the host reboots                                                                       | on that host                                                                                                                         |
| The host rebooted                                                                                                                         | nowhere: the kernel boot differs                                                                                                     |

The census needs a root process that can read every process's `/proc/<pid>/ns/pid`. Compose
hosts usually have no `loom` installed, so the command runs the Loom image in the host's
PID namespace. `docker compose run` takes no `--pid` or `--security-opt`, so a Compose
override sets them for that one-off container: `pid: host` shows it every process,
`SYS_PTRACE` lets it read other users' namespace links, and `apparmor=unconfined` lifts
Docker's default AppArmor profile, which denies reading the links of processes outside it
(the option does nothing where AppArmor is off). The command refuses when any process is
unreadable, when `/proc` is mounted with `hidepid`, and when it does not run in the host's
initial PID namespace, so a missing option fails closed. It refuses the same way for a
container whose PID namespace is still alive, such as a paused one.

Once the recorded context is lost, as when the host rebooted, the command refuses,
because it cannot tell a dead process from a paused one, and the participant's row still
blocks provider reconfiguration. The command takes no flag that skips this verification. The
[quiescent lifecycle recovery](./cells.md#participant-lifecycle-baseline) does not
clear such a row: its audited cleanup covers only unknown legacy participant
identities, not a current lifecycle participant whose context was lost.

## Rebuild staging

The rebuild inventory accounts for all known live vector columns. History vectors
are preserved; caches and derived code prefixes have separate actions. The index
table `chunk_vectors` has the `derive_index` action: its rows are copies of `chunks`
vectors under a vector index of one width, so it gets no staging copy and no prepared
table, and [publication](#publication-primitives) empties it. Unknown
vector surfaces fail the preflight instead of being silently omitted.

The implemented staging primitives require an exclusive coordinator lease and
drained writers:

- Snapshot-phase preflight reconciles partial copies by receipt, source schema
  and UUID before any write. Unfinished source copies may be accounted for in the
  inventory but are rebuilt, never accepted as complete. Targets without completed
  matching sources and unexpected private tables stop recovery.
- Source copies retain every writable column and assign stable paging ordinals.
  A completion receipt binds a successful copy to its source UUID and schema
  fingerprint. An unconfirmed copy is rebuilt, not accepted from its row count.
- Model-keyed replacing tables select the highest revision for each logical key
  across old embedding labels. Equal revisions prefer a tombstone, then the old
  model label provides a deterministic tie-break. A later active revision retains
  an explicit restore. Selection keeps the complete chosen row rather than mixing
  independently aggregated fields. The source-policy version is part of the
  snapshot fingerprint, so old receipts cannot silently adopt a changed recipe.
- Snapshot cleanup checks ownership, UUID and local query status. Query inspection
  must use the same pinned ClickHouse node as creation; it is not a cluster-wide
  acknowledgement. Old coordinators must be fenced before recovery.
- Target tables are private `ReplacingMergeTree` tables keyed by source ordinal.
  Repeated batches have one logical row under `FINAL`. Their ownership marker binds
  them to a source snapshot and embedding-space fingerprint.
- Vector generation uses an explicitly supplied target embedder. It validates the
  complete batch before writing and does not change process-wide providers.
- The cache action invalidates only the owned private cache target and verifies
  it is empty, without calling an embedding provider. This also invalidates old
  endpoint-specific entries when the model label is unchanged. The served cache
  remains untouched until its replacement is published.
- Tracker pages hydrate title/body text through the namespace's existing source
  gate and normal indexing recipe. Matching includes tenant, kind, item number,
  repository source ID and stored text digest. Tombstones need no source read.
  A present source whose text changed refreshes its staged text digest with the
  exact authorized text sent to the target provider. Ownership and all other
  metadata remain frozen; snapshot rows are unchanged. Missing or inaccessible
  sources stop the page before provider calls or staging writes. Snapshot
  tombstones never trigger source reads or provider calls.
- Prefix derivation uses verified rebuilt full-code vectors, retaining their
  metadata inside ClickHouse and applying the normal prefix normalization rule.
  Stable ordinals separate configured projections. Verification compares full row
  multisets for each label, not only row counts. An empty frozen prefix policy
  clears obsolete twins. The manifest persists the policy; requests that disagree
  with it fail before changing staging. Runtime activation reconstructs code-search
  labels and table routes from the completed recipe, including through later key
  rotations. A mismatched provider/endpoint fingerprint keeps admission closed.
  An enabled prefix default retains its width when that width was rebuilt; absent
  widths are disabled. Vector capability caches refresh before admission reopens.
- Staged inserts select unchanged metadata directly from the source copy inside
  ClickHouse. Python transports only embedding-related updates, avoiding timezone
  reinterpretation and timestamp precision loss during metadata round-trips.
- Verification checks row coverage, null-safe metadata equality, model identity,
  vector dimensions, finite nonzero vectors, and cleared vectors on tombstones.
  A missing or malformed verification result is not success.
- Verification also checks the eventual live sorting key. Distinct staging
  ordinals must not silently collapse when old-model rows are rewritten to one
  model and published into a replacing or aggregating engine. Remaining collisions
  fail verification after canonical input selection.

The step runner persists progress only after an effect completes. Effects must be
idempotent because a process can stop after a database write but before its
checkpoint is saved. Failures retain the last cursor and expose a fixed error code;
the administrator's retry action requeues that same transition, and a discard gives
it up while no live table was replaced ([Discarding a failed
transition](#discarding-a-failed-transition)).

The progress checkpoint also carries a versioned recovery manifest, with the
configuration ID, embedding-space fingerprint, frozen prefix dimensions and
ordered full table inventory. Missing prefix policy is not interpreted as an
empty policy; older manifest versions fail closed rather than adopting runtime
defaults.
Each entry records the original schema and UUID plus the snapshot and target
UUIDs. Verification adds the prepared UUID and verified row count without
changing those frozen identities. The runner persists this manifest before
publication and passes it to publication and cleanup. Missing manifests,
unknown versions, partial inventories and reused UUIDs fail closed; recovery
does not infer table identity from a name. The manifest contains metadata only,
not credentials, vectors or source content.

Recovery inventory excludes a private copy only when its exact name and physical
UUID match the manifest. Unknown vector tables, another job's copies and same-name
replacements still fail preflight. Unjournaled copies need receipt reconciliation
before this check; a staging prefix alone never bypasses the inventory. This
inventory check does not prove that all journaled copies still exist.

Vector patches travel as typed JSONEachRow multipart file data, not a single
HTTP parameter field. Full-size pages can exceed ClickHouse's form-field limit
even when the SQL itself is small. Only ordinal and embedding-related fields
cross this write path; unchanged metadata is joined from the snapshot inside
ClickHouse, retaining DateTime64 precision. The upload creates no persistent
patch table, and synchronous writes retain the normal retry and deduplication
settings.

## Publication primitives

Candidate preparation clones the live schema into a private table and copies
only writable columns from verified staging. It checks both logical row count
and full-row multiset equality inside ClickHouse, including nulls and duplicate
counts, before recording completion. Resuming a completed candidate repeats
these checks; an equal row count alone does not prove an intact copy. This
helper currently accepts local MergeTree engines only: replicated and shared
engines require a separate replication-path plan.

On coded tables, preparation preserves the canonical DDL and the existing
Quantized method and codec chain, replacing only the table identity, ownership
comment and vector width. The candidate is created as the server takes the codec
settings ([gated settings](clickhouse.md#gated-clickhouse-settings)): refused before
its `CREATE` where the codec cannot be on (an owned stale candidate is dropped first),
and without the chain where `allow_suspicious_codecs` cannot be on. Cleared staging vectors become fixed-width zero
placeholders in these physical columns; dimension flags, tombstones and other
metadata remain unchanged. Full-row verification compares this explicit physical
projection, not an equal row count alone. Rabitq and TurboQuant widths must be
multiples of eight. Unknown codec arguments and operator-created vector indexes
or constraints require a separate dimension plan; preparation fails closed rather
than dropping codecs or publishing an incompatible layout.

The publication helper takes durable original and prepared table UUIDs. It moves
the live table to an owned backup name, then moves the prepared table to the live
name. A retry recognizes the before, intermediate and completed states by UUID.
It does not use `EXCHANGE`: the shared client's automatic network retry could
repeat an exchange after a lost response and restore the old table inadvertently.

The frozen recipe also journals dependent explicit-TO materialized views and their
replacement UUIDs. View DDL is encrypted because operator-authored definitions can
contain secrets. After every replacement table is live, publication re-creates
these views so future inserts bind to the replacement source rather than its
backup UUID. Lost DROP/CREATE responses resume against the journaled identities;
unknown identities stop the whole preflight. Views with implicit inner data are
unsupported: dropping them would discard data. The destinations of explicit-TO
views are preserved, and view rebinding completes before backup cleanup.
Discovery follows the source tables' `dependencies_database` and
`dependencies_table` arrays, not their asynchronous loading dependencies.
Missing view metadata and cross-database dependencies fail closed.
Before the first rename, publication reads each live table's schema and the live
views again, and refuses when a schema differs from the one verification checked
or the views' names, UUIDs or DDL differ from the frozen recipe, as after DDL that
bypassed the migration fence (a build without it, or by hand): the altered table would
be dropped with its backup at cleanup, and rebinding the recipe would undo the
view change, or refuse only once every table was renamed. The refusal renames
nothing, so the transition can still be discarded. A publication already under
way is not compared: its views follow the renamed backups, and the rebind's
identity check guards the resume.

After the last replacement table is live and before the views are re-created,
publication resets the `derive_index` surface
(`server/insights/store/provider_index.py`). `chunk_vectors` is truncated when it holds
rows; the statement carries `max_table_size_to_drop = 0`, so the server's table-size
limit does not refuse it. Its index is dropped and declared again when the declared
dimension or quantization differs from the active model's width
([the index table](clickhouse.md#where-there-is-a-vector-index-and-why-not-elsewhere)),
and ClickHouse then refuses every insert of another width. Each statement is decided by
what the table holds and declares, so a publication repeated after a lost response
truncates nothing twice and leaves a declared index alone; at most it sends a
`DROP INDEX IF EXISTS` that finds no index. No worker writes the table, so it stays empty afterwards.

These one-way renames leave a temporary gap at the live name. All readers and
writers must remain drained until every table is published and verified. The
prepared table must already have its intended live schema, indexes and constraints;
the ordinal-keyed staging target is not itself a publishable replacement. Backup
cleanup and provider activation are separate coordinator steps.

Cleanup validates every live table against the journaled replacement UUID before
dropping any private copy. It refuses unknown or replaced copies and checks local
queries and unfinished mutations. Exact journaled snapshots, targets and backups
are removed with retry-safe drops; missing copies allow interrupted cleanup to
resume. A final identity census must find no remaining copies for this job. The
caller still owns the distributed fence and keeps admission closed throughout.

## Recovery and erasure

Local runtime activation waits for admitted requests and registered `TaskSet`
work to finish before changing embedding clients and reopening admission. The
check does not cancel deferred writes. It is not a distributed acknowledgement:
unregistered tasks, buffered writes and server-side queries require separate
drain checks, and completion alone does not prove that a write succeeded.

The concrete storage backend connects snapshot manifests, per-table rebuilding,
verification, replacement preparation, publication and cleanup to the durable
step runner. It receives an explicit embedder, frozen policy and barrier callback;
it does not create the coordinator lease or prove distributed quiescence itself.

Boot migrations and `loom migrate` share the provider configuration fence once its table
exists (`server.boot.migrations_fence`), and every way of running the files goes through one
of them. Under the Postgres authority, until the one-time copy has passed, the fence reads
the ClickHouse rows and copies them only once it admits the files: a refused change stays in
ClickHouse for the build that started it to settle, and `--discard-failed-model-change` then
finds the failed change in Postgres. Same-schema restarts skip migration DDL while a
transition is pending; upgrades with pending migrations must wait for that transition to
finish, a failed one included, so no migration writes rows into a table after its snapshot.
`loom migrate --discard-failed-model-change` lets a transition that failed before
publication through and discards it once the files applied, under the same lock: its copies,
which predate the files, are dropped and never published. It runs the CLI write gate
([cells](cells.md)) before it takes the lock. Retention DDL is admitted through the
model-work gate and is skipped on a maintenance restart. Apply a changed retention
environment after the rebuild by restarting again. MCP idle-run sweeps do not start new
summarization work during maintenance.

### Discarding a failed transition

`POST /v1/admin/models/discard` (Discard change in Admin › Models) gives up a
failed transition and keeps the configuration in force. Under the configuration
lock it:

1. refuses unless the named transition is the pending one, is `failed`, and its
   parent is the committed configuration;
2. refuses at the cleanup and activate steps, and whenever a `_backup` copy or a
   live table commented with this job's marker exists: publication already
   replaced a live table, so only a retry can finish;
3. drops the job's copies, each proven by a name that carries the job id and a
   comment that begins with the job's marker before the first `DROP`; the lock is
   checked before each `DROP`;
4. rewrites the failed transition's own row as a committed copy of its parent:
   the parent's envelope for a dashboard configuration, or only the parent's
   `action` and `environment` for an environment one. The parent's manifest and
   recipe are not copied; serving settings follow `parent_id` to them.

A process holding admission for a transition reopens only for a committed row
that descends from that same id, so committing the failed id itself reopens every
process, a build without this route included, at its next refresh. The copies go
first because a commit reopens admission and the erasure census refuses while a
copy remains. No distributed drain is needed: a discard touches no live table and
a failed transition's runner does not run. The failed configuration's envelope,
and the keys entered with it, are not kept.

## Docker verification

`scripts/gates/docker_quickstart_smoke.py` installs the generated release bundle
into a fresh, disposable Compose project. It checks dashboard loading, memory,
shipped compiler toolchains, persisted compiler results, restarts and the documented
environment-update/recreation path through the default production entrypoint.

Its provider phase uses Chromium to submit the real Models & keys form, rotate a
key, change embedding dimensions, retry a failed rebuild and restore environment
configuration through the confirmation UI. It checks nonempty
memory/code vectors and preserved metadata, two-web-worker coordination,
maintenance responses, crash recovery,
container recreation and removal of private rebuild copies. The provider phase
redirects only the upstream LLM HTTP endpoint in a test-only Compose entrypoint;
embedding requests use a network-only compatible-provider fixture. Server-side
validation, authorization, encryption, coordinator and ClickHouse storage remain
real. Fixture credentials and outputs do not prove paid-provider access, model
quality or production-cluster behavior. CI runs this gate on amd64 and arm64.

For a local run, first install the frontend dependencies and Chromium
(`cd frontend && npm ci && npx playwright install chromium`), build the production
image, then run the gate with `--image <repository:tag>`. It removes only the
generated project's containers and volumes.
Unit tests exercise this orchestration with mocked storage effects, not a complete
Docker provider-change flow.

`scripts/gates/docker_census_drill.py` covers a killed or replaced container:
a paused container's participants, their heartbeats expired, still
refuse `loom participant retire` from the host; after `docker kill` of the still paused
container and a forced recreation, whose container usually gets the old PID namespace
number, the same command retires them, each row keeps its certificate with the
census beside it in `exit_evidence`, and a provider change then completes. The
retirement runs as root in the host's PID namespace without AppArmor, which on a CI
runner could read the job's credentials, so CI's census-drill job
(`scripts/gates/docker_census_drill_vm.sh`) runs it in a disposable KVM guest that
receives only the committed tree and the built image on a read-only disk. The
script refuses to run without `LOOM_CENSUS_DRILL_GUEST=1`.

The coordinator advances queued jobs through snapshot, rebuild, verification,
publication, cleanup and activation. Failed jobs remain closed until an explicit
retry, which resumes their durable cursor, or a discard. Dashboard progress exposes phase, table
and counters, not private recovery manifests or recipes.

Erasures arriving during a transition receive the same retryable maintenance
response as other data-plane writes. Detached erasure sagas started beforehand
are registered finite tasks and must finish before the snapshot. The residue
census also inspects every rebuild source, target, prepared copy and backup. It
counts physical rows, including old replacing versions and tombstones; copies
without usable scope columns count conservatively across scopes. Unknown copies
or unreadable counts fail verification rather than being interpreted as zero.
Copies are removed by rebuild cleanup or a discard, not edited underneath the
frozen recipe.
An interrupted rebuild therefore cannot leave a snapshot outside erasure
accounting or report deletion while a copy can resurrect the subject's data.

## Current implementation boundary

Publication currently supports local MergeTree engines on one pinned ClickHouse
node. Replicated/shared engine preparation and cluster-wide residual-query
inspection still need their own supported plan, so a save or reset that changes the
embedding space is refused with 409 while any rebuild table uses another engine
and any re-embed table holds rows, before a transition is queued or admission
closes. The status response carries the same reason in `embedding_change_blocked`.
With no stored vectors there is nothing to rebuild, on any storage: the change commits as active
and each process drains, then switches, through its configuration refresh. Rows
written by a process before it switches keep the previous model's vectors. Direct database writers outside
Loom's registered server/CLI paths must be stopped by the operator; a census of
Loom processes cannot fence an arbitrary external SQL client. A lost remote
participant without a death proof is an explicit recovery boundary, not permission
to ignore it. Full Docker provider-change and crash-recovery E2E validation remains
a merge prerequisite; unit orchestration and storage-level tests are not that flow.
