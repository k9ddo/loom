# Moving a deployment to other stores

`loom deployment move` copies every row of a deployment onto other stores and verifies
it: Loom Lite onto a ClickHouse server, a self-managed ClickHouse onto ClickHouse Cloud,
a ClickHouse deployment onto ClickHouse and Postgres, and a ClickHouse and Postgres
deployment onto ClickHouse Cloud and ClickHouse Managed Postgres. Loom moves the data
itself, table by table, with no dump files and no client tools of the databases. The
design is in [deployment moves](../architecture/deployment-moves.md).

A move keeps the deployment as it is: its orgs, users, tokens, keys, history and settings,
and the service-level minutes in `loom_telemetry` the SLO dashboards read.
To bring two installations together, merge one into the other with
[`loom instance merge`](consolidation.md#merge-another-installation-in-one-command).

## The shapes a deployment takes

| Shape                 | Stores                                                                                  |
| --------------------- | --------------------------------------------------------------------------------------- |
| `lite`                | Loom Lite: embedded chDB in one data directory                                          |
| `clickhouse`          | a ClickHouse server: the bundled container, a self-managed server or ClickHouse Cloud   |
| `clickhouse+postgres` | ClickHouse beside the [Postgres memory authority](postgres.md), self-managed or managed |

A deployment moves up this list or sideways (to another ClickHouse, another Postgres or
both), never down: no move takes a deployment from Postgres back to ClickHouse alone, or
from a server back to Lite.

| From                  | To                                     | Command                                 |
| --------------------- | -------------------------------------- | --------------------------------------- |
| `lite`                | `clickhouse`                           | `--to-clickhouse URL`                   |
| `lite`                | `clickhouse+postgres`                  | `--to-clickhouse URL --to-postgres DSN` |
| `clickhouse`          | another ClickHouse (ClickHouse Cloud)  | `--to-clickhouse URL`                   |
| `clickhouse`          | `clickhouse+postgres`, same ClickHouse | `--to-postgres DSN`                     |
| `clickhouse`          | `clickhouse+postgres`, new ClickHouse  | `--to-clickhouse URL --to-postgres DSN` |
| `clickhouse+postgres` | new ClickHouse and new Postgres        | `--to-clickhouse URL --to-postgres DSN` |
| `clickhouse+postgres` | new Postgres, same ClickHouse          | `--to-postgres DSN`                     |

## Where a deployment stands

`loom deployment status` prints the deployment's shape, each store (its address and version,
never a credential), where live memory is kept, the moves and absorbs its stores took part
in, the moves open to it, and the ways to bring another installation into it
([absorb or merge](consolidation.md)), each with its command. A platform admin reads the
same in the dashboard under
**Deployment › Stores and moves**, and over the API as
[`deployment.status`](../reference/operations/deployment.md#deploymentstatus); with auth
off, as on Loom Lite, the page and the op answer the one user. No page or op starts a move: it
runs from the CLI with every process of the deployment stopped. An absorb also runs from the
dashboard and the API ([absorb from the dashboard](consolidation.md#absorb-from-the-dashboard-or-the-api)).

## Before you move

- **Upgrade first, then move.** An upgrade keeps a deployment's type and a move changes
  it, never both at once. The move runs with the build the deployment already runs: it
  reads each store's migration ledger and refuses stores at another version, and it
  prepares the target with the same build. A deployment on an older release is
  [upgraded](upgrades.md) in place first, on the type it has. For example, a ClickHouse
  deployment on the previous release line upgrades on ClickHouse, and then moves to
  ClickHouse and Postgres. A table rebuild that upgrade ran leaves its rollback copy,
  `loom.<table>_pre_rebuild`, on the source: the move copies the table and leaves the
  copy there.
- **Stop every process of the source.** The move refuses while one serves (it reads
  `loom.instances`, in the source's Postgres too under the Postgres authority, where its
  processes beat), and Loom Lite's lock refuses while Lite runs. A `loom` command writes
  no heartbeat there, so the check cannot see one: run none that writes to the source
  until the move ends (the chart's analytics export only reads). A pre-copy pass made
  while the source serves shortens the stop (below).
- **Give it empty targets.** The target ClickHouse database and the target Postgres
  database hold no Loom deployment: the move refuses one that holds memory, documents,
  namespaces or an audit log, since that is another deployment. A database a previous run
  of the same move left half copied is resumed.
- **Create pg_repack in the target Postgres.** Under the Postgres authority an erasure
  rewrites a key partition with `pg_repack`, so the target database holds its extension
  at the version of the client beside each server
  ([requirements](postgres.md#requirements)): the move refuses a target whose extension it
  cannot read, or whose library and SQL extension differ.
- **Pass passwords in the environment.** `LOOM_MOVE_CH_PASSWORD` holds the target
  ClickHouse password when the URL carries none, and `LOOM_MOVE_PG_DSN` the target DSN, so
  neither shows in the process list.
- **Let the target user prepare its server.** The move runs `loom ch-setup` on the target,
  which creates Loom's reader and analyst users and their row policies: name a user that
  can (on ClickHouse Cloud, the service's `default` user).

Every command below prints its plan and writes nothing without `--apply`.

## Loom Lite to a ClickHouse server

Stop Lite, then move its data directory with `clickhouse-loom-lite --move`
(`loom lite --move` with the `loom` CLI), which runs the move under Lite's own settings
file and root secret:

```bash
LOOM_MOVE_CH_PASSWORD=... \
  clickhouse-loom-lite --move --to-clickhouse https://default@abc123.us-east-1.aws.clickhouse.cloud --apply
```

Add `--to-postgres DSN` (or set `LOOM_MOVE_PG_DSN`) to move straight to ClickHouse with
the Postgres memory authority, and `--path` for a data directory other than the default.
`loom deployment move` run against Lite's directory without Lite's key refuses and names
this command.

A ClickHouse URL reads `https://user@host[:port][/database]`: `https` is TLS on port 8443
by default (ClickHouse Cloud), `http` plain on 8123; the database defaults to `loom`. For
the bundled container of the standalone install, the URL is
`http://loom@localhost:8123/loom`.

At the end the move prints the settings that start Loom on the target, in place of
Lite's. The root secret is the one in Lite's `loom.key` (unless `LOOM_JWT_SECRET` was set
for Lite): set it as `LOOM_JWT_SECRET`, so every token Lite issued still verifies.

## A self-managed ClickHouse to ClickHouse Cloud

Stop the deployment (with Docker Compose, `docker compose stop loom`, which leaves the
bundled ClickHouse running), then run the move from a process configured as the
deployment is, for example inside the Loom container:

```bash
LOOM_MOVE_CH_PASSWORD=... \
  loom deployment move --to-clickhouse https://default@abc123.us-east-1.aws.clickhouse.cloud --apply
```

Then point the deployment at the printed settings (`LOOM_CH_HOST`, `LOOM_CH_PORT`,
`LOOM_CH_USER`, `LOOM_CH_PASSWORD`, `LOOM_CH_SECURE`) and start it. A
`LOOM_CH_ANALYST_HOST` names a second compute on the source's storage: the move's own
steps run with it empty, and the printed settings say to clear it, or to name a compute
on the target's storage. The root secret and the embedding model stay as they were: the
target holds the deployment's published configuration, and a process with another one
refuses to start.

## Adding Postgres

A ClickHouse deployment takes the Postgres memory authority with the move: on the
deployment's own ClickHouse, name the Postgres alone; to move ClickHouse at the same time,
name both.

```bash
LOOM_MOVE_PG_DSN=postgres://loom:...@pg.example.com:5432/loom \
  loom deployment move --apply
```

The schema changes with the authority. Postgres becomes the authority for live memory,
the knowledge heads, refusals, idempotency answers, the erasure ledger and the state the
first Postgres boot carries over (signing keys, working memory, queues and jobs), and
ClickHouse keeps history, projections, vectors and analytics
([storage authority](../architecture/storage-authority.md)). The move runs the offline
switch, `loom authority switch`
([the offline switch](../architecture/authority-migration.md#the-offline-switch)): it
refuses while an erasure will still run or a document ingestion is unfinished (start the
deployment until they end), copies and verifies every scope's memory, writes what Postgres
holds, and then records the Postgres authority in both stores. The ClickHouse tables keep
the partitions they had.

Start the deployment again with `LOOM_STORAGE_AUTHORITY=postgres` and `LOOM_PG_DSN`. A
Postgres with no synchronous standby needs `LOOM_PG_DURABILITY=local`
([durability](postgres.md)); ClickHouse Managed Postgres with its HA standbys keeps the
default. A process without the Postgres settings then refuses to start.

## ClickHouse and Postgres to ClickHouse Cloud and ClickHouse Managed Postgres

Name both targets; Postgres alone moves only Postgres:

```bash
LOOM_MOVE_CH_PASSWORD=... \
LOOM_MOVE_PG_DSN='postgres://loom:...@<managed host>:5432/loom?sslmode=verify-full&sslrootcert=ca.crt' \
  loom deployment move --to-clickhouse https://default@abc123.us-east-1.aws.clickhouse.cloud --apply
```

The target Postgres is prepared with this build's Postgres migrations, then every table of
schema `loom` is copied with `COPY` and checked, and every sequence takes the source's
value. The Postgres major versions may differ. The copied authority record then takes the
next epoch on the target: a process whose `LOOM_PG_DSN` still names the source Postgres
finds another epoch than its ClickHouse records and refuses to start.

## A large deployment

- **Pre-copy while it serves.** `--allow-live` copies every ClickHouse table while the
  source still serves, and records each partition with the parts it was read from. Stop
  the source, then run the same command without `--allow-live`: it copies again only the
  partitions whose parts changed since, then completes the move. Run the pre-copy as often
  as you like; each pass copies what changed. A move that keeps the ClickHouse
  (`--to-postgres` alone) copies no ClickHouse table and refuses `--allow-live`.
- **Resume.** A run that stops (a lost connection, a full disk) is run again with the same
  arguments: it finds the move in the target's record and copies only what it did not
  verify. Postgres is copied whole on each run; it holds the live state and is small
  beside ClickHouse.
- **Parallelism.** `--parallel N` copies N tables at once (default 4). Each partition is
  read from the source and written to the target as it arrives, compressed; the move's
  host holds no copy.
- **Verification.** Each partition is checked by its row count and a sum of row hashes on
  both sides (`--verify hash`, the default). `--verify count` checks counts alone, for a
  table whose hash takes too long to read.

## After the move

The source keeps its copy: nothing is deleted from it. It records the move and refuses to
serve that copy from then on, naming the target, so two copies of one deployment never
serve at once. A build without `loom deployment move` does not read that record: keep the
source's servers stopped rather than start an older image on its stores. To serve the source again (the
target was thrown away, say):

```bash
loom deployment move --release-source
```

A Loom Lite source is released under Lite's own settings, while Lite is stopped:
`clickhouse-loom-lite --move --release-source` (`loom lite --move --release-source` with
the `loom` CLI), with the `--path` Lite runs on when it is not the default. Lite's refusal
and the move's last line name that command with the directory.

A move onto another ClickHouse server or database (`--to-clickhouse`) leaves the users of
the [SQL surface](../reference/sql-surface.md) behind: they are ClickHouse users of the
source's server, which no table holds, so their grants move with the rows while the users
stay on that server, still reading the source's copy, which no later erasure on the
target reaches. A move that keeps the ClickHouse (`--to-postgres` alone) keeps the
users, and its `loom migrate` step points their views at the target Postgres, through a
Postgres role of the surface's own. Loom makes that role there when its own role can
create roles; otherwise the step reports the surface closed, every user reading no row,
with the statements an admin runs on the target before `LOOM_SQL_SURFACE_PG_PASSWORD` is
set to the role's password and `loom migrate` runs again. The move's steps take this
process's environment, where a variable wins over the settings file, so before it set
`LOOM_SQL_SURFACE_PG_HOST` and `LOOM_SQL_SURFACE_PG_CA_PEM` for the target Postgres, or
set them empty. A `LOOM_SQL_SURFACE_PG_PASSWORD` is the password of a role an admin made
on the source, which Loom never makes: an admin makes that role on the target with the
same password, or set it empty for Loom to make its own there. Before a move to
another ClickHouse, `loom sql-access list` on the source names each user
with its views. After it, `loom sql-access revoke --user <user>` with the source's
settings takes the user's grants there and drops the user, also when the target is on
the same server, and then
`loom sql-access grant --user <user> --org <org> --namespaces <namespaces> --views <views>`
on the target makes it again, with a new password it prints once. On a server another
Loom deployment also uses, a SQL user of that name may be that deployment's, which the
grant would give the org: pick a name it does not use.

Document originals held in ClickHouse (`loom.document_blobs`, with the default
`LOOM_DOCUMENT_OBJECT_STORE=clickhouse`) move with the rows. A deployment that keeps them in
an S3 bucket (`LOOM_DOCUMENT_OBJECT_STORE=s3`) keeps that bucket: start the target with the
same bucket settings.

## What a move refuses

| Refusal                                                       | What to do                                                                                        |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| `the source still serves`                                     | stop every process, or pass `--allow-live` for a pre-copy pass                                    |
| `this move keeps the ClickHouse`                              | stop every process of the source and run the move without `--allow-live`                          |
| `this deployment is not on this command's Loom version`       | upgrade it in place first ([upgrades](upgrades.md)), then move it with the same build             |
| `this deployment runs a newer Loom version than this command` | run the move with the build the deployment runs                                                   |
| `the target ClickHouse holds another deployment`              | give an empty database, or bring the two together with [`loom instance absorb`](consolidation.md) |
| `the target Postgres holds another deployment`                | give an empty database                                                                            |
| `the target Postgres cannot run an erasure's key rewrite`     | create the `pg_repack` extension there ([requirements](postgres.md#requirements))                 |
| `no move goes from clickhouse+postgres down to clickhouse`    | the ladder goes up only                                                                           |
| `erasures still to run`                                       | start the deployment until they end, then stop it and move                                        |
| `document ingestion jobs unfinished`                          | let them end, or cancel them                                                                      |
| `the source Postgres belongs to a cell`                       | a cell moves with `loom cell`                                                                     |
| `partition ... kept changing while it was read`               | a process still writes to the source: stop it                                                     |
| `a table rebuild runs on the source, or stopped part way`     | finish or clear it with the tool that made it (its `--dry-run` names the step)                    |
| `the SLI roll-ups of ... all fold ...'s ledger`               | drop `sli_minute_refresh` in each database `LOOM_CH_TELEMETRY_DATABASE` does not name             |

## Where to use it

Where a person or a program reaches each operation of this page that is not served the same
way everywhere: the dashboard, the command line and MCP. HTTP and the five SDKs serve every
operation.

- `deployment.status` ([reference](../reference/operations/deployment.md#deploymentstatus)):
  in the dashboard under Deployment › Stores and moves; `loom deployment status`, which reads
  the stores itself, or `loom call deployment.status`. Not served over MCP: a platform admin
  reads it outside the chat.

## Related

- [Upgrades](upgrades.md), [backup and recovery](backup-and-recovery.md)
- [ClickHouse Cloud and Managed Postgres](clickhouse-cloud.md), [Postgres memory authority](postgres.md)
- [Moving orgs into another deployment](consolidation.md)
- [Deployment moves, the design](../architecture/deployment-moves.md)
