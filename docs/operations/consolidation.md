# Moving orgs into another deployment

Two commands bring another installation's orgs into a deployment that may already serve
other teams. [`loom instance absorb`](#absorb-a-whole-installation) brings every row of
orgs that are new here, history included, and is the way to gather many teams'
installations into one central deployment. [`loom instance merge`](#merge-another-installation-in-one-command)
lands orgs into ones that exist here, or under other names, and leaves their history
behind; it runs the export and import below in one command.

`loom instance export` writes one deployment's orgs into a bundle, and `loom instance
import` lands the bundle in another deployment, by a plan the operator reviews first.
Run both with the CLI where each deployment's servers run, with their settings, or ask
the servers to run them
([from the dashboard, the API or the SDK](#from-the-dashboard-the-api-or-the-sdk)). To
move a whole deployment onto other stores, see
[moving a deployment to other stores](deployment-moves.md) instead.

Consolidation joins deployments of one type and one version. Before a team's deployment is
absorbed or merged, it runs the release the central deployment runs, on the type the central
deployment has: [upgrade](upgrades.md) it in place first, then [move](deployment-moves.md) it
up the ladder if its type differs (a deployment on ClickHouse alone moves to ClickHouse and
Postgres; none moves back down). Each command checks it before it copies anything, from
the migrations each store applied, and names the step that settles a difference:

| Refusal                                                                        | What to do                                                                                                                   |
| ------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------- |
| `the source is on an older Loom version than this deployment`                  | upgrade the source in place to this deployment's release, then run again                                                     |
| `the source runs a newer Loom version than this deployment`                    | upgrade this deployment first                                                                                                |
| `the source runs on ClickHouse and this deployment on ClickHouse and Postgres` | move the source with `loom deployment move --to-postgres`, run on it                                                         |
| `the source runs on ClickHouse and Postgres and this deployment on ClickHouse` | move this deployment with `loom deployment move --to-postgres`                                                               |
| `the source runs on Loom Lite`                                                 | move it with `clickhouse-loom-lite --move` (`loom lite --move` with the `loom` CLI), then bring it in                        |
| `this deployment on Loom Lite` (a server deployment as the source)             | move this installation with `clickhouse-loom-lite --move` (`loom lite --move` with the `loom` CLI), then bring the source in |
| `runs Loom X and this deployment Loom Y` (a merge `--from` a URL)              | upgrade the older one, then merge                                                                                            |

## Merge another installation in one command

`loom instance merge` runs the export, the map and the import as one command, on the
target, with the target's settings. It fetches the source's bundle into a work
directory (`./loom-merge` unless `--work` names another), plans the import, and prints
the plan and its digest, writing nothing. Run it again with `--apply --expect-plan
<digest>` to write that plan from the bundle the dry run fetched; the command then
removes the bundle it fetched, which holds password hashes, and the map it wrote. A
`--from-bundle` directory stays where it is, in the work directory too, as does a bundle
an earlier dry run fetched there once `--from-bundle` names it.

| Source                                      | Flags                               | Exported by                                                                                                                                                       |
| ------------------------------------------- | ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A Loom Lite data directory, Lite stopped    | `--from-lite PATH`                  | `clickhouse-loom-lite --export` (`loom lite --export` with the `loom` CLI), under Lite's settings file and key, after this release's migrations                   |
| A deployment whose stores this host reaches | `--from-env FILE`                   | `loom instance export`, under the settings in `FILE` alone                                                                                                        |
| A running deployment                        | `--from URL --from-token-file FILE` | its servers (`instance.export`), for a token that wields `platform_admin` there: the bundle is downloaded, checked against its SHA-256, and deleted on the source |
| A bundle exported elsewhere                 | `--from-bundle DIR`                 | `loom instance export`, or `clickhouse-loom-lite --export --out DIR` on the machine that runs Lite                                                                |

```bash
# Another deployment's orgs, exported by its servers, land as the org acme-b.
loom instance merge --from https://loom.team-b.example --from-token-file ./team-b-admin.jwt --org acme=acme-b
loom instance merge --from https://loom.team-b.example --from-token-file ./team-b-admin.jwt --org acme=acme-b \
  --apply --expect-plan 5e25ef6da948b233
```

A Loom Lite directory is a deployment of its own type: it merges into another Loom Lite, and
joins a server deployment once it [moved](deployment-moves.md#loom-lite-to-a-clickhouse-server)
to that deployment's type.

- **Orgs.** `--org SRC=TARGET` lands a source org under another name, and `--org SRC`
  under its own. Without `--org`, `--from-lite` brings Lite's own org
  (`LOOM_SELF_SIGNUP_ORG`, `dev` by default) and `--from-bundle` every org of the
  bundle; `--from-env` and `--from` need it. A bundle brings every org it carries, so
  with `--from-bundle` `--org` renames and names each of them or none; export a bundle
  of only the orgs to bring. `--namespace` brings only the namespaces it names.
- **The map.** `--map FILE` adds namespace and subject rules ([the map](#the-map)), and
  the `--org` renames are added to it; a map entry that lands the same org elsewhere is
  refused, as is a `FILE` at the work directory's `map.yaml`, which the merge writes.
  The plan refuses a name the target already holds and names the map entry that
  settles it.
- **Settings.** The exporting child reads none of the target's `LOOM_` settings: Lite's
  come from its data directory, and `--from-env` names the one file the child reads,
  which holds the settings the source's servers run with.
- **Versions and types.** Every bundle names the type of the deployment that wrote it and
  the migrations its stores applied, and the import refuses one of another type or version
  (the refusals above). With `--from`, the source's servers write the bundle, and the merge
  compares their release with this one's before it asks them to export. `--from-env`
  exports with this release's code, from stores this release's migrations already ran on.
  A Lite directory merges into another Loom Lite; into a server deployment it moves first
  with `clickhouse-loom-lite --move` (`loom lite --move` with the `loom` CLI).
- **The review.** `--apply` refuses a work directory whose dry run fetched from another
  source, or selected other orgs or another map, and the import refuses a plan whose
  digest changed since. A dry run fetches the bundle again, replacing the one it kept.
  It refuses before the fetch a `bundle` or `bundle.tar` in the work directory that the
  last dry run did not fetch there, such as a download a stopped run left or a file of
  your own. An apply that stopped part way resumes from the same bundle when run again
  ([running it again](#running-it-again)).

To merge several installations, run the command once for each. What a merge brings and
what stays behind is the import's ([what moves](#what-moves)): to keep every row of one
installation, memory history, conversations and tasks included, move it onto stores of
its own instead ([deployment moves](deployment-moves.md)).

## Absorb a whole installation

`loom instance absorb` brings every row of another deployment's orgs into this one: their
memories with every earlier version, conversations, tasks, runs, procedures, documents,
settings, accounts and audit trail. It is the way to bring many teams' installations into
one central deployment without losing anything. Run it on the central deployment, with
its settings; it reads the team's stores directly. Or ask the central deployment's
servers to run it: **Absorb a deployment** on its Instance transfers page, or the
`instance.absorb` operation ([from the dashboard](#absorb-from-the-dashboard-or-the-api)).
Once it lands, the central deployment's processes serve the orgs at once, as after a
write of their grants.

| What it needs             | Why                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The same version on both  | the rows are copied as stored: each store's migration ledger is compared, and the older side upgrades first                                                                                                                                                                                                                                                                                                                                                                                                           |
| One type on both          | both on ClickHouse, or both on ClickHouse and Postgres, whose Postgres the absorb reads with `--from-postgres`                                                                                                                                                                                                                                                                                                                                                                                                        |
| Orgs that are new here    | each team's org lands under its own name; to merge into an org that exists, or to rename one, use `loom instance merge`; an org with any row here (a token minted here for it left one) is refused too                                                                                                                                                                                                                                                                                                                |
| No retention of their own | an org or namespace with its own retention is refused: this deployment's TTLs would apply its defaults until its reconcile ran                                                                                                                                                                                                                                                                                                                                                                                        |
| First-boot steps passed   | under the Postgres authority, each deployment's one-time steps of its first Postgres-mode boot: the copy carries the team's Postgres rows as those steps left them. Run this build's `loom migrate` on the side the refusal names, or start a server there and wait until it serves. A team upgraded by `loom migrate` alone still holds its memory rows plain, which a server's boot seals once, and this deployment's boot already sealed its own: start a server on the team's deployment and wait until it serves |
| The team's root secret    | `--source-secret-file`: the credentials the team saved (repository tokens, source passwords) are sealed again here; a pass without it leaves them out, and a later pass with it copies them again, the last one included. Once the last pass's Postgres copy commits, the orgs are served here and nothing is copied again: its report names each table whose credentials to set again                                                                                                                                |
| A bucket for its objects  | an original or a context offload the team keeps as an object (`document_object_store: s3`) is copied, inside the store, into this deployment's bucket under its own prefix, before the row naming it lands: this deployment needs `document_s3_bucket`, credentials that read the team's bucket, and a prefix whose roots (the originals' and the offloads' beside them, `<prefix>-offloads`) neither hold nor sit under the team's, since an erasure deletes an org's objects by prefix under both                   |

```bash
export LOOM_ABSORB_CH_PASSWORD=...           # the team's ClickHouse password
loom instance absorb --from-clickhouse https://loom@team-a-ch:8443/loom --source-secret-file team-a.key --live
loom instance absorb --from-clickhouse https://loom@team-a-ch:8443/loom --source-secret-file team-a.key --live --apply
# stop every process of team A, then:
loom instance absorb --from-clickhouse https://loom@team-a-ch:8443/loom --source-secret-file team-a.key --apply
```

- **While the team works.** `--live --apply` copies while the source serves, its
  service-level minutes included, and holds back its accounts, bots, grants and sign-in links,
  so nobody signs in to an org still landing. Use no token for the team's orgs here until
  the last run lands: each run replaces their rows in the partitions it copies again,
  rows such a token wrote included, as its plan says.
  Run it as often as wanted: each run copies again only the partitions whose parts
  changed. Without `--org` it brings every org the source holds, an org created there
  between runs included; a run that names every org the source holds is the same absorb.
  An org deleted there between runs takes what earlier runs copied of it here with it.
  Once such an absorb has begun, a run that names only some of its orgs is refused: finish
  it without `--org`. Once a run that names some orgs has begun, a run without `--org`
  while the source holds other orgs, or one that names some of the same orgs and not
  exactly them, is refused: finish the named run with its `--org`, then bring the others
  with theirs. A run that names some orgs goes on as the same absorb once the source holds
  no other org, with `--org` or without. Once the source deleted some of the orgs a run
  named, the next run with the same `--org`, or with only the orgs the source still holds,
  goes on with that absorb and deletes what earlier runs copied of the others; after it,
  name only the orgs the source still holds. Once an absorb of every org landed, an org the
  team creates after (with the source released) comes with `--org`, and a run without
  `--org` names it; once the source holds none of the orgs that absorb brought, a run
  brings the orgs it holds, with `--org` or without. Under the Postgres authority an
  absorb takes the whole source, so such an org comes with `loom instance merge` instead.
- **The cutover.** With every process of the source stopped (the check reads the
  heartbeats, which a `loom` command does not write: run none that writes to the source
  until the cutover ends), `--apply` waits for the source's roll-ups (costs, spend,
  search statistics, service levels) to fold what it took last, copies what changed since
  the last run, lands the accounts, bots, grants and sign-in links, and checks each
  table's rows of the orgs by count and hash against the source's.
  The wait lasts as long as the cost, spend and service-level roll-ups gain on the
  source's last request, a minute for each hour they fell behind, and refuses the run if
  one stops gaining short of it: this deployment counts the orgs' copied requests only
  through those roll-ups. Read the source's `system.view_refreshes` for the failing
  refresh, let the views catch up, and run again. A run that stops resumes where it
  stopped; a run after the cutover copies nothing. Once no active org of the source is
  left, the source records that it moved and refuses to start; a build without
  `loom deployment move` does not read that record, so keep its servers stopped rather
  than start an older image on its stores. Run
  `loom deployment move --release-source` on it to undo that. The orgs' copied request
  rows read `ingested_at` 1970-01-01 here, in `sql_v1_agent_events` too: this deployment
  takes them at the epoch so that its own roll-ups do not count them a second time.
- **One org at a time.** With `--org`, the source keeps serving its other orgs after the
  cutover. Its own org directory then holds each absorbed org suspended, so with auth on
  its processes answer 403 `ORG_SUSPENDED` for it and its workers take none of its items;
  nothing of it is deleted there. Once this deployment serves the org, delete the source's
  copy with `org.delete`, or reactivate it there with `org.update` to serve it again.
- **Under the Postgres authority.** Name the team's Postgres too, and absorb every org it
  holds: with no org directory, a source of this shape cannot refuse the orgs it gave
  away. The passes while it serves copy ClickHouse alone, all but the originals; the last
  one copies the orgs' Postgres rows in one transaction, then their accounts, then their
  originals. So the stop lasts as long as the originals take to copy: this deployment
  deletes an original's row that no Postgres catalog row names, and the catalog comes with
  the Postgres copy. It refuses while the team still owes its own ClickHouse a revision, a
  document, an audit row, a task event or a record write, or runs an ingestion or an
  erasure: stop the team's web processes, leave its workers running until a dry run lists
  nothing owed, then stop them and run the last pass. From the first last pass on, the
  orgs act here, so keep the team stopped: a `--live` run is refused, and a later last
  pass compares the team's Postgres with what the copy recorded and refuses, naming the
  tables, if the team wrote since; a merge or an expiry on the team's ClickHouse is not a
  write, nor are the marks its roll-ups keep refreshing after the stop. What the orgs
  write here after the copy is never deleted: a run that stopped after it lands the rest
  beside their rows.

  ```bash
  export LOOM_ABSORB_PG_PASSWORD=...         # the team's Postgres password
  loom instance absorb --from-clickhouse https://loom@team-a-ch:8443/loom \
    --from-postgres postgres://loom@team-a-pg:5432/loom --source-secret-file team-a.key --live
  ```

  A team on ClickHouse alone moves to ClickHouse and Postgres first
  ([`loom deployment move --to-postgres`](deployment-moves.md), into a database of its
  own), then is absorbed. Source workers enrol here again, and their approvals are given
  again; a compiler-tier upload or a shipped index under way is sent again.

- **Revocations.** The team's revocations of the orgs' end users, org admins and bots
  land before their accounts do, so nobody the team revoked reaches the orgs here. Its
  cutoffs that name no org and its revoked token ids land too, without the team's reason
  and revoker. A person the team revoked outright, by name or by SCIM, names no org, and
  their revocation spans the team's deployment: the absorb refuses, naming each such
  subject, until this deployment revokes each one too, spelled as the refusal names it
  (`loom revoke-token --subject <subject>`, which revokes them in every org here). When
  each of the team's revocations lapses, the refusal says that waiting for them works too.
  A token id revoked for good that reads as an undashed UUID, which an issuer may give a
  person as a subject, is refused as a person is; revoking it here settles it either way.
  A person's subject of 32 lowercase hex characters is copied as a token id, and revokes
  the person in every org here, when it was revoked until a given time (until then) or
  is no UUID.
- **What stays behind.** Tokens and sign-in sessions, which the source's keys signed:
  people sign in here again, and agents and bots take new tokens here. A bot whose name
  another org's bot holds here, or one that wields `platform_admin`, stays behind. Under
  the Postgres authority a name another org's bot takes here while the copy runs refuses
  the copy, which a rerun leaves out. Bot saves here wait for the copy's commit, for at
  most their statement timeout, and one that waited for a name the copy brought answers
  "moved to another org; send this again". A decision on a held document value (released
  or purged) stays with the copied documents, but a later write of the same value here
  holds it again, as this deployment keys held values under its own hold key. Crawl
  approvals are cleared, so each crawled source is approved again. Caches, leases, the
  source's own move records and its governance outbox stay behind too: the outbox's
  records of removals serve restores of the source's own backups, so keep its stores for
  as long as those backups. Grants to the source's SQL users stay behind, since this
  deployment's ClickHouse may hold a user of the same name for someone else: grant each
  one again here (`loom sql-access grant`). On the source those users go on reading the
  orgs' rows, which no later erasure here reaches. After an absorb of every org, revoke
  each with the source's settings (`loom sql-access revoke --user <user>`, which takes
  its grants there and drops it). With `--org`, `org.delete` on the source, which refuses
  until `LOOM_ORG_DELETE_GRACE_DAYS` (30 by default) after the cutover suspended the org
  there, or takes `immediate` with a `reason`, starts the erasure of their rows of the
  org; until then revoke there the users whose grants name only that org. When the source
  shares this deployment's ClickHouse server, revoke a user there before granting it
  here: the server's users are shared, and a revoke drops the user whichever deployment
  granted it.
- **The audit trail.** Each copied audit row keeps its time and hash; this deployment's
  audit verifier reports the windows they land in as late inserts, not as tampering.

A team on Loom Lite moves its directory onto a ClickHouse first with
`clickhouse-loom-lite --move` (`loom lite --move` with the `loom` CLI), into an empty
database this deployment's ClickHouse holds or one of its own, then is absorbed from
there.

## What moves

| Moves                                                                                                                                                             | Stays behind                                                                                                                                                                                                                                 |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Memory namespaces, with their settings, per-type settings, policies, guide and identity decisions                                                                 | Code-index and mirror namespaces, and collections: the target indexes the repositories again                                                                                                                                                 |
| Password accounts, with their argon2id hash, so the person signs in with their old password, and single sign-on accounts with their links under `sso_same_issuer` | Tokens, signing keys and the service accounts', bots' and connected accounts' credentials: the receipt lists each for its owner to set up again                                                                                              |
| Live grants, under the mapped subjects, with the import as `granted_by`                                                                                           | Pending join requests, open invitations (`grants.invite` links: an admin invites again on the target), revoked grants, groups and the grants of groups, agents and `everyone`, which collections hold                                        |
| Blacklist entries, before any content, each on the created namespaces it reaches                                                                                  | Conversations, session briefs, tasks, promoted shared memories, records, memory evidence, working memory blocks, memory links, category assignments and entity types: the manifest counts them per namespace                                 |
| Deletion refusals, after the content, so the target refuses what the source deleted                                                                               | Extraction policies (the org's own too), the conflict allowlist, ontology entries, profile schemas, memory webhooks, categories, record schemas and dataset approvals: the manifest counts them per namespace for the owners to set up again |
| Live memories with their validity, plus `created_at` and attestation in a created namespace                                                                       | Documents an end user wrote, which the target could not erase as theirs: the manifest counts them                                                                                                                                            |
| Documents with their originals, embedded again by the target's embedder                                                                                           | Knowledge sources with a remote, and the documents a registered source syncs again or a removed one retires, except recording transcripts: the manifest lists the sources to register again, and counts the documents                        |
|                                                                                                                                                                   | A memory's earlier versions and its deleted memories: on the target, its history and a rollback start at the imported version                                                                                                                |
|                                                                                                                                                                   | Embeddings, the alias map, the entity graph, caches, traces, rollups, the audit log and agent events: the target builds what it needs again                                                                                                  |

A namespace's settings move except those naming the source's services or rows:
`rerank_endpoint`, `classify_endpoint`, `budget_alert_inbox`, `reminder_inbox` and
`released_aliases` are cleared for the target's owners to set again. A created
namespace's own `retention_days` and `warm_days` land as `namespace.register` writes
them; their change times are the landing's time. A `warm_days` is cleared, and counted
as `warm_days_cleared` in the receipt, where no table of the target has the warm volume,
as on ClickHouse Cloud: a warm tier only moves rows between disks. On a ClickHouse-only
deployment (a server or chDB), where each namespace's value is a case of every table's
TTL, the plan refuses values that would render a TTL past the target's `max_query_size`.
A created namespace's memories, their search documents and vectors keep the source's
`created_at`, so they are written only once the installed TTL gives the namespace its
value where it is longer than the memory default (`LOOM_RETENTION_MEMORY_DAYS`) or the
search documents' default (`LOOM_RETENTION_MEMORY_EMBEDDINGS_DAYS`). The server's
reconcile pass installs it, so the target's server must be running with
`retention_reconcile_enabled`; an import that waits three reconcile intervals stops with
nothing of the content written, and a rerun resumes. The CLI on chDB, the only process
on its store, installs it itself, and stops unless its retention settings are the ones
the server last installed: run it with the server's settings file (for Loom Lite,
`LOOM_ENV_FILE=<data>/loom.env`). Imported memories and documents carry
`source_class=imported` and the importing command (`process:cli:instance`), or the
platform admin who asked the server for the import, as `actor`. A
document lands with its text and original, and its `ingested_at` is the import's time;
the source's record of how it extracted them (`format`, `parser`, `coverage`,
`artifact_sha256` and its ingestion) stays behind. `memory.bulk_set` embeds a merged
namespace's memories as it writes them; a created namespace's are queued for the
embedding worker as each batch reaches ClickHouse. Under the Postgres memory authority, a
batch whose publication was owed keeps the source's `created_at`, so its rows reach
vector search once the worker's walk over every memory reaches them, one slice of
`LOOM_REPAIR_SLICE_ROWS` rows a pass.

## Procedure

1. Finish the source's erasures: the export refuses while one has not completed. Under
   the Postgres memory authority it also refuses while a selected namespace has
   documents waiting for publication, and until the upgrade's one-time steps have passed
   (`loom migrate` runs them).
2. Stop writes to the source. The bundle holds the rows at the moment each section is
   read. An erasure requested while the export reads refuses the export at its end,
   which removes what it wrote. One the source runs after the export does not reach the
   bundle: export again, or run the same erasure on the target once the import finishes.
3. Export, on the source:

   ```bash
   loom instance export --org acme --out ./acme-bundle
   loom instance export --org acme --namespace notes --out ./notes-bundle
   ```

   With `--namespace`, the bundle carries that namespace's content, and the account rows
   its grants and owner name, so the plan can place them, each with its blacklist
   entries and single sign-on links. Those accounts' own content, their per-type
   settings, policies, guide and identity decisions included, moves with a later export that selects them,
   which the target reads as the same landing. An org or namespace with nothing to
   export refuses the export. The manifest names the bundle's format version, and an
   import refuses a bundle of another: export with a build whose bundles the target's
   build reads, such as the same release.

   A bundle holds password hashes and `high` memories: it is written readable by its
   owner only, and is copied to the target whole, the way a database dump is. An export
   that stops on an error, Ctrl-C or SIGTERM removes what it wrote; one killed outright
   leaves files no import accepts, so delete that directory. Like a dump, the export
   writes no audit row per memory it reads.

4. Plan, on the target. The dry run reads the target, prints each decision and refuses
   the plan while anything is unresolved:

   ```bash
   loom instance import --bundle ./acme-bundle --map map.yaml
   ```

   Under the Postgres memory authority the import refuses, like the export, until the
   upgrade's one-time steps have passed on the target (`loom migrate` runs them). Each
   problem says what settles it. Where a map entry does, the run prints the entries as
   YAML to copy into the map. The dry run builds every memory the bundle brings into a
   namespace it lands, as the run would write it, so one the target cannot store (a date
   past 2106, a value nested more than 100 arrays and objects deep, text the Postgres
   memory authority refuses, or in a merge a value past its `char_limit`) is named here,
   not part way
   through the run; it may name one the run would then leave out, such as a key the
   target holds. Under the Postgres authority it also names a document whose address
   holds text Postgres cannot store.

5. Apply the plan it printed. `--expect-plan` refuses to apply a plan that changed since
   the dry run, because the target or the map changed:

   ```bash
   loom instance import --bundle ./acme-bundle --map map.yaml --apply --expect-plan 5e25ef6da948b233
   ```

6. Hand out the receipt's `set_up_again` list (the source org's service accounts, bots
   and connected accounts, whichever namespaces the bundle selects), and register the
   repositories and knowledge sources the manifest's `left_behind` names. A source
   registered again writes its documents again, and keeps them up to date. A source
   removed with its documents kept writes them no more, so they move with the bundle,
   and a source retiring its documents takes them with it. A recording source lists only
   its last weeks of meetings, so its transcripts move with the bundle instead: they
   never change once written, and the source leaves each address it finds held as it is.

Imported memories do not retain capture provenance. Capture credentials are issued by
the destination deployment and apply to new writes there.

## From the dashboard, the API or the SDK

A token that wields `platform_admin`
([who wields platform_admin](../architecture/security.md#who-wields-platform_admin)) runs
the same export and import on the servers, on a deployment with auth on: **Deployment →
Instance transfers** in the dashboard, the `instance.*` operations, or the Python SDK's
`agent.instance`. Each request is a transfer the `instance_transfers` worker runs, one at
a time, as the admin who asked for it:

1. **Export** (`instance.export` with `orgs` and, optionally, `namespaces`): the worker
   writes the bundle and stores its tar in the deployment's ClickHouse, in 4 MiB parts,
   for `LOOM_INSTANCE_BUNDLE_RETENTION_HOURS` (72 by default) from when it is stored. The
   transfer is `ready` once it is stored, and `expired` once the retention runs out;
   download it with `instance.bundle.get_part`, part by part. An org no cell may hold is
   refused (422), as `loom instance export` refuses it: one longer than 2048 bytes, empty,
   `-` or `*`, or holding a NUL or a lone surrogate. A namespace name holding a lone
   surrogate is refused (422) too.
2. **Upload** the tar on the target (`instance.bundle.put_part`, from part 0; the last
   part may name the tar's SHA-256). The worker unpacks it, checks every file against the
   manifest, and the upload is `ready`, kept for the retention from its first part. An
   upload that takes no part for an hour, or one still taking parts when the retention
   runs out, is failed and its parts dropped.
3. **Plan** (`instance.import` with the stored bundle's id and the map file's YAML; a map
   that does not parse is refused at once): the transfer ends `done` with the plan's
   lines and digest in its `result`, and writes nothing; a plan with problems ends
   `failed` with them.
4. **Apply** with `apply: true` and `expect_plan` set to the digest reviewed. The
   receipt lands in the transfer's `result`.

**Bring in from another Loom**, on the target's Instance transfers page, runs steps 1 and
2 in one go: give the source's address, a token of the source that wields
`platform_admin` and the orgs. The source exports them, and the page moves the bundle's
parts from the source to an upload here one part at a time, then deletes the source's
copy; plan and apply the upload as any other. The token stays in the page and goes to the
source alone, and the source must list the target dashboard's origin in
`LOOM_CORS_ORIGINS`.

### Absorb from the dashboard or the API

**Absorb a deployment**, on the central deployment's Instance transfers page, runs the
[absorb](#absorb-a-whole-installation) on its servers: give the team's ClickHouse address
and password, its Postgres address and password under the Postgres authority, the orgs
(every org it holds when empty) and, optionally, its root secret. **Plan** reports what the
orgs hold and what the source still owes, **Copy while it serves** runs a pass that holds
back accounts, bots, grants and sign-in links, and **Finish**, with every process of the team
stopped, runs the last pass, which lands them and fences the source. The page keeps what
was typed while it is open, so each step runs without typing the passwords again, and it
shows each pass's report as the worker saves it, every 30 seconds.

Each step is an `instance.absorb` call (`from_clickhouse`, `clickhouse_password`,
`from_postgres`, `postgres_password`, `orgs`, `source_secret`, `live`, `apply`), a
transfer of kind `absorb` the `instance_transfers` worker runs with the engine
`loom instance absorb` runs. Its `source` shows the addresses with no password; the
passwords and the root secret are sealed with this deployment's root secret in the
transfer, and cleared, with every earlier version of its row, once the pass ends, fails or
is deleted. The `result` holds the report's `lines`, the `rows` copied, whether the orgs
`landed` here and what the source still `owed`. A refusal fails the transfer with what
settles it; any other error runs it again, as for every transfer. A pass the worker's pass
deadline (`LOOM_INSTANCE_TRANSFER_MAX_PASS_SECONDS`) cuts off stops between partitions and
resumes from what it recorded at its next run; one too large for three such runs runs
from the CLI instead. The servers must reach the team's stores, and only a platform admin
names them. With `outbound_hosts_mode=enforce`, `outbound_hosts_allowlist` lists their
hosts: `instance.absorb` refuses a host it does not admit, and a pass fails on one taken
off it since. `instance.absorb` writes an audit row naming the orgs and the addresses; it
answers 503 until every replica serves the absorb's columns.

```python
admin = loom.Agent(org="ops", api_key=PLATFORM_ADMIN_TOKEN, base_url=CENTRAL)
t = await admin.client.instance.absorb(
    {
        "from_clickhouse": "https://loom@team-a-ch:8443/loom",
        "clickhouse_password": PW,
        "live": True,
        "apply": True,
    }
)
t = await admin.instance.wait(t["id"])
print("\n".join(t["result"]["lines"]))
```

### Export and import through the servers

```python
admin = loom.Agent(org="ops", api_key=PLATFORM_ADMIN_TOKEN, base_url=SOURCE)
t = await admin.client.instance.export({"orgs": ["acme"]})
t = await admin.instance.wait(t["id"])
await admin.instance.download(t["id"], "acme.tar")
```

The tar holds the bundle directory's files: `tar -cf acme.tar -C ./acme-bundle .` makes
one from a bundle the CLI wrote (the AppleDouble `._*` members macOS `tar` adds are
skipped), and `mkdir acme-bundle && tar -xf acme.tar -C acme-bundle` gives the CLI a
bundle downloaded from a server. A section record past 256 MiB, one that is not UTF-8 or
not a JSON object, or a record or manifest holding a lone surrogate (a `\ud800` to
`\udfff` escape) refuses the bundle, in the CLI as on a server: an export writes none,
and an import reads none. A part may be sent again after a server error or a cut
connection: it replaces its copy, and the last part of an upload that already ended
answers with the upload, or, once the upload failed, with its error (409). A first part
sent again starts another upload: the one it left stops taking parts and is dropped an
hour later, or, when that part was its last (a tar of up to 4 MiB), is stored too until
its retention ends. The SDK and the dashboard resend a part on their own.

A run needs room for the bundle twice, as files and as its tar, in
`LOOM_INSTANCE_TRANSFER_WORK_DIR` (the system temp directory when unset; the Helm chart
sets `/app/var/transfer-work` on the cache volume, sized by `cache.sizeLimit`). A
refusal (an erasure not yet finished, a plan that changed) fails the transfer with what
settles it; any other error runs it again, and a transfer stopped three times fails,
naming the error its last run stopped with. A run cut off by
`LOOM_INSTANCE_TRANSFER_MAX_PASS_SECONDS` counts as a stop; a run a rolling upgrade
holds back does not.

`instance.transfer.list` leaves out each transfer's map and result, which
`instance.transfer.get` has. `instance.transfer.delete` drops the stored bundle, the
map, the result and every earlier version of the transfer's row, and neither op shows
the transfer again; it is refused while a run holds the transfer, and a run cut off (its
process died) is deleted as a queued transfer is, keeping what an import wrote before
it. A delete stops only its own transfer: an import that already read the bundle goes on
to apply it. No answer of these ops is kept in the replay cache.

Under the Postgres authority a transfer is kept as a Postgres job, which a run claims by its
token instead of a named lease (`server/core/leases.py`): a delete is refused while a run
holds it, and an erasure that finds one waits out its run's lease before it drops the
bundle. A transfer queued before the upgrade to this version, or before a move from the
ClickHouse authority, is moved from the ClickHouse ledger into a job when the server boots,
keeping its id.

An erasure of any scope in an org deletes, in the same way, every transfer whose bundle,
map or plan names the org, and the stored bundle of each such import that began to
apply; a queued transfer ends unrun and leaves the list, a run under way ends with no
outcome, and what a run cut off since then stored goes at the worker's next pass. A
bundle an erasure of its orgs was requested for since its transfer began is dropped
before any part of it is served or imported. An import an erasure in an org its bundle
or map names was requested for since it was queued ends unapplied, with no map or plan.
An export or an import waits until every erasure in an org it names has completed and is
a few minutes old (503, `retry_after_s` 300), and an upload whose bundle holds such an
org fails: upload it again once each completes and is a few minutes old. A failed
erasure that has used up its attempts runs again only when an operator resumes it:
`loom erasure-re-verify` lists the failed ones, `--resume` runs each once more, and one
waiting for a replay after a restore runs with `loom reconcile`. An import already
applying when such an erasure is requested still writes the rest of its bundle, as any
write after an erasure lands: the worker logs the erasures to request again.

A session erasure, a writer's delete of one of their sessions, is an erasure of the org
too: it drops the org's stored bundles and fails a running export, upload or import,
whose refusal names `a session delete in <namespace> at <time>`. Run the transfer again
once the delete completes.

During a rolling upgrade, `instance.export`, `instance.import` and an upload's first
part answer 503 until every replica serves the transfer tables
([rolling upgrades](../architecture/rolling-upgrades.md)). `instance.export`,
`instance.import`, `instance.absorb`, `instance.transfer.delete` and each
`instance.bundle.put_part` and `instance.bundle.get_part` write an audit row; the map file
and an absorb's credentials stay out of it.

## The map

```yaml
orgs: # source org: target org (default: the same name)
  acme: acme
sso_same_issuer: false # the source signed people in with this identity provider
namespaces: # "<org>/<namespace>": rule (default: create)
  acme/notes: { rename: notes-legacy }
  acme/lessons: { merge: lessons } # add grants: true to carry its grants too
  acme/scratch: skip
subjects: # "<org>/<subject>": rule
  acme/alice: u-alice-1a2b3c4d # the same person's account on the target
  acme/bob: { claim: bob-legacy } # a claimable account under another handle
  acme/user:42: keep # the same end user on the target
  acme/sa:ci-1a2b3c: drop
```

An `orgs` entry naming an org no cell may hold, as for an export, and an entry holding a
lone surrogate (a `\ud800` to `\udfff` escape) are refused by name, by `loom instance
import` and by `instance.import` (422). An org's name may hold `/`, so `instance.import`
takes a key to name each of its prefixes up to a `/` as an org, passing over an empty one,
`-` and `*`, which name none. It refuses (422) a key with another prefix no cell may hold,
and a map naming more than 10,000 orgs, counting those prefixes.

- **Created namespaces.** A namespace is created under its own name, or the name the map
  gives it, owned by the source's owner under the mapped subject; where the map drops
  that subject, or there is none, the import owns it, as the dry run says. The plan
  refuses a name the target already holds (a namespace or a released alias), a name in
  use there with no namespace row (it holds data, or a grant, a source, an erasure or a
  setting names it) and a name of the form single sign-on gives a person. Two source
  orgs landing in one target org may not bring the same name. In a target org that
  serves others, a namespace anyone in the source org could join at once lands with
  `join_policy: approval`, so a namespace admin approves each member of the target org
  who asks. Its rows name their verifier and locker, its policies and guide revisions
  their writer, and its identity decisions who made and who revoked each, under the
  mapped subject, and no one where the map drops it. Per-type settings, policies, the
  guide and identity decisions land with a created namespace only, from the bundle that
  brings its content. The alias map and its blocking keys, which the export leaves
  behind, are built again from the names each written batch of memories carries, as
  their writes built them; the one-time upgrade pass's entries do not move. Its grants land before its memories, so each write of
  memories reads the namespace's keys again just before it: a key someone writes there
  while the run goes on stays theirs.
- **Merged namespaces.** `merge` writes into an existing namespace through
  `memory.bulk_set`, so the blacklist, conflict surfacing, pinned peers and the skip of
  an unchanged restatement hold there, with every entry checked, oldest first, and none
  reinforcing a row.
  - **Held keys.** It only adds: a key the target namespace holds or has held under the
    same agent, user and session is left as the target has it. Under the `newest_wins`
    policy, where a same-key write retires the older rows in other sessions too, a key
    is also left alone where the target holds or has held it for the same user in any
    agent or session, or, for a row with no user, for anyone; a namespace definition,
    which no other write of its key retires, holds only its own row. Each write reads
    that again just before it, so a key the target's owners write while the run goes on
    stays theirs too.
  - **Rows of one key.** Of the rows the bundle brings that a write of one would retire
    (one key under one agent, user and session, across two merged namespaces too, and
    under `newest_wins` one user's rows of a key, or the rows of a key with no user),
    the newest by `valid_at` (its `created_at` where it has none), then the first in the
    bundle, lands, and the receipt counts the others as `memories_superseded`. Under
    `newest_wins` the rows with no user are written first, so a named row of the same
    key, which a later write with no user would retire, lands beside them, as the source
    served both. A namespace definition, which no other write of its key retires, is
    written before them.
  - **Conflicts.** Admission may still mark a target row a merged one contradicts as
    conflicted, and retire one: under `newest_wins`, a row that states the same
    attribute of the same subject with another value, unless the merged row is the older
    statement by `valid_at`, and, with the conflict resolver on, one it judges the
    merged row updates. The merge writes in calls of up to 500 rows, each oldest first:
    of two statements of one attribute in different calls the older can be written
    second, and then it retires nothing, so the pair stays as a conflict to review.
- **Refused rows.** A row the target's blacklist or the source's refusals refuse is left
  out, and the receipt counts it as `memories_refused`. The import checks each value
  whole against the target's regex patterns: no request waits on it, so the work budget
  that refuses a request's value too long to check does not bind it.
- **Merged rows.** The source's refusals that reach the source namespace refuse the rows
  it brings, and none is stored on the target's namespace. A merge writes the rows reads
  serve, active or conflicted (the target's admission judges the pair again): a row in
  another state, redacted, or past its expiry when the run starts, is left out (one that
  expires before its write lands with a one-second expiry), and pins and locks are not
  carried. A merged row's `created_at` is the import's; its validity, expiry,
  sensitivity and evidence are the source's, except the grade and references of a
  `cited` row, which name documents of the source and are left out. The target's
  sensitive retention window applies to a merged row as to any write there, and
  `memory.bulk_set` gives it the
  target's expiry action for the level it grades the row at, so the dry run names a
  merged row the source expires by an action other than deleting it when the target's
  differs: land its namespace as a created one, which keeps it. The reason recorded for
  an expiry is not carried. Admission may decline a memory (a pinned peer, or a
  restatement it folds into a row): the receipt counts it as `memories_not_admitted`.
  A memory whose key a
  [required regression suite](../architecture/regression-suites.md#a-batch-write) of the
  target covers is not written until the suite holds passing results for its text: the
  receipt counts it apart, as `memories_checks_required`.
  Under the Postgres authority a `memory.bulk_set` call that commits but whose
  publication to ClickHouse is owed is left to the delivery worker, and the run goes on:
  the receipt counts its entries as `memories_publication_pending`, as admission's
  answer for each is lost.
- **Deletion refusals.** The source's record of the values its users and erasures
  deleted (fingerprints, no text) lands once a namespace's memories and documents have,
  so the target refuses a later write of such a value as the source does (`forgotten`).
  A namespace's refusals, and those of its users there, land with it under the mapped
  user; a user erasure's apply to the mapped user across the target org. A dropped
  user's do not land. A merge stores only a named user's refusals, not a namespace
  erasure's nor those of rows with no user: the target namespace is not the source's to
  refuse for. A source row that a later deletion's fingerprint matches lands as the
  source served it. The receipt counts each source refusal of a namespace the run lands,
  and each of a user erasure in an org it lands in, as landed (`deletion_refusals`),
  held by the target already (`deletion_refusals_the_target_holds`) or left out
  (`deletion_refusals_left_out`). A source memory whose value the target's writers
  deleted is left out, since the deletion is theirs, and the receipt counts it as
  `memories_forgotten`.
- **Documents.** A document whose `source_uri` the target namespace holds or has held is
  left as it is, read just before its write, and of two namespaces merged into one, the
  first in the bundle brings an address both hold. Under the Postgres authority a
  document that commits but whose publication is owed counts as written, and the run
  goes on. A document whose address a
  [required regression suite](../architecture/regression-suites.md#every-write-of-a-document)
  of the target covers is not written until the suite holds passing results for its
  text: the receipt counts it as `documents_checks_required`, and the run goes on. A
  held copy does not take its address: a later copy of it, from another namespace
  merged into the same target, is tried. A document keeps the passages its original
  hid ([hidden text](../architecture/living-documents.md#hidden-text)), so agents on
  the target read it without them, as on the source; a bundle exported before Loom
  marked hidden text holds none.
- **Accounts.** A password account lands as a claimable one under its handle; a new
  handle for one may not start with `u-`, the prefix of single sign-on's names. A single
  sign-on account lands as the bullet below says.
  - **Refused handles and emails.** The plan refuses each of these and proposes a new
    handle or `drop`:
    - a handle the target holds as a namespace or a released alias;
    - a handle that already holds access there: a grant, a namespace, a token or a task
      names it, or a setting such as `LOOM_PLATFORM_ADMINS` does;
    - a handle in use there with no namespace row: a namespace of that name holds data,
      or a grant, a source, an erasure or a setting names it;
    - a handle the target revoked outright, in any org or by the target org's own SCIM
      token, which no token would sign in as there, unless the source revoked that account
      too;
    - an email that already signs in on the target, as the owner of an active row whose
      contact it is;
    - an email another account of the bundle lands with, which single sign-on would
      refuse.
  - **Mappings.** Mapping an account onto a target account gives that account the source
    account's content and grants, and nothing proves a target account's contact email:
    map only the same person. A mapping names a live account, grant subject or namespace
    owner of the target org, never one the target deleted or revoked outright, under any
    spelling the gate folds onto it, nor an address the target's single sign-on refuses:
    one SCIM deactivated, or one whose account the target revoked. A mapped account's
    namespace is an ordinary one that lands as its `namespaces` entry says, by default
    under its own name, owned by the account it maps to. A `namespaces` entry for a
    claimed or dropped account refuses the plan: `claim` gives a claimed one another
    handle.
  - **Single sign-on accounts.** A single sign-on account has no password to prove the
    person, so it needs a mapping, or `sso_same_issuer: true` when both deployments use
    the same identity provider, which also carries its links. An account single sign-on
    made on the source lands as one it did not make on the target, so the target never
    gives back an owner grant the source revoked. With no password, its row stays an
    account only under a name of the form single sign-on gives a person, so a new handle
    for one keeps that form, and the plan proposes one that does.
  - **Revoked accounts.** An account the source revoked, by an operator or by SCIM,
    lands with no password, email or links, and its grants stay behind; nobody signs in
    to it, so the plan checks none of its emails. The grants to an address the source's
    single sign-on refuses for a revocation or a SCIM deactivation stay behind too, in
    any org of the bundle, and the plan refuses a map entry that keeps or maps one: an
    address SCIM deactivated, whatever account it reaches; one whose active account (the
    row naming it as its contact) is revoked by its name or owner; and, where no active
    row names it, one a revoked row names, deleted rows too, in any org of the source,
    as the export cannot tell which org single sign-on makes accounts in there. An org's own
    SCIM token revokes and deactivates in that org alone, and so does the bundle: an account
    it revoked, an address it deactivated and an address whose account in the org it revoked
    are refused in that org of the bundle and nowhere else. An enforced cell with SCIM on
    also refuses an address SCIM never provisioned; the bundle does not carry that rule, so
    the target's own provisioning decides.
  - **Revoked after a landing.** When the source revoked an account after an earlier
    bundle landed it as one that signs in, the plan refuses, whatever the map now does
    with it, until the target revokes that account
    (`loom revoke-token --subject <handle>`), which also ends the tokens and sessions it
    has had there since. The plan reads earlier landings only in the target org each
    source org lands in now. The revocation reaches the handle in every org of the
    target deployment; where another org has an account under it, deleting the landed
    account (`namespace.delete`) ends this refusal instead, but ends only its sign-in: a
    token it already holds keeps its grants until it expires. For a landing an earlier
    run did not finish, the plan then proposes another handle.
- **Subjects.** The plan decides the subjects a landing needs: a created namespace's
  grants, owner and end users, and whoever verified or locked a memory, wrote a policy
  or guide revision, or made or revoked an identity decision there; a merged one's end users, and its grant subjects when it
  carries its grants; none of a skipped one's. It also decides each end user a deletion
  refusal names: a point deletion's where its namespace needs its users, and a user
  erasure's in any case, since the erasure applies across the org, so a `--namespace`
  bundle asks about every user erased anywhere in the org. A grant to an email admits
  whoever proves the address at sign-in on the target, as on the source; it lands under
  the account that verified the address there, if one did (see Grants). A `user:`
  subject is kept in a target org only the import lands in. In one that serves others,
  or that two source orgs land in, it may name another person, so it needs `keep`, a
  mapping to another `user:` subject (an id: `user:-` and `user:` name no user), or
  `drop`. Its decision moves that end user's memories and deletion refusals too; two end
  users of one source org may not land as one. `group:`, `agent:` and `everyone` hold
  grants on collections only, so the plan refuses one on a moved namespace until the map
  drops it or maps it to a person's subject, and refuses a mapping onto one. `sa:`
  subjects are dropped, and `keep` on one is refused. A grant or owner that spells
  exactly one account of the bundle with its ASCII letters in another case is that
  account, as the source's gate folds them: the map may drop that spelling, and any
  other entry for it refuses the plan. Any other subject needs a mapping or `drop`. No
  grant of a subject the source revoked outright lands (an end user's revocation is
  `<org>/user:<id>`), and the plan refuses mapping one onto a target subject, who would
  gain its content. The target does not carry the revocation, so an end user the source
  revoked needs `keep` or `drop`: under `keep` the target's end-user tokens for its id
  read its rows again.
- **Grants.** A grant lands under the subject `grants.create` would write it under (a
  verified email's account handle). It is left out when the person already holds that
  role or higher there under a verified spelling, or a target admin revoked them there
  under any spelling the directory ties to the subject or on the row it would write. A
  person is matched as the gate matches them, with the ASCII letters of a stored
  subject folded to lower case and other letters left as they are. As with
  `grants.create`, a request to raise a grant the person holds there past the new role
  stays pending, and the grant answers any other request on its row, a request to join
  included; one under another spelling stays for the target's admins.
- A map entry that names no org, namespace or subject of the bundle refuses the plan.

## Running it again

An import that stops part way runs again with the same command. It plans the same digest
unless the target changed what the plan reads: a namespace someone created since in a
target org only the import landed in makes that org one that serves others, and the dry
run then shows the plan's new decisions. A namespace row an earlier run wrote takes two
of them: self-join by approval where it is open, and the owner the map now names in
place of the import's; anything else on it stays as the target has it, and no decision
opens it. Before it creates a namespace it writes an `instance.import` audit row naming
its source (`instance.import.merge` for a merge), and a later plan reads that row as
this source's landing, not as a collision, while the namespace row it finds is the one
the import wrote, with the source's `created_at`, and its owners have not deleted it: a
name someone took since is a collision. Once a namespace's content is written, an
`instance.import.done` row marks it, and later runs leave that namespace alone, so what
its owners deleted or revoked on the target since stays so. Within an unfinished
namespace, a run writes nothing the target holds already: no memory key (agent, user,
session and key) the namespace has held, deleted ones included, so a fact someone wrote
there before the rerun stays theirs, no document whose `source_uri` it has held, no
setting, policy, identity decision or single sign-on link it holds in any state, no guide revision where it
holds a guide (its highest revision is the guide), and no grant the person holds at that
role or higher, or was revoked from. Under the Postgres memory authority, what the
authority holds counts, its publication to ClickHouse owed or not. These rows live as
long as the audit log keeps rows (`LOOM_RETENTION_AUDIT_LOG_DAYS`).

An erasure that runs on the target while an import is unfinished removes what the target
holds then, and leaves no row for a later run to find: as after a
[restore](backup-and-recovery.md#undoing-changes-inside-a-namespace), run the same
erasure again once the import finishes.

## Where to use it

Where a person or a program reaches each operation of this page that is not served the same
way everywhere: the dashboard, the command line and MCP. HTTP and the five SDKs serve every
operation.

- `instance.absorb` ([reference](../reference/operations/instance.md#instanceabsorb)): in the
  dashboard, **Absorb a deployment** under Deployment › Instance transfers;
  `loom instance absorb`, which copies from this host, or `loom call instance.absorb`, which
  queues the pass for the server's worker. Not served over MCP: it takes the source's
  passwords and root secret, and a credential never passes through a chat.

## Related

- [Backup and recovery](backup-and-recovery.md): full backups, and moving a deployment
- [Single sign-on](sso.md#accounts): how a person claims a password account
