---
description: Export saved AI agent memory as readable Markdown. Preview an import into another Loom namespace and verify the copied fact and its provenance.
seo:
  title: Export agent memory as Markdown
---

# Export memory to Markdown

`loom export` writes a namespace's memories to a folder: one Markdown file per memory
with YAML frontmatter, an `index.md` per directory listing each memory with a one-line
description, and a `log.md` of changes. `loom import` writes such a folder back into a
namespace, and `loom lint` checks one offline. The folder, called a bundle below, follows
the OKF (Open Knowledge Format) v0.2 layout. The commands are client-side, over the HTTP
API. A bundle can be committed to git, diffed, reviewed in a pull request and read
offline; Loom stays the store.

The bundle is a projection, not a second store: it is regenerated from the namespace,
and an edit comes back through the ordinary write path (conflict detection, blacklist,
audit).

```bash
loom export --namespace <ns> --out ./knowledge        # render
loom lint ./knowledge                                 # offline check: exit 2 critical, 1 warnings, 0 clean
loom import ./knowledge --namespace <ns> --dry-run    # plan the write-back
loom export --out ./memory                            # every memory namespace, a folder each
loom import ./memory                                  # each folder back into its namespace
```

`loom export` and `loom import` take `--server-url`, `--token` and `--org` (default: the
token's `org` claim). The server and the token come from the flags, the environment, the
session `loom login` stored or a saved token, in the
[client commands' order](../../reference/cli.md#where-it-runs); `loom lint` needs none of
them. A single-user server (sign-in off and no other identity provider set, as Loom Lite
runs by default) takes both commands without a token, in its own org; on another server
without sign-in, a run without a token needs `--org`. An import without a token reads a
concept's `loom.org` as the target's, so a concept from another org whose namespace matches
carries no `origin:` tags. Every flag is in the [CLI reference](../../reference/cli.md).

## Export

`loom export` writes nothing to Loom. It pages every live row of the namespace (all
agents) through `memory.list`, fetches full values with `memory.bulk_get`, and writes the
planned files under `--out`, overwriting a file whose text changed. An export that read
every row (one the root index marks `loom.complete: true`) also removes the files an
earlier export wrote there that this one no longer writes, such as the file of a deleted
row: concept files, and raw chunks and session digests when it carries evidence, with the
index of a type directory that leaves empty. So a directory exported into again, such as
a git checkout, holds the namespace and nothing it no longer holds. A concept file counts
as an earlier export's only when its `loom:` block names this namespace and a memory type
whose directory holds it, and its body still hashes to its `loom.content_sha256` (or
`loom.body_sha256`; only a file with no value goes without one). So a file whose body
you write or edit by hand, a copy of an exported file with a new body included, a file in
another folder or a deeper subfolder, and a file without Loom's frontmatter stay; the
corpus digest then no longer matches, and `--prune` says so. Raw chunk and session digest
files are judged by their `loom.kind` alone, so one edited by hand is removed with its
session. `--dry-run` lists what it would remove. When a namespace holds more than the
2,000 session digests the server serves, the export says so and removes no session digest
file.

The mapping lives in `server/memory/domain/okf_bundle.py` (pure functions, unit tested);
`server/cli/okf.py` is the transport and the file system.

| Memory                             | Concept                                                                                                                                                                                                                                                                                                                                                                                                    |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory_key`                       | file name and `loom.memory_key`: the key's slug, capped at 160 bytes, with a `-<hash>` of the key and row id when another key holds that name or it is a bundle file's (`index`, `log`, `README`, `AGENTS`, in any case) or a Windows device name (`nul`, `con`, `com1`)                                                                                                                                   |
| `memory_type`                      | directory (the type's lowercased slug, capped like a file name; `type-<slug>` for `evidence`, `digests`, `staging`, `node_modules`, a bundle file's full name (`index.md`, `log.md`) or a Windows device name such as `nul`) and `type`: `semantic` → Fact, `procedural` → Procedure, `preference` → Preference, `episodic` → Event, anything else title-cased                                             |
| value                              | body: text as is, JSON as a fenced block                                                                                                                                                                                                                                                                                                                                                                   |
| `tags`                             | `tags`                                                                                                                                                                                                                                                                                                                                                                                                     |
| agent and `created_at`             | `generated: {by: "agent:<agent>", at}`                                                                                                                                                                                                                                                                                                                                                                     |
| live `verified_by` / `verified_at` | `verified: [{by, at}]` (human and process attestations only)                                                                                                                                                                                                                                                                                                                                               |
| `status`                           | `active` → `stable`, `conflicted` → `draft`, anything else → `deprecated`                                                                                                                                                                                                                                                                                                                                  |
| `expires_at`                       | `stale_after`, a review-by date                                                                                                                                                                                                                                                                                                                                                                            |
| `source_resource_id`               | `sources: [{resource}]`                                                                                                                                                                                                                                                                                                                                                                                    |
| everything Loom-specific           | the `loom:` block, including `source_class`, `sensitivity`, `superseded_by`, `valid_to` and `content_sha256`, with `body_sha256`, the hash of what a reader gets back from the body, when that differs: the body drops a value's outer whitespace and writes line breaks as `\n`, and a reader strips a value's own leading `# <title>` line or `# Related` section and reads a fenced JSON string as JSON |

**Links.** Edges someone authored (the namespace's typed `memory.link` edges, read with
`memory.export_evidence kind=edges`, and the `supersedes` chain a superseded row implies)
are written as authoritative frontmatter `relates_to: [{path, kind}]` and mirrored in the
body's "Related Concepts" section. Shared-entity links follow, capped and symmetric, so
the bundle has a graph a validator can walk. Concepts that link to nothing remain orphans,
and the CLI reports them rather than hiding them. An export that read every row and every
typed edge marks the root index `loom.links_complete: true`: such a bundle also says
which links the namespace no longer holds, and an import with `--prune`
[retracts the ones it wrote](#links-that-left-the-bundle).

**Provenance travels.** The `loom:` block carries the row's provenance tier so a round
trip cannot turn an inference into a first-hand fact.

| Flag                   | Effect                                                                                                                                                                                                                                                                                                                                                                                                |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--include-high`       | also export `sensitivity: high` rows, the raw chunks and digests linked to them, and raw text that holds a high shape (a credential, card number, SSN or stated PIN); the server audits each released item; `memory.bulk_get` does not serve a `high` row past its retention window, so it is named and left out. Off by default: a mirror repository is a wider audience than the namespace's grants |
| `--no-evidence`        | concepts only; skip the raw chunks (`evidence/`) and session digests (`digests/`) the bundle carries by default                                                                                                                                                                                                                                                                                       |
| `--no-links`           | skip the typed edges (shared-entity links are still written); the bundle is not marked `loom.links_complete`, so an import of it with `--prune` retracts no link                                                                                                                                                                                                                                      |
| `--include-tombstoned` | also export soft-deleted rows, as `status: deprecated`; one the list does not carry in full (a value past the preview, or a `high` row under `--include-high`) is named and left out                                                                                                                                                                                                                  |
| `--limit N`            | at most N most-recent rows (smoke runs)                                                                                                                                                                                                                                                                                                                                                               |
| `--title`, `--dry-run` | the root index title; plan without writing                                                                                                                                                                                                                                                                                                                                                            |

## Lint

`loom lint DIR` reads the bundle directory and nothing else: no server, no ClickHouse,
no network. Each finding carries an id, a path, a message and a severity
(`server/memory/domain/okf_lint.py`).

| id                              | Severity | Means                                                                                                           |
| ------------------------------- | -------- | --------------------------------------------------------------------------------------------------------------- |
| `frontmatter`                   | critical | a concept has no frontmatter, unparseable YAML, an empty `type` or a `tags` value that is not a list            |
| `required_keys`                 | critical | `title`, `description`, `loom.memory_key` or `loom.memory_type` is missing                                      |
| `relates_to`                    | critical | an edge is malformed or its `.md` target does not exist in the bundle                                           |
| `index_missing` / `okf_version` | critical | a directory with concepts has no `index.md`; the root index declares no `okf_version`                           |
| `staging`                       | critical | a `staging/` directory exists; staging never answers                                                            |
| `type_directory_mismatch`       | warning  | `loom.memory_type` disagrees with the folder the file sits in                                                   |
| `pointer_unmounted`             | warning  | a `relates_to` path is a `loom://org/namespace/key` pointer to a concept outside the bundle                     |
| `unknown_relation`              | warning  | a `relates_to` kind outside Loom's canonical verbs                                                              |
| `edited_since_export`           | warning  | the body hashes to neither `loom.content_sha256` nor `loom.body_sha256` (a concept or raw chunk edited by hand) |
| `derived_needs_confidence`      | warning  | `source_class: derived` at confidence 1.0: an inference written as a fact                                       |
| `high_sensitivity_present`      | warning  | a high row (`loom.sensitivity: high` or the `sensitivity:high` tag) travelled                                   |
| `index_listing`                 | warning  | a concept its directory index or the root index does not list                                                   |
| `drift`                         | warning  | the root index's `loom.corpus_digest` no longer matches the concept files                                       |
| `orphans`                       | info     | concepts that link to nothing and are linked from nothing (a property of the data, not a defect)                |

Exit codes follow what a compile step needs: **2** on any critical finding, **1** on
warnings only, **0** clean. `--strict` makes warnings exit 2 as well (orphans stay
informational); `--json` prints the machine-readable report.

**The corpus digest.** When the root `index.md` carries `loom.corpus_digest`, the lint
recomputes it: take the concept files only, sort them by bundle-relative path, append each
file's SHA-256 hex digest with no separator, and SHA-256 that string. A mismatch is the
`drift` warning, naming how many concept files the tree holds against what the index says.

### Check a bundle from another tool

Read `okf_version` in the root `index.md`. Loom exports v0.2. To check format
conformance, follow the rules for the declared version, such as the
[OKF v0.3 specification](https://github.com/open-knowledge-format/open-knowledge-format/blob/527e81aff55992be21507e97004286789126f88c/SPEC.md).

`loom lint` checks for a version declaration and the fields Loom needs. A
Markdown concept can conform to its format and still raise `required_keys` if it
lacks `loom.memory_key` or `loom.memory_type`. Map the concepts you intend to
import to stable keys and memory types, then [preview the import in an empty test namespace](#test-agent-memory-portability).

## Import

`loom import DIR --namespace NS` lints first and refuses a bundle with critical findings
unless `--force-import` (`--no-lint` skips the gate). It then writes each concept through
`memory.set`, subject to conflict detection, the blacklist and the audit log. Without
`--agent`, each row comes back under the agent, user and session the concept records
(`loom.agent`, `loom.user_id`, `loom.session_id`; `okf-import` for a concept that names
no agent). With `--agent`, every row is written under that agent, and under `--user-id`
and `--session-id`, or each concept's own session with `--keep-sessions`; those three
flags need `--agent`. The actor is the token's subject, or none without a token.
Afterwards it re-creates `relates_to` edges with `memory.link` (`--no-links` skips this),
each with an explanation that starts `okf bundle: ` and names the concept file that carries
the edge.

A folder whose own `index.md`, if any, declares no `okf_version`, but whose folders have
an `index.md` that does, is read as one bundle per folder: `loom import DIR` writes each
into the namespace the folder is named for, and `--namespace NS` imports only `DIR/NS`.
With `--prune`, an empty namespace folder is pruned like any other: its name is one the
export listed, so it is a namespace with no rows left. That is the layout `loom export`
without `--namespace` writes, and `loom lint DIR` checks each folder of it (with
`--json`, one document keyed by namespace).

Before writing, the import reads the live rows it may write (the `--agent` identity's, or
every writer's without it) and skips every concept whose row already holds what the write
would send: the value (`content_sha256`), type, tags, confidence, `valid_at`, `valid_to`,
`source_trace` and `source_class` (the declared class, else `imported`), and the entities
when the bundle carries them. A row no import wrote (its `source_trace` is not `okf:`),
such as the source row when a bundle comes back to the namespace it was exported from, is
compared without the import's own marks: its trace, the `imported` class that trace
implies and the `okf:` tags, and its value also counts as unchanged when the file's body
is the one the export wrote, though it could not carry the value exactly (outer
whitespace, the value's own `# <title>` line). So an unedited round trip writes nothing,
and an edited concept rewrites its row, as `imported` with the importer as actor, with
the value as the file reads (without the outer whitespace, the leading `# <title>` line
or a `# Related` section the value held; the earlier version stays in `memory.history`).
Edits that travel only as `okf:` tags or a removed class (a changed `status` or
`stale_after`, dropping a declared `source_class`) are not compared on such a row, and a
concept with `sources:` rewrites it on every run, as below.

A row no import wrote that Loom changed after the export (its `updated_at` later than the
file's `loom.updated_at`) is not written, so the import does not undo that change: it
names the file and exits 1. Keep any edit of that file, export again (the export rewrites
it) and re-apply the edit. A supersession, a conflict flag or a verification leaves
`updated_at` as it was, so it does not count. A row deleted or rejected after the export
is not among the live rows, so the import writes it again, active: delete or reject it
where the bundle comes from too, or remove its file.

A row an import wrote (an `okf:` trace) is the bundle's copy: the next import puts the
file back over an edit made to it in Loom that keeps the trace (the dashboard's edit,
`memory.apply`). A `memory.set` gives the row the writer's trace, after which it is a row
no import wrote.

The import skips edges that are
already live, and counts and skips a self link (both ends one key), which `memory.link`
refuses (422 `SELF_LINK`). Concepts that land on the same row (with `--agent`, one key
exported for several writers) are written once: the most recently updated wins.
Re-sending an identical row would count as a reinforcement, so importing the same bundle
twice writes no concept or edge the second time, except a concept with `sources:`, which
is written on every run because the reads the import makes do not return its source, and
a concept the target merges into another key, which is sent again on every run and
reinforces that row (counted as merged). The last line counts the target rows written,
unchanged, merged and failed. A concept the target refuses because a [required regression
suite](../../architecture/regression-suites.md#a-batch-write) covers its key prints its
path, the suite and the content hash to record results under; it is counted as failed,
and the last line adds how many were "refused by a required suite".

`source_trace` is `okf:<path inside the bundle>`, so where the bundle sits on disk does
not change it: each run can export to a fresh directory.

The bundle's `evidence/` and `digests/` are written back through `memory.import_evidence`
(`--no-evidence` skips them) and re-embedded by the importing server on every import,
changed or not: a scheduled import passes `--no-evidence`.
A chunk or digest whose text reads as high (a credential, card number, SSN or stated
PIN), or a chunk that holds part of one cut at a chunk boundary, is written without a
vector and is not searchable
([sensitivity](../../architecture/security.md#sensitivity)).

| Flag              | Effect                                                                                                                                                                                                                                                                                                                                                  |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--verify`        | re-attest concepts whose frontmatter carries a `human:` verification, through `memory.verify`, **as the importing caller**                                                                                                                                                                                                                              |
| `--keep-sessions` | write each concept under the session in its `loom.session_id`, so a key that lived under several sessions stays several rows; `--session-id` is the fallback                                                                                                                                                                                            |
| `--dry-run`       | plan the writes against the target's live rows (it reads them) without sending any write; with `--prune`, list the rows it would delete and the links it would retract                                                                                                                                                                                  |
| `--prune`         | delete the rows an earlier import with this `--agent` wrote (an `okf:` `source_trace`), with the token this run sends or with none when it sends none, whose key is no longer in the bundle, through `memory.delete_version`; needs `--agent`; also retracts the links it wrote that are no longer in the bundle ([below](#links-that-left-the-bundle)) |

Each bundle imported into a namespace with `--prune` needs an `--agent` of its own: prune
deletes the rows of that agent with an `okf:` trace that the bundle lacks, written with the
token this run sends (or without one, when it sends none). `--prune` refuses a bundle with
no concepts (unless it is a namespace's folder imported through the folder that holds it)
and one whose concept files do not hash to the root index's `loom.corpus_digest`, so a
hand-edited bundle never drives
deletes. A bundle whose root index does not carry `loom.complete: true` is written but not
pruned.
Export writes the marker only when it read every row: every row `memory.keys` reads in
one statement after the listing was listed, and every listed row came back from
`memory.bulk_get`. Never when it stopped at `--limit`, with `--include-tombstoned` (which
keeps deleted rows in the bundle), or from an older release. Each delete goes through
`memory.delete_version` with the version the import's listing saw with an `okf:` trace,
under that exact identity: a row rewritten since, or locked with `memory.lock`, is kept,
and a target too old to know the op deletes nothing. A bundle written over an older one
without removing its files no longer matches its digest; a complete export removes
them. [Copying a namespace to another Loom](../../operations/okf-sync.md) runs export and
import on a schedule.

### Links that left the bundle

A run that prunes also retracts the links an earlier import wrote that the bundle no
longer has, each through `memory.link` with `tombstone: true`. That retracts the caller's
own row of the link and no other: a link another author also holds stays live on that
author's row. A link is retracted only when all of these hold:

- The root index carries `loom.links_complete: true`. Export writes it into a bundle it
  marks complete, when it ran without `--no-links` and the server answered every page of
  typed edges whole; otherwise it prints why the links are not marked.
- The caller holds a live row of the link whose explanation starts with `okf bundle: `.
  The import reads its own rows with `memory.export_evidence kind=edges` and `own: true`:
  the rows the token's subject authored. A link made by hand carries no such explanation
  and stays.
- The bundle no longer has the edge.
- Both ends of the link are keys of rows this import wrote: live under its `--agent` with
  an `okf:` trace, or pruned by this run. One token writes the same explanation for every
  bundle it imports, so a link between rows of another agent stays, and the last line
  counts it as kept.

`--no-links` retracts none, and `--dry-run` lists each link it would retract. When no link
can be retracted, the last line says why: the bundle does not mark its links complete, or
the target is a server a release behind, which does not know `own` and lists every
author's links. A retraction that fails is counted in the last line and the import exits 1.

`--verify` never forges an attestation. The server decides the actor from the token
(without one, the single user of a server only this machine reaches, such as Loom Lite;
elsewhere the re-attest fails); the bundle's original verifier is recorded in the memory's
tags for provenance.

## Test agent memory portability

Use two empty test namespaces to check whether a saved decision can travel to another
Loom. The namespaces can be on the same deployment for this test. Save a synthetic
fact under the key `example/review-rule` in the source, using the
[HTTP write example](../../getting-started/quickstart.md#4-first-memory-over-http).
Choose a value you can check exactly. Leave the destination empty.

Set `SOURCE_URL` and `TARGET_URL` to the server URLs. Set `SOURCE_NAMESPACE` and
`TARGET_NAMESPACE` to the respective namespace names. Use a source viewer token
(`SOURCE_VIEWER`) and a target writer token (`TARGET_WRITER`) with
[access to their respective namespaces](../../guides/tokens-and-grants.md).

```bash
bundle=$(mktemp -d)
LOOM_API_KEY="$SOURCE_VIEWER" loom export --server-url "$SOURCE_URL" \
  --namespace "$SOURCE_NAMESPACE" --no-evidence --out "$bundle"
loom lint "$bundle"
LOOM_API_KEY="$TARGET_WRITER" loom import "$bundle" --server-url "$TARGET_URL" \
  --namespace "$TARGET_NAMESPACE" --agent portability-check --no-evidence --dry-run
```

Open the concept Markdown in the bundle and check the key and value without a Loom
connection. The preview should report one row to write. Check that the key is still
absent on the destination. Then run the import command again without `--dry-run`.

Use [`memory.get`](../../reference/operations/memory.md#memoryget) on the destination
with the same key and `agent: portability-check`. Compare the returned value and check
that its `source_trace` begins with `okf:` and its `actor` identifies the importing
token's subject. Record the key, value and import result with your evaluation.

The bundle carries the saved concept. This exercise skips raw chunks and session
digests with `--no-evidence`. A bundle does not carry the source's grants, full version
history or document originals. Use the [backup and recovery plan](../../operations/backup-and-recovery.md)
to rehearse recovery of a deployment.

## Review memory in pull requests

Export the namespace into a directory in the repository that should review it. The
export writes nothing to Loom. A later export overwrites concept files whose text changed and
leaves an unchanged file alone. When it read every row, it also removes the file of a key
that left the namespace, so the pull request diff is the memory that changed, deletions
included. See [Import](#import).

```console
$ loom export --namespace local --out memory-bundle
```

A concept file has YAML frontmatter (`type`, `loom.memory_key`) and the fact as the
body. Edit or delete files in the branch, then import. A dry run writes nothing.
`--no-evidence` skips raw chunks and session digests. With one file of such a bundle
edited, the import lints the bundle first (the edit and the digest it changed are
warnings), lists the row it would write, and writes that row back under its writer:

```console
$ loom import memory-bundle --namespace local --dry-run --no-evidence
lint — root=memory-bundle concepts=8 evidence=0
WARNINGS (2):
  [edited_since_export] fact/deploy-rule-3.md: body hashes to neither loom.content_sha256 nor loom.body_sha256 (edited after export)
  [drift] index.md: loom.corpus_digest 46521923250a… ≠ tree 43d5771e7f51… (8 concept files, root index says 8)
INFO (1):
  [orphans] : 8 concept(s) link to nothing and are linked from nothing: fact/deploy-rule-1.md, fact/deploy-rule-2.md, fact/deploy-rule-3.md, fact/deploy-rule-4.md, fact/deploy-rule-5.md …
ok — warnings only
  fact/deploy-rule-3.md → fact:deploy-rule-3 tags=['okf:type:Fact', 'okf:status:draft']
dry run: 1 of 8 rows (7 unchanged), 0 raw chunks and 0 session digests would be written to namespace local, 0 typed edges would be linked (0 unchanged)
```

The import without `--dry-run` prints the same lint report, then:

```text
8 rows from the bundle into namespace local: 1 written, 7 unchanged, 0 failed (0 flagged conflicted, 0 awaiting a conflict verdict, 0 re-attested as caller), 0 typed edges linked (0 unchanged)
```

The row written is then the bundle's copy: a later import puts its file back over an
edit made to it in the dashboard ([Import](#import)).

`--prune` deletes rows an earlier import with the same `--agent` wrote whose key has
left the bundle, and retracts the links that import wrote between its rows that have
left it. It needs `--agent`, and a bundle whose root index is not marked
complete is written and not pruned. The flag table is in
[Import](#import). Run the bundle's lint in CI so a pull request fails when a concept
file breaks the rules. The workflow is in [CI gate](#ci-gate).

A row with `sensitivity` `high`, and a row whose sensitivity the export could not
read, stays in the database. The export names the count:

```text
1 row(s) with sensitivity=high, or no known sensitivity, stayed in the database (--include-high exports them)
```

`--include-high` puts those rows in the bundle. Leave it off for a repository more
people can read than the namespace's grants.

## Keep memory in a git repository

`loom export` without `--namespace` writes every memory namespace listed for the caller
into a folder of its name under `--out`: for an org admin, every namespace of the org but a
restricted one it holds no grant on; else the namespaces the caller holds an active role
on (a token scoped per namespace, its own; a `*` claim is not listed, so such a token
exports its granted namespaces). For an org admin that includes every member's private
namespaces, so check who can read the repository first. Without a token, on a single-user
server such as Loom Lite, the listing is every memory namespace registered in the
server's org.
The listing reads the namespace
registry, where a namespace's first write registers it, a write without a token included
on a single-user server. A namespace not listed (under a `*` claim, one whose rows were
written before a write registered it, or one written without a token on a server with
sign-in off and another identity provider, which registers none) exports with
`loom export --namespace NS --out DIR/NS`, which writes the folder the import of `DIR`
reads; a run without a token prints that line. A listing that says it left namespaces out
(a restricted namespace whose gate could not be read, a token's inherited namespaces) ends
the export with exit 1 before any folder is written. Only namespaces of kind `memory` are
exported; code-index, collection, tracker and benchmark namespaces are left out. The
export refuses a folder that holds a single namespace's export (a root `index.md`), the export of one namespace refuses a folder of
namespace folders, and the import refuses a folder that holds both, so start from an
empty directory. A private git repository can then hold the memory of every listed
namespace:

```bash
loom export --out ~/loom-memory
git -C ~/loom-memory add -A
git -C ~/loom-memory commit -m "Export memory" && git -C ~/loom-memory push
```

On a new machine, with Loom running (and signed in, if it asks for sign-in), clone the
repository and import it.
Each namespace folder lands in the namespace it is named for, and each row under the
agent, user and session it was exported with:

```bash
git clone <repository> ~/loom-memory
loom import ~/loom-memory
```

A namespace named outside the naming rule (lowercase letters, digits and hyphens), which
an older namespace, one written with auth off or a single sign-on account's whose email
has other letters can hold, is not exported with the others: the export names it and
exits 1, since some such names (`a/b`, `..`, `Team` beside `team`) are no folder the
import of `DIR` reads back. Export it with `--namespace` and
`--out` of a folder of its own, and import that folder with `--namespace`. A Loom that
stores nothing under such a name refuses it as a new namespace.

The rows are stored with an `okf:` source trace and `source_class: imported`, unless a
file declares `derived` or `external`, because the new machine's Loom did not see them
written. Raw chunks and session digests travel too, under the agent `okf-import` (or
`--agent`) rather than their facts' writer, so search does not link a chunk to its fact
and deleting a restored fact leaves its chunks. The importing Loom embeds them again on
every import: pass `--no-evidence` to later imports to skip that cost. An import after a
later pull writes the new and changed rows, and nothing for a row that has not changed. A
restored row is the bundle's copy (an `okf:` trace), so that import also puts its file
back over an edit made to it on this machine that keeps the trace ([Import](#import)).

Deletes reach the other machine only through `--prune`, which needs `--agent`: a machine
that follows another imports every run, its first included, with the same agent, such as
`loom import ~/loom-memory --agent from-laptop --prune`, and its copies are that agent's
rows. A link removed on the machine it follows leaves it the same way, on the next
pruning import. A first import without `--agent` and later ones with it leave two copies
of each row. Each export pushes only the memory one Loom holds, so several machines that
write to one memory connect to one Loom server. Git keeps every exported version, and an erasure in
Loom does not reach the repository's history. A row with `sensitivity` `high` stays home,
as in any export, unless `--include-high`. An export that did not read every row, because
the namespace changed while it read, leaves the files of rows that left, and an import
with `--prune` refuses that bundle until the next export. A namespace removed from Loom
keeps its folder until you delete it.

## CI gate

`integrations/okf-ci/okf-lint.yml` is a GitHub Actions workflow for the repository that
holds the bundle:

1. Copy it into that repository as `.github/workflows/okf-lint.yml`.
2. Set `LOOM_REF` to a 40-character Loom commit SHA of a release that has `loom lint`: the
   one this page comes from or a later one. The job refuses any other value (the file
   ships with it empty): the rules are versioned with Loom, and a branch or tag can move
   under a green check.
3. Set `OKF_ROOT` to the bundle directory, the one holding the root `index.md` (default
   `.`): one namespace's bundle, or a matrix over the namespaces the repository holds.

The job checks out Loom at `LOOM_REF` beside the bundle and runs the lint with
`uv run --frozen`, so the packages come from that commit's `uv.lock`: one `LOOM_REF` is
one set of rules and one set of dependencies. It runs the lint with `--json`, prints the
summary and the first forty findings (sorted by severity, id and path) into the job log,
uploads `okf-lint.json` as an artifact, and fails on exit 2 or on a lint that did not run
(any other exit code, or no report). Warnings pass, with the report kept for the reviewer.

Every action is pinned to a full commit SHA, with its version in a comment. The workflow
asks for `contents: read` only, and neither checkout keeps the token in the git config
(`persist-credentials: false`). The lint itself opens no network connection and needs no
ClickHouse. `integrations/okf-ci/README.md` describes each check.

### Run the gate locally

The same command gives the same result:

```bash
git clone https://github.com/ClickHouse/loom .okf-lint-loom
git -C .okf-lint-loom checkout <LOOM_REF>
uv run --project .okf-lint-loom --frozen --python 3.12 loom lint <OKF_ROOT>          # human report
uv run --project .okf-lint-loom --frozen --python 3.12 loom lint <OKF_ROOT> --json   # the CI report
```

## Limits

- **A bundle is a snapshot.** Changes made in Loom after the export are not in it until
  the next export; re-export before editing a stale bundle.
- **Deletions travel only with `--prune`,** and only for rows and links the import wrote.
  A link stays at the target when one of its ends is no longer a row the import holds
  there: the target merged that row into another key's, or a run pruned it without
  retracting the link (a run with `--no-links`, of a bundle not marked
  `loom.links_complete`, or against a server that does not list a caller's own links).
  Retract such a link with `memory.link` and `tombstone: true`, under the import's token.
- **Two bundles imported with one token share a link's row.** When both hold the two keys
  of a link and only one of them drops it, each run of that import retracts the link and
  each run of the other writes it again. Import bundles that share keys with a token of
  their own each.
- **High-sensitivity rows stay home** unless you pass `--include-high`: a row is high by
  its `sensitivity` field or its `sensitivity:high` tag. A row whose sensitivity the export
  could not read, or read as a level it does not know, stays home too. So do the raw chunks
  and session digests linked to such a row, and any whose text holds a high shape (a
  credential, card number, SSN or stated PIN; raw text has no sensitivity column, so the
  detector `memory.set` runs decides, whatever `LOOM_MEMORY_SENSITIVITY_AUTODETECT`
  says). The lint warns when a high row travelled.

## Related

- [Writing memory](../memory/writing.md) and
  [conflicts and refusal](../memory/conflicts-and-refusal.md): what an import goes through.
- [History and provenance](../memory/history-and-provenance.md).
- [Entity graph](../entity-graph.md): the typed edges `relates_to` carries.
