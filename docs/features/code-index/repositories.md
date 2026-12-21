# Adding repositories

A fresh install indexes no repository. Entries come from two sources, merged: the
repositories people add themselves and the operator's configuration. An operator entry
for a namespace added here is skipped (see the rules below). One code namespace is one
branch ([overview](overview.md#one-namespace-is-one-branch)).

| Path                | How                                                                                                  | Built by                               | Tiers                                              |
| ------------------- | ---------------------------------------------------------------------------------------------------- | -------------------------------------- | -------------------------------------------------- |
| Self-service        | **Repositories → Add repository** in the dashboard, or **Add branch** on a card you maintain         | the `code_ingest` worker, in slices    | fast tier; optional compiler tiers                 |
| Operator-configured | an entry in `LOOM_CODE_REPOS_JSON` (or the scalar `LOOM_CODE_*` settings), then `loom code backfill` | the operator, with the `loom code` CLI | fast tier, plus the compiler tier where configured |

Self-service needs no operator or shell access for the fast tier. Compiler tiers are
optional precision upgrades and need their language toolchain in the worker image.

## Self-service repositories

Needs `LOOM_CODE_SELF_SERVICE_ENABLED` and the `code_ingest` worker. Both are on by
default; a deployment can disable either.

It also needs the [repository-job sandbox](../../operations/code-index-operations.md#repository-job-sandbox):
a repository added here gets compiler tiers that execute its own build code, and its
clone talks to a host the person chose, so without the sandbox the add is refused
(`SANDBOX_UNAVAILABLE`) and entries already added are no longer fetched or indexed.
Of the shipped Compose stacks only the blue/green one (`dev/docker-compose.colour.yml`)
runs it, on a host with the AppArmor profile loaded. On the others, the released stack
included, index a repository through `LOOM_CODE_REPOS_JSON`
([quickstart](../../getting-started/quickstart.md#optional-index-a-repository-on-the-released-stack)).

A branch added here of an operator entry over a path on the server is still fetched and
indexed without the sandbox, unless `LOOM_CODE_SANDBOX_REQUIRED` is set: its clone and
fetches read the path the operator configured and run as plain processes. It keeps the
fast tier and the Go, Python and TypeScript compiler tiers, whose dependency installs
and module downloads then run outside the egress proxy, and gets no C/C++ or JVM tier,
which run the repository's build. A repository
[added by its path](#a-checkout-on-a-single-user-server) is not: nothing reads it
without the sandbox.

A deployment that cannot run the sandbox can instead index the repositories its
platform admins add. `LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED=true` lifts the refusal and
runs the clone and the fetches of a repository added here as plain processes, which
connect to its remote with nothing vetting the address. It loads only together with
`LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY=true`, and only where every request carries
a principal: with auth on and MCP not in `open` mode. Such a repository gets the fast
tier and no compiler tier
([without the sandbox](../../operations/code-index-operations.md#repository-job-sandbox)).
The setting also lifts the refusal of `code.repo.add_branch` on an entry whose remote is
a path on the server. That branch's git jobs connect to no host, and it is indexed as
the paragraph above says with the setting on or off.

Each org holds at most `LOOM_CODE_SELF_SERVICE_MAX_REPOS` (20) entries.

A repository added here gets none of the worker variables
`LOOM_CODE_TIER_ENV_PASSTHROUGH` names: only the operator's `LOOM_CODE_REPOS_JSON`
entries do, so a private registry token is never read by a repository an org member chose.

Any signed-in member of an org can add a repository and becomes its first maintainer
(through a [delegated token](../../guides/tokens-and-grants.md#delegated-tokens), the
account that created it does): a sign-in carries the `writer` role, which
`code.repo.add` asks of the token itself.
With `LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY=true` only a platform admin can (see
the rules below).
The remote can be `owner/name` (GitHub shorthand), an HTTPS URL, or an SSH/scp-style
Git URL. GitHub, GitLab and Bitbucket are labelled explicitly; other servers use the
generic adapter. Local paths and `file://` URLs are refused, except from the one user of
a single-user server ([below](#a-checkout-on-a-single-user-server)). The remote must
answer `git ls-remote`, using the optional access token for HTTPS or the worker's SSH
setup.
When branch is blank, Loom follows the remote's symbolic `HEAD`; there is no `master`
assumption. The namespace is `code-<name>` for a branch named `main` or `master`,
whether or not it is the remote's default, and `code-<name>-<branch-slug>` for any other
branch, the default included.

The worker clones a bare mirror under `LOOM_CODE_REPOS_ROOT` (default
`var/code_repos/self`): one per org and Git repository, shared by the repository's
branches in that org. Two entries index one repository when their remotes name one host,
port and path, however the remote is written (letter case, a trailing `.git`, a URL or
`login@host:path`). So an entry fetched from a port other than 22, 80 and 443, on a host
other than GitHub, GitLab and Bitbucket, has a mirror of its own, and each org that
indexes a repository keeps its own mirror of it. The worker builds the first index
`LOOM_CODE_BOOTSTRAP_FILES_PER_PASS` (400) files per pass with a cursor, so a restart
resumes. `code.repos` reports progress in `stage` and `stage_detail`:

```mermaid
flowchart LR
  queued --> cloning --> indexing --> embedding --> ready
  cloning --> error
  indexing --> error
```

The entry stays in `embedding` until `LOOM_CODE_READY_EMBED_COVERAGE` (0.95) of its
chunks carry a vector; until then `code.search` answers lexically
([freshness](freshness.md)).

| Op                          | Role   | Does                                                                                                                                                                                     |
| --------------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code.repo.remote_branches` | viewer | what the Git remote shows before anything is written: provider, branches and heads, default branch, release-shaped branches, quota and readiness warnings                                |
| `code.repo.add`             | writer | add `repo@branch` (blank discovers the remote default), optionally more `branches`; access, filters, `scip_producer`, `access_token`                                                     |
| `code.repo.add_branch`      | admin  | index another branch of a repository you maintain, one whose remote is a path on the server included; it inherits remote, token, prefixes and access, and reuses its source's embeddings |
| `code.repo.set_access`      | admin  | set `classification` (`standard` / `restricted`) and `join_policy` (`open` / `approval` / `closed`)                                                                                      |
| `code.repo.set_source`      | admin  | link the tracker namespaces this repository reads, primary first ([tracker overview](../tracker/overview.md#linking-a-tracker-to-a-repository))                                          |
| `code.repo.set_documents`   | admin  | turn the repository's Markdown files into documents, in its code namespace or a collection, or off ([Markdown files as documents](#markdown-files-as-documents))                         |
| `code.repo.remove`          | admin  | retire an index, however it was added; `confirm` must equal the namespace                                                                                                                |
| `code.repo.remove_all`      | admin  | retire the listed branches of a repository you administer; `confirm` must equal the repository                                                                                           |

Arguments are in the [operations reference](../../reference/operations.md#code).

`code.repo.remote_branches`, `code.repo.add`, `code.repo.add_branch` and
`code.repo.set_access` are not callable over MCP: a call answers `OP_NOT_ON_MCP`. Adding
a repository clones it, stores and embeds its files and can run its build code, and its
access setting decides who reads it. The four stay on HTTP with the roles above, for the
dashboard, `loom call` and the SDKs.

`code.repo.add` names no namespace, so the token's own role decides and no grant raises
it. A token whose role is `viewer` adds no repository on any transport, so a coding-agent
session given a read-only token cannot add one. A session that runs on a member's own
sign-in, or on any other `writer` token, can still add one from a shell: the server
cannot tell the agent's call from the member's.
`LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY=true` (below) leaves adding to platform
admins on every transport.

Rules:

- An org holds at most `LOOM_CODE_SELF_SERVICE_MAX_REPOS` (20) active self-service
  entries, branches included, or the limit a platform admin set for it with
  `/v1/admin/tenant_quota.set` (unit `code_repos`; [org quotas](../../architecture/org-quotas.md)).
  An add past it answers 409 `REPO_QUOTA`. A branch already indexed, under any
  namespace, or whose namespace holds data or grants you do not administer, is refused
  with `REPO_EXISTS`; join an index instead. A branch of an operator-configured entry
  with no first index yet is refused with `REPO_NOT_INDEXED` until `loom code backfill`
  has run for it.
- An operator entry's remote can be a path on the server: a mirror or a checkout on its
  disk. `code.repo.add_branch` on such an entry reads the repository at that path and
  registers the branch over the same path, as the entry writes it; a branch of that
  branch is added the same way. `code.repo.add` and `code.repo.remote_branches` refuse
  a path from every caller but the one user of a single-user server
  ([below](#a-checkout-on-a-single-user-server)), so for any other caller no op lists
  the branches at one. The dashboard's **Add branch** takes the
  branch name as typed and calls `code.repo.add_branch` with the entry's namespace, for
  an entry over a path as for any other. The process that answers the op reads the
  path, a relative one against its own working directory, so where only the workers
  hold the path the op answers the sentence of a failed read
  ([how the read is confined](../../architecture/security.md#the-gate)). A read that
  git ends with an error answers `REMOTE_REFUSED` in a sentence that names the
  repository, not the path, and says to ask the operator; git's own words are in the
  server log. A read that runs out of time answers `REMOTE_REFUSED` with
  `git remote did not answer in time; try again`.
- The answer of such a branch gives the path as `remote`, and every viewer of the
  branch's namespace reads it, as viewers of the entry's namespace read it for the
  entry ([where it is shown](../../architecture/security.md#the-gate)). As `provider`
  the answer gives the one `code.index_status` gives for the entry. It is `github`
  where the path reads as a GitHub `owner/name`: after surrounding white space and
  trailing `/` are dropped, two parts around one `/`, each of letters, digits, `_`, `.`
  and `-`, with no `..` in the path and neither part `.` or `.git`, as
  `mirrors/widgets` and `mirrors/widgets/` are. For any other path the entry's `repo`
  is read as a remote is: `acme/widgets` and `acme.team/api` are GitHub names and
  answer `github`, an HTTPS or SSH remote answers the provider of its host, and a
  `repo` that reading refuses answers `git`.
- A branch's row copies the entry's remote, so an entry takes a branch only over a
  remote the registry holds: a path on the server, a `file:///<path>` URL, or a remote
  that `code.repo.add` takes and that holds no credential. Over any other the call
  answers `REMOTE_REFUSED` before any job, in a sentence that names the entry, says to
  ask the operator and shows nothing of the remote. User info that can be a credential
  has a sentence of its own: a user name under `https`, a password under `https` or
  `ssh`, an `@` in the authority of a `file` URL. Every other such remote is one
  `code.repo.add` refuses, for example a URL under `http://` or `git+ssh://`, one with
  a query or a fragment, one whose path holds a dot segment, and a `file` URL with a
  host, `localhost` included: a repository job mounts the text after `file://` as the
  path, so the operator writes the path.
- Where the deployment's git goes through a forward proxy, `code.repo.add` and
  `code.repo.remote_branches` take a `git_proxy_identity`, the user name the
  repository's git presents to that proxy, from a platform admin only: the caller
  `LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY` asks for below, with or without that
  setting. A branch inherits it, so `code.repo.add_branch` on such an index takes a
  platform admin too
  ([git through a forward proxy](../../operations/code-index-operations.md#git-through-a-forward-proxy)).
- A branch is indexed the way the index it is added from is when it is added: it takes
  that index's path rules (`path_prefixes`, `exclude`, `embed_exclude`, `exclude_generated`), its compiler
  tiers (`scip_producer`, `scip_extra_producers`, `scip_ts_projects`), what it takes in
  (`include_contrib`, `include_contrib_paths`, `ignore_file`), `depends_on` and `forge`.
  A tier switched off on the entry stays off on its branches; a later change to the
  entry's rules does not reach its branches. The row says all of it. Where a worker of
  an earlier build bootstraps the branch first under fewer rules, a current worker's
  retirement scan, once the branch's first index exists, retires each path the rules
  refuse, with reconciliation on or off; a path that build left out arrives with the
  reconcile's backfill, which runs only while reconciliation is on.
- Admin grants flow between a repository's branches in one direction. The operator's
  entries pass their admins to every branch of the repository, and a branch added here
  passes its admins only to other standard branches added here. A restricted branch
  added here takes the operator's admins only. Every sync revokes the other copies it
  holds, or makes an operator admin's one a copy of the operator grant; a copy whose
  `granted_by` names an entry the replica does not configure is revoked too (a retired
  entry, or a new one a rolling deploy has not reached: grant admin on that entry
  again). A branch whose admins were all such copies is left with none, and only an
  admin grant on one of the repository's operator entries reaches it. A member who held
  such a copy may have granted or approved others there, themselves included: review
  its grants. Widening the branch again does not bring back a copy a restriction
  revoked; grant that admin on a sibling again. Only an admin with a grant given there,
  or a copy of one from an operator entry, can widen it; a copy from a branch added here
  does not count.
- A revoke follows the same path. One made on an operator entry removes from a branch
  added here only a copied grant, and none from a standard one while the subject holds
  an admin grant given on a branch added here. A copy that is a branch's only admin
  stays, except on a restricted branch added here, where a revoke takes a copy whose
  source is not an operator entry (one whose holder keeps an admin grant given on an
  operator entry other than the revoked one is rewritten by the next sync instead); an
  operator copy kept there goes at the next sync once its operator grant is gone.
- An operator entry that names a namespace added here (`code.repo.add` or
  `code.repo.add_branch`), even one removed since, is skipped, with a warning in the
  server log, since the grants of whoever added it would become an operator entry's.
  Removing the branch does not free the name: list the entry under another namespace.
  A registry row that records no kind is read as the entry's access row, a namespace
  a member created with `namespace.register` has no registry row, and while
  self-service is off the registry is not read: review a namespace's grants before
  listing it in each case.
- The access row `code.repo.set_access` writes for an operator entry is not listed
  while the entry is out of the configuration, so the namespace is not indexed; it
  applies again if the entry returns, and it does not count against the org's
  repository quota. A registry row that records no kind is listed as a branch added
  here once its entry is gone.
- A copy on an operator namespace whose `granted_by` is `repo-maintainers:<namespace>`
  naming a branch added here, or a namespace no longer configured, stays until revoked:
  list those grants and revoke the ones that should not stand.
- While self-service is off, a revoke on an operator entry sees no branch added here,
  so a copy there of the revoked grant stays when self-service is switched back on:
  revoke it on that branch.
- `code.repo.add` and `code.repo.set_access` never make a restricted repository `open`
  (`code.repo.add` sets `approval`). Widening a restricted index to standard needs
  `confirm` equal to the namespace.
- A private repository's token is stored encrypted with a key derived from
  `LOOM_JWT_SECRET` and never returned. Rotating that secret makes stored tokens
  unusable until a maintainer enters them again.
- `code.repo.remove` retires the registry rows, clearing the stored token, deletes the
  namespace and erases what Loom stores in it, the `code_*` rows and any memories and
  documents, through a resumable erasure saga. Copies an external trace backend holds
  are not erased; an `erasure.request` with scope `namespace` erases them. The mirror is
  deleted when no other branch uses it. When the namespace delete or the erasure cannot
  write its governance record once the repository is retired, the call answers 503
  `BACKEND_UNAVAILABLE` naming the namespace as retired and not erased: a retry finds no
  repository, and `erasure.request` erases it.
- An admin of an operator-configured entry (`LOOM_CODE_REPOS_JSON` or `LOOM_CODE_REPO`)
  retires it the same way. The retirement is a removed page row for the namespace in
  `loom.code_repos`, so every replica stops listing, indexing and serving the entry
  while the configuration still lists it, and logs once that it skips the entry. An
  operator then removes the entry from the configuration. An entry whose namespace's
  directory row is missing or not `kind = code` is refused with `REPO_NAMESPACE_SHARED`.
  The code plane writes a `code` row only for a name with no directory row, so a
  namespace registered for something else first is refused. Rows written under a name
  that had no directory row of its own are not told apart. Retiring the entry of
  `LOOM_CODE_NAMESPACE` also ends that default: a code call that names no namespace is
  refused with `DEFAULT_NAMESPACE_REFUSED`.
- `code.repo.remove_all` retires the listed `namespaces` (up to 500), branches of one
  repository, in one call: `namespace` is any branch's index and `confirm` is the
  repository's name. No unlisted branch is retired. ADMIN is checked on each listed
  branch's namespace; one the caller does not administer is listed in `refused` as
  `NOT_A_REPO`, as a namespace that is no branch of the repository is, and a role that
  cannot be verified refuses the call before anything is retired. A branch that cannot
  be retired is listed in `refused` with the code `code.repo.remove` would answer, and
  the others are retired. One erasure saga purges every retired branch. A branch retired
  and not erased, because a step after its registry row failed or the saga could not
  start, is listed in `refused` with `retired: true`: it is no longer listed, and
  `erasure.request` erases it. The audit row names it under `retired_not_erased`, apart
  from `removed` and `refused`. The dashboard offers the op as **Remove repository…** in
  the repository's menu and **Retire every branch…** on the Access tab, sends the
  namespaces its confirmation names, and counts a branch retired and not erased as
  retired.
- Adding the repository again from the page re-indexes it from scratch under the
  namespace the page derives for the repository and branch. When that is the retired
  namespace, the retirement ends there; an entry retired under another name stays
  skipped until it leaves the configuration.
- With self-service off no registry is read: `code.repo.remove` refuses an operator
  entry with `REPO_FROM_CONFIG`, and an entry retired earlier is listed again but
  neither indexed nor readable, since its retirement removed its directory row. Remove a
  retired entry from the configuration before switching self-service off. `code.repos`
  answers `self_service: false`, and the dashboard then offers no retirement of an
  operator entry: **Retire…** says the deployment's configuration
  manages it.
- `LOOM_CODE_SELF_SERVICE_ENABLED=false` removes the feature (`SELF_SERVICE_OFF`).
- `LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY=true` leaves `code.repo.remote_branches`,
  `code.repo.add` and `code.repo.add_branch` to platform admins, beyond the role each op
  asks for: any other caller is refused with `AUTH_INSUFFICIENT` before a remote is asked.
  The role counts only on a token that wields it
  ([who wields platform_admin](../../architecture/security.md#who-wields-platform_admin)):
  a scoped or delegated token, a trusted caller acting for another subject
  (`X-Loom-On-Behalf-Of`) and a third-party client's session are refused too, and the
  refusal says why. A call that carries no principal passes only with auth off, when no
  transport asks for a token. With auth on it is refused like any caller that is not a
  platform admin. The other `code.repo.*` ops keep their namespace
  admin gate, and the platform admin who added a repository is its first maintainer.
- `LOOM_CODE_INTEL_ENABLED=false` refuses every `code.repo.*` op but `code.repo.remove`
  and `code.repo.remove_all`, with `PRECONDITION_FAILED`, as it does every other
  `code.*` op. A retirement with the switch off purges the index and this replica's
  mirror; the other replicas sweep their copy of the mirror only once code intelligence
  is on again.

Add a public repository and a release branch in one call:

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.repo.add" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","repo":"acme/widgets","branch":"main","branches":["release/2.4"]}'
```

The answer names each branch's namespace. Branches it could not add come back in
`skipped` with the reason.

### A checkout on a single-user server

On a single-user server that only this machine reaches
([the one user](../../architecture/security.md#the-one-user)), Loom Lite included, the
user adds a repository by its path on the server's disk: a checkout or a bare repository
under a directory that `LOOM_CODE_LOCAL_ROOTS` lists.

```bash
# in the server's environment or its env file
LOOM_CODE_LOCAL_ROOTS=~/src
```

```bash
loom call --server http://127.0.0.1:7777 code.repo.add org=<org> repo=/home/me/src/widgets
```

`LOOM_CODE_LOCAL_ROOTS` is a comma-separated list of directories, each absolute or
starting with `~/`. It is empty by default, which refuses every path, and it is read at
start: the server resolves the links in each entry then, and a change takes a restart.
`code.repo.add` and `code.repo.remote_branches` take the path from a call without a
token that arrives over HTTP from this machine, as the CLI, the SDKs and the dashboard
call. Every other caller gets the refusal every server gives a path (the repository
must use HTTPS or SSH), before anything is read from the disk, so the answer says
nothing of what the disk holds
([why](../../architecture/security.md#a-path-the-one-user-names)).

- **What is written as a path.** An absolute path, or `file://` followed by one, whose
  path is percent-decoded. Refused with `BAD_REPO`: a `file` URL with a host
  (`localhost` included), a query or a fragment, a relative path, `~/...`, a path with
  a `.` or `..` segment, a path with a control character and a value over 1,024
  characters.
- **Which paths are taken.** Loom resolves the links in the path, and the result must be
  a listed directory or sit under one. It must be a directory that holds a repository
  of its own: a `.git` directory, or a bare repository. On a volume that matches names
  without regard to letter case the path is compared as typed, so write it in the case
  the listed directory has.
- **What the entry is.** Its `repo` is `local/<10 hex>/<name>`: a hash of the resolved
  path, then the last folder's name in lower case without a `.git` suffix (the hash
  again where that name holds no ASCII letter or digit). No remote takes a name of
  that form: a URL that reads as one, such as `https://local/<10 hex>/<name>`, is
  refused with `BAD_REPO` on every server. The namespace is made of `<name>` and the
  branch alone: `code-<name>` for a branch named `main` or `master`,
  `code-<name>-<branch-slug>` for any other, the one the checkout is on included. Two
  checkouts whose folders have one name are two repositories that ask for one
  namespace on one branch: the add of the second answers `REPO_EXISTS`, naming the
  namespace, where the first holds it, and is added on a branch whose namespace is
  free. The stored remote is
  the resolved path, the provider is `git`, and the join policy is `approval` whatever
  the call sends: an `open` namespace admits every member of the org at once, which
  matters once sign-in is turned on. A path takes no `access_token` and no
  `git_proxy_identity`.
- **Which branch.** A blank `branch` is the branch the checkout is on. A checkout whose
  `HEAD` names a commit and no branch answers `BAD_BRANCH`: pass `branch`. A repository
  with no commit has no branch, and answers `REMOTE_REFUSED`. The index holds what the
  branch has committed; uncommitted changes and untracked files are not read.
- **How it is read.** The branch listing, the check before the add, the clone of the
  mirror and every fetch run in the repository-job sandbox with the listed directory
  mounted read-only and no network. The sandbox is needed whatever
  `LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED` says: a host without it answers
  `SANDBOX_UNAVAILABLE`.

Each refusal of a path names its reason (`BAD_REPO`):

| The path                                                          | What the call answers                                                                                           |
| ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| is under no listed directory after its links are resolved         | one sentence, whether the path is there or not: the path is not under a directory `LOOM_CODE_LOCAL_ROOTS` lists |
| is under a listed directory that is the server's home or above it | no repository job mounts that directory: list a directory below it (`~/src` can be listed, `~` not)             |
| is under a listed directory that is a system path, such as `/usr` | no repository job mounts it as a repository's directory: list another                                           |
| is inside Loom's data directory (its mirrors and checkouts)       | the path is inside Loom's data directory                                                                        |
| is under `<listed directory>/var`                                 | repository jobs cannot read it: every job hides the `var` of a directory it mounts                              |
| does not exist, or is a file                                      | which of the two                                                                                                |
| has a link that leads back to itself                              | the path cannot be resolved                                                                                     |
| is one the server has no permission to look at, or is under one   | the path cannot be checked: the server has no permission                                                        |
| holds no `.git` and is no bare repository                         | the path is not a git repository                                                                                |
| is a linked worktree (`git worktree add`)                         | the path of its main repository, which is the one to add                                                        |
| has any other `.git` file (a submodule, a separate git directory) | its git directory is elsewhere and is not read: add the repository that holds it                                |
| has a `.git` that is a link                                       | the link is not followed: add the repository it points to                                                       |

The same directory added again, as its path, its `file://` URL or through a link,
answers `REPO_EXISTS`. While no directory is listed, the user's call with a value
written as such a path answers the refusal of a path followed by what to set.

An entry added by path is cloned and fetched only while all three hold: the sandbox
runs, the server is single-user and only this machine reaches it, and the stored path
is under a listed directory that a repository job mounts. Turning sign-in on, binding
or publishing the server beyond this machine, or taking the directory off the list
stops its clone and every fetch; the index it has stays readable.
`code.repo.add_branch` on it then answers `REMOTE_REFUSED`, and so does a call that is
not the user's own
([what the workers and `loom code` say](../../operations/code-index-operations.md#repositories-added-by-path)).
To index it on such a server, add the repository by its remote.

A job that reads any entry's path under a listed directory, an operator's entry
included, mounts the listed directory and not the path. A link put at that path that
leads out of the listed directory then reaches only what every repository job mounts:
the host's system paths, the server's Python and the toolchains on the job's `PATH`.
So keep a listed directory, and each directory above it, writable only by the account
that runs the server. Under a listed directory that no job mounts (the server's home
or above it, a system path, one that is not there) an operator's entry is read with
its own path mounted, as under no listed directory, and an entry added by path is not
read.

The coding-agent plugins find a checkout's index from its remotes, which do not name an
entry added by path. Name it for them by the last part of its `repo`:
`LOOM_CODE_REPO=<name>`, a bare name, which matches while one repository the caller
reads has it
([the configured repository](../integrations/claude-code.md#the-mcp-entry-and-its-header-helper)).
Any other client names the entry's namespace on its `code.*` calls.

## Markdown files as documents

A repository's design notes, runbooks and docs folder answer questions a code search
does not. `code.repo.set_documents` turns them into documents: the ingest pass keeps one
document for each Markdown file (`.md`, `.markdown`) the option selects, in the
repository's trunk code namespace or in a
[collection the option names](#writing-the-documents-into-a-collection), with a link to
the code host or the documentation site, the date of the commit that last changed the
file and the date of the commit that added it. The pass reads the files from the mirror it already
holds, so the option needs no second clone, credential or reader. It works for a
self-service entry and an operator-configured one; an entry another Loom instance
indexes has no mirror here and gets no documents.

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.repo.set_documents" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-widgets","enabled":true,
       "paths":["docs/**/*.md","README.md"],
       "link_template":"https://github.com/acme/widgets/blob/{commit}/{path}"}'
```

| Field               | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `namespace`         | the repository's trunk code namespace, which holds the option wherever the documents are; a branch namespace is refused                                                                                                                                                                                                                                                                                                                                 |
| `enabled`           | `true` keeps the documents; `false` retires the ones the pass wrote                                                                                                                                                                                                                                                                                                                                                                                     |
| `paths`             | at most 20 globs relative to the repository root, default `**/*.md`; `**/` matches any run of directories, `*` and `?` stay inside one path segment, and matching is case-sensitive                                                                                                                                                                                                                                                                     |
| `link_template`     | an https URL with `{branch}`, `{path}`, `{commit}` (the commit the file was read at) and `{doc_path}` (the file's page on the documentation site, [below](#links-to-a-documentation-site)), each path segment percent-encoded; a template that does not start with `https://` is refused; an empty one, or one whose filled value is not a link a document stores (no host, a user name, a space, over 2,048 characters), writes documents with no link |
| `collection`        | a collection of the org (`col-…`) the documents are written into instead of the trunk code namespace, and `""` to write them there again ([writing the documents into a collection](#writing-the-documents-into-a-collection))                                                                                                                                                                                                                          |
| `link_strip_prefix` | at most 256 characters of a path relative to the repository root, taken off the start of a path that starts with it in `{doc_path}`, and where the path facets start                                                                                                                                                                                                                                                                                    |
| `link_extension`    | what replaces `.md` or `.markdown` in `{doc_path}`: `keep` (the default) keeps it, `""` drops it, and a dot with 1-16 letters or digits, such as `.html`, replaces it                                                                                                                                                                                                                                                                                   |
| `link_index_names`  | at most 8 basenames without their extension, 1-64 characters each with no `/`, that `{doc_path}` writes as `index`; the match is case-sensitive                                                                                                                                                                                                                                                                                                         |
| `path_tag_segments` | how many directory levels become `path:<directory>` tags ([path facets](#path-facets-and-creation-dates)), 0 (the default: none) to 8                                                                                                                                                                                                                                                                                                                   |

`collection` and the four link and facet fields, left out of a call or sent as null,
keep their stored values, so a caller that does not send them, such as `loom docs enable`,
leaves them as they are. Each refusal below answers 422 and stores nothing:

- `INVALID_COLLECTION`: a `collection` that names no collection.
- `INVALID_LINK_RULES`: a link rule outside its pattern. That is a `link_strip_prefix`
  that starts with `/`, a `link_extension` that is not `keep`, `""` or a dot and 1-16
  letters or digits, a `link_index_names` entry that is empty, over 64 characters or
  holds `/`, and a prefix or entry that holds `\` or a control character.
- `VALIDATION_FAILED`: a value past a field's wire bound. That is a `collection` or a
  `link_strip_prefix` too long, a `link_extension` over 17 characters, more than 8
  `link_index_names`, and a `path_tag_segments` outside 0-8.

What the pass does with the option:

- A document's address is `repo-doc:<repo id>:<path>`, where `<repo id>` is the id of
  the repository's `repo:<id>` tag. It is tagged `source-kind:repo_file` and
  `repo:<id>`, has the provenance class `imported`, and is written by the pass's own
  actor, `worker:code-repo-documents`, which no token writes as. Its text is changed in
  the file: a writer's `knowledge.upsert` or `knowledge.add` of new text answers 423
  `LOCKED` with `reason: "mirrored_from_repository"` and the file's `repo_path`, and
  stores nothing
  ([repository documents are edited in their file](../living-documents.md#repository-documents-are-edited-in-their-file)).
- A path the entry's
  [exclusions](../../operations/code-index-operations.md#configure-the-entry) keep out of
  the code index is not a document, whatever the globs select: its `exclude` globs, a
  line of its `.loomignore`, a `.gitattributes` `linguist-generated` or
  `linguist-vendored` pattern, and the built-in rules when
  `LOOM_CODE_INGEST_DENYLIST_BUILTIN` is on. A changed `exclude` list retires the
  documents it refuses at the next pass. The entry's path prefixes do not narrow the
  selection: a README and a docs folder sit outside a source scope.
- At a commit, option, exclusions and repository id it already brought over, the pass
  reads nothing. Otherwise it lists the tree once, compares the selected files with the
  stored documents, and reads and writes only the files whose content or link changed. A
  pass that runs out of time repeats the comparison at its next run and writes nothing
  twice.
- A file that left the tree, or that the globs no longer select, has its document
  retired, with a `knowledge.delete` audit row. A document another writer holds at such
  an address is never overwritten or retired. A document under
  [legal hold](../memory/retention-and-erasure.md#legal-holds) is kept, and its
  retirement waits on the hold, counted on it; the first pass after the hold is released
  retires it, at the same commit too. A hold can name the repository's whole document
  set (`loom holds place --repository <remote>`).
- The documents follow the repository's id. When an entry's remote changes so that the
  id changes (the repository was renamed, or moved to another owner or host), the next
  pass moves one file at a time: it writes the file at its address under the new id,
  then retires the document it wrote for that file under any other id, before it
  writes the next file. Once every file is written it retires the documents it still
  holds under any other id. Each retirement leaves a `knowledge.delete` audit row.
  Turning the option off retires them under every id. A document another writer holds
  at a `repo-doc:` address is kept whatever its id, and a document under legal hold is
  kept until the first pass after the hold is released. An entry
  that names no host, owner and name, by its remote or, where the remote is a path on
  the machine, by its `repo`, has no id: the pass writes no document and
  retires every one it wrote, until the entry names an id again.
- The document under the new id is a new document: at an address that held none it
  starts at revision 1. It keeps what was set on the former one, in the same write: its
  protection, the hidden-text choice and the `check` and `auto_anchors` switches of
  `knowledge.update_metadata`, with the names and times they were set with. Its marks,
  the links that name its address, readers' reports, read receipts and a legal hold
  stay with the former address. A former document that was under legal hold when the
  pass read the namespace's holds keeps its settings and gives none to the document
  under the new id; one whose erasure a released hold still owes gives none either;
  and while the namespace's holds or its waiting erasures cannot be read no former
  document gives any. A document that is already live under the new id keeps its own
  settings, so a setting changed there after the move stays.
  Not kept either: a setting changed on the former document after its file's write read
  it under the write's claim; the settings of documents the pass retired before the id
  changed; and those of
  a former document that is live when a pass first writes its file once the move has
  ended (a path the globs select only since, or a file that was empty, whose former
  document a hold kept through the move or `knowledge.restore` brought back), since
  such a pass reads no former address. A
  [protected prefix](../living-documents.md#protected-prefixes) that names the id is set
  again. A get of the former address answers `found: false`, as for any deleted
  document, and a former document that `knowledge.restore` brings back is retired again
  at the next comparison. A file whose address under the new id another writer holds
  keeps no document of the pass. Under an org's
  [documents limit](../../architecture/org-quotas.md), a moved file adds no document:
  its write under the new id is admitted whatever the org holds, and while each former
  document is retired right after its file's write, the org holds at most one document
  more than the pass found. A former document that retirement kept (a legal hold placed
  since the pass read the holds, holds that could not be read, a document at another
  revision) leaves the org one document higher until a pass can retire it: the same
  pass tries once more after its writes, and after it the first pass that compares
  again, which for a held document is the first after its hold is released. Once a
  retirement kept its document, the pass reads the holds again before each later file.
  A pass that resumes after one that stopped between a file's write and that retirement
  holds that file's former document, one more, until it has written every file. A file
  whose former document is under legal hold counts as a new document, since the held
  one is kept; so does a file whose former document an erasure still waits on, which
  is retired once every file is written, and a file with no former document.
- At most `LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS` files are documents, and never more than
  200,000: the comparison reads the stored documents in pages that each run to the end
  of the repository's addresses, so its cost grows with the square of their number.
  While a live server runs a release that reads no bound above 200,000, a setting above
  it counts as that release's default, 50,000, so both releases select the same files
  and neither retires what the other wrote. When the servers' versions cannot be read,
  the pass leaves the documents as they are and the next pass compares again. The
  selected paths past the bound, in path order, are left out and counted in
  `documents.left_out`. A file larger than `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_FILE_BYTES`,
  or an empty one, is not a document.
- `code.repo.remove` erases the repository's namespace, these documents and the option
  included. It refuses a repository whose documents are in a collection
  ([removing the repository](#removing-a-repository-whose-documents-are-in-a-collection)). An operator-configured entry taken out of the configuration without it gets
  no pass: its namespace keeps the documents with the rest of its index until the
  namespace is erased.

Each row of `code.repos` carries `documents`: the option (`enabled`, `paths`,
`link_template`, `collection` and the link and facet fields), the `namespace` the
documents are in, the `repo_id` in their addresses, and what the last pass that brought
the tree over left (`count`, `head`, `left_out`). `leaving` is true while documents still
wait to leave a namespace they were written into before, and `unavailable` reads
`collection_unavailable` while the collection takes no documents. A reader of the
repository who cannot read the collection the documents are in or leave gets an empty
`namespace` and `collection` and a `count` of 0, so they learn neither its name nor how
many documents it holds of the repository. A maintainer (`can_enable`) is told both: the
option they set names the collection, and they may move the documents out of it. `can_enable` says whether `code.repo.set_documents` admits the caller: admin
on the trunk by a grant or by the token's roles, or any caller of a server with auth off.
A check that cannot run (an unread grant) answers false and notes
`identity/documents_enable_unchecked`; the listing still answers.
`enable_effects` says what turning the option on does, and while it is off `notice` tells
the person reading it that Loom can mark the repository's docs and who can turn it on:
the command to run for a caller who can, else to ask an admin. While the option names a
collection, both say the documents reach the collection's readers, and name the
collection only to a caller the block names it to. A repository whose entry
names no host, owner and name (`repo_id` empty) gets no notice, since its files would have
no address and the option cannot be turned on. Both are written for a person and shown as
served. The listing serves it from the repository's
status, so a change shows within `LOOM_CODE_STATUS_TTL_S`.

#### Turning them on from a terminal

An admin of the repository turns the documents on with `loom docs enable`, which runs
with the session `loom login` stored:

```bash
loom docs enable --repo widgets
loom docs enable --repo acme/widgets --paths 'docs/**/*.md' README.md
```

`--repo` takes the code namespace, owner/name, host/owner/name, remote URL or
`repo:<id>`; a host/owner/name or a URL names the repository on that host only. The command prints `enable_effects` and the paths (`--paths`, else the
stored ones, else the server's default), asks the person at the terminal, and only on a
yes calls `code.repo.set_documents` with the stored link template. It exits 0 when the
documents are on, now or already, 1 when the answer is no, and 2 when it cannot run:
no terminal (an agent's shell is told to hand the command to the user), a caller
`can_enable` says cannot turn them on, a repository the server does not know or the caller cannot read (the same line for
both), a name that matches more than one repository, a repository whose entry names no
host, owner and name, or a server that serves no `enable_effects`. With `--json` the
answer of `code.repo.set_documents` is the only output on standard output; the other
lines go to standard error. The Claude Code and Codex `/loom-setup` prints the `notice` of the
repository it set up and never runs the command itself.

The documents are in a code namespace, so they are found in three ways:

- `loom_search` under a code scope searches the repository's trunk namespace, so a
  coding session in the repository finds them with no setup.
- `knowledge.search` reads them when `namespaces` names `documents.namespace`, beside
  any collection the same call names; one ranked list answers.
- A deployment that wants them in every unscoped search adds `code` to
  `LOOM_KNOWLEDGE_SEARCH_FANOUT_KINDS`. An unscoped search does not reach a code
  namespace by default.

They carry the repository's access: a reader of the trunk namespace reads them, and a
restricted repository's documents are as restricted as its code. `code.search` still
returns the same files' sections for someone reading code; no search op reads both
stores, so no file answers twice. Documents in a collection carry the collection's access
instead ([writing the documents into a collection](#writing-the-documents-into-a-collection)).

### Links to a documentation site

A repository whose Markdown is published as a site links each document to its page with
`{doc_path}` in the link template. `{doc_path}` is the file's path after three rules, in
this order:

1. `link_strip_prefix` is taken off the start of a path that starts with it; another path
   keeps its directories.
2. A basename named in `link_index_names`, compared without its extension, becomes
   `index`.
3. The `.md` or `.markdown` suffix, in any case, is kept (`keep`), dropped (`""`) or
   replaced by `link_extension`.

With `link_strip_prefix` `docs/src/`, `link_extension` `.html` and `link_index_names`
`["README"]`, the file `docs/src/a/README.md` has the `{doc_path}` `a/index.html`, so the
template `https://docs.example.com/{doc_path}` links it to
`https://docs.example.com/a/index.html`, and `docs/src/a/setup.md` to
`https://docs.example.com/a/setup.html`.

`{path}` stays the file's whole path in the repository, so a template that links a file
at a commit is not changed by the rules. A change of a rule or of the template rewrites
each document whose link changes at the next pass. A template with `{doc_path}` links no
commit: the code links of a [draft document](operations.md#draft-a-document-from-code) and the dashboard's
**View change** on a stale section link nothing from it.

### Path facets and creation dates

With `path_tag_segments` above 0, each document carries a `path:<directory>` tag for each
of the first that many directories of its path, counted from `link_strip_prefix` when the
path starts with it and from the repository root otherwise. A directory's tag is
lower-cased, without spaces and commas. With `link_strip_prefix` `docs/src/` and
`path_tag_segments` 2, `docs/src/a/b.md` carries `path:a`, `docs/src/a/b/c.md` carries
`path:a` and `path:b`, and `docs/src/c.md` carries none. `knowledge.search` and
`knowledge.list` filter on them with `tags`, beside `repo:<id>`
([filters](../knowledge.md#searching-a-repositorys-documents)). A changed count rewrites
every document at the next pass.

Each document's metadata records `source_created_at`, the time of the newest first-parent
commit that added its file: a file deleted and added again dates from the second add, and
a moved file from the move. A file whose add the mirror's history does not hold, such as
a shallow history, has no creation date. A document stored without one is written again
once, at the next pass that compares the tree; one whose file the history still cannot
date stays without one, and later passes do not write it again for that.

### Writing the documents into a collection

`collection` writes the documents into a
[collection](../../concepts/identities-and-namespaces.md#collections) of the org instead
of the repository's trunk code namespace, for a team that reads several repositories'
documents in one place. `""` writes them into the trunk again.

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.repo.set_documents" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-widgets","enabled":true,
       "paths":["docs/src/**/*.md"],
       "link_template":"https://docs.example.com/{doc_path}",
       "collection":"col-handbook","link_strip_prefix":"docs/src/",
       "link_extension":".html","link_index_names":["README"],"path_tag_segments":2}'
```

- The caller is an admin of the collection as well as of the repository. A collection
  the caller does not administer, one the org does not hold, and a deleted, inactive or
  personal one all answer the same 404 `RESOURCE_NOT_FOUND`
  (`namespace '<name>' does not exist in org '<org>'`), so the answer says nothing of a
  collection the caller cannot see. A name that does not start with `col-` answers 422
  `INVALID_COLLECTION`. Only a collection the call changes to is checked: a call that
  leaves `collection` out, or names the stored one again, keeps it unchecked, so a
  maintainer who does not administer it can still change the other fields, turn the
  documents off or write them into the trunk again.
- The documents keep their addresses, tags, actor and provenance. Readers of the
  collection read them and find them with `knowledge.search` and `knowledge.list` there; a
  reader of the repository who does not read the collection does not, and `loom_search`
  under the repository's code scope no longer finds them.
- The next pass moves them: it retires the documents in the namespace they were in, with
  a `knowledge.delete` audit row each, then writes them in the new one. Between the two
  steps they are in neither, and an org at its
  [documents limit](../../architecture/org-quotas.md) can still move them. The settings
  set on a document with `knowledge.update_metadata` stay with the namespace it left. A
  pass that runs out of time records what is left to retire, and `code.repos` answers
  `documents.leaving: true` until a later pass has retired it.
- A collection holds other documents, other repositories' included. The pass reads and
  retires only the documents it wrote under this repository's `repo-doc:<repo id>:`
  addresses there.
- The repository's [document set card](../knowledge.md#source-cards) moves with the
  documents.
- While the collection takes no documents (it was deleted or deactivated, or became
  personal), the pass writes and retires nothing, keeps the documents where they are,
  lists `<namespace>:documents collection_unavailable` among the pass's errors, and
  `code.repos` answers `documents.unavailable: "collection_unavailable"`. Name another
  collection, or `""`, to move them.
- Code-linked features are off in a collection. A document there scopes no repository:
  its anchors are not read, the anchor worker marks none of its sections, the card's
  **Documents** panel lists no stale section of it, and `scope_via` reads `placed`. The
  `auto_anchors`, `auto_anchor_exclude` and `body_marks` switches still apply to the
  documents of other namespaces that scope the repository.
- A call that sets a collection, a link rule, path facets or `{doc_path}` answers 503
  `OVERLOADED` (`reason: "rollout_incomplete"`, `retry_after_s` 30) while a live server
  runs a release that does not read them, and stores nothing
  ([rolling upgrades](../../architecture/rolling-upgrades.md)).

#### Removing a repository whose documents are in a collection

Removing a repository erases its own namespaces, which hold none of the documents in a
collection. `code.repo.remove` therefore refuses with 409 `DOCUMENTS_PLACED` while the
option writes into a collection or documents still leave one, and `code.repo.remove_all`
lists each branch under `refused` with that code. Turn the documents off
(`enabled: false`), wait for the next pass to retire them (`documents.leaving` false in
`code.repos`), then remove the repository. The removal first takes the document set card
back from the collection, so it is erased with the repository.

Only the trunk's option writes documents, and only the trunk can change it. A branch
that stopped being the trunk (another branch became the trunk) keeps its former option,
and its pass retires the documents that option placed; the branch is refused only until
they are gone. Every branch of a remote writes the same addresses, so a collection the
trunk's option also writes into is left to the trunk's pass: the branch retires nothing
there, and drops it from what it leaves once the trunk's pass has written there.

### Sections whose code changed

A document's anchors (`paths:` and `covers:` in its frontmatter, or a
`<!-- loom:covers … -->` marker in a section) name the code each section describes. The
`code_doc_anchors` worker follows them as the trunk moves: once the index reaches a new
head, it compares each anchored definition and file with the commit it was last checked
at and marks the sections whose code moved, changed or went away. A change to
whitespace, comments or a docstring only marks nothing. A later edit of the section's
text clears its mark.

The worker waits for this pass: it follows a head only once the pass has brought over
the Markdown files of the same fetch, so a commit that changes code and the document
describing it marks nothing. A pass that has not caught up within ten minutes no longer
holds it back. With the option off the worker follows at once.

#### Automatic anchors, exclusions and body-only changes

The same call holds three switches for every document the repository scopes, in its own
documents and in any namespace's. A switch left out of the call keeps its value, but
the call still sets `enabled`, `paths` and `link_template` as sent: a call that changes
only a switch sends those three again, as `code.repos` serves them in `documents`.

- `auto_anchors`: whether names the documents write as code become anchors (default
  on).
- `auto_anchor_exclude`: up to 20 globs of documents whose names never become anchors,
  matched against the file's path in the repository, else the document's address. The
  default leaves out changelogs, release notes and decision records: `CHANGELOG*`,
  `HISTORY*`, `RELEASE*`, `**/release-notes/**`, `**/adr/**`, `**/adrs/**`,
  `**/decisions/**`. An excluded document keeps its explicit anchors, and its file
  anchors mark only when the file moves or goes.
- `body_marks`: how a change to a definition's body alone marks a section. `demote`
  (the default) ranks the section below fresh ones; `label` lists and labels it and sorts
  it last without demoting it.

A changed switch or exclusion list records who changed it; the anchors it turns off are
removed within a pass or two of the worker, and their open marks close in that person's
name. `code.repos` serves the three in `documents`, and the answer echoes the stored
values beside the `previous_*` ones.

`loom workers status` lists each repository of the orgs that admit the caller under the
worker with its last pass: the commit checked, how far it trails the indexed head, the
marks raised and cleared, how many anchors were measured from the head because a history
rewrite removed the commit their section was written against, and an error or the reason
it was skipped. A repository whose anchors trail the index longer than a pass may take is
counted in the `document_anchors_behind` health problem. The worker is on by default
(`LOOM_CODE_DOC_ANCHORS_ENABLED`); the
[configuration reference](../../reference/configuration.md) lists its settings, and
[living documents](../../architecture/living-documents.md#the-anchor-worker) how it works.

### On the repository's card

The dashboard's **Repositories** page shows the option on an opened repository, under
its attached documents, as **Markdown files as documents**:

- A maintainer of the repository sets the switch, the paths (one glob to a line, at most 20) and the link template, whose three placeholders are named under the field, and
  saves them together with `code.repo.set_documents`. A refusal is shown under the form
  in the server's words, and the form keeps what was typed.
- Turning the switch off asks for confirmation first: the next pass retires the
  documents made from the repository's files, which removes them from search.
- While the option is on, the section says how many files are documents and at which
  commit, and how many the bound left out. Before the first pass that brings the files
  over it says the next pass does.
- While the option is off, the section shows `enable_effects` as served. A maintainer
  turns the documents on with **Turn on repository documents**, which asks with that
  sentence and keeps the stored paths and link template, and a reader is told to ask an
  admin. A repository with no `repo_id` shows neither.
- Where the server serves them, the maintainer also sets **Automatic anchors**, the
  **Excluded paths** (one glob to a line, at most 20) and how **Body-only code changes**
  mark a section, saved with the rest; a server that ignores one says it was not saved.
- Where the server serves them, the maintainer chooses **Collection** among the
  collections they administer, or **Code namespace**, and sets **Strip prefix**, **Link
  extension**, **Index names** and **Path facets**. The section names the collection the
  documents are in, says so without its name to a reader who cannot read it, warns while
  the collection takes no documents, and says while documents leave a namespace.
- A reader of the repository sees the same state with the switch disabled and the role
  it needs, and the excluded paths as a line. A server that does not serve the option
  shows no section.
- Removing a repository or a branch whose documents are in a collection shows the two
  steps with **Open Documents**, which opens the repository at this section.

The repository's list of attached documents leaves the file documents out. The card's
list and the `docs` section of `code.context_pack` call `knowledge.list` with
[`tags_none`](../knowledge.md#leaving-tagged-documents-out-of-a-list) set to
`["source-kind:repo_file"]`, so they hold what people attached, and the card's
**Remove** is never offered on a document the next pass would write again. While the
option is on, the card's **Documents** panel lists the files under the list, with their
stale sections ([living documents in the dashboard](../living-documents.md#repositories)).
`knowledge.list` on the trunk namespace without the field lists both kinds, and a search
finds both.

## Repository profiles and compiler preflight

Every entry reports a `profile` and `provider` in `code.index_status`. `generic` drives
repository-neutral search, symbols, calls, impact and context packs. The `clickhouse`
profile identifies the ClickHouse-only SQL registration, error-code and stateless-test
conventions; those assumptions are not inferred merely because a project contains C++
or SQL.

`compiler_candidates` is inferred from build manifests. A selected candidate without a
watermark appears in `quality_warnings` with the workers to enable; one the entry's named
producer leaves out is noted with how to select it
([compiler tier](../../operations/code-index-operations.md#compiler-tier)):

| Candidate             | Preflight in the worker environment                                                                                                                                                                            | Worker                                       |
| --------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| C/C++                 | `scip-clang --version` (in the amd64 image); the repository's CMake configures with clang 22                                                                                                                   | `code_scip_full`, then `code_scip_delta`     |
| TypeScript/JavaScript | Indexer and package managers included in Docker; native servers run `sh scripts/install-code-toolchains.sh`. Repository dependencies are prepared automatically.                                               | `code_scip_ts_delta`                         |
| Go                    | `scip-go --version`; `go env` succeeds for every module                                                                                                                                                        | `code_scip_go_delta`                         |
| Python                | `scip-python --version`; project imports resolve in its environment                                                                                                                                            | `code_scip_py_delta`, then `code_scip_apply` |
| Java/Kotlin/Scala     | `java -version` (a JDK 17 or later with `javac`), `mvn` and `scip-java`, and `sbt` for an sbt build (all in the image), on Linux; a `pom.xml`, a Gradle settings or build script, or a `build.sbt` at the root | `code_scip_jvm_delta`                        |

A `pom.xml`, `settings.gradle`, `settings.gradle.kts`, `build.gradle`, `build.gradle.kts`
or `build.sbt` at the repository root infers the JVM tier
([JVM tier](../../operations/code-index-operations.md#jvm-tier)); a Gradle root builds
through its own wrapper (`gradlew`), Gradle 8.5 or newer, and an sbt root on sbt 1.9.0
or newer. For an entry whose
`scip_producer` is `jvm`, `scip_checkout_dir` is the tier's own tree: the worker
force-checks it out and cleans it, untracked and ignored files removed, on every pass, so
it must hold nothing else. It refuses an existing tree there that it did not create,
unless the tree sits at one of the exact paths Loom derives for the entry, and leaves the
refused tree as it was.

A self-service repository names its compiler tier with `scip_producer` on `code.repo.add`.
The add dialog offers it as **Compiler tier** under **Advanced**, where **Detect from the
tree** sends `""` and leaves the tier to the tree's build files (`go.mod` at any depth,
the others at the root); an SDK or `loom call` sends the value itself. **Java / Kotlin /
Scala (scip-java)** sends `jvm`, which a repository whose build files sit below its root
needs, since only root build files infer the JVM tier. `java`, `kotlin` and `scala` are
not producer names: `code.repo.add` refuses each with 422 `VALIDATION_FAILED`, and the
error lists the values the field takes.

The fast tier remains usable when compiler preflight fails. `code.index_status` and the
Health tab expose worker errors, per-language coverage, unresolved edges, embedding
coverage and freshness. PR/review history currently uses the GitHub API; other providers
still receive Git history and code intelligence, with an explicit onboarding warning.

## Operator-configured repositories

`LOOM_CODE_REPOS_JSON` holds one object per indexed branch. The entry fields,
prerequisites (image, embedder, writable mirrors, GitHub token), the first index
(`loom code init`, `backfill`, `backfill-prs`, `scripts/ops/code_intel_bootstrap.sh`),
the compiler tier and other branches are in the
[code index operations runbook](../../operations/code-index-operations.md). The worker
never starts an operator-configured entry; one without a `git_head` watermark is skipped
until `loom code backfill` runs. Every setting is in the
[configuration reference](../../reference/configuration.md#code).

A repository's id is derived from the host, owner and name of the entry's remote: its
`git_remote`, or, when the entry names none, the scalar `LOOM_CODE_GIT_REMOTE` for an
entry of the scalar repository and the remote derived from its `repo` for any other.
An entry whose remote is a path on the machine takes its id from its `repo`, read as
the registry key reads a name: `host/owner/name` has the id a checkout of that
repository names, and `owner/name` (letters, digits, `_` and `-`, and `.` in the name)
the id of that owner and name on github.com. A `repo` that is neither has no id: one
part, a host and one part such as `git.example/api`, or a `repo` that is itself written
as a path on the machine. A first part that holds a `.` is read as a host, so
`acme.team/api` is a host and one part and has no id. Name such an entry `owner/name`
or `host/owner/name`. A remote is a path on
the machine when it starts, after any remote-helper prefix, with `/`, `~/`, `./`,
`../`, `file://`, or one letter followed by `:` and a `/` or a `\`
([how Loom reads a repository reference](#how-loom-reads-a-repository-reference)). A
relative path written with no leading `./`, such as `srv/git/acme/api.git`, is none of
these: its text is read as `host/owner/name`, so the entry has the id of `srv/git/acme`
whatever its `repo` is. Write the remote of a mirror with `./` or as an absolute path.
Editing an entry's remote to another host, owner or name, or the `repo` of an entry
over a path, gives the entry a new id. Two things
follow the entry: its [Markdown documents](#markdown-files-as-documents), and the
documents of a synced source on its trunk code namespace, which take the new `repo:<id>`
tag as a sync turn writes them and as the governance worker's catalogue leg, or a
mirrored source's sync turn, rewrites the stored ones
([card tags](../../architecture/source-governance.md#card-tags)). The rest stays under
the former id: a run's
`repo_id` with its commit and pull request links, a namespace's `document_repo` and a
source's `repo` until each is set again, and the address of a document `code.draft_doc`
drafted outside the trunk (`code-doc:<host/owner/name>/<path>`).

Reads that go by the entry's current id no longer find what was recorded under the
former one:

- The `code_pr_history` worker resolves a run's pending commits only under the entry's
  current id, and it writes the marker of a `Loom-Run:` trailer again, under the new id,
  when the pull request is ingested again.
- A code answer lists no run for a pull request whose links were recorded under the
  former id ([runs linked to a PR](history-and-prs.md#runs-linked-to-a-pr)).
- `run.get`'s `code` answers a run recorded under the former id as it does for a
  repository the caller does not read: a commit the worker resolved reads as `pending`
  with cause `repo_not_indexed`, a pull request only a trailer names is left out, and no
  pull request carries merge facts
  ([commits and pull requests](../runs.md#commits-and-pull-requests)).
- A memory outside the entry's code namespaces that is tagged `repo:<former id>` is no
  longer linked to the code of the entry's trunk.

An entry's `indexer` key says who builds its index: `local` (the default) or `external`. An
`external` entry is not cloned, fetched or indexed by this deployment's workers, and no
replica keeps a mirror of it: another Loom instance builds its index. This build stages what
that instance ships (`code.paths_ingest`) and applies none of it, so such an entry has no
index. `code.repos` and `code.index_status` report the entry's `indexer`. A value that is
neither skips the entry: the server logs the reason once and counts the entry in
`loom.code.repos_config_errors`. What such an entry refuses is in the
[runbook](../../operations/code-index-operations.md#an-entry-indexed-by-another-loom-instance).

## Who can read

Code namespaces follow the usual grant rules
([identities and namespaces](../../concepts/identities-and-namespaces.md),
[tokens and grants](../../guides/tokens-and-grants.md)): a token must name the code
namespace (or `*`), or the call fails with `AUTH_INSUFFICIENT`. A token that wields
`platform_admin`
([who wields platform_admin](../../architecture/security.md#who-wields-platform_admin))
may use that role for viewer reads of registered repositories without namespace claims
or grants, including restricted repositories. Writes retain their existing grant checks.
`LOOM_RESTRICTED_SERVE=false` refuses every restricted read, including administrator
reads. Three switches change ordinary namespace access:

| Switch                                                            | Effect                                                                                                                                       |
| ----------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_CODE_ORG_READABLE=true`, or the entry's `org_readable`      | every authenticated principal of the org reads without a grant (default off); writes stay grant-driven                                       |
| `LOOM_CODE_REPO_PUBLIC=true`, or the entry's `public`             | the namespace registers `join_policy=open` and discoverable, so any org member joins as a reader at once; otherwise the policy is `approval` |
| `classification: "restricted"` (entry, or `code.repo.set_access`) | never org-readable or public; ordinary readers need maintainer approval, a token naming the namespace and a live direct grant                |

A restricted repository is listed (`code.repos`, `namespace.browse`) to a person who may
not read it and has no grant or request there, and takes their join as a request, only
when its rule is `approval` and its directory row is a repository's. `code.repos` also
lists any repository, whatever its rule, to its members and requesters; to a caller who
may not read it, it lists none whose directory row is missing, deleted or unread. Over
MCP, a code or tracker tool that names a restricted repository the caller may not read,
by its namespace, its repository or a near name, gets `UNKNOWN_NAMESPACE` unless
`code.repos` lists it to the caller. A name that does not exist gets the same answer,
except for a token whose claim covers every namespace or names that one, whose call on a
name that does not exist runs. A
repository's entry restricts it before an ingest pass writes `restricted` to its directory
row.

An entry's directory row is written by `loom code init`, the first ingest pass that finds
its mirror cloned, `code.repo.add` and `code.repo.add_branch`, and by `code.repo.set_access`
on a branch added here that has none. An entry whose `indexer` is `external` has no
mirror: an ingest pass writes its row. A repository registered `open` keeps that rule when
its entry later restricts it, until `code.repo.set_access` sets `approval`. A row first
registered as a memory namespace stays one until an admin of it calls `namespace.register`
with `kind: "code"`.

`namespace.delete` keeps a repository's directory row, inactive: `namespace.browse` and
`namespace.join` skip it, and `code.repos` lists it only to a caller who may read it. No
ingest pass or `loom code init` makes it active again. An admin of the namespace
reactivates it with `namespace.register` and `active: true`. Once no entry holds the name
(`code.repo.remove`), `code.repo.add` or `code.repo.add_branch` by an admin of it registers
it again as new, live, before it stores the entry, keeping a restriction it had, a `closed`
rule included. A soft-deleted namespace of another kind under the name is in use to them
(`REPO_EXISTS`).

Both `namespace.register` calls send `tags` and `owner_email` as `namespace.get` returns
them (`["code"]` and empty for a row the registry wrote). On a restricted row, each takes
the token and grant any change to its row takes
([restricted namespaces](../../guides/tokens-and-grants.md#restricted-namespaces-classificationrestricted)).

A `code.repo.set_access` row wins over the configured classification and join policy
and survives restarts. `code.refresh` (writer) and the admin ops always need a grant.

## Repository groups

The Repositories page lists the org's [repository groups](repository-groups.md) that hold
a branch you read, under the repositories, each with its description and its members. A
member you read is a chip. A member you cannot read shows its name with **Join** when its
repository is open or **Request access** when a maintainer approves readers; either opens
the page's join dialog, where **Join** admits you at once and **Request access** goes to a
maintainer. A member you already asked for shows "requested". The members you cannot see
are counted, never named.

**New group** opens a dialog with a name, an optional description and every branch you
read. A group holds 2 to 16 branches, and you must maintain each one: **Create group**
stays unavailable while a chosen branch is one you do not maintain, and **Ask to maintain**
beside that branch requests the maintainer role through the join dialog. When a group you
cannot see already has the name, the dialog says so on the name field; choose another.

**Edit** in a group's menu opens the same dialog with the name fixed. It keeps the members
in their stored order, adds the branches you tick at the end, and drops the members no
longer indexed. If someone changed the group after the page read it, the save is refused
and the dialog says so: close it and open the group again. **Delete** asks first; the
repositories and their indexes stay as they are. Edit and Delete need maintainer on every
member, and the menu names the members you do not maintain.

On a server without the group operations the section says that this server does not
serve repository groups yet. The fields, limits and refusals, and `loom repo-group` for
the same edits from a terminal, are in [repository groups](repository-groups.md).

## How Loom reads a repository reference

Every operation that takes a repository reference (`repo`, `repos`, `repo_name`,
`document_repo`, a skill's `source.repo`), `loom decisions extract --repo` and the
`--repo` and `--source-repo` options of the `loom` commands the Python SDK serves read
the value by one rule, and so do the coding-agent plugins for a checkout's remotes and
the repository their settings name (`LOOM_REPO_REMOTE`, `LOOM_CODE_REPO`, `code_repo`). Characters that render as nothing are removed wherever they stand
and the white space around the value is stripped. Then the user info of a URL with a
scheme is cut, after any remote-helper prefix: the authority up to its last `@` and,
where a `:` in the authority is followed by anything but a port, the text through the
next `@`, so `https://user:pass/word@host/owner/name` is read as
`https://host/owner/name`. A user info that holds a `/`, `?` or `#` with no `:` before
it, or with digits alone or nothing between the `:` and it, reads as a host and a path
and is kept as written, and so is one that opens with a `[` that does not close right
before its `:`. A value is read as a URL only when it starts with its scheme (after any
remote-helper prefix), and a user info is cut only right after that scheme. Any other
text is read as written. A value is refused when, after its leading scheme with any
remote-helper prefixes, or after the prefixes alone when it starts with no scheme, the
value read holds an `@` and either `://`, a `:` followed by an `@` with no `/`, `\` or
`:` between them, or, after a scheme other than `file`, a `/`, `?` or `#` at its start
(an empty authority): the rule cannot tell where a user info in it would end. Write
a refused value that starts with no scheme as a URL that starts with its scheme, or as
`login@host:path`; a `host:path` whose path starts with a part that holds an `@`
(`host:name@v2`) is written as a URL (`ssh://host/name@v2`). A URL that starts with its
scheme is so refused when, with the user info after that scheme cut, it holds an `@`
and a second `://` (`https://proxy.example/https://git.example/acme/api@v2`); or,
anywhere after the scheme, a `:` followed by an `@` with no `/`, `\` or `:` between
them, in one part of its path for example (`https://git.example/acme/api:v1@v2`,
`ssh://git.example/acme:team@corp/api.git`), or from a port to an `@` in the query
(`https://git.example:8443?ref=a@b`); or an `@` after an empty authority under a scheme
other than `file` (`https:///login@git.example/acme/api`), since the URL of a remote
names its host. A `file` URL names a local path, which can hold an `@`
(`file:///srv/git/team@corp/api.git`). A `:` followed by an `@` with a `/` between them
does not refuse a URL with a host: an `@` in the path of a URL with a port is read
(`https://git.example:8443/acme/api@v2`), and so is a `:` in one part of a path with an
`@` in a later part (`https://git.example/acme:team/corp@v2/api.git`). Name a
repository whose URL is refused by its `repo:<id>`, its `owner/name` or its code
namespace.
Nothing else changes: an `owner/name`, a
`host/owner/name`, a `repo:<id>`, a code namespace and a local path are read as written,
and `user@host:path` keeps its login, which names an SSH account. In a URL whose port is
not a number, an `@` after the port ends a user info: `https://host:x/owner/name@v2.git`
is read as `https://v2.git`, which names no repository.

What Loom stores, matches and answers is the value read, and the repository id it
derives from a remote is the id of that remote without its user info. A reference has a
repository identity when it is no path on the machine and its reduction (the value read,
lowercased, without its scheme, the login of `user@host:path`, its port and `.git`, split
at `/`) names a host and holds no `@`, `?`, `#` or `\` in any part. An `@`, a `?` or a
`#` counts written or percent-encoded (`%40`, `%3F`, `%23`, with hex digits in either
case), here and wherever the rest of this section names the three: the escape is the
character in another spelling. An escape inside a user info that is cut is cut with it,
and an escaped `%` (`%2540`) is none of the three. A path on the machine
starts, after any remote-helper prefix, with `/`, `~/`, `./`, `../`, `file://` in any
letter case, or one letter followed by `:` and a `/` or a `\`: its folders are no host,
owner or name. A value that starts with a login, the text up to its first `@`, and
holds no `:` before its first `/` is no `login@host:path`, which git reads only with
that `:`. It is such a path too where the login stands right before `/`, `~/`, `./` or
`../`, or holds a `\`. A value that starts with `~/` is such a path since no host is
`~`; a `~` that starts an owner, after a host, is a part of the owner's name. A port
stands after the host of a URL with a scheme, of
a `host:port/path` written with none, and of a value with no scheme whose text before
the `@` holds a `:`. In `login@host:path` the digits after the `:`
are a part of the path, so `git@host:1234/name.git` names `host/1234/name`, as its URL
does; a remote written `host:1234/name` with no login is read with a port, so write it
with its login or as a URL. A scheme is a name of letters, digits, `+`, `.` and `-`
before `://` that starts with a letter, a digit or a `+`, and no part of the reduction:
`x-proto://host/owner/name.git` names `host/owner/name`. A `:` ends the host only before
the first `/` that follows the host,
and only the first `:` there does. One after that `/` stays in the owner or the name it
stands in, so `https://host/acme:team/api.git` names `host/acme:team/api`,
`https://host:8443/acme/api:v2` names `host/acme/api:v2`, and the `host/owner/name` of
such a repository reads as itself. A URL that ends with its port (`https://host:8443`)
names its host alone, so no owner and name; with no scheme and no `/`, `host:1234` is a
host and a path, as git reads it. A reference with nothing before the `:` that ends its
host part has no identity where the first part of its reduction then holds a `:`
outside a host in brackets that it starts with (`https://:host:8443/owner/name`,
`https://:8443/acme:team/api`): no host stands before that `:`, and the part read
again would be a host and a port, or a host and a path. So no `:` of the
`host/owner/name` a reference names ends a host when it is read again. An `owner/name`
written alone whose owner holds a `:`
(`acme:team/api`) has no host before that `:`, so it reads as a host and a path, or as
a host and a port: name such a repository by its `host/owner/name`, its `repo:<id>` or
its code namespace. The host part is read after its last `@`, since a host
holds none: `first.last@corp.example@host:owner/name` names `host/owner/name`. A
remote-helper prefix (`<helper>::`) is no part of the reduction, so
`helper::https://host/owner/name.git` names `host/owner/name`. A host written in
brackets is one part with the `:` it holds, so
`https://[2001:db8::1]:8443/owner/name.git` and `git@[2001:db8::1]:owner/name.git` name
`[2001:db8::1]/owner/name`. A port written inside the brackets stays in that part, so
write such a remote as an `ssh://` URL with the port after the host
(`ssh://host:2222/owner/name.git`). A reference with an identity whose reduction has three parts
or more names its `host/owner/name`, the first three parts, and the id derived from that
text; one whose reduction has two parts names that `owner/name` and no id, and a single
part names neither. One with none
(`https://host/owner/name@v2`, `https://host/owner/name.git?ref=main`,
`host/owner/name%40v2`, a path on the
machine such as `/srv/git/acme/api.git`, `file:///srv/git/acme/api.git` or
`C:\Users\ci\acme\api`) names no `host/owner/name`, no repository id and no name by
itself, since the text before an `@` can be a part of a user info, a query or a fragment
is no part of a repository's name and the folders of a path name no repository. An
operation that resolves a repository
resolves it as it resolves an `owner/name`, by the name the code index holds for the
caller, and answers one it does not find in its usual words (`decision.pr_block` its
404); `memory.instructions_sync` and `memory.instructions_plan`, whose `repo` is a
`repo:<id>` tag or a remote, refuse it with a 422. A repository the code index holds
keeps the id its
remote derives, whatever the path of that remote holds, and one whose remote is a path
on the machine has the id of its name
([operator-configured repositories](#operator-configured-repositories)): name one whose
remote has no
identity by its `repo:<id>`, its code namespace or its `owner/name`. An operation takes
each of the three; a `loom` command the Python SDK serves takes the `owner/name` only
when it holds no `@`, `?`, `#` or `\`, as the commands below say. A namespace's
document rules (`document_repo`) store and show their repository under a name the code
registry holds for it, in the form the value takes: its `repo:<id>` or id; its host, a
port that is not the default, and path; its `owner/name`; or one of its code namespaces.
A value that resolves and is none of these is stored with the repository's id and no
name, and a stored text that is no such name is shown as an empty text: to store a name
again, send the id, the `owner/name` or a code namespace of the repository. A run whose
`repo` (`run.begin`, `run.progress`) the code index does not name for the caller takes
its repository id and its `owner/name` from the value only when the value has an
identity. A value with none (`https://host/owner/name@v2` and `/srv/git/acme/api.git` are
two) leaves the run with no
repository; and a run's stored name that holds an `@`, a `?`, a `#` or a `\` is answered
as an empty text. The refusal of `code.draft_doc`, `code.draft_targets`, a namespace's
`document_repo` or a source's `repo`
for a repository this server does not know, or the caller cannot read, that of a
legal hold whose repository target names none, and that of
`loom decisions extract --repo` for a repository that is not configured, that the
caller cannot read or that has no remote, names a value
that holds neither `://` nor an `@` as written and any other as `host/owner/name`, or as
much of that as the value holds. It names no reference for a value with no identity, a
path on the machine and an `@` in a part past the three shown included; and it names
no reference that holds a `?` or a `#`, or any of the three percent-encoded, wherever
in the value it stands.

A reference of more than 1,024 characters is refused, and so is one that may still hold
user info as read, with a scheme at its start or without one. The second refusal reads
`a repository reference holds user info only right after the scheme of a URL, such as ssh://login@host/path; otherwise use repo:<id>, owner/name or a code namespace`,
and neither holds a part of the value. An operation answers it as a 422
`VALIDATION_FAILED`, and `loom decisions extract --repo` exits 2 before it connects. A
`loom` command the Python SDK serves that sends the value as it read it shows the
refusal of the operation it calls. `loom why`, `loom catch-up`, `loom runs` with no
action, every `loom docs` command and `loom skill save` read a reference, given as
`--repo` (`--source-repo` of `loom skill save`) or read from the checkout's origin, by
one rule. One that names a `host/owner/name` is sent and printed as its host and path
alone: the `host/owner/name` and every part of the path after it, lowercased, with no
scheme, user info, port or `.git`. Every part is sent since the server derives the id
from the first three and matches a name by the last two, so a repository whose path has
more than two parts is found by either. The server resolves the repository from the
text it is sent alone, so a command sends that host and path only where the server
reads it as it reads the value. A value whose host and path holds a `:` after its host
(as for `git.example:acme/api:team`), or that the server would read as another
repository (a name that ends in `.git` twice, as for `git.example/acme/api.git.git`)
or as none (a host and path whose name is `.git` alone, as for
`git.example/acme/.git.git`), is sent and printed as read, without the user info of its
URL, and the server resolves the repository it reads in that value. One that would
be sent as read and holds an `@` (`git@git.example:acme/api:team`) is sent nowhere, as
a value that names no repository is. `loom skill save`, whose `--source-repo` the
server stores as a label and resolves nothing from, sends the host and path of every
value. `loom why`, `loom catch-up` and `loom runs`
name the origin of a checkout as they name a `--repo`, by this rule. `loom why` and
`loom catch-up` name it so for a `--repo` they read as the
checkout they run in too: one that gives the origin's host and every part of its path,
or, given as an `owner/name`, the last two parts of that path. They read any other
value as outside the checkout: it is sent as any `--repo` is, with the path as given.
A `loom docs` command that looks
the repository up before it acts (`check`, `enable`, a path named with `--repo`, a file
of the checkout, `stale`, `confirm --commit`) asks `code.repos` by the host and path of
a reference that states a host, and by the `owner/name` of one that states none, the
last two parts of its reduction, and matches the host the reference
states itself. Where the server lists no entry or several for a reference that states a
host, `check`, `enable` and a path named with `--repo` name the repository by that host
and path. Any other is sent and printed as given, and only when it holds none of
`://`, `@`, `?`, `#` and `\` and is no path on the machine. One that names no
`host/owner/name` and holds one of them or is such a path
(`https://host/name`, `git@host:name.git`, `https://host/owner/name@v2`,
`https://host/owner/name?ref=main`, `/srv/git/acme/api.git`, `C:\Users\ci\acme\api`) is
sent nowhere and printed nowhere: a `--repo` or
a `--source-repo` exits 2 with a line that holds none of the value and names the forms
that work, and `loom why`, `loom catch-up` and `loom runs` read a checkout whose origin
is such a value as one with no origin that names a repository. Name the
repository by
`--repo repo:<id>` or `--repo` with its code namespace, or by its host and path or its
`owner/name` when they hold no `@`, `?`, `#` or `\`: a repository whose path has one part has
no id, and `--repo host/name` names it. In a checkout whose
origin would be sent as read and holds an `@`, the three exit 2 with a line that holds
none of the origin and names `--repo` with a `repo:<id>` or a code namespace. `loom why` and
`loom catch-up` take the code namespace as `--namespace` too; `--namespace` of
`loom runs` names the namespaces whose runs are listed, and no repository.
The repository options of `loom holds` (`--repository`, `--add-repository`,
`--remove-repository`, `--if-removed-repository`) are read by the same rule: a value
that names a `host/owner/name` is sent and printed as its host and path alone, or as
read where the server would read that host and path otherwise than the value, and a
`repo:<id>` or an id as given. A value that names no
`host/owner/name` and holds `://`, an `@`, a `?`, a `#` or a `\`, or is a path on the
machine, or that would be sent as read and holds an `@`, is sent nowhere and printed
nowhere: the command exits 2 before any request, with a line
that holds none of the value and names the option and the forms a hold takes (a
`repo:<id>`, an id, a `host/owner/name` with no `@`, `?` or `#`, or a URL of a host, an
owner and a name with none of them after the host). The legal hold operations refuse
any other value that names no repository, an `owner/name` included, with their own
texts ([what a hold covers](../../architecture/legal-holds.md#what-a-hold-covers)).
`loom pr decisions` sends the `host/owner/name` of the value, of gh's default repository
or of the checkout's remote, for every value: it compares that text with the URL of
the pull request.
Its `--repo` takes a `host/owner/name`, or a URL that names one, and no other name, so
the command cannot name a repository whose entry names no `host/owner/name`: it exits
2, with a line that holds none of the value, for a `--repo` that names none and holds
`://`, an `@`, a `?`, a `#` or a `\` or is a path on the machine, and in a checkout whose
origin is such a value.
In a checkout whose origin is such a value,
`loom docs check`, `covering`, `from-code` and `confirm --commit` exit 2 with the line
of a `--repo`; a file of the checkout is read as a `source_uri` of the token's
namespace; and `loom docs stale` lists the token's namespace and compares no section
with the checkout. In a checkout whose origin would be sent as read and holds an `@`,
`covering`, `from-code` and `confirm --commit` exit 2 with that line too.
`--repo` with the host and path of the repository, when they hold
no `@`, `?`, `#` or `\`, with its `repo:<id>` or with its code namespace names the repository
for them, as that line says, and so does `--namespace` where the command takes one.
`loom ingest-transcript` and
`loom import-native-memory` tag the memories they import from a checkout whose remote has no
identity with its `project:` tag alone. Where that remote is a path on the machine,
`LOOM_REPO_REMOTE` set to an address of the repository that has an identity names it for
the coding-agent plugins and for the two commands (`loom ingest-transcript` reads the
variable for the checkout it runs in), the configured repository (`LOOM_CODE_REPO`,
`code_repo`) names its code index for the plugins, and `--repo` names it for a command.
The `repo:<id>` they tag is the one the
coding-agent plugins stamp from the same remote, which they reduce by this rule; the
plugins name no repository for a remote of more than 1,024 characters once read (its
user info is not counted), a bound the two commands do not have.
`loom doctor` asks `code.repos` by the last two parts of the reduction of the
checkout's origin: its `owner/name`, or the `host/name` of an origin whose path has one
part. For an origin with no identity, a path on the machine included, or one whose
reduction is one part, it asks nothing, and its `client:code-access` line holds no part
of the origin.
`code.repos` matches a candidate and a configured repository by the last two parts of
the reduction of each, the repository's being that of its `repo`, so a repository whose
`repo` is an HTTPS or SSH remote with a port or a login and a path of one part is found
by its `host/name`. A value with no `:` before its first `/` is a path, as git reads
it, and holds no login: an `@` in its first part is a character of the owner, so the
`owner/name` a repository is listed under names it (`acme@corp/api` for
`https://git.example/acme@corp/api`). A `:` in the name stays in the key, which names
its repository: `acme/api:v2` for `git@git.example:acme/api:v2`. A key whose owner
holds a `:` outside a host in brackets, or that ends in `.git`, does not name its
repository: read again, what stands before that `:` is a host and the `.git` is
dropped, so the key `acme:team/api` of `https://git.example/acme:team/api.git` reads
as `team/api`. The key of a value that ends in `.git` twice is such a key too. So a
repository whose owner holds a `:` is not found by its `owner/name`: a lookup by that
text (`code.repos` from the coding-agent plugins and `loom doctor`) is answered the
entry that holds the key the text reads as, where there is one, and no entry where
there is none. A `loom docs` command asks by the host and path of a reference that
states a host, which is keyed as an entry whose `repo` states that host, and keeps, of
the rows it is answered, those whose id or key is that of the reference. So it finds
such a repository by a `--repo` of its `host/owner/name` or of its remote, and in a
checkout of it, where the entry's `repo` states the host, as that of an entry
`code.repo.add` stores for a remote that is not on github.com does
(`git.example/acme:team/api`); where the entry's `repo` is that `owner/name` alone,
the command takes its `repo:<id>` or its code namespace. Asked by an `owner/name`
whose name holds a `:`, the command keeps the rows whose `repo` reads as that
`owner/name`, so it names that repository or none. `code.repos` finds a
repository
whose key does not name it by the value its `repo` holds, and an operation that
resolves a repository takes its `repo:<id>` or its code namespace, and the
`host/owner/name` of one whose owner holds a `:`. The code ref of a vocabulary term is
the exception: its repository part holds no `:` after its first `/`, not counting the
`//` of a scheme, so a repository whose owner or name holds a `:` is named there by its
`repo:<id>` or its code namespace, not by its `host/owner/name`
([code refs](../team-vocabulary.md#code-refs)).
The coding-agent plugins send `host/owner/name`, `owner/name`, the `host/name` of a
remote whose path has one part, or `repo:<id>`. They read the `repo` of a row they are
answered by its last two parts split at `:` and `/`, so where the `repo` of a repository
is itself a remote with a port or a login and a path of one part
(`https://git.example:8443/api.git`, read as `8443/api`) they read the checkout as one
this server does not index; a repository `code.repo.add` stored is named `host/name` and
is found. A configured repository (`LOOM_CODE_REPO`, `code_repo`) written as two parts
with an `@` in the first and no `:` (`acme@corp/api`) is not asked about: the two parts
after the `@` are the key of another repository. An origin written that way
(`login@host/name`) is asked about by the two parts after the `@`, its `host/name`.
Where a
`loom docs` command looks up the repository of the checkout's origin, a lookup the
operation refuses is read as a checkout of a repository this server does not index. A
stored value that would be refused is answered as an empty text: `session.brief_get`
leaves it out of `repos`, and `repo` of `session.brief_list`, a skill's
`origin.source.repo` and an instruction reference's `repo_name` are `""`.

Three kinds of value are not read
by this rule. Registering a remote is read by its own rule: `code.repo.add` and
`code.repo.remote_branches` refuse an HTTPS URL with a user name, and any URL with a
password, a query or a fragment, and take the access token in its own field. A tracker
source's `repos` and `loom tracker-feed configure|sync|documents --repo` take an
allowlisted `owner/name`, and `repo` of `conversation.search` takes a repository id.

## Where to use it

Where a person or a program reaches each operation of this page that is not served the same
way everywhere: the dashboard, the command line and MCP. HTTP and the five SDKs serve every
operation.

- `code.repo.set_documents` ([reference](../../reference/operations/code.md#codereposet_documents)):
  in the dashboard, Repositories → a repository → **Markdown files as documents**;
  `loom docs enable` turns the documents on and keeps the other fields;
  `loom call code.repo.set_documents`; over MCP through `loom_op`.
- `code.repos` ([reference](../../reference/operations/code.md#coderepos)): in the
  dashboard, the Repositories page; `loom call code.repos`; over MCP through `loom_op`.
- `code.repo.remove` ([reference](../../reference/operations/code.md#codereporemove)): in
  the dashboard, a branch's **Remove branch** and the Access tab's **Retire…**;
  `loom call code.repo.remove`; over MCP through `loom_op`.
- `code.repo.remove_all` ([reference](../../reference/operations/code.md#codereporemove_all)):
  in the dashboard, a repository's **Remove repository…** and the Access tab's
  **Retire every branch…**; `loom call code.repo.remove_all`. Not served over MCP: a person
  retires a whole repository.

## Failure modes

| Symptom                                                  | Cause and fix                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A configured entry never indexes                         | no `git_head` watermark: run `loom code init` and `loom code backfill`; or the namespace was added from the page (removed since or not) or retired there, and the log says the entry is skipped: remove it from the configuration, or list it under another namespace; or its `indexer` is `external`, and this deployment does not index it                                                                                                                                                                                                                                                                                                                                          |
| Adding a repository answers `SANDBOX_UNAVAILABLE`        | this deployment cannot run the sandbox: list the repository in `LOOM_CODE_REPOS_JSON` instead (unless `LOOM_CODE_SANDBOX_REQUIRED` is set, which skips those too), or see the [sandbox requirements](../../operations/code-index-operations.md#repository-job-sandbox)                                                                                                                                                                                                                                                                                                                                                                                                                |
| Adding a repository answers `AUTH_INSUFFICIENT`          | the message names `LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY`: only platform admins add repositories and branches on this deployment, with a token of their own that is not scoped to namespaces                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| A self-service card stays at `error`                     | read `stage_detail` in `code.repos`; a failed clone retries next pass (timeout `LOOM_CODE_BOOTSTRAP_CLONE_TIMEOUT_S`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| A private self-service repository stops fetching         | `LOOM_JWT_SECRET` was rotated; re-enter the token                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| An entry is missing from `code.repos`                    | check `loom.code.repos_config_errors`; `code.repos` lists only what the caller may read, plus permitted request-only and adoption rows with `readable: false`. To a caller who may not read it, an entry is listed only once its namespace has an active directory row and, to a caller with no grant or request there, its rule is not `closed` (a flat admin still sees a standard one); a restricted one only as [who can read](#who-can-read) says. A failed read of the directory rows or of the repository's maintainers hides such an entry, and a failed read of the caller's grants hides one listed only for the caller's own grant or request, until a later read succeeds |
| A deleted repository namespace cannot be found or joined | `namespace.delete` keeps its directory row, inactive, and no ingest pass makes it active again: an admin of the namespace reactivates it with `namespace.register`, or adds the repository again once no entry holds the name ([who can read](#who-can-read))                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Revoking or lowering an admin answers busy               | a revoke on a code namespace first re-reads `loom.code_repos`, so it sees the branches added here from another process, and answers busy while that read fails; retry once the read succeeds                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| A restricted branch added here has no admin              | its admins were all copies from branches added here, which the sync revokes; grant admin on one of the repository's operator entries (with none, the operator lists a branch of it in `LOOM_CODE_REPOS_JSON` first)                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| A new maintainer lacks the other branches                | the admin grant was made before this process read `loom.code_repos` (that process logs `not synced` the first time); the next admin grant or approval on a branch of the repository, or a branch added, copies it; or grant it again                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Answers are lexical only                                 | the entry has not reached `LOOM_CODE_READY_EMBED_COVERAGE` ([freshness](freshness.md))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |

## Related

- [Overview](overview.md) and [operations by question](operations.md)
- [Freshness](freshness.md) and [history and PRs](history-and-prs.md)
- [Code index operations runbook](../../operations/code-index-operations.md)
- [Index an org's repositories for its members](../../guides/code-index-for-an-org.md)
- [Repository groups](repository-groups.md): named sets of an org's repositories
