# Team vocabulary internals

The team vocabulary is the usage notes, code refs, aliases and transitive flag an ontology entry carries in `loom.namespace_ontology`. This page describes the columns, the comparison space every name check uses, how a code ref is resolved and who sees it, the register's order of checks, how each ref is followed through its repository's history (the refs table, the quiet-change rule, the worker and the writers under its lease, confirm, retirement), how the terms are compiled, matched and delivered, the vocabulary cache, the rolling upgrade, tenant isolation and the audit. What a term is from the caller's side, the command and the refusals are in [team vocabulary](../features/team-vocabulary.md).

## The columns

`schemas/migrations/315_ontology_vocabulary.sql` adds four columns to `loom.namespace_ontology` (`ReplacingMergeTree(version)`, key `(org, namespace, kind, name)`):

| Column          | Holds                                                                                                      |
| --------------- | ---------------------------------------------------------------------------------------------------------- |
| `usage_notes`   | at most 300 characters                                                                                     |
| `code_refs`     | at most 8 refs in id form, `<repo_id>:<path>[#<symbol>]`, the 10-hex repository id first                   |
| `transitive`    | 1 for a relation verb a closure walk follows; 0 on every other kind                                        |
| `ever_accepted` | 0 while the entry was never accepted; the column default, 1, is what a row written before the column reads |

Every register writes every column, so the newest version of a key holds the whole entry. A field the call leaves out is copied from the stored row (`vocabulary.kept`). An entity type's `aliases` lives in the existing `aliases` column, which a relation verb already used for its upstream spellings.

`ever_accepted` is server-written: 1 once a write stores the entry accepted, kept by later writes, and 0 for a new entry that is not, unless it is a seed relation's, which was accepted before the namespace stored it. It is served as `rejected` on a retired entry and decides what a restore brings back: an entry never accepted comes back pending, so it does not join extraction's entity types unreviewed. A row written before the column reads 1, which restores as accepted, as every entry did before.

The ontology cache (`namespace_ontology._snapshot`) reads `transitive` beside the relation fields and nothing else of the vocabulary: `load_transitive` answers the accepted transitive verbs as the triple writer stores them (`lemma_relation`). The notes and refs are read by the list, the register and the vocabulary cache below, never by the snapshot.

## The comparison space

`server/identity/domain/vocabulary_fold.py` is the one comparison of names, version 1. `fold_tokens(text)` normalises the text to NFKC, splits it into subtokens and singularises each:

- **Subtokens.** A split at every character that is not a letter or a digit, at lower to upper (`billingAccount`), before the last capital of an acronym that starts a word (`HTTPServer` gives `http`, `server`), and between a letter and a digit (`v2Api`). Upper and lower are Unicode's, so `ЗаказКлиента` splits as `BillingAccount` does, and a script without case is never split inside a run. Each subtoken is lowercased with `str.lower()`. An acronym's plural `s` (`APIs`, `IDs`) stays with the acronym and is dropped, since once lowercased the singular rules could not tell it from a word's last letter.
- **Singular.** By the first rule that applies: three characters or fewer, or in `INVARIANT_S` (`news`, `series`, `alias`), as is; in `PLURALS` (`caches`, `cookies`, `quizzes`), its listed singular; `ies` with five characters or more, `y`; `sses`, `uses`, `xes`, `ches` or `shes`, without `es`; `ss`, `us` or `is`, as is; `s`, without it.

`key_text(name)` joins the tokens with `_`: `sales_orders`, "sales orders", `SalesOrder` and "Sales-Order" all give `sale_order`. The list's `names` filter, `alias_taken` and `name_taken` compare `key_text`, so a name one of them finds is a name the others find. The fixture `integrations/claude-code-plugin/tests/fixtures/vocabulary-fold.json` holds about 160 texts with their tokens and key; `tests/unit/test_vocabulary_fold.py` holds the fold to it, and a port of the rules to another language reads the same file. A change to a rule or a list is a new fold version and changes the fixture.

The module also holds `COMMON_WORDS`, generic English and programming words each its own singular, with `code_only` and `guarded`, which say whether a term is named only by such words.

## Resolving a code ref

`server/identity/domain/code_refs.py` parses `[<repo>:]<path>[#<symbol>]`: the text splits on its first `#`, then its head on its last `:`, so a repository written as a remote with a `:` of its own (`git@host:owner/name.git:src/x.py#X`) parses. A repository part holds a `:` only where it names a host first, after a scheme, or as `repo:<id>`: past any `scheme://`, a `:` after the first `/` of the repository part was meant for the path, which cannot hold one, and is refused (`colon_in_path`), while a port or the `:` of `login@host:` before that `/` is accepted (`ssh://git@host:2222/acme/billing.git:x.py` parses). The path is normalised and may not leave the repository.

`server/identity/app/code_refs.py` resolves the refs of one register in parallel; the first refusal by position is raised. For each ref:

1. **The repository.** Omitted, it is the namespace's one repository, counting the namespace's own (`namespace_repo_tag`), its anchor rules' document repository and the repositories the stored refs of its entries that are not retired point at, and the caller must be able to read it. A namespace with several, or with one the caller cannot read, refuses the ref as one with none does, listing only the repositories the caller can read, so the refusal confirms nothing about the others. A bare `owner/name` that several configured repositories share takes the one the caller can read and refuses several, listing them by id. Any other form goes through `readable_repository`, which answers an unknown and an unreadable repository alike.
2. **Kept.** A ref equal to one the entry stores whose live row is not missing is kept as stored once its repository is readable, with no index read, so a ref whose code moved or was renamed stays valid. A missing ref, or one with no live row yet, is resolved again: a missing ref is refused, and is removed or replaced before the save.
3. **The index.** The repository's indexed head (`ref_not_indexed` without one), the path in the index at it (`present_paths`), and the file's definitions of the symbol's bare name (`indexed_file_definitions`, one read of that file's rows). The exact qualified name wins; else every definition the symbol is a dotted suffix of. Several answer `ref_symbol_ambiguous`. None reads the file's names (`names_in_file`, at most 50 rows) and lists the 5 closest by edit distance.

A resolved ref carries its definition's kind and signature: the signatures of the name's overloads in line order, joined and cut at 500 characters (`code_symbols.signature`).

## The register

`handle_namespace_register_ontology` runs, in order:

1. a field the kind does not take: `transitive` off a relation verb, `aliases` on an attribute, another relation field off a relation verb;
2. the fleet gates: the relation registry's for a relation field, `VOCABULARY_MIGRATION`'s, uncached, for `usage_notes`, `code_refs`, `transitive` or an entity type's `aliases` ([rolling upgrade](#rolling-upgrade)), and for `code_refs` also `code_refs.require_code_refs_writable`, the one gate every writer of refs asks, read at most once per 30 s per process;
3. the stored entry, the namespace's snapshot rows where a check reads them, and the entry's live ref rows, under sequential consistency;
4. `description_too_long` for a new or changed description over 4000 characters;
5. a relation's definition and count checks;
6. `alias_taken` and `name_taken` against the other accepted entries, for sent aliases, and for the name of a new entry or of one never accepted (`ever_accepted` 0) that the write accepts. A write that stores the entry retired checks nothing, as a retired entry matches no words, so a draft is always rejected; a status change of an entry accepted before checks nothing, so a collision stored earlier never blocks a retire or a restore;
7. the refs: the sent ones resolved, then the stored refs the writer cannot read appended, never dropped; `code_refs_max` counts both;
8. the insert, and the snapshot dropped (`_forget`);
9. when the refs or whether the entry is accepted changed, its ref rows, in the code namespace of every ref before and after and of every live row, under their leases ([writers](#writers-and-the-refs-lease)). The registry row is written first and is the source of truth: a register never fails for a held lease, and a notes, alias or flag change takes no lease.

## The refs table

`schemas/migrations/316_ontology_code_refs.sql` creates `loom.ontology_code_refs`, one row per code ref of an accepted entry (`ReplacingMergeTree(version)`, key `(org, code_namespace, path, qualified_name, namespace, kind, name, ref_key)`, `server/identity/store/ontology_refs.py`). The key leads with the repository's trunk code namespace and the code's place, so the follow engine's reads ("the rows on these paths", "the rows checked at these commits") are point ranges. `ref_key` is the first 16 hex characters of the sha256 of `declared`, the ref in id form as the entry stores it. A row moves in the key when its code moves: the old place is tombstoned at a higher version.

A row holds:

- the follow columns of `loom.memory_code_links`, with their names and meanings, so the follow engine reads and writes it as it does memory links and document anchors;
- the prints of the definition at the baseline and at the last check: `sig_hash`, `doc_blind_hash`, `own_hash`, `members_sig_hash` and their `checked_` pairs, with the version of their rules (`prints_version`, `fingerprint_version`);
- what readers are told: `shown_state` (`pending`, `current`, `renamed`, `changed`, `missing`, `unresolved`), `state_since`, `change_kind` and `last_change_commit`, written by every writer from the follow state;
- what a reviewer reads: the declaration's head at the baseline and now (`baseline_signature`, `checked_signature`, at most 500 characters) and, for a members or columns change, the line naming each member or column (`members_before`, `members_now`, at most 30 of 120 characters each);
- the last confirmation: `confirmed_by`, `confirmed_at`, `confirmed_note`;
- `tombstoned_at`, and `kept_for_restore`, 1 on the tombstone of a row whose entry stopped being accepted while it still stores the ref.

A row holds copies of the referenced code's declaration heads and member lines and an admin's note, never memory content. Every write is made under the repository's refs lease by a writer that read the rows under it, at one version above the version it read (a worker write) or at `max(time_ns, read version + 1)`.

### Two-step reads

A read by entry or by ontology namespace (`for_entry`, `for_namespace`, `stale_rows`) cannot use the key, whose prefix is the code namespace, and one `FINAL` statement by `namespace` reads the org's whole range. Each finds its keys first, without `FINAL`, through the `namespace` bloom index (a superset: any version once matched), then reads those keys under `FINAL` and keeps the rows whose newest version matches (`final_reads.keyed_by_index`). `tests/integration/test_ontology_drift.py` holds the two steps to what one `FINAL` read answers.

## The follow

`server/identity/app/ontology_refs_follow.py` is the third subject of the follow engine, `OntologyRefs`, beside memories' links and documents' anchors ([following code](living-documents.md#following-code)). It is made per repository slice and reads the rows the engine follows, leaving out rows never baselined (a register's pending rows) and rows checked at a commit past the slice's head. Its cursors live under the `code_index_state` namespace `ontology_code_refs`, and its checked head under `ontology_refs_checked`.

A pending row is baselined by the next slice (`settle_owed`): its definition is read at the commit it was resolved at (or at the head once that commit has left the mirror), its prints and member lines taken, and its state settled: `current`, `unresolved` for a symbol the index no longer resolves, `missing` for a file that is gone. A row hashed under other rules (`prints_version` or `fingerprint_version` behind) is hashed again at its baseline commit, keeping its checked commit; one the follow meets first has its baseline printed again there before the change is judged, and keeps that baseline. A row of another `fingerprint_version` is parked as unparsed until it is hashed again, and the retry then rechecks it from its checked commit, so a rule change flags nothing by itself.

### The quiet-change rule

When the engine decides a definition changed, `ontology_refs.material_change` decides whether the change is material, over five prints of the definition at the baseline and now: `sig` (its head, name-blind), `doc_blind` (its text without docstrings and comments), `own` (a container's text with each member reduced to a placeholder), `body` and `members_sig` (a container's direct members, each its bare name and head, in source order).

| Definition                                                     | Changed when                          | Quiet when                  |
| -------------------------------------------------------------- | ------------------------------------- | --------------------------- |
| any                                                            |                                       | `doc_blind` is equal        |
| container (class, struct, interface, enum, a proto message, …) | `sig`, `own` or `members_sig` differs | only member bodies changed  |
| data leaf (table, view, model, type)                           | `doc_blind` differs                   | docstrings or comments only |
| callable or other leaf                                         | `sig` differs                         | its body only               |
| file ref                                                       | never                                 |                             |

A quiet change moves the baseline, `baseline_signature` with it, so the next material change is shown against the code an admin last accepted. A material change sets `change_kind`: `signature` when the head moved, else `columns` for a table or view and `members` for a container or a model, with `members_before` and `members_now` filled. Renamed is a definition found under another bare name; a member renamed inside a referenced class changes `members_sig`, so the class reads changed, not renamed.

The prints come from the engine's tree-sitter parse where the path's language has a grammar (`Definition.sig_hash`, `doc_blind_hash`, `own_hash`, `body_hash`, `members_sig`), and from `code.domain.symbol_prints` for every other language, which removes the comments its `COMMENT_SYNTAX` names, collapses whitespace, and prints each direct child by its name and head. A language with no comment syntax there (Markdown, plain text) cleans whitespace only, so a comment edit is material. `PRINTS_VERSION` versions those rules.

## The worker

Two registry rows run `server/identity/workers/ontology_refs.py`, both off with `LOOM_ONTOLOGY_CODE_REFS_ENABLED`. The follow row is sharded as the code index is; the reconcile row is not, and runs with the leader:

- **`ontology_code_refs`**, the follow leg (`ontology_refs_pass.follow_all`), every `LOOM_ONTOLOGY_CODE_REFS_INTERVAL_SECONDS` (60) for at most `LOOM_ONTOLOGY_CODE_REFS_MAX_PASS_SECONDS` (120). It lists the code namespaces that hold a live row or an owed item (two `DISTINCT` reads; an empty table costs those two statements and nothing else), keeps the configured ones this process owns and whose org it may serve, and starts one repository further on at each pass, so a budget that serves one repository a pass serves each in turn. A code namespace is also followed at once after the ingest of a commit (`follow_repository`).
- **`ontology_code_refs_reconcile`**, the reconcile leg (`ontology_refs.reconcile`), every `LOOM_ONTOLOGY_CODE_REFS_RECONCILE_INTERVAL_SECONDS` (3600), until 0.9 of 300 seconds.

A repository is served one slice at a time, under its lease taken without waiting (a held one is skipped): the entries registers left owed, the follow to the indexed head, the parked paths, the owed baselines, a catch-up page of rows no pass has covered when time is left, then the owed entries again. Each step stops at the slice's end, 20 seconds after it started (`REPO_SLICE_S`, passed to the engine as `until`), and the last owed settle may add at most 5 seconds (`OWED_TAIL_S`). A repository released with work left is taken again no sooner than 3 seconds later (`REPO_YIELD_S`), longer than a waiting writer's poll, so a confirm waiting on the lease gets it in between. A code namespace an unfinished erasure reaches is skipped under its lease.

## Writers and the refs lease

Every write to the table is made under the repository's lease `ontology-refs:{org}:{code namespace}`, by a writer that read the rows under it:

- **the follow slice** (above);
- **a register** waits 2 seconds (`REGISTER_LEASE_WAIT_S`) for every affected repository's lease, then re-reads the entry and its rows under them and writes what makes the rows match the refs stored last, which may be another register's (`reconcile_entry`). When a lease stays held, or the lease store cannot answer, it writes one owed item per affected code namespace (`owed/{org}/{code namespace}/{uuid}` under the `ontology_code_refs` cursors), since the leases are taken all or none, and still answers 200 with the refs waiting. The slice that holds the lease settles the items before it releases it; a free repository's slice settles them at its start. An item that cannot be written is noted (`identity/ontology_refs_deferred`) and left to the hourly reconcile;
- **a confirm** waits 10 seconds, then answers 503 `repository_busy` with `retry_after_s` 10;
- **the reconcile pass** skips a held lease until its next run;
- **the erasure step** waits 60 seconds (`PURGE_LEASE_WAIT_S`), and is retried by the saga past it.

`writer_leases` takes the leases in sorted order, so two writers never wait on each other in a cycle, with a 30-second TTL renewed while held. It releases them at once on any exit, a refusal or a cancellation included, except after the block called `sending()` before an insert: an insert that was sent may still land, so the leases are then left to expire, and no other writer starts before it has landed or stopped.

## The reconcile pass

The hourly pass is the backstop for a crash, a register an older replica served, and an owed item that could not be written. For each namespace with vocabulary refs or with a live or kept row, and each code namespace of its refs, its live rows or its kept rows, under the lease, it reads the stored refs and the rows again and makes them match in one insert: a pending row for a stored ref of an accepted entry with no row, a tombstone for a row whose entry is gone, not accepted, or no longer stores the ref. An entry that stops being accepted while it stores the ref leaves its rows tombstoned with `kept_for_restore` 1; accepted again (a restore, or an undo), each comes back as it was, baseline, state, flag and confirmation, and its follow resumes from its checked commit, so a change made while the entry was retired is flagged then. A kept row whose ref is no longer stored loses its keep, so a ref declared again later starts from a new baseline, also where that kept row is the only row of its code namespace. A busy or unanswered lease leaves the code namespace to the next run. The pass takes the namespaces in order, and one that runs out of time saves the first namespace it did not reach (`reconcile/start` under the `ontology_code_refs` cursors), where the next run starts, so every namespace is reached however many one run has time for.

## Confirm

`namespace.confirm_ontology` (`namespace_ontology_confirm.py`) reads the entry's rows, takes the lease of each code namespace they live in, and reads the entry and rows again under them. It refuses an entry that is not accepted, a stale ref in a repository the caller cannot read (503 `ref_access_unread` instead when the registry or a grant could not be read, since the caller may read it), a missing ref, and a ref whose `last_change_commit` does not start with one of `seen_commits`, naming each in `unseen`. A seen commit that matches no stale ref is ignored: the follow may have settled that change since it was read. Each renamed or changed row is then baselined at what the follow last checked: every print from its `checked_` pair, its place and signature, its member lines emptied, `covered` 0 so the next catch-up checks it again from its checked commit (a change that raced the confirmation is found), and the confirmation columns. An entry with nothing flagged takes no lease and writes nothing. The audit subject holds the entry, the commits sent and covered, the refs cleared, and the note's sha256 and length, never its text.

## Retirement and erasure

The rows of a code namespace are deleted with it. The namespace erasure saga runs `ontology_code_refs.purge` right after `code_index.purge`: under the leases of the scope's code namespaces that hold rows or owed items, one lightweight delete by `code_namespace` and the owed items deleted. The census counts the table by `code_namespace` for a namespace scope, as it counts the code index's tables; an erasure of the vocabulary's own namespace deletes nothing here, as it leaves `loom.namespace_ontology`. Every writer checks `erasing.being_erased` once it holds the lease, so nothing is written while an erasure reaches the code namespace.

A repository missing from the configuration is not retired: invalid operator JSON, an operator entry skipped for the Repositories page, or one replica's environment can leave it out. Its rows stay, hidden: no reader can read the repository, the follow skips it and no row is written for it, and when the entry comes back the rows are as they were. Only a persisted retirement deletes: the reconcile pass, after one forced registry read, deletes the rows, tombstones included, and owed items of a code namespace the removed Repositories page row names and no entry configures (`repo_scope.retired_code_namespace`), which catches a row a register wrote after the saga's step. The delete is part of the removal `code.repo.remove` or `code.repo.remove_all` recorded before it wrote the retirement, so it writes no record of its own ([governance journal](governance-journal.md)). An unread registry deletes nothing. The entries keep their stored refs, which read as hidden.

## Delivery

A term is delivered when it is accepted and holds usage notes or code refs (`vocabulary.deliverable`). Three readers deliver it, all through one compiled form: `context.pack`'s `vocabulary` section, `namespace.try_ontology`, and the manifest a startup pack returns to a coding-agent plugin. `server/identity/domain/vocabulary_compile.py` compiles the namespace's delivered rows, in kind and name order up to `vocabulary_entries_max`, into a `CompiledVocabulary`: one `VocabEntry` per term (its description cut at 160 characters on a word, `keys_text` of its name and aliases, `code_only`, and each ref with the repository name at the place and state its live row in `loom.ontology_code_refs` holds, `pending` while it has none), the match keys, the path index `(repo_id, path) -> entries` over current and declared paths, `capped`, the id of the last compiled entry, and the repositories the refs name and the count of terms with a changed or missing ref, which a pack reads without walking the refs. `server/identity/domain/vocabulary_render.py` writes the text: one line per term, the startup index, a prompt's block and a file's, and the manifest. A line whose ref reads changed or missing ends with the possibly-stale marker, which names the first such ref the reader can read and counts the others; a renamed ref is shown at its new place and marks nothing. Every budget counts `shown_chars`, a text's length once the pack escapes `<` and `>`, against four characters a token, so the section never outgrows what the pack trims it to. The three readers take one budget, `vocabulary.section_tokens`: the setting, never under a pack section's 80 tokens (`context_layout.SECTION_TOKENS_MIN`), and at most 100 at startup. A prompt's block and a preview choose a line's Code form with one function, `prompt_line`.

The section is planned beside the pack's sections (`context_pack._start_vocabulary`), bounded by 2 s, and resolved once before any render. The plan reads the cache, checks which repositories the caller reads, and in a task mode matches the text (`vocabulary_query`, else `query`) and renders the block once. The section is in `RECALLED_SECTIONS`, escaped as recalled text, and in `ADDED_SECTIONS`, so the pack's budget grows by its length and no other section is shorter with it. At startup it is in the stable prefix: the index holds names only, the same for every reader. A plan that fails or is cut for a namespace whose presence read answered yes is noted as a degradation and its section dropped; one that fails before that is logged and counted only, so a namespace without vocabulary keeps the same pack when ClickHouse is slow. Only a request that asked for vocabulary (`include_vocabulary`, or a startup with `vocabulary_manifest`) then gets `section_meta.vocabulary.dropped`.

### Governed definitions in a pack

A governed definition's names are `key_text` of the term and aliases its value holds, or of its key after `definition/`. The plan's `shadow` holds `keys_text` of every term the block serves or the session holds whose line shows the caller a code ref (`vocabulary_render.readable_refs`: a ref in a repository the caller reads), so a reader who cannot read a term's code gets the definition instead. `_pack_memories` waits up to 0.5 s for the plan when a hit is governed, and drops the governed hits whose names meet `shadow`: a definition is dropped only for a line that is certainly printed. A plan not ready by then shadows nothing on that pack, and both can print. After the memories are put, the governed hits printed are kept by name with their citations; the vocabulary section then leaves out each served term whose line shows no code ref that one of them names, from the lines of the one render, so no later term moves into the room. After the pack's text is cut to its budget, `_give_back_shadowed` counts the memories items that survived; when a shadowed line's definition was cut, the section is put again without the cut definitions, so the line is back at its place in the block, the budget is raised by what the grown section adds (`added_chars`), and the text is rendered again. That runs only when everything up to the section survived the first cut.

## Matching

`server/identity/domain/vocabulary_match.py` splits a text into written words, each folded with the fold names use, and marks a word as code when it is in backticks, holds `_`, a digit or a capital past its first letter, follows `.`, `#`, `/`, `@` or `::`, precedes `(`, `[` or `::`, or is cut from another word by a `.` between letters; and as capital when its first letter is upper case away from a sentence's start. `Matcher.by_first` maps each key's first token to the keys starting with it, longest first: one tuple per key, no trie. A scan probes the index with each word's first token only, so a span starts at a word's start and ends at a word's end. The longest key that fits a span wins it whatever then happens to it: a term matched before, or a guard that holds the span, leaves it to no shorter key. A key of one common word matches only a word marked code or capital; a held key is reported (`Scan.held`) unless the term matches elsewhere. A text is read up to `MATCH_TEXT_CHARS` (20,000) characters less a word the cut splits, and one longer than 2000 characters is matched in a thread. `integrations/claude-code-plugin/tests/fixtures/vocabulary-match.json` holds more than a hundred texts over five vocabularies with the terms each names and holds, and the compiled first-token index of each vocabulary; `tests/unit/test_vocabulary_match.py` holds the matcher to it, and the plugins read the same file.

## The vocabulary cache

`server/identity/app/vocabulary.py` keeps one compiled vocabulary per `(org, namespace)` per process:

- **Presence.** `has_vocabulary` reads whether the namespace may hold a delivered term: one key-prefix `LIMIT 1` statement without `FINAL` (`store.ontology.any_vocabulary`), which may answer yes for an older version of an entry and never no for a namespace with one. The answer is kept for `namespace_ontology_cardinality_ttl_s`; a failed read is kept for 10 s and answers as unread.
- **Build.** `compiled_vocabulary`, which `load_vocabulary` calls after the presence read and a pack calls after its own, reads the delivered rows under `FINAL`, cut at `vocabulary_entries_max`, with `count() OVER ()` for the total past the cap (`store.ontology.read_vocabulary`), and, when a row holds refs, the repository names and the namespace's live ref rows (`store.ontology_refs.delivery_states`). An unread registry fails the build, so no compile without names is kept. A build of more than 500 rows compiles in a thread. One build runs per key and generation however many requests wait (`SingleFlight`), and a waiter cancelled by its own deadline cancels nothing. A failed build answers `VocabularyUnread` (503 `vocabulary_unread`) for 10 s, never an empty vocabulary.
- **Generation.** A register or confirm of the namespace in this process pops its key from `_generations` (`vocabulary.forget`, called by `namespace_ontology._forget` and by a confirm that wrote), so the next read takes a generation no earlier read took. A presence answer and a build are kept with the generation taken before their read and used only while it is current, so a read that raced a write is never trusted. The cache's own `generation` is not used: it moves at a pop of any key, so a register in one namespace would void every build under way on the replica and split the single flight. A key the bound drops is read again at the current count, one more build at most. Another replica's write, and a state the follow changed, reach this one within the TTL.
- **Bound.** The cache weighs each vocabulary by `CompiledVocabulary.weight` (about 1 MB for 200 terms) and drops the least recently used past `vocabulary_cache_bytes`, read when the cache is first used; the newest is always kept, so one vocabulary at the 20,000-term ceiling is still served.

`loom.vocabulary.reads` counts each read by `read` (`presence`, `build`) and `result` (`hit`, `miss`, `failed`, `stale`).

## The manifest

A startup pack with `vocabulary_manifest` returns the compiled vocabulary as a plugin matches with it, so a hook does no compile work: each term's id, line and file line rendered for the caller with their tokens, the first-token index as data (`first`), the paths of the refs the caller reads (`paths`), and `prompt_tokens`. Its keys, lines and paths are bounded at 256, 128 and 128 KiB, what one hook parses per event; past a bound the later terms go without keys, lines or paths, and `complete`, `lines_complete` or `paths_complete` says so. A manifest is rendered once per compiled vocabulary and set of readable repositories, and kept within 16 MiB.

## Isolation

Every statement of the registry reads and writes one `(org, namespace)`; the refs table is keyed by org and code namespace, and every read of it by entry or namespace names both the org and the namespace. A ref names a repository of the same org. A reader sees the refs of the repositories it can read (`readable_repo_ids`, one `readable_repository` per distinct repository, failing closed); the others are counted and never named, and their states are never served: a stale one only sets `stale_hidden`. `unresolved` is served to an admin of the namespace alone, the role that can act on it; the list asks for the role only when such a row exists, and everyone else reads `current`. The worklist's `stale_term` entries name the term alone, never a repository, path or symbol. A writer cannot read, so cannot remove, a ref into a repository it does not read: the register appends those to what it stores, and a confirm of a stale ref in such a repository is refused. A refusal never names or counts a repository the caller cannot read, and an unreadable repository answers with the words of an unknown one ([security](security.md#team-vocabulary-code-refs)). The follow and reconcile passes resolve a stored ref with no caller (`resolve_stored`), through `stored_repository`, which checks the repository is configured: they write a row for a ref an admin stored after the grant check, and return it to no one. Delivery renders refs per reader: the cache holds every ref, and each pack, try and manifest lists only those in repositories the caller reads, with a manifest kept per set of readable repositories.

## Identity and provenance

An entry is namespace configuration, written by an admin: the row carries `org`, `namespace` and the writer (`created_by`), as the relation registry's rows do, and no agent, user or session. The census classifies the table as holding no memory content: a usage note and a code ref are an admin's declaration, not something a memory write or an agent said.

A row of `loom.ontology_code_refs` carries the identity tuple of the declaration it follows: `org`, the vocabulary's `namespace`, `agent`, `user_id` and `session_id` as `-` (an admin's declaration has none), and `actor`, the subject whose register declared the ref (the reconcile pass writes its own actor for a row it adds). `source_class` does not apply: it classifies memory content, and this table, like `loom.namespace_ontology` and `loom.document_anchors`, holds none. It copies code text from the index (declaration heads and member lines), which is why the erasure of the repository's code namespace deletes it.

## Audit

The register's audit subject holds before and after of the entry without free text: the description and the usage notes as their sha256 and length, the code refs as their count and a sha256 over the sorted id forms the writer reads and the count of the others, and `transitive`. A write never changes the refs its writer cannot read, so an equal digest means the refs were kept, and nothing of a repository the writer cannot read can be guessed from it.

## Rolling upgrade

A build before the migration rewrites a row without the four columns, which resets them. So the register stores a vocabulary field only once `machines.fleet_at` says every live replica runs `VOCABULARY_MIGRATION`; before then it answers 503 `rollout_incomplete`, and no row holds a vocabulary value while that build serves. An older build names the three fields and the list's `names` in `ignored_args`, and the SDKs raise `NotAppliedError` (`APPLIED_FIELDS`). The full rule is [entry 582](rolling-upgrades.md#the-rules). Delivery stores nothing; what an older replica answers while N serves is [entry 590](rolling-upgrades.md#the-rules).

A build before the refs table writes no ref row: its register changes an entry's refs or status and leaves the rows as they were. So a register stores `code_refs` only once every live replica runs `CODE_REFS_MIGRATION` (316, `code_refs.require_code_refs_writable`). A register an older replica serves after that is repaired by the next reconcile pass, within the hour; until then every reader keeps only the rows of an accepted entry that still stores the ref, so an orphan row is never shown. An older replica runs neither worker and has no `ontology_code_refs.purge` step, so a retirement whose saga it runs leaves the rows, which the reconcile pass deletes. The full rule is [entry 588](rolling-upgrades.md#the-rules).

## Source entry points

- `server/identity/domain/vocabulary.py`: the bounds, `VOCABULARY_MIGRATION`, `kept`.
- `server/identity/domain/vocabulary_fold.py`: `fold_tokens`, `key_text`, `COMMON_WORDS`.
- `server/identity/domain/code_refs.py`: `parse_ref`, the stored and display forms.
- `server/identity/app/code_refs.py`: `resolve_refs`, `readable_repo_ids`, the refusal texts.
- `server/identity/app/namespace_ontology.py`: the register, the list, `load_transitive`, the audit subject.
- `server/identity/store/ontology_refs.py`: the refs table's statements and rows.
- `server/identity/domain/ontology_refs.py`: `material_change`, `shown_state`, `worst`, `direct_members`.
- `server/identity/app/ontology_refs.py`: `writer_leases`, `reconcile_entry`, owed items, the reconcile pass.
- `server/identity/app/ontology_refs_follow.py`: the follow subject, `settle_owed`.
- `server/identity/app/ontology_refs_pass.py`: the follow leg and its slices.
- `server/identity/app/namespace_ontology_confirm.py`: `namespace.confirm_ontology`.
- `server/identity/app/ontology_worklist.py`: the `stale_term` lister.
- `server/code/domain/symbol_prints.py`: the prints of a language without a grammar.
- `server/identity/domain/vocabulary_compile.py`, `vocabulary_match.py`, `vocabulary_render.py`: the compile, the matcher, the text.
- `server/identity/app/vocabulary.py`: the cache, `plan`, `manifest_for`.
- `server/identity/app/namespace_ontology_try.py`: `namespace.try_ontology`.
- `server/memory/app/context_pack.py`: `_start_vocabulary`, `_put_vocabulary`, `_give_back_shadowed`.
- `server/code/app/memory_links.py`: `indexed_file_definitions`, `names_in_file`.
- `sdk/python/loom/cli_ontology.py`: `loom ontology`.

## Invariants

- Every name check compares `key_text`; the fixture pins it.
- A write never drops a stored ref its writer cannot read.
- A reader is never told the name of a repository it cannot read, nor whether it exists.
- No row holds a vocabulary value while a replica of an earlier build serves.
- Every write to `loom.ontology_code_refs` is made under its repository's refs lease, on rows read under it.
- A reader is told a ref's state only for a repository it can read; `unresolved` only as an admin.
- Only a persisted retirement or an erasure deletes ref rows; a repository missing from the configuration keeps them.
- A namespace with no delivered term gets the same pack, byte for byte, whether its presence read answers or fails.
- A failed read of the vocabulary is never answered as no vocabulary.
