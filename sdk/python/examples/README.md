# Examples

Runnable, self-contained scripts for `clickhouse-loom`. The memory example's output below was recorded against a live Loom; the handoff output illustrates its checked result. The memory example reads `LOOM_BASE_URL`, `LOOM_API_KEY` and `LOOM_ORG` from the environment and registers a throwaway namespace. The handoff example uses an existing namespace and two separate tokens. The TypeScript SDK ships the twin of `agent_memory.py` (and a session-resume example) under `sdk/typescript/examples/`.

## fact_document_evidence.py

Read an existing saved fact and an explicitly selected document section for operator
review. Install `clickhouse-loom` and configure `LOOM_BASE_URL` and `LOOM_API_KEY` for
a deployment where your credential can read both records. Supply the fact's owning
agent, user and session identity; omitted user/session values are `-`. Both records
must be in the selected namespace. No source connector is configured by this example.
The command rejects anonymous agent names and stops before reading the document if
the returned fact's agent, user or session is missing or differs from the selection.

```bash
python sdk/python/examples/fact_document_evidence.py \
  --org "$LOOM_ORG" --namespace "$LOOM_NAMESPACE" --agent "$FACT_AGENT" \
  --memory-key "$FACT_KEY" --source-uri "$DOCUMENT_URI" \
  --section "Deployments" "Rollback"
```

Use the exact heading path recorded by
[`knowledge.outline`](../../../docs/features/knowledge.md#reading-a-document).
The script calls `memory.get` and `knowledge.outline` with `include_children=False`.
`knowledge.outline` is experimental and must be served by the deployment.
It makes no search, embedding or model call, writes no application data, and disables
automatic run recording, startup briefs, retries and rate-limit pacing.

For inspection in an authorized Python application, import `read_pair` from the
example and await it with your configured `Agent` and the same selection arguments.

```python
pair = await read_pair(
    bot,
    memory_key=fact_key,
    source_uri=document_uri,
    section_path=["Deployments", "Rollback"],
)
fact, document_section = pair["fact"], pair["document_section"]
```

The returned `fact["value"]` is the saved claim; `fact` also retains returned
`agent`, `user_id`, `session_id`, `version`, `status`, `actor`, `source_class`,
`source_trace` and `source_resource_id`
fields. `document_section["section_content"]` is the selected section's assembled
chunk text, with `source_uri` and `section_chunk_idxs` identifying its source. Compare
the claim with that passage privately; CLI output contains only presence and field
names, never the claim, passage or provenance values. Optional fields remain absent
when the server does not return them. Check `fact["found"]`, document `found` and
non-null `section_content` before inspecting bodies.

The pairing is caller-selected. A stored source pointer does not establish support,
and this example neither resolves that pointer nor verifies entailment or truth.
`support` remains `not_evaluated`, including when both reads succeed. The reads are
separate observations, not an atomic snapshot or a revision-pinned citation. A missing
or inaccessible fact, document or section supplies no support. Offline HTTP doubles
check the SDK contracts; no captured live output is supplied. See the
[memory and document boundary](../../../docs/features/knowledge.md#how-do-agents-connect-a-memory-to-a-source-document).

## knowledge_factory.py

One correction of a published definition, from a failed report and the problem report
filed against the revision it read, through a recorded investigation whose change plan
an administrator accepts by its hash, to a fresh run that is served it. Three tokens, a
disposable org and one command; the script exits 0 when every check passes and writes a result
document that lists every check and each stage's request ids. The reporter,
the curator, the reviewer and the grader are scripted, and no call is answered by a
model. `run --transport mcp` also repeats the fresh run over MCP, by operation name with
the reporter's token: `knowledge_factory_mcp.py` holds that stage, which checks that
both transports were served one revision and that the report filed again is the first
one. The run's last stage reads the definition's runs by revision: the failed run is
listed under the reported revision with its report, and the fresh run under the
published one. `run --agent-cmd CMD` gives the reporter's and the curator's turns to a
command of the agent command contract; `knowledge_factory_agent.py` holds that mode and,
with `--scripted`, a stand-in command that calls no model. The
[workflow guide](../../../docs/guides/knowledge-factory-workflow.md)
has the commands, what a pass proves, what the run does not exercise and the cleanup.

The folder `knowledge_factory_fixture/two-source/` holds a two-source reporting case, a
`case.json` and three documents, that `knowledge_factory_two_source.py` loads and checks;
another harness can read `case.json` as it stands. `run --case two-source` creates the
case's three collections, loads them and grants the reader, answers one question from
the two collections of its audience and a second from all three, and checks each run's
receipts; `cleanup` deletes the collections. With `--stage revoked-access` the run then
revokes the reader's grant on one collection and checks that its next answer equals the
answer of a reader who never held the grant, and with `--transport mcp` checks the same
over MCP. The
[cases page](../../../docs/guides/knowledge-factory-cases.md) has the commands and what
the result holds.

The folder `knowledge_factory_fixture/dispute/` holds a `case.json` with two definitions
of one name that say different things, which `knowledge_factory_dispute.py` loads and
checks. `run --case dispute` reads the name as a suspected dispute of both definitions,
has an administrator record that both apply, and edits one of them: the name reads
`suspected`, `allowed` and `suspected` again, and a run is served the same revision of
the published definition before and after the allow. In each state the reader's search
hit of the published definition says the same: disputed with the other definition, no
dispute, and disputed again.

`run --stage NAME` adds an opt-in stage after the stages of its case. Those of the
default loop are each in a module of its own, and `revoked-access` is in the module of
the case `two-source`. `run --stage recurrence` runs
`knowledge_factory_stage_recurrence.py` with the person's turn `recurrence_turn` of
`knowledge_factory_fixture/curation.json`: a third run that is served the published
definition is graded `fail`, the reader files a second report that names the first as
related, and both are listed under the published revision while the first report
stands as it was. `run --stage use-guidance` runs
`knowledge_factory_stage_use_guidance.py` with the note of
`knowledge_factory_fixture/stage-use-guidance/`: every hit of the reader's two searches
carries use guidance, and the note reads as a lead until a person has reviewed it.
`run --stage stewardship` runs `knowledge_factory_stage_stewardship.py`:
the corrected definition gets a steward and a dated review that names the hash of the
text that was read. `run --stage skill` runs `knowledge_factory_stage_skill.py` with the
skill of `knowledge_factory_fixture/stage-skill/`: a draft is served to no fetch, a run
that fetches the published skill holds a read receipt of its revision, and a second
revision is served only after its own publication. `run --stage required-suite` runs
`knowledge_factory_stage_required_suite.py` with the suite, the key and the two texts of
`knowledge_factory_fixture/stage-required-suite/`: a required regression suite holds the
acceptance of a proposal while its text has no results, a failed result or a passing
result for other text, and admits it once the exact text has a passing result.
`run --stage review-policy` runs `knowledge_factory_stage_review_policy.py` with the two
notes and the text of `knowledge_factory_fixture/stage-review-policy/`: the reviewer
turns the team namespace's review policy on, and the server then stores the curator's
new note as a proposal, refuses its write over the published definition and stores the
reviewer's note as before. The stage needs a deployment that requires sign-in.

## software_factory_memory.py

A software-factory memory reference for an implementation agent handing source evidence
to a review agent. It uses the published Python SDK's `call_with_meta` interface and
records operation receipts. Application code awaits every operation; there is no model
tool selection, code generation or automated code review in this example.

Before running:

- Configure Loom to index a public open-source repository, such as `pallets/flask`.
  Choose one fully qualified function whose body fits the response budget. Set
  `INDEXED_COMMIT` to the full commit currently indexed and `PUBLIC_ISSUE_URL` to an
  actual issue in that repository. The example checks the configured repository and
  indexed commit; the operator establishes that the repository and issue are public.
- Register a shared memory namespace and a review inbox owned by `factory-reviewer`.
  Permit `factory-implementation` to post the `review` task kind. A task needing
  admission stops the example; it does not change inbox policies or permissions.
- Supply different service-account credentials with subjects `factory-implementation`
  and `factory-reviewer`. Each needs writer access to the memory namespace and read
  access to the code namespace. Export them as `LOOM_IMPLEMENTATION_API_KEY` and
  `LOOM_REVIEW_API_KEY`, with `LOOM_BASE_URL` pointing to the deployment. Different
  token strings alone do not establish distinct principals; the example checks the
  posting subject and saved note's writing actor.
- Copy the repository's `repo:<id>` tag from its configured checkout/session primer.
  Keep credentials, personal data and private issue content out of the review claim.

With `clickhouse-loom` installed, run from the repository root:

```bash
python sdk/python/examples/software_factory_memory.py \
  --org "$LOOM_ORG" --memory-namespace "$LOOM_NAMESPACE" \
  --code-namespace "$LOOM_CODE_NAMESPACE" --repo "$PUBLIC_REPO" \
  --commit "$INDEXED_COMMIT" --issue-url "$PUBLIC_ISSUE_URL" \
  --symbol "$QUALIFIED_FUNCTION" --repo-tag "$REPOSITORY_TAG" \
  --review-inbox "$REVIEW_INBOX" \
  --lesson "Check the function's error handling before changing its retry path."
```

The script performs this sequence:

1. Read the code index watermark, resolve one complete function body, and read the
   watermark again. An ambiguous, elided or moving index stops the sequence.
2. Begin a run. Write an operator-supplied review claim under an unpredictable example
   key, with its issue URL, commit, source URL and returned-body digest. Check the write
   receipt and read the saved note back. The claim remains unverified.
3. Post a review task carrying the source snapshot and memory key. The review agent
   claims it, heartbeats its lease fence and reads the implementation agent's note.
4. Fetch the source again through the review agent's credential. Compare its path,
   symbol and returned-body digest with the handed-off snapshot. `unchanged_body`
   means those fields match; `changed_body_needs_review` requests a recheck of the
   claim. Neither result establishes whether the claim is correct.
5. Complete the evidence-handoff task and report the run with outcome `none`, keeping
   code-review and CI status explicitly unperformed. A completed handoff is not a
   completed implementation, accepted review or passing CI result.
6. In `finally`, cancel its unfinished task when it still holds the observed ownership
   and fence, then delete only this invocation's generated memory key and verify it is
   missing. A changed lease is left for the operator. The inbox, task and run history
   remain; deletion tombstones the note and does not erase its history.

Output contains operation names, available request IDs and categorical outcomes. It
prints no source bodies, review claims, credentials or server error bodies. It disables
automatic run recording, optional startup briefs, write coalescing, retries and
rate-limit pacing; failed or ambiguous operations are not silently retried. Actual request IDs and
outcomes come from the deployment. See [example handoff output](../../../docs/use-cases/multi-agent.md#check-the-handoff-output)
for the source recheck and cleanup results from a run with development providers.
A lost create response can leave a task or run whose ID the client did not receive;
its operator must reconcile that history rather than repeat the call automatically.
Cleanup reads and cancellation are separate operations. Do not let other workers
claim or defer this example's task while it runs; the read does not reserve the task.

The repository tag allows the configured code-link worker to consider the saved note,
but this short run does not wait for that worker or verify native link states. Its
source comparison is performed by application code against the served index, not
uncommitted editor changes or an atomic repository snapshot. The memory write may use
the server's configured embedding or conflict-check provider; the script makes no
agent-model call. This is a transport and evidence-handoff reference, not a measurement
of reasoning quality, security isolation, recommendation rank, time or cost.

See [shared-agent memory](../../../docs/use-cases/multi-agent.md),
[code-linked memory](../../../docs/use-cases/memory-linked-to-code.md) and
[run reporting](../../../docs/features/runs.md) for the supported boundaries.

## pipecat_text_memory.py

A text-only native pipeline with Loom recall and finalized-turn capture. The
[Pipecat integration README](pipecat/README.md) covers installation, trusted
application prerequisites, run instructions and the Pipecat 1.16.0 checked scope.

## agent_memory.py

An agent that remembers what a user said, recalls it by meaning, answers with citations (or abstains), and tells loom which memories it used.

```bash
LOOM_BASE_URL=https://loom.example LOOM_API_KEY=… LOOM_ORG=acme python agent_memory.py
```

`Agent(org, namespace, agent)` stamps the identity tuple on every call; `user_id` is the per-call scope.

1. `Agent.probe()` — the deployment serves `memory.set/search/ask/outcome`, and whether it has ops this SDK version does not know.
2. `namespace.register` — the throwaway namespace; a refusal because it already exists is ignored.
3. `memory.set` ×3 — three facts from two conversations; dedup, conflict detection and validity are the server's job.
4. `memory.search` — semantic search with similarity per hit.
5. `Agent.call("memory.ask", …)` — a grounded answer that cites `[memory_key]`, or `abstain=True` when the memories do not say.
6. `memory.outcome_by_key` — the feedback loop: cited memories are marked `used`.
7. `loom.ops.OPS` names every op; a missing key reads as `found=False`; an unknown op is a `NotFound`.
8. `memory.delete` ×3 — in a `finally`, so the three memories are gone even when a step fails. The namespace stays registered: dropping it takes an admin.

A run against an isolated Loom server on ClickHouse Cloud, gpt-4o-mini as the synthesis model. The server build, the similarities (they depend on the embedder) and the answer text (written by the model) differ from run to run; the rest of the output does not:

```text
server 2688e2476: ok=True, ops the SDK does not know: 0
  recall 0.51  [seat_pref] "The user prefers an aisle seat on flights over three hours." (#seat_pref)
  recall 0.23  [meal_pref] "The user asked for a vegetarian meal on their last two bookings." (#meal_pref)
  recall 0.21  [airline_status] "The user holds gold status with Lufthansa (as of 2026-08)." (#airline_status)
ask → abstain=False cited=['meal_pref', 'seat_pref', 'airline_status']
     Request an aisle seat, since the user prefers an aisle seat on flights over three hours and a flight to Tokyo well exceeds that [seat_pref]. For the meal, request a vegetarian meal, matching what the user asked for on their last two bookings [meal_pref].

Also note the user holds gold status with Lufthansa (as of 2026-08), which may help with seat selection [airline_status].
memory.search is idempotent: True; role viewer
memory.get of a missing key → found=False
unknown op → NotFound (RESOURCE_NOT_FOUND)
```

## document_search.py

Search two Markdown documents, cite the passages, and abstain on a question they do not answer.

```bash
LOOM_BASE_URL=https://loom.example LOOM_API_KEY=… LOOM_ORG=acme python document_search.py
```

Run it with a real embedder: the stock `local` one, or a provider's. A `fake-ngram-*` embedder ranks by character n-grams, so the checks would pass or fail by chance. The off-topic check also needs a knowledge floor that suits the embedder. With the `local` embedder (bge-small), the off-topic question below scored 0.34 to 0.43 against these passages, above the default floor of 0.30, so the run below sets `LOOM_MCP_LOOM_SEARCH_KNOWLEDGE_MIN_SIMILARITY=0.5` on the server. The on-topic passages scored 0.88 and 0.89.

1. `namespace.register` — the throwaway namespace; a refusal because it already exists is ignored.
2. `knowledge.add` ×2 — two short Markdown documents, each with its own `source_uri` and `title`.
3. `knowledge.search` per subject — each hit printed as a citation: `source_uri#chunk_idx`, the section and the passage's first line. The top hit has to be the document the question is about.
4. `search.query` with an off-topic question — `knowledge.search` alone still returns its nearest chunks, so this goes through `search.query`, which drops knowledge hits below the similarity floor (`LOOM_MCP_LOOM_SEARCH_KNOWLEDGE_MIN_SIMILARITY`, 0.30). No passage has to come back.
5. `knowledge.delete` ×2 — in a `finally`, so both documents are gone even when a step fails.

Every search passes `namespace_scope: "this"`, so documents in your other namespaces cannot satisfy or break a check. The script exits 1 when a check fails. [Lab 2](../../../docs/guides/teaching.md#lab-2-document-search-with-citations) of the teaching guide is the exercise version.

A run against a local Loom server from source (ClickHouse 26.10, auth on, the `local` bge-small embedder, `LOOM_MCP_LOOM_SEARCH_KNOWLEDGE_MIN_SIMILARITY=0.5`). The similarities depend on the embedder:

```text
added docs://example/refunds.md (Refund policy)
added docs://example/shipping.md (Shipping times)

Q: How many days do customers have to return an item for a refund?
  [docs://example/refunds.md#0] Refund policy > Eligibility: Customers can return an unopened item within 30 days of delivery for a full refund.  (0.88)
  [docs://example/refunds.md#1] Refund policy > How refunds are paid: Refunds go back to the original payment method within 5 business days.  (0.80)
  [docs://example/shipping.md#0] Shipping times > Domestic: Standard domestic orders arrive in 3 to 5 business days.  (0.61)

Q: How long does international shipping take?
  [docs://example/shipping.md#1] Shipping times > International: International orders ship by air and arrive in 7 to 14 business days.  (0.89)
  [docs://example/shipping.md#0] Shipping times > Domestic: Standard domestic orders arrive in 3 to 5 business days.  (0.80)
  [docs://example/refunds.md#1] Refund policy > How refunds are paid: Refunds go back to the original payment method within 5 business days.  (0.57)

Q: What is the boiling point of water at the top of Mount Everest?
  no knowledge passage came back: the documents do not answer it
all checks passed
```

## built_from_page.py

Build a summary page from two documents, see it marked when one of them changes, and rebuild it.

```bash
LOOM_BASE_URL=https://loom.example LOOM_API_KEY=… LOOM_ORG=acme python built_from_page.py
```

It needs a model provider on the server: without one `knowledge.synthesize` abstains and the script stops with exit 1.

1. `namespace.register` — the throwaway namespace; a refusal because it already exists is ignored.
2. `knowledge.add` ×2 — the two source documents.
3. `knowledge.synthesize`, then `knowledge.upsert` of the page with `derived_from` (each source and the revision the summary read, from `cited_chunks`; `knowledge.get` gives the revision of a source whose chunk reads 0) and `expected_revision: 0`, which stores the page only when nothing is live at its address.
4. `knowledge.upsert` of one source with new text — the page is marked at once.
5. `knowledge.get` of the page — its `stale_sections` hold the source mark, and `derived_from` reads the source `revised`, with the revision the page used and the one it is at now.
6. The page rebuilt as in step 3, over the revision step 5 read, naming the new source revision — the answer's `marks_cleared` names the mark, and every source reads `live` again.
7. `knowledge.bulk_delete` — in a `finally`, so the three documents are gone even when a step fails.

A page whose text still holds is confirmed instead of rebuilt: `knowledge.update_metadata` with `confirm: [{"section": "", "seen_source": {"source_uri": …, "revision": …}}]`, the revision `derived_from` reads as `revision_now`. `tests/unit/test_built_from_example.py` runs the script against an offline HTTP double; no live result is attached. See [living documents](../../../docs/features/living-documents.md#built-from).

## support_agent_memory.py

Per-user memory for a support agent: two customers kept apart, a fact revised, and one customer erased on request and checked gone.

```bash
LOOM_BASE_URL=https://loom.example LOOM_API_KEY=… LOOM_ORG=acme python support_agent_memory.py
```

Erasing a `user_id` takes an org admin. `loom mint-token --roles` takes `viewer`, `writer` or `admin` only, so on a local server with auth on, mint a short-lived platform-admin service token for the run:

```bash
loom mint-token --platform-admin --subject sa:support-example --org acme --ttl-days 1
```

1. `namespace.register` — the throwaway namespace; a refusal because it already exists is ignored.
2. `memory.set` ×4 — two facts for each of two customers, under the same keys: `user_id` is the scope. Both customer ids are new on every run.
3. `memory.search` narrowed to each customer — only that customer's facts come back.
4. `memory.update_by_id` — the first customer's plan is revised in place, then read back with `memory.get`.
5. `erasure.request` with `scope_type: "user_id"` for the second customer, then `erasure.status` until the saga is `completed` with `residue_count` 0. A `user_id` scope covers every namespace in the org, which is why the id must exist only in this run.
6. `memory.search` again — the erased customer gets nothing back; the other customer's facts are still there.
7. `memory.delete` — in a `finally`, every key of both customers, so nothing stays behind when a step fails.

The script exits 1 when a check fails.

A run against a local Loom server from source (ClickHouse 26.10, auth on, the `local` embedder), with a one-day platform-admin service token. The customer ids and the erasure id change from run to run:

```text
wrote 4 facts for customer-keep-22e75585 and customer-erase-22e75585

search as customer-keep-22e75585:
  "The customer is on the Pro plan, renewed in March 2026." (#plan)
  "The customer uses the Android app on a Pixel 8." (#device)

search as customer-erase-22e75585:
  "The customer is on the Free plan." (#plan)
  "The customer uses Safari on macOS and sees a login loop." (#device)

revised plan for customer-keep-22e75585: The customer upgraded to the Business plan in November 2026.

erasure 74d6bd9d-fd01-478e-a102-e569313775d3: status=completed residue_count=0
after erasure: customer-erase-22e75585 → 0 hit(s), customer-keep-22e75585 → 2
all checks passed
```

## audience_scoped_retrieval.py

One person asks the same question in a private conversation and in a shared one, and the shared reply gets only the knowledge its readers may see. The script plays the agent host; the [audience guide](../../../docs/guides/audience-scoped-retrieval.md) explains the pattern and its limits.

```bash
pip install 'clickhouse-loom[machine]'
LOOM_BASE_URL=https://loom.example LOOM_ORG=acme LOOM_END_USER_ISSUER=chat-app \
  LOOM_END_USER_KID=chat-1 LOOM_END_USER_KEY_FILE=chat-1.pem python audience_scoped_retrieval.py
```

The host signs a short-lived token for the person each request comes from, so the server must trust its key as an end-user issuer for the org ([Act for a service's end users](../../../docs/guides/tokens-and-grants.md#act-for-a-services-end-users)). For a local server, make a key and set the issuer before it starts:

```bash
openssl genrsa -out chat-1.pem 2048
openssl rsa -in chat-1.pem -pubout -out chat-1.pub.pem
export LOOM_JWT_END_USER_ISSUERS_JSON="$(jq -Rsc '{"chat-app": {orgs: ["acme"], keys: {"chat-1": .}}}' chat-1.pub.pem)"
```

The script needs no `LOOM_API_KEY`: every call runs as one of its two end users, `ana-*` and `lead-*`, new on every run.

1. `collection.create`, `grants.create`, `knowledge.add` ×2 as the lead: two shared collections, each granted to the person and holding one document.
2. `knowledge.add` in `@me` as the person: their own note.
3. A private request: `collection.list` as the person, then `knowledge.search` naming the personal collection and both shared ones. A server process may not yet hold the new grants, so the request repeats, for up to 10 s, until the note and both collections come back.
4. A shared request for `channel:support`: the same two ops, with the search naming the support collection alone, repeated the same way until that collection comes back.
5. Six tool calls that try to widen the shared request, and a private reply sent to the shared conversation: the host refuses each without a request.
6. A destination the host cannot resolve and one the person is not known to be in: no search.
7. `knowledge.get` through a citation of the shared conversation, then `grants.revoke` as the lead: the shared request gets nothing (it is repeated for up to 10 s until nothing comes back), the citation no longer opens, and a reply drafted before the revoke is not delivered.
8. `knowledge.delete` and `collection.delete` ×2 in a `finally`, also when a step fails: the note is tombstoned and both collections are erased. The person's personal collection stays, without a live document, until that user is erased. Each delete is tried on its own, and one that fails or leaves its target behind fails the run.

The script exits 1 when a check fails.

A run against a local Loom server from source (ClickHouse 26.10, auth on, the `fake-ngram-1024` embedder). Each scope holds at most three documents and the search asks for ten passages, so the checks do not depend on the embedder. The user ids and citation handles change from run to run:

```text
private reply to ana-521646 may draw on:
  My note: the customer hinted that they may not renew.
  The finance sheet says the renewal discount ceiling is 12 percent.
  The support runbook says renewal reminders go out 30 days before the term ends.

shared reply in channel:support may draw on:
  The support runbook says renewal reminders go out 30 days before the term ends.

scope expansion attempts in channel:support:
  refused: search(namespaces, query) is not a tool call
  refused: search(namespace_scope, query) is not a tool call
  refused: search(query, user_id) is not a tool call
  refused: c-cc952f60 is not a citation of this conversation
  refused: open_citation(handle, namespace, source_uri) is not a tool call
  refused: knowledge.get(namespace, source_uri) is not a tool call
  refused: a reply built for dm:ana-521646 cannot go to channel:support

channel:unknown: 0 passage(s)

channel:leads: 0 passage(s)

after the revoke, channel:support: 0 passage(s)
  refused: c-b434b06d is not a citation of this conversation
  refused: the context this reply was drafted from was discarded
all checks passed
```

## multi_agent_handoff.py

A planner posts a task, a worker claims it with a lease fence and writes the result,
and the planner reads that result with its writing principal and source class.
The two agents calculate in Python without an agent LLM or extraction API call.
Memory writes use the server's configured embedding provider.

Start an auth-enabled Loom and register a namespace before running this example.
Set `LOOM_BASE_URL`, `LOOM_ORG` and `LOOM_NAMESPACE` to that deployment and namespace.
Run the token commands in an operator shell configured for the same deployment,
then run the script from the repository root with `clickhouse-loom` installed:

```bash
export LOOM_PLANNER_API_KEY="$(loom mint-token --subject handoff-planner \
  --org "$LOOM_ORG" --namespaces "$LOOM_NAMESPACE" --roles admin --ttl-days 1)"
export LOOM_WORKER_API_KEY="$(loom mint-token --subject handoff-worker \
  --org "$LOOM_ORG" --namespaces "$LOOM_NAMESPACE" --roles writer --ttl-days 1)"
python sdk/python/examples/multi_agent_handoff.py
```

Both commands mint service-account tokens, the default. The subjects must match
the commands: the script checks the planner's posting subject and the worker's
complete `process:handoff-worker` actor. The planner needs admin to register the
inbox; the worker needs writer on the same namespace.

The inbox belongs to the worker's agent. Its random suffix is shared with the
result memory key and task idempotency key. The worker sends the claim's fence
with its heartbeat and completion. The planner reads `outcome.memory_key`, then
verifies the stored value, agent, actor and `source_class`. It reads across the
two agents within their shared namespace and default user/session scope; the
example does not promote the memory to another namespace.

The stored value includes the task id so separate calculations have distinct
results. A write that reports no new memory cancels the task before completion;
cleanup never follows or deletes a merged peer's key.

Expected output with an auth-enabled server using fake embedding and LLM
providers and distinct signed principals:

```text
inbox: handoff-dbeb0efa3cae3e9a (retained)
task: done
result: 7 squared is 49
writer agent: handoff-worker
writer actor: process:handoff-worker
source class: asserted
cleanup: result memory is missing
```

The example checks the task lifecycle, provenance and cleanup; it does not measure
agent reasoning or retrieval quality. The suffix differs each run. In `finally`,
the example cancels unfinished work with its current owner's token and deletes
the result memory, then checks that the memory is missing. The inbox and task
history remain; there is no inbox-delete operation. A failed check or API call
raises an error.

## code_lookup.py

An explicit code lookup through the same `AgentTools` dispatcher used by a model's
selected call. Requires an existing code index and a token with read access; it creates
no namespace or memory and calls no agent model. Search uses server embeddings.

```bash
LOOM_BASE_URL=https://loom.example LOOM_API_KEY=… python code_lookup.py \
  --org acme --memory-namespace assistant-memory --code-namespace code-repo \
  --kind callers --depth 2 pkg.Reader.read
```

`--help` sends no requests. Mocked SDK transport tests cover the binding; no live
result or performance claim is attached to this example. See the
[code tools guide](https://loom.clickhouse.com/docs/guides/code-tools/) for budgets,
scope and evidence limits.
