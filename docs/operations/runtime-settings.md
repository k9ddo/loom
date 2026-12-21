# Runtime settings

Every setting is an environment variable `LOOM_<FIELD>` read at startup, and can also go
in the YAML settings file ([configuration reference](../reference/configuration.md)). A
setting the reference marks **live** also takes a deployment-wide override while Loom
runs (among them retrieval and ranking, `memory_search_*`; answer synthesis,
`memory_ask_*`; extraction, context and knowledge tuning; and ClickHouse insert batching,
`ch_batched_insert*`). Every other setting is read once at startup and changes with a
restart. The similarity gates that calibration replaces
(`memory_search_min_similarity`, `memory_search_abstain_threshold`,
`memory_search_hyde_fallback_threshold`, `memory_search_query_rewrite_threshold`) are not
live: with `LOOM_ADAPTIVE_THRESHOLDS` on they apply only when there is no calibration.

## See what is in force

```bash
loom settings list --changed              # off its default, or overridden
loom settings list --prefix memory_ask_   # one area
loom settings list --json
```

Each line shows the value, where it came from and whether it is live:

```text
memory_ask_recency_weight = 0.35  (override, live)
ch_host = "clickhouse"  (env)
```

| Source          | Meaning                                                                                  |
| --------------- | ---------------------------------------------------------------------------------------- |
| `override`      | set with `loom settings set` or `/v1/admin/settings.set`                                 |
| `dashboard`     | the model configuration saved in Settings → Models & keys                                |
| `env`           | the process environment                                                                  |
| `env_file`      | the dotenv file (`LOOM_ENV_FILE`, default `.env`), also when copied into the environment |
| `settings_file` | the YAML settings file (`LOOM_SETTINGS_FILE`), also when `scripts/serve.sh` exports it   |
| `inferred`      | filled in at startup from other settings (the LLM provider, a local model's width)       |
| `default`       | the built-in default                                                                     |

A secret shows only its length.

## Override a live setting

```bash
loom settings set memory_ask_recency_weight 0.35
loom settings reset memory_ask_recency_weight
```

The value is written as its environment variable would be and validated the same way: a
value out of range, or a setting that is not live, is refused and nothing is stored. The
change is also judged with the settings in force under the rules that join settings at
startup, and refused with the startup message when it breaks one:
`assistant_provider=local` with no `assistant_model` is refused, so set the model first.
Another live setting those rules fill in from the change changes with it, stores nothing
and goes back when the override is reset: `assistant_provider=vertex` routes the
assistant's model (`gemini-3.1-flash-lite` runs as `vertex:gemini-3.1-flash-lite`), and the
listing shows that model's source as `inferred`. A provider set live away from a Vertex
provider the environment set keeps the routed model it started with, so set
`assistant_model` with it. A value with an `@` after a URL's `//`, before the next `/` or
whitespace, whichever comes later, is refused, `***@` included: it may end the URL's
userinfo, so `http://host/v1?user=a@b` counts too. A live value is stored and audited, so
a credential stays in the environment. A listing, the audit and a refusal show such a
URL's text after its `//` as `***`, at least up to the last such `@`, and keep its scheme
and `//` (`http://***@host/v1`), whichever source set it. The mask can run past the `@` a
refusal counts: `//a/b@c d@e/f` shows as `//***@e/f`, though the refusal counts only `b@`.
The check uses the values in force in the process that runs it: a `loom settings set` from
a CLI whose environment differs from the servers' is judged against the CLI's values, and
each server judges the stored overrides again when it adopts them. The override is one row
of `loom.runtime_overrides`, a Postgres table under the Postgres authority. The process that
stores it applies it at once; every other process, the workers included, applies it within
`LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS` (default 10). It outlives a restart and wins over
the environment and the settings file until it is reset; resetting puts back each process's
own value or the default. `reset` refuses a setting with no stored override, and one whose
started-with value does not hold with the settings in force (resetting `assistant_model`
while `assistant_provider=local` is overridden: reset the provider first; resetting
`outbound_hosts_implicit` while `outbound_hosts_mode=enforce` holds with an empty
`outbound_hosts_allowlist`: add an entry first). It removes the
override of a setting a later build no longer has. Each change writes a `setting.changed`
audit row with the value before and after.

`--expect <value>` (`expected` over HTTP) changes nothing unless that is the value in
force after a fresh read of the stored overrides, and answers `409 PRECONDITION_FAILED`
with the value it found: a change made since through another replica or the CLI is not
overwritten unseen. Two changes sent in the same instant can still both pass. A URL
masked in a listing (above) matches as `--expect` (the dashboard sends it). Of a live
setting, only a value the process started with (from the environment, the dotenv file or
the settings file) shows masked, since no override holds an `@` after a URL's `//`.

A change can answer `warnings`: what the stored value means for sources already there. A
warning never refuses or fails the change. A copy bound of assigned document sources
(`knowledge_source_worker_copy_withhold_seconds`,
`knowledge_source_worker_copy_max_age_seconds`) set below the time between a source's
turns names up to 20 such sources and counts the rest, and
`knowledge_source_sync_full_interval_seconds` set at or above a bound says so
([what each warning means](../architecture/document-sources.md#copies-of-a-connection-nobody-verified)).
`loom settings set` and `reset` print each warning after their own line, with the command
that takes the change back:

```text
✓ set: knowledge_source_worker_copy_withhold_seconds = 3600 (override)
! knowledge_source_worker_copy_withhold_seconds is now shorter than the time between turns of 1 source(s):
acme/fleet-scout/notes: turns 7200 s apart
Copies are withheld from the next request on.
Undo: loom settings reset knowledge_source_worker_copy_withhold_seconds
```

The undo is a `set` of the value before when that was an override, and a `reset`
otherwise. The dashboard shows the same warning under the setting's row with an **Undo**
button, and `POST /v1/admin/settings.set` answers it in `warnings` with `previous` and
`previous_source`.

## See and undo past changes

```bash
loom settings history memory_ask_recency_weight
loom settings history --limit 20      # every setting
```

Each line is one recorded change, newest first: when, who (`cli:<user>` or the token
subject) and the value before and after. A value before that was an override is the
deployment's: undo by setting it back with `loom settings set`. Any other was the value
on the process that made the change (its environment or a default), marked
`(undo: reset)`: undo with `loom settings reset`, which puts back each replica's own. A
change with no value before (the reset of a setting this build no longer has) has nothing
to undo.

An override is the deployment's default, so what a namespace or a request sets still wins
over it: a namespace's `retrieval_defaults` (`top_k`, `min_similarity`,
`reinforcement_weight` and the other search knobs `namespace.register` takes) and a
request's own fields.

The same operations over HTTP, with a platform admin token. With auth off, a change is
accepted only on a loopback address (`localhost`): a web page could otherwise reach it
through DNS rebinding.

```bash
curl -s "$LOOM_BASE_URL/v1/admin/settings.list" -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"changed": true}'
curl -s "$LOOM_BASE_URL/v1/admin/settings.set" -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"name": "memory_ask_recency_weight", "value": 0.35}'
curl -s "$LOOM_BASE_URL/v1/admin/settings.set" -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -d '{"name": "memory_ask_recency_weight", "clear": true}'
```

`POST /v1/admin/settings.history` takes `{"name": "...", "limit": 50}`. The Python SDK
has `agent.deployment.settings()`, `set_setting(name, value, expected=...)`,
`reset_setting(name, expected=...)` and `setting_history(name)`.

## Settings out-of-date checks depend on

Out-of-date checks compare a memory that calls a PR or issue unfinished with the item's
state in the PR-history mirror. Three settings decide whether they can run:

- `code_pr_history_enabled` (off by default): without the merged-PR history no memory is
  checked.
- `memory_code_links_enabled`: the link worker keeps the PRs and issues each memory names,
  so with it off no memory is checked.
- `code_gh_items_enabled`: without the issue and PR mirror only merged PRs are checked,
  not closed issues or PRs closed without merging.

`code.index_status` reports each repository's coverage as `event_coverage`, and
`/v1/health` and `loom doctor` list the `out_of_date_checks_<cause>` problems
([monitoring](monitoring.md)).

## During a rolling upgrade

A build that does not have a setting, does not read it live, or whose field refuses the
stored value, logs the stored override once and ignores it; the other processes keep
applying it. A process does the same with a stored override that does not hold beside the
others stored and its own started-with values under the startup rules (an override made
under another environment, such as a `builtin:cohere` rerank default where the inference
gateway is required), and keeps its started-with value; for a stored `outbound_hosts_mode`
that process's Health raises `egress_mode_ignored`
([a stored mode a process leaves out](../architecture/security.md#a-stored-mode-a-process-leaves-out)). When two overrides each hold alone
but not together, the one first in name order is kept on every process. When a process's
started-with values do not hold together even with no override, it cannot judge the stored
set: it applies every override its field takes, as a build without that check does, so the
startup rules, the inference gateway's included, are not enforced on the stored overrides
in that state; it logs that once, and refuses every new change until its settings hold
again. A build from before runtime settings existed ignores
the stored overrides without a word, so while one still serves, an override applies on the
newer replicas only. A value whose effect needs every live process on the release that
applies it is refused at save while an older one serves, with `409 PRECONDITION_FAILED`
and reason `fleet_not_ready`: `outbound_hosts_mode=enforce` and
`outbound_hosts_implicit=false` among them
([outbound hosts](../architecture/security.md#outbound-hosts)). The release `enforce`
waits for is the one that reads `outbound_hosts_implicit` while that setting is false in
the process that takes the save. A save or a reset of `outbound_hosts_mode`,
`outbound_hosts_allowlist` or `outbound_hosts_implicit` that leaves `enforce` with no
allowlist entry waits for that release too. Ranking settings change
what `memory.search` returns: measure a change with a benchmark before you keep it
([running a benchmark](../benchmarks/running.md)).
