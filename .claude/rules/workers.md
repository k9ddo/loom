---
paths:
  - "server/workers/**"
  - "server/**/workers/**"
---

# Background workers

- A worker is a `_Worker(...)` row in `server/workers/registry.py`, imported lazily when enabled. The supervisor tags each pass's queries `worker.<name>`; a loop it does not run calls `set_query_tag(...)`.
- A worker with work in one mode declares it on its row (`runs_under`) instead of returning in the pass.
- A worker whose work needs a server-side LLM sets `needs_llm=True` on its row, so `LOOM_LLM_PROVIDER=none` holds its passes; `tests/unit/test_worker_llm_gate.py` lists those rows.
- A pass is bounded (rows, bytes, seconds), resumable from a cursor, and idempotent when re-run after a crash halfway.
- A pass that reaches ClickHouse retries a transient failure within its pass budget rather than waiting for the next interval.
- A worker whose written orgs come only from a log table (`LOG_TABLES` in `server/cli/cell_scan.py`) writes a log table too: its table joins `LOG_TABLES`, so the first attach never places an org a caller only typed.
- An intended change to the enabled set, order, cadence or deadline updates the snapshot: `LOOM_UPDATE_WORKER_SNAPSHOT=1 .venv/bin/python -m pytest tests/unit/test_worker_registry_snapshot.py`.
- Two copies can briefly overlap (a lease handover, an `on` process, two colours during a deploy): a pass is harmless when it runs twice at once — idempotent writes, leased claims, cursors in the store ([where it runs](../../docs/development/adding-a-worker.md)).
- Guide: [adding-a-worker](../../docs/development/adding-a-worker.md).
