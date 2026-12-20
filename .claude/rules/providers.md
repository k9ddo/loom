---
paths:
  - "server/llm/**"
  - "server/embedding/**"
  - "server/settings/catalog.py"
---

# LLM and embedder providers

- Dev and test defaults are fake providers (no network, no key). A change to a default model or embedder needs `make bench-quick` evidence first, and a run only on request (`loom-bench`).
- Every setting that names a model lives in the `Models` section of `server/settings/catalog.py`, one per job.
- Switching the embedder changes the vector space: vectors are rebuilt (Settings → Models & keys, or `loom reembed` at the same width), never mixed.
- `LOOM_LLM_PROVIDER` is resolved once when `Settings` loads, from the model name or the key present when unset; an explicit value is never overridden, and a missing key falls back to the fake client with a `loom doctor` warning. Explicit `none` builds no client: a new optional LLM leg of a read checks `server.core.llm_free.no_llm_call()` first (it also covers `LOOM_READS_LLM_FREE`), any other new LLM call site `settings.llm_disabled()` ([LLM architecture](../../docs/architecture/llm-architecture.md)).
