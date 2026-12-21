---
paths:
  - "server/llm/**"
  - "server/embedding/**"
  - "server/settings/catalog.py"
---

# LLM and embedder providers

- Test and catalog defaults are fake providers (no network, no key); `.env.example`, `deploy/standalone/env.example` and Lite embed with `local`. A change to a default model or embedder needs `make bench-quick` evidence first, and a run only on request (`loom-bench`).
- The embedder never falls back to the fake: a missing key raises `EmbedderKeyMissing`, and the boot refuses an embedder that cannot embed. A server boot refused after `register_process` leaves its participant row (`participant_lifespan` certifies no failed boot), which the next model change waits on, so a server's boot-time refusal belongs in `require_embedder_before_enrolling` in `server/boot.py` ([selection](../../docs/architecture/llm-architecture.md#selection)). Only provider `fake` builds `FakeNGramEmbedder`; `compatible` needs no key.
- Every setting that names a model lives in the `Models` section of `server/settings/catalog.py`, one per job.
- Switching the embedder changes the vector space: vectors are rebuilt (Settings → Models & keys, or `loom reembed` at the same width), never mixed.
- `LOOM_LLM_PROVIDER` is resolved once when `Settings` loads, from the model name or the key present when unset; an explicit value is never overridden, and a missing key falls back to the fake client with a `loom doctor` warning ([LLM architecture](../../docs/architecture/llm-architecture.md)).
