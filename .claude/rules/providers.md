---
paths:
  - "server/llm/**"
  - "server/embedding/**"
  - "server/settings/catalog.py"
---

# LLM and embedder providers

- Test and catalog defaults are fake providers (no network, no key); `.env.example`, `deploy/standalone/env.example` and Lite embed with `local`. A change to a default model or embedder needs `make bench-quick` evidence first, and a run only on request (`loom-bench`).
- The embedder never falls back to the fake: `openai` or `gemini` without its key raises `EmbedderKeyMissing` (answered `PROVIDER_REFUSED`), and the server and workers refuse to start without it, or with a `local` model and no `fastembed`. Before `register_process` enrolls the server as a provider participant, `require_embedder_before_enrolling` in `server/boot.py` refuses where neither the environment's embedder nor a committed saved configuration's can embed and it could read the configurations, unless the gateway check refuses that configuration (the process then starts with model work held), as a boot refused once enrolled leaves a participant row the next model change waits on; the server and workers check the served one (`require_embedder`) once the saved configuration loads, the only refusal after a failed read or for a configuration committed after it. Only provider `fake` builds `FakeNGramEmbedder`; `compatible` needs no key.
- Every setting that names a model lives in the `Models` section of `server/settings/catalog.py`, one per job.
- Switching the embedder changes the vector space: vectors are rebuilt (Settings → Models & keys, or `loom reembed` at the same width), never mixed.
- `LOOM_LLM_PROVIDER` is resolved once when `Settings` loads, from the model name or the key present when unset; an explicit value is never overridden, and a missing key falls back to the fake client with a `loom doctor` warning ([LLM architecture](../../docs/architecture/llm-architecture.md)).
