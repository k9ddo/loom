---
paths:
  - "server/llm/**"
  - "server/embedding/**"
  - "server/settings/catalog.py"
---

# LLM and embedder providers

- Test and catalog defaults are fake providers (no network, no key); `.env.example`, `deploy/standalone/env.example` and Lite embed with `local`. A change to a default model or embedder needs `make bench-quick` evidence first, and a run only on request (`loom-bench`).
- The embedder never falls back to the fake: `openai` or `gemini` without its key raises `EmbedderKeyMissing` (answered `PROVIDER_REFUSED`), and the server and workers refuse to start without it, or with a `local` model and no `fastembed`. The server checks the environment's embedder (`require_environment_embedder` in `server/boot.py`) before `register_process` enrolls it as a provider participant, as a boot refused once enrolled leaves a participant row the next model change waits on; the server and workers check the served one (`require_embedder`) once the saved configuration loads. Only provider `fake` builds `FakeNGramEmbedder`; `compatible` needs no key.
- Every setting that names a model lives in the `Models` section of `server/settings/catalog.py`, one per job.
- Switching the embedder changes the vector space: vectors are rebuilt (Settings → Models & keys, or `loom reembed` at the same width), never mixed.
- `LOOM_LLM_PROVIDER` is resolved once when `Settings` loads, from the model name or the key present when unset; an explicit value is never overridden, and a missing key falls back to the fake client with a `loom doctor` warning ([LLM architecture](../../docs/architecture/llm-architecture.md)).
