"""Embedder protocol + selector.

`get_embedder()` returns the configured text embedder, cached per-process.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Protocol

from server.core.embedding_space import inferred_provider
from server.core.errors import ProviderRefusedError
from server.core.provider_keys import (
    KEY_NAMES,
    environment_provider_key,
    provider_key,
    saved_key_presence,
)
from server.core.token_counter import TokenCounter
from server.embedding.alias import PREFIX as ALIAS_PREFIX
from server.llm import customer, gateway
from server.settings import catalog, settings


class Embedder(TokenCounter, Protocol):
    """Contract for any embedding provider: its own token count and input limit
    (`TokenCounter`), and its vectors. `embed_many` refuses an input past the limit and
    never cuts one; a caller cuts what it may cut first (`documents.fit_inputs`)."""

    dim: int

    async def embed(self, text: str) -> list[float]:
        """Return a unit-norm query embedding for `text`; an empty or
        whitespace-only text may come back as an all-zeros vector (LocalEmbedder
        does), which has no norm to be unit."""
        ...

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        """Document vectors of raw text in input order, including a single document."""
        ...


_cached: Embedder | None = None


def provider_for(name: str, explicit: str | None = None) -> str:
    """Resolve the provider for the served model name `name`.

    `prefix:*` and `ctx*:*` labels resolve to "prefix" and "alias" whatever
    the setting says. Otherwise `LOOM_EMBEDDING_PROVIDER` wins if set, else
    the provider is inferred from the name (`_inferred_provider`). `explicit` stands in
    for the setting when a caller grades settings other than this process's.
    """
    label = _label_provider(name)
    if label:
        return label
    explicit = (settings.embedding_provider if explicit is None else explicit).strip().lower()
    if explicit:
        if explicit not in {"fake", "local", "openai", "gemini", "compatible", "bedrock"}:
            raise ValueError(
                f"unknown LOOM_EMBEDDING_PROVIDER={explicit!r}; "
                "expected one of: fake, local, openai, gemini, compatible, bedrock (or leave "
                "empty to infer from LOOM_EMBEDDING_MODEL)"
            )
        return explicit
    return _inferred_provider(name)


def _label_provider(name: str) -> str | None:
    if name.startswith("prefix:"):
        # A prefix twin of the served model; never a served
        # model itself, so the explicit provider does not apply to it
        return "prefix"
    if name.startswith(ALIAS_PREFIX) and ":" in name:
        # An alias label over the served model (rows whose
        # context text was rewritten; same vectors, same width)
        return "alias"
    return None


def _inferred_provider(name: str) -> str:
    """The provider a model name implies, ignoring `LOOM_EMBEDDING_PROVIDER`:
    fake, local, openai or gemini (or a label's prefix / alias)."""
    return _label_provider(name) or inferred_provider(name)


# The API-key environment variables each provider that needs a key reads, any one of
# which configures it. `compatible` is not listed: it sends LOOM_EMBEDDING_API_KEY when
# that is set, and its endpoint, the operator's, decides whether it needs one.
# `/v1/health` and `loom doctor` read this table too.
KEY_ENVS: dict[str, tuple[str, ...]] = {p: KEY_NAMES[p] for p in ("openai", "gemini")}
# The key a provider sends when it is set, though it embeds without one: `/v1/health`
# names it in the fix of a failing call to that provider.
OPTIONAL_KEY_ENVS: dict[str, tuple[str, ...]] = {"compatible": KEY_NAMES["compatible"]}


class EmbedderKeyMissing(ProviderRefusedError):
    """The served embedding model's provider needs a key this process does not have, so
    nothing is sent and nothing embeds until the key is set. Answered as PROVIDER_REFUSED:
    only an operator's fix ends it. `message` is `embedder_refused`'s, which names the
    configuration saved in Settings → Models & keys that serves, where one does. The boot
    refuses with it too (`boot.embedder_refusal`)."""

    def __init__(self, model: str, provider: str, message: str) -> None:
        super().__init__(message, provider=provider, model=model)


class EmbedderExtraMissing(ProviderRefusedError):
    """The served embedding model is the local embedder, and this environment lacks the
    `fastembed` package of the local-embedder extra it runs on, so nothing embeds until it
    is installed. Answered as PROVIDER_REFUSED, as `EmbedderKeyMissing`, with
    `embedder_refused`'s message; the boot refuses with it too."""

    def __init__(self, model: str, message: str) -> None:
        super().__init__(message, provider="local", model=model)


def embedder_is_fake() -> bool:
    """True when the fake n-gram embedder, which ranks by character overlap, serves the
    configured model: a fake model or provider. False for a model name no provider serves:
    building its embedder fails with its own error."""
    try:
        return provider_for(settings.embedding_model) == "fake"
    except ValueError:
        return False


def no_semantic_embedder() -> bool:
    """True when nothing embeds by meaning for the configured model: the fake serves it
    (`embedder_is_fake`), or it cannot embed in this process (`cannot_embed`). Capability
    checks read it. False for a model name no provider serves: building its embedder fails
    with its own error."""
    try:
        provider = provider_for(settings.embedding_model)
    except ValueError:
        return False
    return provider == "fake" or cannot_embed(provider) is not None


def missing_keys(provider: str, key: Callable[[str], object] | None = None) -> tuple[str, ...]:
    """The key variables `provider` reads when it needs a key and `key` finds none,
    with no keyless gateway in front of an OpenAI call; () when nothing is missing.
    `key` is the saved-then-environment lookup (`provider_key`) unless a caller names
    another: `/v1/health` passes its state's key presence (through `cannot_embed`), so the
    rule lives here once."""
    keys = KEY_ENVS.get(provider, ())
    if not keys or (key or provider_key)(provider):
        return ()
    return () if provider == "openai" and gateway.keyless() else keys


@dataclass(frozen=True)
class KeysMissing:
    """The provider reads one of `keys` (`missing_keys`), and none is set."""

    keys: tuple[str, ...]


@dataclass(frozen=True)
class LocalExtraMissing:
    """The local embedder, in an environment without the `fastembed` package of the
    local-embedder extra it runs on."""


def cannot_embed(
    provider: str, key: Callable[[str], object] | None = None
) -> KeysMissing | LocalExtraMissing | None:
    """Why an embedder from `provider` cannot embed in this process: a key it needs is
    missing, or the local embedder's `fastembed` package is not installed, for each of
    which building it (`_served`) raises its refusal (`embedder_refused`). None otherwise.
    The package is found, not imported (`catalog.fastembed_installed`, the check the
    `builtin:local` reranker's boot refusal makes too): the import is heavy and
    `no_semantic_embedder` runs on every `/v1/health`, so a package whose own dependencies
    are broken passes here and fails when the local embedder is built (an ImportError
    with `LOCAL_EXTRA_FIX`). `key` as for `missing_keys`. The boot refusal, the
    health problems, the session-search gap and the reset refusal format their messages
    from it, and `no_semantic_embedder` reads it as a predicate."""
    if keys := missing_keys(provider, key):
        return KeysMissing(keys)
    if provider == "local" and not catalog.fastembed_installed():
        return LocalExtraMissing()
    return None


@dataclass(frozen=True)
class SavedEmbedder:
    """The embedder a committed configuration saved in Settings → Models & keys serves, as
    `loom doctor` reads it from the configuration's envelope or a server applied it, and
    the `reason` it cannot embed in that process's environment (`saved_embedder`); None
    when it can. `saved_empty`: that configuration saves the key empty, which the
    environment's does not replace."""

    model: str
    reason: KeysMissing | LocalExtraMissing | None
    saved_empty: bool = False


def saved_embedder(model: str, provider: str, held: Mapping[str, bool]) -> SavedEmbedder:
    """The `SavedEmbedder` of a saved configuration that serves `model` from `provider` and
    holds the keys `held` (whether each provider's key is set; one saved empty is False):
    `cannot_embed` over those keys and then the environment's, as a loaded configuration's
    keys are used. `loom doctor` passes the keys of the envelope it opened, and a server
    the presence of the keys it installed (`applied_saved_embedder`)."""
    reason = cannot_embed(provider, lambda p: held.get(p, bool(environment_provider_key(p))))
    empty = isinstance(reason, KeysMissing) and held.get(provider) is False
    return SavedEmbedder(model, reason, saved_empty=empty)


def applied_saved_embedder() -> SavedEmbedder | None:
    """The embedder of the configuration saved in Settings → Models & keys that this
    process applied (`provider_runtime.apply_configuration`, which marks the embedding
    settings as the saved configuration's: `settings.dashboard_embedding()`, with an LLM in
    it or without one), graded over the keys it installed and then the environment's; None
    where the environment's settings serve, and for a model name no provider serves. The
    boot refusal, the per-call refusal (`embedder_refused`), the health problem and the
    session line name that configuration from it (`saved_embedder_gap`), as the
    environment's key does not replace one it saves empty."""
    if not settings.dashboard_embedding():
        return None
    model = settings.embedding_model
    try:
        provider = provider_for(model)
    except ValueError:
        return None
    return saved_embedder(model, provider, saved_key_presence())


def saved_embedder_gap(saved: SavedEmbedder) -> tuple[str, str, str] | None:
    """Why the saved configuration's embedder cannot embed, as the code of the problem that
    names it, the cause and that problem's fix; None when it can. The problem and the
    session-search gap it leaves (`ops.session_search_checks`) both print them."""
    serves = f"the configuration saved in Settings → Models & keys serves {saved.model}"
    reason = saved.reason
    if isinstance(reason, KeysMissing) and saved.saved_empty:
        # A save takes an empty key only behind a keyless inference gateway
        # (`provider_validation`), and with that gateway a server starts without the key.
        # A save's check there calls the gateway with the gateway's token, not the key. A
        # reset sends nothing; the processes started afterwards without the gateway read
        # the key from their environment (`provider_reset.environment_embedder_refusal`
        # passes the reset there behind the keyless gateway).
        return (
            "embedder_key_missing",
            f"{serves}, which needs {reason.keys[0]}, and that configuration saves an empty "
            f"{reason.keys[0]}, which the environment's does not replace",
            f"Save {reason.keys[0]} in Settings → Models & keys on a server that still runs. "
            "Where none runs, start one with the keyless inference gateway that "
            "configuration was saved under (LOOM_INFERENCE_TOKEN_URL, or "
            "LOOM_INFERENCE_WORKLOAD_TOKEN_MODE=bearer), which needs no key, and save it "
            "there. Where that gateway no longer answers, 'Embedding key at boot' in "
            "docs/operations/upgrades.md gives the reset to the environment's configuration.",
        )
    if isinstance(reason, KeysMissing):
        return (
            "embedder_key_missing",
            f"{serves}, which needs {' or '.join(reason.keys)}, and neither that "
            "configuration nor the environment holds one",
            f"Save {reason.keys[0]} in Settings → Models & keys while a server runs, or set "
            "it in the environment of every server and workers process.",
        )
    if isinstance(reason, LocalExtraMissing):
        return (
            "local_embedder_extra_missing",
            f"{serves}, which runs on the local embedder's fastembed package, which this "
            "environment lacks",
            "Install the server with its local-embedder extra (in a checkout: make install), "
            "or choose another embedder in Settings → Models & keys while a server runs.",
        )
    return None


def saved_embedder_refusal(saved: SavedEmbedder | None) -> str | None:
    """What a process refuses with where `saved`, the embedder of the saved configuration
    that serves, cannot embed: `saved_embedder_gap`'s cause and fix, as one message.
    `embedder_refused` words both refusals with it; None where `saved` is None or
    embeds."""
    if saved is None or (gap := saved_embedder_gap(saved)) is None:
        return None
    _, cause, fix = gap
    return f"{cause[:1].upper()}{cause[1:]}. {fix}"


def embedder_gap(model: str, reason: KeysMissing | LocalExtraMissing) -> tuple[str, str, str]:
    """Why `model` cannot embed for `reason` under the environment's settings, as the code
    of the problem that names it, the cause and that problem's fix: `saved_embedder_gap`'s
    counterpart. The session-search gap (`ops.session_search_checks`) prints it, and
    `embedder_refused` joins it into a refusal."""
    if isinstance(reason, KeysMissing):
        cause = f"{missing_key_reason(model, reason.keys)}, which is not set"
        return "embedder_key_missing", cause, missing_key_fix(reason.keys)
    return "local_embedder_extra_missing", local_extra_missing_reason(model), LOCAL_EXTRA_FIX


def embedder_refused(
    model: str,
    provider: str,
    reason: KeysMissing | LocalExtraMissing,
    saved: SavedEmbedder | None,
) -> EmbedderKeyMissing | EmbedderExtraMissing:
    """The refusal of `model` from `provider`, which cannot embed for `reason`: worded for
    `saved`, the embedder of the saved configuration that serves, where it cannot embed
    (`saved_embedder_refusal`), as the environment's key does not replace one it saves
    empty, and from `embedder_gap` otherwise. Building the served model raises it
    (`_served`), and the boot refuses with it (`boot.embedder_refusal`), each passing the
    saved embedder it grades. A model whose key is missing is its stored label too:
    `served_model_label` changes only a fake or local model's name."""
    _, cause, fix = embedder_gap(model, reason)
    message = saved_embedder_refusal(saved) or f"{cause}. {fix}"
    if isinstance(reason, KeysMissing):
        return EmbedderKeyMissing(model, provider, message)
    return EmbedderExtraMissing(model, message)


# How to replace the fake embedder: the `fake_embedder` problem and the session-search
# gap it leaves (`ops.session_search_checks`) both print it.
FAKE_EMBEDDER_FIX = (
    "Choose an embedding model in Settings → Models & keys, which re-embeds what is "
    "stored at the model's width. Or set LOOM_EMBEDDING_MODEL=<a model of the width "
    "the vector tables store> with its key and run `loom reembed`, which keeps that "
    "width."
)


def missing_key_fix(keys: tuple[str, ...]) -> str:
    """How to give the embedder its key, or replace it, where a process refuses to start
    without it: the `embedder_key_missing` problem and the session-search gap it leaves
    (`ops.session_search_checks`) both print it."""
    return (
        f"Set {keys[0]} in the environment of every server and workers process (or, while a "
        "server runs, in Settings → Models & keys), or choose an embedder that needs no key "
        "(LOOM_EMBEDDING_MODEL=local). Vectors stored under another model stay out of "
        "search until rebuilt: `loom reembed` covers memories, entities and conversations, "
        "and 'Embedding key at boot' in docs/operations/upgrades.md names the rest."
    )


# How to give the local embedder its package, or replace it: the boot refusal, the
# `local_embedder_extra_missing` problem, the session-search gap it leaves and the reset
# refusal all print it.
LOCAL_EXTRA_FIX = (
    "Install the server with its local-embedder extra (in a checkout: make install), or "
    "choose another embedder: a hosted model with its key, or "
    "LOOM_EMBEDDING_MODEL=fake-ngram-<dim> for tests."
)


# Both reasons open with the setting, so a caller starts a sentence with one, or puts it
# after a dash, as it is.
def missing_key_reason(model: str, keys: tuple[str, ...]) -> str:
    """The `KeysMissing` reason for `model`, without what sets the key or not: the
    refusal (`embedder_refused`), the problem, the session-search gap and the reset
    refusal each say that in their own words."""
    return f"LOOM_EMBEDDING_MODEL={model} needs {' or '.join(keys)}"


def local_extra_missing_reason(model: str) -> str:
    """The `LocalExtraMissing` reason for `model`, in the words the boot refusal, the
    problem, the session-search gap and the reset refusal share."""
    return (
        f"LOOM_EMBEDDING_MODEL={model} runs on the local embedder's fastembed package, "
        "which this environment lacks"
    )


def get_embedder() -> Embedder:
    """The configured text embedder, cached per process.

    A provider that needs a key this process lacks raises `EmbedderKeyMissing`, and the
    local embedder without its package `EmbedderExtraMissing`. Nothing is cached then, so
    the first call after the fix builds it. No other embedder stands in for it.
    """
    global _cached
    if _cached is None:
        _cached = _served(settings.embedding_model)
    return _cached


def served_model_label(name: str) -> str:
    """The configured stored label, without constructing a provider."""
    provider = provider_for(name)
    if provider in ("prefix", "alias"):
        # Labels over the served model, never the served model itself.
        raise ValueError(f"unknown embedding model: {name!r}")
    if provider == "fake":
        from server.embedding.fake import fake_model_name

        return fake_model_name(settings.embedding_dim)
    if provider == "local" and not (name == "local" or name.startswith("local:")):
        return "local"
    return name


def _served(name: str) -> Embedder:
    name = served_model_label(name)
    provider = provider_for(name)
    if (reason := cannot_embed(provider)) is not None:
        raise embedder_refused(name, provider, reason, applied_saved_embedder())
    if provider == "fake":
        from server.embedding.fake import FakeNGramEmbedder

        return FakeNGramEmbedder(dim=settings.embedding_dim)
    return _build(name, provider)


def reset() -> None:
    """Test hook: drop cached embedders so settings changes take effect."""
    global _cached, _probed_dim
    _cached = None
    _probed_dim = None
    _secondary.clear()


# A code.search request may name a second vector model
# (`CodeSearchInput.vector_model`) whose rows sit under their own
# `embedding_model` label. Only specs in `settings.code_search_vector_models`
# are constructible; one instance per spec per process.
_secondary: dict[str, Embedder] = {}


def allowed_vector_models() -> list[str]:
    raw = settings.code_search_vector_models
    return [s.strip() for s in raw.split(",") if s.strip()]


def get_secondary_embedder(spec: str) -> Embedder:
    """The embedder for a request-named vector model. Raises ValueError when
    the spec is not in the deployment's allow-list, so a caller cannot make
    the server load an arbitrary model."""
    spec = (spec or "").strip()
    if spec not in allowed_vector_models():
        raise ValueError(
            f"vector_model {spec!r} is not enabled on this deployment "
            f"(LOOM_CODE_SEARCH_VECTOR_MODELS lists {allowed_vector_models() or 'nothing'})"
        )
    if spec == settings.embedding_model:
        # The served model: the same embedder, at the same width.
        return get_embedder()
    inst = _secondary.get(spec)
    if inst is None:
        # Inferred from the spec: LOOM_EMBEDDING_PROVIDER names the served
        # model's provider, and applied here it would turn a
        # `text-embedding-3-large` arm into a fake one or send `local:*` to
        # OpenAI.
        inst = _secondary[spec] = _build(spec, _inferred_provider(spec))
    return inst


def _build(spec: str, provider: str) -> Embedder:
    """An embedder for a spec from `provider`, no fallbacks: a missing key or
    model raises, because a secondary arm silently degraded to the fake
    embedder would measure nothing."""
    if provider == "bedrock":
        from server.embedding.bedrock import BedrockEmbedder

        return BedrockEmbedder(model=spec, dim=settings.embedding_dim)
    if provider == "compatible":
        from server.embedding.compatible import CompatibleEmbedder

        return CompatibleEmbedder(
            model=spec,
            dim=settings.embedding_dim,
            base_url=settings.embedding_base_url,
            api_key=provider_key("compatible"),
            send_dimensions=settings.embedding_send_dimensions,
            max_input_tokens=settings.embedding_max_input_tokens or None,
        )
    if provider == "prefix":
        from server.embedding.prefix import PrefixEmbedder

        return PrefixEmbedder(base=get_embedder(), spec=spec)
    if provider == "alias":
        from server.embedding.alias import AliasEmbedder

        return AliasEmbedder(base=get_embedder(), spec=spec)
    if provider == "fake":
        from server.embedding.fake import FakeNGramEmbedder

        suffix = spec.rsplit("-", 1)[-1]
        return FakeNGramEmbedder(dim=int(suffix) if suffix.isdigit() else 1024)
    if provider == "local":
        from server.embedding.local import LocalEmbedder

        return LocalEmbedder(spec=spec)
    if provider == "openai":
        from server.embedding.openai import OpenAIEmbedder

        return OpenAIEmbedder(model=spec, dim=settings.embedding_dim)
    from server.embedding.gemini import GeminiEmbedder

    return GeminiEmbedder(model=spec, dim=settings.embedding_dim)


# Ground-truth vector length the configured embedder actually emits,
# populated by `probe_embedding_dim()` at boot. Authoritative over the
# operator-supplied `settings.embedding_dim`, which can be stale.
_probed_dim: int | None = None


async def probe_embedding_dim() -> int | None:
    """Embed a fixed string and return the vector length.

    Catches the mismatch where the model is changed but LOOM_EMBEDDING_DIM
    isn't — inserting wrong-length vectors hits Code 117 at write time.
    Returns None if the embedder is unavailable (callers fall back to
    `settings.embedding_dim`).
    """
    global _probed_dim
    try:
        embedder = get_embedder()
        with customer.system():  # the deployment's own check, no org's data
            vec = await embedder.embed("loom")
    except Exception as e:  # noqa: BLE001 — boot must survive an unreachable embedder
        logging.getLogger(__name__).warning(
            "embedding dim probe failed (%s); falling back to settings.embedding_dim=%d",
            e,
            settings.embedding_dim,
        )
        return None
    probed = len(vec) if vec else 0
    if probed <= 0:
        return None
    _probed_dim = probed
    if probed != settings.embedding_dim:
        logging.getLogger(__name__).warning(
            "embedding dim mismatch: LOOM_EMBEDDING_DIM=%d but the "
            "configured model %r emits %d-dim vectors. The probed "
            "dim is authoritative; set LOOM_EMBEDDING_DIM to match.",
            settings.embedding_dim,
            settings.embedding_model,
            probed,
        )
    return probed


def effective_embedding_dim() -> int:
    """Probed dim if available, else the configured scalar.

    Use this everywhere the actual emitted vector length matters
    (coded column widths, sanity checks on insert)."""
    return _probed_dim if _probed_dim is not None else settings.embedding_dim
