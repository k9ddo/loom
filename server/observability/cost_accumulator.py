"""Per-request upstream-cost accumulator.

A contextvar-bound dataclass that lets embedders / LLM clients report
tokens + dollars during one HTTP op without threading state through every
call. The transport binds a fresh accumulator at op-start and drains the
totals into the emitted AgentEvent's `upstream_cost_usd` + token fields, and
each model's share into its `cost_by_model`.
"""

from __future__ import annotations

import contextvars
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Final, Literal

log = logging.getLogger(__name__)

# The price-table name a `local` provider's calls are reported under, whatever model
# they run, while its server is the operator's own (server.llm.local.is_free_local_server):
# that server bills nothing.
LOCAL_MODEL_PRICE = "local"


def named_price(provider: str, model: str) -> str:
    """The price-table name of a call on `model`, as a caller or a setting named it: its
    own, except that a model named `local` reports as `<provider>:local`, which no price
    lists. Only a call to a free local server reports under LOCAL_MODEL_PRICE itself, so
    naming that model (`memory.ask`'s `mid_model`) never buys a known $0."""
    return f"{provider}:{model}" if model == LOCAL_MODEL_PRICE else model


# (input, output) USD per 1k tokens. Unlisted models bill $0 (the .get()
# default below); embedders bill input only.
_COMPLETION_PRICE_PER_1K_TOKENS: dict[str, tuple[float, float]] = {
    "gpt-4o-mini": (0.00015, 0.0006),
    "gpt-4o": (0.0025, 0.01),
    "gpt-4o-2024-08-06": (0.0025, 0.01),
    # GPT-4.1 family, OpenAI list prices (per 1k: 4.1 $2/$8 per M, mini
    # $0.40/$1.60, nano $0.10/$0.40).
    "gpt-4.1": (0.002, 0.008),
    "gpt-4.1-mini": (0.0004, 0.0016),
    "gpt-4.1-nano": (0.0001, 0.0004),
    # GPT-5.x, OpenAI list prices from developers.openai.com/api/docs/pricing
    # (standard tier, <272K context): 5.4 $2.50/$15 per M, 5.5 $5/$30,
    # 5.4-mini $0.75/$4.50.
    "gpt-5.4": (0.0025, 0.015),
    "gpt-5.5": (0.005, 0.030),
    "gpt-5.4-mini": (0.00075, 0.0045),
    # GPT-6 family, OpenAI list prices (standard tier, <272K context): 6.1 sol
    # and 6 sol $2/$10 per M, 6 luna $0.10/$0.50, 6 astra $10/$50.
    "gpt-6-luna": (0.0001, 0.0005),
    "gpt-6-sol": (0.002, 0.010),
    "gpt-6.1-sol": (0.002, 0.010),
    "gpt-6-astra": (0.010, 0.050),
    "claude-haiku-4-5": (0.001, 0.005),
    "claude-haiku-4-5-20251001": (0.001, 0.005),
    "claude-haiku-5-5": (0.0001, 0.0005),
    "claude-sonnet-4-6": (0.003, 0.015),
    "claude-opus-4-8": (0.005, 0.025),
    # Claude 5 family, Anthropic first-party list prices (per 1k tokens:
    # fable/mythos 5.2 $8/$40 per M, fable 5 and fable/mythos 5.1 $10/$50,
    # opus 5.5 $4/$20, opus 5 $5/$25, sonnet 5 $2/$10).
    "claude-fable-5-2": (0.008, 0.040),
    "claude-mythos-5-2": (0.008, 0.040),
    "claude-fable-5-1": (0.010, 0.050),
    "claude-mythos-5-1": (0.010, 0.050),
    "claude-fable-5": (0.010, 0.050),
    "claude-opus-5-5": (0.004, 0.020),
    "claude-opus-5": (0.005, 0.025),
    "claude-opus-4-7": (0.005, 0.025),
    "claude-opus-4-6": (0.005, 0.025),
    "claude-sonnet-5": (0.002, 0.010),
    "claude-sonnet-5-5": (0.002, 0.010),
    # Vertex standard regional text rates. Global rates may be lower.
    "vertex:gemini-3.1-flash-lite": (0.000275, 0.00165),
    "vertex:gemini-3.5-flash": (0.00165, 0.0099),
    "vertex:gemini-3.5-flash-lite": (0.00033, 0.00275),
    "fake-echo-1": (0.0, 0.0),
    # Any model on the operator's own chat-completions server (the `local` provider).
    LOCAL_MODEL_PRICE: (0.0, 0.0),
}


# Pricing groups also declare which inference protocol each rate describes.
_EMBEDDING_PRICE_PER_1K_TOKENS: dict[str, tuple[float, float]] = {
    "text-embedding-3-large": (0.00013, 0.0),
    "text-embedding-3-small": (0.00002, 0.0),
    "text-embedding-ada-002": (0.0001, 0.0),
    # Google's list price for gemini-embedding-001, $0.15 per M input tokens.
    "gemini-embedding-001": (0.00015, 0.0),
    "fake-ngram-1024": (0.0, 0.0),
    "fake-ngram-3072": (0.0, 0.0),
    "fake-ngram-512": (0.0, 0.0),
}
PRICE_PER_1K_TOKENS: dict[str, tuple[float, float]] = {
    **_COMPLETION_PRICE_PER_1K_TOKENS,
    **_EMBEDDING_PRICE_PER_1K_TOKENS,
}


def _price_key(model: str) -> str:
    """Resolve a table key without letting an alias inherit an intentionally free rate."""
    if model in PRICE_PER_1K_TOKENS:
        return model
    tail = model.rsplit("/", 1)[-1]
    for candidate in (tail, tail.replace(".", "-")):
        rates = PRICE_PER_1K_TOKENS.get(candidate)
        if rates is not None and any(rates):
            return candidate
    return model


def price_per_1k_tokens(model: str) -> tuple[float, float]:
    """Base input and output rates in USD per 1k tokens, or zeros for an unpriced model."""
    model = _price_key(model)
    return PRICE_PER_1K_TOKENS.get(model, (0.0, 0.0))


def is_priced_for(model: str, *, embedding: bool) -> bool:
    """Whether the table's rate is known for this model's inference protocol."""
    model = _price_key(model)
    models = _EMBEDDING_PRICE_PER_1K_TOKENS if embedding else _COMPLETION_PRICE_PER_1K_TOKENS
    return model in models and is_priced(model)


# An unlisted model bills $0 (the table's .get() default). Each such model is
# named once per process at WARNING so a week of $0 rows cannot pass for cheap.
# Bounded: a model name can come from a request (`memory.ask`'s `mid_model`),
# and past this many names the rest are not named. Where diagnostics are not
# public the line is dropped, so the model keeps no place here.
_UNPRICED_SEEN: set[str] = set()
_UNPRICED_NAMED_MAX = 64


def _note_unpriced(model: str) -> None:
    model = _price_key(model)
    from server.core.diagnostics import public_diagnostics

    if not public_diagnostics():
        return
    if not model or model in PRICE_PER_1K_TOKENS or model in _UNPRICED_SEEN:
        return
    if len(_UNPRICED_SEEN) >= _UNPRICED_NAMED_MAX:
        return
    _UNPRICED_SEEN.add(model)
    log.warning(
        "no price for model %r: its calls bill $0 in agent_events.upstream_cost_usd and on "
        "spans until PRICE_PER_1K_TOKENS learns it%s",
        model,
        "; further unpriced models are not named"
        if len(_UNPRICED_SEEN) == _UNPRICED_NAMED_MAX
        else "",
    )


# Long-context tiers: (input-token threshold, input multiplier, output multiplier). A
# request whose input, cached tokens included, passes the threshold bills every token at
# the tier's rates: input, cache reads and writes at the input multiple. Anthropic lists
# Haiku 5.5 past 100,000 tokens at 5x. OpenAI lists GPT-5.4, 5.5 and GPT-6 past 272K at
# 2x input and cached input and 1.5x output (developers.openai.com/api/docs/pricing),
# and no long-context rate for 5.4-mini. A model not listed bills its base rate.
_LONG_CONTEXT: dict[str, tuple[int, float, float]] = {
    "claude-haiku-5-5": (100_000, 5.0, 5.0),
    "gpt-5.4": (272_000, 2.0, 1.5),
    "gpt-5.5": (272_000, 2.0, 1.5),
    "gpt-6-luna": (272_000, 2.0, 1.5),
    "gpt-6-sol": (272_000, 2.0, 1.5),
    "gpt-6.1-sol": (272_000, 2.0, 1.5),
    "gpt-6-astra": (272_000, 2.0, 1.5),
}


def _long_context_mults(model: str, input_tokens: int) -> tuple[float, float]:
    """The input and output multipliers on `model`'s base rates for a request of
    `input_tokens`: its long-context tier's past the threshold, else 1."""
    tier = _LONG_CONTEXT.get(model)
    if tier is None:
        return 1.0, 1.0
    threshold, in_mult, out_mult = tier
    return (in_mult, out_mult) if input_tokens > threshold else (1.0, 1.0)


def _llm_rates(model: str, input_tokens: int) -> tuple[float, float]:
    incoming, outgoing = PRICE_PER_1K_TOKENS.get(model, (0.0, 0.0))
    in_mult, out_mult = _long_context_mults(model, input_tokens)
    return incoming * in_mult, outgoing * out_mult


def llm_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    """USD for one LLM call. Pure — shared with the GenAI span emitter.

    Extracted so the cost on a Langfuse generation and the cost summed into
    `agent_events.upstream_cost_usd` come from ONE pricing table. Duplicating
    the arithmetic is how the two numbers would drift apart, and the whole point
    of putting cost on the span is that an operator can trust both.
    """
    model = _price_key(model)
    _note_unpriced(model)
    in_price, out_price = _llm_rates(model, input_tokens)
    return (max(0, input_tokens) / 1000.0) * in_price + (max(0, output_tokens) / 1000.0) * out_price


def embed_cost_usd(model: str, tokens: int) -> float:
    """USD for one embedding call. Embedders bill input only."""
    model = _price_key(model)
    _note_unpriced(model)
    in_price, _ = PRICE_PER_1K_TOKENS.get(model, (0.0, 0.0))
    return (max(0, tokens) / 1000.0) * in_price


# Prompt-cache pricing relative to the input rate: a 5-minute cache write is
# 1.25x, a 1-hour write 2.0x, a read 0.1x. Fable/Mythos 5.2 and 5.1 read at
# 0.025x ($0.20 and $0.25 per M) rather than 0.1x, and Opus 5.5 and Sonnet 5.5
# at 0.05x ($0.20 and $0.10 per M). OpenAI's automatic prefix cache bills a
# cached gpt-4o(-mini) prompt token at 0.5x, the rate an OpenAI model with no
# flat entry below gets. The OpenAI clients report no cache write, so a
# written token counts at the input rate; the GPT-6 family charges more for one.
# Pricing cached tokens at the full input rate overstates spend (opus by ~9%,
# gpt-4o-mini by ~34% over a week).
CACHE_WRITE_5M_MULT = 1.25
CACHE_WRITE_1H_MULT = 2.0
CACHE_READ_MULT = 0.1
OPENAI_CACHE_READ_MULT = 0.5
CACHE_READ_PER_1K_OVERRIDE: dict[str, float] = {
    "claude-fable-5-2": 0.0002,
    "claude-mythos-5-2": 0.0002,
    "claude-fable-5-1": 0.00025,
    "claude-mythos-5-1": 0.00025,
    "claude-opus-5-5": 0.0002,
    "claude-sonnet-5-5": 0.0001,
    # GPT-4.1 reads cached tokens at 0.25x and GPT-5.x at 0.1x of the input
    # rate (list page) — flat per-1k figures here.
    "gpt-4.1": 0.0005,
    "gpt-4.1-mini": 0.0001,
    "gpt-4.1-nano": 0.000025,
    "gpt-5.4": 0.00025,
    "gpt-5.5": 0.0005,
    "gpt-5.4-mini": 0.000075,
    # GPT-6: 6.1 sol reads cached input at $0.10 per M, 6 sol at $0.20,
    # 6 luna at $0.01, 6 astra at $1.00.
    "gpt-6.1-sol": 0.0001,
    "gpt-6-sol": 0.0002,
    "gpt-6-luna": 0.00001,
    "gpt-6-astra": 0.001,
}
_OPENAI_PREFIXES = ("gpt-", "o1", "o3", "o4", "chatgpt-", "text-embedding")


def is_openai_model(model: str) -> bool:
    """Provider by model name: the price table is keyed by model, and the
    cache-read multiplier differs by provider."""
    return str(model or "").startswith(_OPENAI_PREFIXES)


def cache_read_price_per_1k(model: str, *, input_tokens: int = 0) -> float:
    """USD per 1k cached prompt tokens read: the flat override, else the
    provider's multiplier on the input rate. Either one takes the input multiple
    of the long-context tier that `input_tokens` reaches."""
    model = _price_key(model)
    override = CACHE_READ_PER_1K_OVERRIDE.get(model)
    if override is not None:
        in_mult, _ = _long_context_mults(model, input_tokens)
        return override * in_mult
    in_price, _ = _llm_rates(model, input_tokens)
    mult = OPENAI_CACHE_READ_MULT if is_openai_model(model) else CACHE_READ_MULT
    return in_price * mult


@dataclass(frozen=True, slots=True)
class TokenRates:
    """USD per 1k tokens of each share of one request, at the long-context tier its whole
    input reaches."""

    fresh: float
    cache_read: float
    cache_write_5m: float
    cache_write_1h: float
    output: float


def token_rates_per_1k(model: str, *, input_tokens: int) -> TokenRates:
    """The rate of each share of one request on `model`. `input_tokens` is the request's
    whole input, cached tokens included: it picks the tier. A caller that prices a part
    of a request (one region of its prompt) reads the rates here, so the parts sum to
    what `turn_cost_usd` books for the whole request. Zeros for a model the table lacks,
    and unlike `turn_cost_usd` nothing logs it: check `is_priced_for` first."""
    model = _price_key(model)
    in_price, out_price = _llm_rates(model, max(0, input_tokens))
    return TokenRates(
        fresh=in_price,
        cache_read=cache_read_price_per_1k(model, input_tokens=input_tokens),
        cache_write_5m=in_price * CACHE_WRITE_5M_MULT,
        cache_write_1h=in_price * CACHE_WRITE_1H_MULT,
        output=out_price,
    )


def turn_cost_usd(
    model: str,
    *,
    input_tokens: int,
    output_tokens: int,
    cache_read_tokens: int = 0,
    cache_creation_5m_tokens: int = 0,
    cache_creation_1h_tokens: int = 0,
) -> float:
    """USD for one agent turn from the raw usage counters a Messages API
    response carries (`input_tokens` is the UNCACHED share; cache reads and
    writes are separate). Same price table as `llm_cost_usd`, so the
    agent-side series and loom's own upstream series price alike. $0 for an
    unlisted model — callers check `is_priced` and record that separately."""
    model = _price_key(model)
    _note_unpriced(model)
    fresh, read, write_5m, write_1h, output = (
        max(0, value)
        for value in (
            input_tokens,
            cache_read_tokens,
            cache_creation_5m_tokens,
            cache_creation_1h_tokens,
            output_tokens,
        )
    )
    rates = token_rates_per_1k(model, input_tokens=fresh + read + write_5m + write_1h)
    return (
        fresh / 1000.0 * rates.fresh
        + read / 1000.0 * rates.cache_read
        + write_5m / 1000.0 * rates.cache_write_5m
        + write_1h / 1000.0 * rates.cache_write_1h
        + output / 1000.0 * rates.output
    )


def is_priced(model: str) -> bool:
    """Whether this model has a price. Unlisted models silently bill $0.

    Callers use this to mark a generation's cost as unknown rather than as
    zero — a $0 cost on a real model reads as "free", which is worse than
    absent.
    """
    model = _price_key(model)
    return model in PRICE_PER_1K_TOKENS


# not a setting: the bound of the `cost_by_model` array a stored ledger row keeps
MAX_MODEL_ENTRIES: Final = 8
# The entry the models past MAX_MODEL_ENTRIES fold into.
OTHER_MODEL: Final = "(other)"


@dataclass(frozen=True, slots=True)
class ModelCost:
    """One model's share of an op's spend: an entry of the ledger's `cost_by_model`."""

    model: str
    kind: Literal["llm", "embedding"]
    calls: int
    # Uncached prompt tokens of an LLM, or the tokens an embedder embedded. With the two
    # cache counters it is the whole prompt, each token counted once.
    input: int
    cache_read: int
    cache_write: int
    output: int
    cost_usd: float
    # Calls of this model with no price for the call's kind (`is_priced_for`).
    unpriced: int


@dataclass
class _Accumulator:
    embed_tokens: int = 0
    llm_input_tokens: int = 0
    llm_output_tokens: int = 0
    cost_usd: float = 0.0
    cost_estimated: bool = False
    llm_calls: int = 0
    # Provider prompt-cache counters across the op's LLM calls: prompt tokens served from
    # the provider's cache and tokens written to it. Both are subsets of `llm_input_tokens`.
    llm_cache_read_tokens: int = 0
    llm_cache_write_tokens: int = 0
    # Model calls the price table has no entry for under the call's protocol (`is_priced_for`).
    # `cost_usd` holds $0 for such a call, or the other protocol's rate for a model the
    # table prices only for that one.
    unpriced_calls: int = 0
    # Per-LLM-model [calls, input, output, cost, cache_read, cache_write, unpriced] in
    # first-call order, so the event row can name the model that carried the op
    # (agent_events.model) and a cascade's escalation shows as two models in one op.
    # `input` counts the whole prompt, cache included.
    by_model: dict[str, list[float]] = field(default_factory=dict)
    # Per-embedding-model [calls, tokens, cost, unpriced] in first-call order. Kept apart
    # from `by_model`, whose readers take every key for an LLM.
    embed_by_model: dict[str, list[float]] = field(default_factory=dict)

    def dominant_model(self) -> str:
        """The LLM model with the largest cost share; ties (and all-$0 fake
        models) fall to the most calls, then first called. '' when no LLM
        call was made — embedders are deliberately not counted here."""
        if not self.by_model:
            return ""
        best, best_key = "", (-1.0, -1.0)
        for model, tally in self.by_model.items():
            calls, cost = tally[0], tally[3]
            key = (cost, calls)
            if key > best_key:
                best, best_key = model, key
        return best

    def breakdown(self, limit: int = MAX_MODEL_ENTRIES) -> list[ModelCost]:
        """One entry per model the op called, costliest first, then most calls, then LLM
        models before embedders, each in first-call order: a first entry of kind `llm` is
        `dominant_model()`. Past `limit`, the tail folds into one last `OTHER_MODEL` entry
        of kind `llm` that sums every field of the folded entries."""
        entries = [
            ModelCost(
                model=model,
                kind="llm",
                calls=int(calls),
                input=max(0, int(total_in - read - write)),
                cache_read=int(read),
                cache_write=int(write),
                output=int(output),
                cost_usd=cost,
                unpriced=int(unpriced),
            )
            for model, (calls, total_in, output, cost, read, write, unpriced) in (
                self.by_model.items()
            )
        ]
        entries += [
            ModelCost(
                model=model,
                kind="embedding",
                calls=int(calls),
                input=int(tokens),
                cache_read=0,
                cache_write=0,
                output=0,
                cost_usd=cost,
                unpriced=int(unpriced),
            )
            for model, (calls, tokens, cost, unpriced) in self.embed_by_model.items()
        ]
        entries.sort(key=lambda e: (-e.cost_usd, -e.calls))
        if len(entries) <= limit:
            return entries
        kept, folded = entries[: limit - 1], entries[limit - 1 :]
        other = ModelCost(
            model=OTHER_MODEL,
            kind="llm",
            calls=sum(e.calls for e in folded),
            input=sum(e.input for e in folded),
            cache_read=sum(e.cache_read for e in folded),
            cache_write=sum(e.cache_write for e in folded),
            output=sum(e.output for e in folded),
            cost_usd=sum(e.cost_usd for e in folded),
            unpriced=sum(e.unpriced for e in folded),
        )
        return [*kept, other]

    def drain(self) -> _Accumulator:
        """Return a snapshot and zero this accumulator in place, for a caller
        that emits an event mid-context and must not be double-counted by a
        later reader of the same accumulator (worker passes awaited inside a
        request)."""
        snap = _Accumulator(
            embed_tokens=self.embed_tokens,
            llm_input_tokens=self.llm_input_tokens,
            llm_output_tokens=self.llm_output_tokens,
            cost_usd=self.cost_usd,
            cost_estimated=self.cost_estimated,
            llm_calls=self.llm_calls,
            llm_cache_read_tokens=self.llm_cache_read_tokens,
            llm_cache_write_tokens=self.llm_cache_write_tokens,
            unpriced_calls=self.unpriced_calls,
            by_model={k: list(v) for k, v in self.by_model.items()},
            embed_by_model={k: list(v) for k, v in self.embed_by_model.items()},
        )
        self.embed_tokens = self.llm_input_tokens = self.llm_output_tokens = 0
        self.cost_usd, self.llm_calls = 0.0, 0
        self.cost_estimated = False
        self.llm_cache_read_tokens = self.llm_cache_write_tokens = 0
        self.unpriced_calls = 0
        self.by_model = {}
        self.embed_by_model = {}
        return snap

    def add_embed(self, model: str, tokens: int) -> None:
        if tokens <= 0:
            return
        cost = embed_cost_usd(model, tokens)
        unpriced = not is_priced_for(model, embedding=True)
        self.embed_tokens += tokens
        self.cost_usd += cost
        self.unpriced_calls += unpriced
        tally = self.embed_by_model.setdefault(model or "", [0, 0, 0.0, 0])
        tally[0] += 1
        tally[1] += tokens
        tally[2] += cost
        tally[3] += unpriced

    def add_charge(self, model: str, cost_usd: float) -> None:
        """One call of `model` at a set price, with no tokens (`report_charge`). On a model
        the table lacks it counts as unpriced even with a dollar figure: that figure is the
        caller's reserve, not a price, and `cost_estimated` marks it."""
        unpriced = not is_priced_for(model, embedding=False)
        self.cost_usd += cost_usd
        self.llm_calls += 1
        self.unpriced_calls += unpriced
        tally = self.by_model.setdefault(model or "", [0, 0, 0, 0.0, 0, 0, 0])
        tally[0] += 1
        tally[3] += cost_usd
        tally[6] += unpriced

    def add_llm(
        self,
        model: str,
        input_tokens: int,
        output_tokens: int,
        *,
        cache_read: int = 0,
        cache_write_5m: int = 0,
        cache_write_1h: int = 0,
    ) -> None:
        """One completion. `input_tokens` is the UNCACHED prompt share; the
        cache counters are billed at their own rates (`turn_cost_usd`) while
        `llm_input_tokens` — the ledger's `input_tokens` column and the
        prompt-cache hit ratio's denominator — keeps counting the whole
        prompt, so token series are unaffected by cache pricing and only the
        dollars move."""
        cache_read, cache_write_5m, cache_write_1h = (
            max(0, cache_read),
            max(0, cache_write_5m),
            max(0, cache_write_1h),
        )
        total_in = max(0, input_tokens) + cache_read + cache_write_5m + cache_write_1h
        if total_in <= 0 and output_tokens <= 0:
            return
        self.llm_input_tokens += total_in
        self.llm_output_tokens += max(0, output_tokens)
        self.llm_cache_read_tokens += cache_read
        self.llm_cache_write_tokens += cache_write_5m + cache_write_1h
        cost = turn_cost_usd(
            model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cache_read_tokens=cache_read,
            cache_creation_5m_tokens=cache_write_5m,
            cache_creation_1h_tokens=cache_write_1h,
        )
        unpriced = not is_priced_for(model, embedding=False)
        self.cost_usd += cost
        self.llm_calls += 1
        self.unpriced_calls += unpriced
        tally = self.by_model.setdefault(model or "", [0, 0, 0, 0.0, 0, 0, 0])
        tally[0] += 1
        tally[1] += total_in
        tally[2] += max(0, output_tokens)
        tally[3] += cost
        tally[4] += cache_read
        tally[5] += cache_write_5m + cache_write_1h
        tally[6] += unpriced


_current: contextvars.ContextVar[_Accumulator | None] = contextvars.ContextVar(
    "loom_cost_accumulator",
    default=None,
)


@dataclass
class CostWatch:
    """Spend observed across nested op contexts, without charging it a second time."""

    cost_usd: float = 0.0
    unknown: bool = False


_watch: contextvars.ContextVar[CostWatch | None] = contextvars.ContextVar(
    "loom_cost_watch", default=None
)


@contextmanager
def watch_costs() -> Iterator[CostWatch]:
    watch = CostWatch()
    token = _watch.set(watch)
    try:
        yield watch
    finally:
        _watch.reset(token)


def _observed(model: str, dollars: float, *, estimated: bool = False) -> None:
    """Every reported model call passes here once, whatever request, worker, mirror or
    command made it: the provider budget and the usage meter count it here."""
    from server.observability import provider_budget, usage_meter

    provider_budget.observed(model, dollars)
    try:
        usage_meter.count_spend(dollars, estimated=estimated)
    except Exception:  # metering never fails the model call
        log.exception("usage_meter: a model call's spend was not counted")
    watch = _watch.get()
    if watch is not None:
        watch.cost_usd += dollars
        watch.unknown |= not is_priced(model)


def begin_op() -> _Accumulator:
    """Bind a fresh accumulator to the current context and return it."""
    acc = _Accumulator()
    _current.set(acc)
    return acc


def current() -> _Accumulator | None:
    return _current.get()


def report_embed(model: str, tokens: int, *, estimated: bool = False) -> None:
    """Report one embedding call. `estimated`: `tokens` is Loom's count of what it sent,
    not the provider's (a response with no usage block)."""
    _observed(model, embed_cost_usd(model, tokens), estimated=estimated)
    acc = _current.get()
    if acc is None:
        return
    acc.cost_estimated |= estimated
    acc.add_embed(model, tokens)


def report_charge(model: str, cost_usd: float, *, estimated: bool = False) -> None:
    """Charge one model call at a set price, for a call that cannot be priced from its
    tokens (the assistant's answer cut before its usage arrived, or on a model with no
    price): it counts as one call of `model` costing `cost_usd`, with no tokens."""
    _observed(model, cost_usd, estimated=estimated)
    acc = _current.get()
    if acc is None:
        return
    acc.cost_estimated |= estimated
    acc.add_charge(model, cost_usd)


def report_llm(
    model: str,
    input_tokens: int,
    output_tokens: int,
    *,
    cache_read: int = 0,
    cache_write_5m: int = 0,
    cache_write_1h: int = 0,
) -> float:
    """Report one completion to the bound accumulator, and return its cost, so a span
    can carry what the ledger booked. `input_tokens` is the uncached prompt share; pass
    the provider's cache counters separately so they are priced at the cache rates. A
    caller with no cache breakdown passes the whole prompt as `input_tokens`."""
    dollars = turn_cost_usd(
        model,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_tokens=cache_read,
        cache_creation_5m_tokens=cache_write_5m,
        cache_creation_1h_tokens=cache_write_1h,
    )
    _observed(model, dollars)
    acc = _current.get()
    if acc is None:
        return dollars
    acc.add_llm(
        model,
        input_tokens,
        output_tokens,
        cache_read=cache_read,
        cache_write_5m=cache_write_5m,
        cache_write_1h=cache_write_1h,
    )
    return dollars


@contextmanager
def isolated_op() -> Iterator[_Accumulator]:
    """Keep one private unit's spend out of the enclosing operation's accumulator."""
    acc = _Accumulator()
    token = _current.set(acc)
    try:
        yield acc
    finally:
        _current.reset(token)
