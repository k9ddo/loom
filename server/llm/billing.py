"""What a model call was billed for: each request's tokens, booked to the ledger as its
reply is read, and their sum on the call's span. The OpenAI client (and so
`LocalLLMClient`) and the Anthropic client may send a call more than once, a starved reply
re-sent with room or a retried failure. The Vertex client books each request through a
`Billed` of its own, on that request's span. Each client maps its replies into a `Usage`."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, NamedTuple


class Usage(NamedTuple):
    """One request's billed tokens, split as the ledger prices them: the prompt's uncached
    share, the output, the prompt's share read from the provider's prompt cache, and the
    shares written to it (Anthropic's 5-minute and 1-hour writes)."""

    uncached_in: int
    tokens_out: int
    cache_read: int = 0
    cache_write_5m: int = 0
    cache_write_1h: int = 0

    @property
    def tokens_in(self) -> int:
        """The whole prompt with its cache reads and writes inside, as the OpenAI wire
        reports it; the dollars are priced from the split."""
        return self.uncached_in + self.cache_read + self.cache_write_5m + self.cache_write_1h


@dataclass
class Billed:
    """The usage of each request a call was billed for, and what the ledger booked."""

    # The price-table name the call reports under (`named_price`).
    price_model: str
    sent: list[Usage] = field(default_factory=list)
    cost_usd: float = 0.0

    def add(self, u: Usage) -> None:
        """Books `u` as soon as its reply is read, before the call sends again: an answer's
        tool budget settles a charge on the latest send (`provider_budget.observed`), so a
        reply booked after its re-send would settle on the re-send. One ledger entry per
        request, since a long-context rate applies to one request's prompt."""
        self.sent.append(u)
        try:
            from server.observability.cost_accumulator import report_llm

            self.cost_usd += report_llm(
                self.price_model,
                u.uncached_in,
                u.tokens_out,
                cache_read=u.cache_read,
                cache_write_5m=u.cache_write_5m,
                cache_write_1h=u.cache_write_1h,
            )
        except Exception:  # noqa: BLE001 — cost attribution must not fail the call
            pass

    def total(self) -> Usage:
        """The tokens of every request the call sent; at least one was."""
        return Usage(*map(sum, zip(*self.sent, strict=True)))

    def record(self, gen: Any) -> None:
        """The requests' summed usage, and the cost of their ledger entries, to the call's
        span. It does not raise, so where a client calls it in its `finally` (the OpenAI and
        Anthropic clients) it never replaces the call's error: the sum and the price lookup
        are arithmetic and a dict lookup, and `record_usage` catches its own errors."""
        if not self.sent:
            return
        from server.observability.cost_accumulator import is_priced

        total = self.total()
        gen.record_usage(
            total.tokens_in,
            total.tokens_out,
            priced=is_priced(self.price_model),
            cached_input_tokens=min(total.cache_read, total.tokens_in),
            cache_write_5m_tokens=total.cache_write_5m,
            cache_write_1h_tokens=total.cache_write_1h,
            cost_usd=self.cost_usd,
        )
