"""Model calls under a spend cap.

Every request is priced before it is sent, at its whole body (a character as a token,
over three: tokenizers rarely do worse) plus its full output cap, and refused when that
would take the ledger past `--max-usd`; after it the ledger records what the provider
billed. A provider client that resends (a learned field, a raised cap for a starved
reply) is checked and recorded request by request. The extraction leg runs in the
server's code, so its calls enter the ledger as an estimate charged before the run
(`estimated: true`), and the server's own model and embedding spend in the run's orgs is
read back from `cost.summary` after each stage (`stage: server`): recorded after the
fact, and kept from running past the cap by each namespace's daily cost cap, not by this
ledger.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from server.observability.cost_accumulator import PRICE_PER_1K_TOKENS, llm_cost_usd

# The input estimate of the cap check: one token per three characters, a padded count.
CHARS_PER_TOKEN_WORST = 3
# Seconds one provider request may take: a judge reads a whole document in arm 1.
PROVIDER_TIMEOUT_S = 300.0


class CapReached(RuntimeError):
    pass


def listed(model: str) -> bool:
    """Whether the price table lists `model` by this exact name: the spend cap refuses
    any other, an alias the server would resolve included."""
    return model in PRICE_PER_1K_TOKENS


def cost_usd(model: str, tokens_in: int, tokens_out: int) -> float:
    """USD for one call at the server's rates, a long-context tier's included. The tier
    applies per request, so calls are priced one by one, never as their summed tokens."""
    if not listed(model):
        raise CapReached(f"model {model!r} has no price: the spend cap cannot be enforced")
    return llm_cost_usd(model, tokens_in, tokens_out)


def write_atomic(path: Path, text: str) -> None:
    """Write `text` to `path` through a sibling temp file and a rename, so an interrupt
    mid-write leaves the old file whole."""
    tmp = path.with_name(path.name + ".tmp")
    try:
        tmp.write_text(text)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def ends_in_cut_row(text: str) -> bool:
    """Whether a ledger file's last line is a row an interrupt cut short: the file does
    not end in a newline and its last line is not JSON."""
    if not text or text.endswith("\n"):
        return False
    try:
        json.loads(text.rpartition("\n")[2])
    except json.JSONDecodeError:
        return True
    return False


def read_ledger(path: Path) -> tuple[list[dict[str, Any]], int]:
    """(rows, rows dropped) of a ledger file, read without changing it: a last row an
    interrupt cut short is left out and counted, blank lines are skipped, and any other
    line that is not JSON raises."""
    text = path.read_text() if path.exists() else ""
    cut = ends_in_cut_row(text)
    lines = text.splitlines()
    if cut:
        lines = lines[:-1]
    return [json.loads(line) for line in lines if line], int(cut)


class Ledger:
    """One JSON line per call in `<out>/ledger.jsonl`; spend survives a resumed run."""

    def __init__(self, path: Path, max_usd: float):
        self.path = path
        self.max_usd = max_usd
        self._drop_cut_last_row()
        # Read once; every row this ledger appends adds to it.
        self._spent = float(sum(r["usd"] for r in self.rows()))

    def _drop_cut_last_row(self) -> None:
        """An interrupt mid-append leaves a last line cut short, or a whole row without
        its newline: drop a cut row (and say so, the ledger then undercounts by one
        call), keep a whole one, and end the file in a newline so the next append starts
        a line of its own."""
        if not self.path.exists():
            return
        text = self.path.read_text()
        if not text or text.endswith("\n"):
            return
        if ends_in_cut_row(text):
            head = text.rpartition("\n")[0]
            print(
                f"{self.path}: dropped a row an interrupt cut short; the ledger "
                "undercounts by one call",
                file=sys.stderr,
            )
            write_atomic(self.path, head + "\n" if head else "")
            return
        write_atomic(self.path, text + "\n")

    def rows(self) -> list[dict[str, Any]]:
        return read_ledger(self.path)[0]

    def spent(self) -> float:
        return self._spent

    def check(self, model: str, tokens_in: int, tokens_out: int) -> None:
        """Refuse a call whose worst-case price would cross the cap."""
        self._refuse_past_cap(cost_usd(model, tokens_in, tokens_out))

    def record(self, stage: str, model: str, tokens_in: int, tokens_out: int) -> None:
        self._append(
            {
                "stage": stage,
                "model": model,
                "in": tokens_in,
                "out": tokens_out,
                "usd": cost_usd(model, tokens_in, tokens_out),
                "estimated": False,
            }
        )

    def charge_estimate(self, stage: str, model: str, calls: list[tuple[int, int]]) -> None:
        """Refuse calls the ledger does not see one by one if their price would cross the
        cap, then record them as one estimated row. Each (input, output) pair is priced on
        its own, so a long-context tier applies per call."""
        usd = sum(cost_usd(model, tokens_in, tokens_out) for tokens_in, tokens_out in calls)
        self._refuse_past_cap(usd)
        self._append(
            {
                "stage": stage,
                "model": model,
                "in": sum(tokens_in for tokens_in, _ in calls),
                "out": sum(tokens_out for _, tokens_out in calls),
                "usd": usd,
                "estimated": True,
            }
        )

    def record_usd(self, stage: str, usd: float) -> None:
        """Spend the ledger did not price itself: the server's, read from
        cost.summary."""
        self._append({"stage": stage, "usd": usd, "estimated": False})

    def _refuse_past_cap(self, worst: float) -> None:
        if self.spent() + worst > self.max_usd:
            raise CapReached(
                f"spent {self.spent():.4f} USD; up to {worst:.4f} USD more would cross "
                f"--max-usd {self.max_usd}"
            )

    def _append(self, row: dict[str, Any]) -> None:
        with self.path.open("a") as f:
            f.write(json.dumps({"t": time.time(), **row}) + "\n")
        self._spent += float(row["usd"])


@dataclass
class Reply:
    text: str
    tokens_in: int
    tokens_out: int


# (system, user, max_tokens) -> Reply. A fake for tests and the offline mode.
Complete = Callable[[str, str, int], Reply]


def _usage(data: Any) -> tuple[int, int]:
    """(input, output) tokens of a provider reply, either provider's shape."""
    u = data.get("usage") if isinstance(data, dict) else None
    if not isinstance(u, dict):
        return 0, 0
    tin = u.get("prompt_tokens", u.get("input_tokens", 0))
    tout = u.get("completion_tokens", u.get("output_tokens", 0))
    return int(tin or 0), int(tout or 0)


class ProviderComplete:
    """One chat call through the bench's provider client (bench/judges.py), every HTTP
    request it sends checked against the cap and every reply recorded."""

    def __init__(self, model: str, ledger: Ledger):
        self.model = model
        self.ledger = ledger
        self.stage = ""

    async def _before(self, request: httpx.Request) -> None:
        body = json.loads(request.content or b"{}")
        cap = body.get("max_completion_tokens") or body.get("max_tokens") or 0
        self.ledger.check(self.model, len(request.content) // CHARS_PER_TOKEN_WORST, int(cap))

    async def _after(self, response: httpx.Response) -> None:
        await response.aread()
        try:
            tin, tout = _usage(response.json())
        except ValueError:
            tin = tout = 0
        self.ledger.record(self.stage, self.model, tin, tout)

    def __call__(self, system: str, user: str, max_tokens: int) -> Reply:
        from bench.judges import achat

        usage: dict[str, int] = {}

        async def call() -> str:
            hooks: dict[str, list[Callable[..., Any]]] = {
                "request": [self._before],
                "response": [self._after],
            }
            async with httpx.AsyncClient(event_hooks=hooks) as client:
                return await achat(
                    client,
                    self.model,
                    user,
                    max_tokens=max_tokens,
                    system=system,
                    timeout_s=PROVIDER_TIMEOUT_S,
                    usage=usage,
                )

        text = asyncio.run(call())
        return Reply(text, usage["tin"], usage["tout"])


class Model:
    """A named model whose every call goes through the ledger."""

    def __init__(self, name: str, complete: Complete, ledger: Ledger, *, priced: bool = True):
        self.name = name
        self.complete = complete
        self.ledger = ledger
        # An offline stub costs nothing and is never recorded.
        self.priced = priced

    def __call__(self, stage: str, system: str, user: str, max_tokens: int) -> Reply:
        if isinstance(self.complete, ProviderComplete):
            # The client checks and records each request it sends.
            self.complete.stage = stage
            return self.complete(system, user, max_tokens)
        if self.priced:
            worst_in = (len(system) + len(user)) // CHARS_PER_TOKEN_WORST
            self.ledger.check(self.name, worst_in, max_tokens)
        reply = self.complete(system, user, max_tokens)
        if self.priced:
            self.ledger.record(stage, self.name, reply.tokens_in, reply.tokens_out)
        return reply


def parse_json(text: str) -> dict[str, Any] | None:
    """The JSON object a judge returned, fences and surrounding prose tolerated."""
    from server.llm.json_text import strip_code_fence

    body = strip_code_fence(text)
    start, end = body.find("{"), body.rfind("}")
    if start < 0 or end < start:
        return None
    try:
        value = json.loads(body[start : end + 1])
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, dict) else None
