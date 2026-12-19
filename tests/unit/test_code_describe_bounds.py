"""`loom code describe` stops at `--limit` and `--max-usd` and prints what the run spent."""

from __future__ import annotations

import argparse
import asyncio
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

from server.cli import code, code_maintenance
from server.code.app.index import describe
from server.core.token_counter import TRUNCATION_MARK
from server.llm.client import LLMResult
from server.observability import cost_accumulator

_LLM, _EMBEDDER = "priced-llm", "priced-embedder"
_PRICES = {_LLM: (0.001, 0.002), _EMBEDDER: (0.0005, 0.0)}
_IN, _OUT, _EMBED = 1000, 50, 200
# one definition: its description call and the re-embedding of its context text
_EACH_USD = _IN / 1000 * 0.001 + _OUT / 1000 * 0.002 + _EMBED / 1000 * 0.0005
_FILES, _PER_FILE = 3, 10


class _Index:
    """The chunk rows of a few files, rewritten in place the way the table's newest version reads."""

    def __init__(self) -> None:
        self.rows = {
            f"pkg/f{i}.py": [
                {
                    "path": f"pkg/f{i}.py",
                    "scope": f"fn{j}",
                    "kind": "function",
                    "start_line": j,
                    "end_line": j,
                    "content": f"def fn{j}(): return {j}",
                    "context_text": "",
                    "context_source": "structural",
                    "embed_last_error": "",
                }
                for j in range(_PER_FILE)
            ]
            for i in range(_FILES)
        }

    async def top_summaries(self, *_: Any, **__: Any) -> list[dict[str, Any]]:
        return [{"scope_path": path} for path in self.rows]

    async def live_chunks_for_path(self, _o: str, _n: str, path: str, _m: str) -> list[Any]:
        return list(self.rows[path])

    async def insert_rows(self, _table: str, rows: list[dict[str, Any]]) -> None:
        for row in rows:
            self.rows[row["path"]] = [
                row if live["scope"] == row["scope"] else live for live in self.rows[row["path"]]
            ]

    @staticmethod
    def moved_of(_table: str, live: dict[str, Any], **updates: Any) -> dict[str, Any]:
        return {**live, **updates}


class _Provider:
    """A description model that counts its calls and reports usage as a provider client does."""

    provider = "primary"

    def __init__(
        self, model: str = _LLM, served: str = "primary", *, fails: int = 0, later_in: int = _IN
    ) -> None:
        self.model, self.served = model, served
        self.fails = fails  # the first calls that raise and report nothing
        self.later_in = later_in  # the input tokens of every call after the first
        self.calls = self.in_flight = self.most_in_flight = 0

    async def complete(self, _system: str, _user: str, max_tokens: int = 1024) -> LLMResult:
        self.calls += 1
        nth = self.calls
        self.in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self.in_flight)
        await asyncio.sleep(0)  # let the other definitions in flight reach their own call
        self.in_flight -= 1
        if nth <= self.fails:
            raise RuntimeError("provider unavailable")
        tokens_in = _IN if nth == 1 else self.later_in
        cost_accumulator.report_llm(self.model, tokens_in, _OUT)
        return LLMResult("Returns a number.", tokens_in, _OUT, self.served, self.model)


class _Embedder:
    """A chunk's context text is stored as a document, as ingest embeds it."""

    def __init__(self, model_name: str = _EMBEDDER) -> None:
        self.model_name = model_name
        self.sent: list[str] = []

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        self.sent += texts
        cost_accumulator.report_embed(self.model_name, _EMBED * len(texts))
        return [[0.0] for _ in texts]


class _Limited(_Embedder):
    """An embedder that states an input limit, counting a word a token."""

    max_input_tokens = 40

    def count_tokens(self, text: str) -> int:
        return len(text.split())


class DescribeBoundsTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.index = _Index()

    async def _run(
        self,
        provider: _Provider,
        *,
        limit: int = 0,
        max_usd: float = 0.0,
        embedder: str = _EMBEDDER,
        embed_provider: str = "openai",
        client: _Embedder | None = None,
    ) -> tuple[int, str, str]:
        args = argparse.Namespace(
            top_pct=100.0, suffix="", concurrency=8, limit=limit, max_usd=max_usd
        )
        out, err = StringIO(), StringIO()
        with (
            patch.dict(cost_accumulator.PRICE_PER_1K_TOKENS, _PRICES),
            patch.object(code_maintenance, "connect_code_plane", new_callable=AsyncMock),
            patch.object(code_maintenance, "_identity", return_value=("example-org", "example-ns")),
            patch.object(code_maintenance, "_compact_after_bulk", new_callable=AsyncMock),
            patch.object(code_maintenance, "_note", new_callable=Mock),
            patch(
                "server.code.store.index.CodeRepo",
                Mock(return_value=self.index, moved_of=_Index.moved_of),
            ),
            patch("server.core.ch.get_client", return_value=object()),
            patch(
                "server.embedding.embedder.get_embedder",
                return_value=client or _Embedder(embedder),
            ),
            patch("server.embedding.embedder.provider_for", return_value=embed_provider),
            patch("server.llm.client.get_llm_client", return_value=provider),
            patch("server.llm.client.llm_is_fake", return_value=False),
            patch.object(describe, "_card_for", new_callable=AsyncMock, return_value=""),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            code = await code_maintenance._describe(args)
        return code, out.getvalue().splitlines()[-1] if out.getvalue() else "", err.getvalue()

    def _described(self) -> int:
        return sum(
            row["context_source"] == "llm" for rows in self.index.rows.values() for row in rows
        )

    async def test_limit_holds_across_files_and_concurrent_calls(self) -> None:
        # 12 is past the first file's 10 definitions and not a multiple of the concurrency
        provider = _Provider()
        code, summary, _ = await self._run(provider, limit=12)
        self.assertEqual(code, 0)
        self.assertEqual(provider.calls, 12)
        self.assertGreater(provider.most_in_flight, 1)
        self.assertEqual(self._described(), 12)
        self.assertEqual(
            summary,
            "describe complete: 12 described, 0 current, 18 remaining (stopped at --limit 12); "
            f"{12 * _IN} input + {12 * _OUT} output tokens, {12 * _EMBED} embedding tokens, "
            f"${12 * _EACH_USD:.4f}",
        )

    async def test_limit_counts_a_call_that_stored_no_description(self) -> None:
        # a reply the fallback's fake client served is dropped, and its call was still made
        provider = _Provider(served="fake")
        _, summary, _ = await self._run(provider, limit=4)
        self.assertEqual(provider.calls, 4)
        self.assertEqual(self._described(), 0)
        self.assertIn("0 described, 0 current, 30 remaining (stopped at --limit 4)", summary)
        self.assertIn(f"{4 * _IN} input + {4 * _OUT} output tokens, 0 embedding tokens", summary)

    async def test_summary_equals_the_usage_the_provider_counted(self) -> None:
        provider = _Provider()
        _, summary, _ = await self._run(provider)
        total = _FILES * _PER_FILE
        self.assertEqual(provider.calls, total)
        self.assertEqual(
            summary,
            f"describe complete: {total} described, 0 current, 0 remaining; "
            f"{total * _IN} input + {total * _OUT} output tokens, "
            f"{total * _EMBED} embedding tokens, ${total * _EACH_USD:.4f}",
        )

    async def test_max_usd_stops_before_the_call_that_would_pass_it(self) -> None:
        provider = _Provider()
        _, summary, _ = await self._run(provider, max_usd=4.5 * _EACH_USD)
        self.assertEqual(provider.calls, 4)
        self.assertEqual(self._described(), 4)
        self.assertIn(
            f"4 described, 0 current, 26 remaining (stopped at --max-usd {4.5 * _EACH_USD:g})",
            summary,
        )
        self.assertTrue(summary.endswith(f"${4 * _EACH_USD:.4f}"))

    async def test_max_usd_stays_serial_until_a_description_has_a_cost(self) -> None:
        # the first call fails and reports nothing, so the calls after it have no cost to reserve
        provider = _Provider(fails=1)
        _, summary, _ = await self._run(provider, max_usd=2.5 * _EACH_USD)
        self.assertEqual((provider.calls, provider.most_in_flight), (3, 1))
        self.assertEqual(self._described(), 2)
        self.assertTrue(summary.endswith(f"${2 * _EACH_USD:.4f}"))

    async def test_max_usd_overshoot_is_one_difference_for_each_call_in_flight(self) -> None:
        # 3 calls fit under the cap at the first description's cost, and each then costs more
        dear_in = 3 * _IN
        dear_usd = _EACH_USD + (dear_in - _IN) / 1000 * _PRICES[_LLM][0]
        provider = _Provider(later_in=dear_in)
        cap = 4.5 * _EACH_USD
        _, summary, _ = await self._run(provider, max_usd=cap)
        self.assertEqual((provider.calls, provider.most_in_flight), (4, 3))
        spent = _EACH_USD + 3 * dear_usd
        self.assertTrue(summary.endswith(f"${spent:.4f}"))
        self.assertGreater(spent, cap)
        self.assertLessEqual(spent - cap, 3 * (dear_usd - _EACH_USD))

    async def test_max_usd_refuses_a_model_without_a_price(self) -> None:
        for llm, embedder, named in (
            ("unlisted-llm", _EMBEDDER, "unlisted-llm"),
            (_LLM, "unlisted-embedder", "unlisted-embedder"),
        ):
            with self.subTest(named):
                provider = _Provider(model=llm)
                code, summary, err = await self._run(provider, max_usd=1.0, embedder=embedder)
                self.assertEqual(code, 2)
                self.assertEqual((provider.calls, summary), (0, ""))
                self.assertIn(
                    "--max-usd needs a price for each model it caps, and the price table "
                    f"has none for {named}\n",
                    err,
                )

    async def test_max_usd_stops_once_a_call_reports_a_model_without_a_price(self) -> None:
        # an embedding provider not known to report usage, whose call reports it all the same
        provider = _Provider()
        _, summary, _ = await self._run(
            provider, max_usd=1.0, embedder="unlisted-embedder", embed_provider="compatible"
        )
        self.assertEqual(provider.calls, 1)
        self.assertIn("(stopped at --max-usd, no price for unlisted-embedder)", summary)
        self.assertTrue(summary.endswith("embedding tokens, no price for unlisted-embedder"))

    async def test_a_model_without_a_price_prints_tokens_only(self) -> None:
        provider = _Provider(model="unlisted-llm")
        _, summary, _ = await self._run(provider, limit=2)
        self.assertTrue(
            summary.endswith(
                f"{2 * _IN} input + {2 * _OUT} output tokens, {2 * _EMBED} embedding tokens, "
                "no price for unlisted-llm"
            )
        )

    async def test_a_rerun_describes_nothing(self) -> None:
        await self._run(_Provider())
        provider = _Provider()
        _, summary, _ = await self._run(provider)
        self.assertEqual(provider.calls, 0)
        self.assertEqual(
            summary,
            "describe complete: 0 described, 30 current, 0 remaining; "
            "0 input + 0 output tokens, 0 embedding tokens, $0.0000",
        )

    async def test_a_context_past_the_embedders_limit_is_embedded_by_its_head(self) -> None:
        # as ingest clips code: the stored context text stays whole
        body = " ".join(f"w{i}" for i in range(200))
        for rows in self.index.rows.values():
            for live in rows:
                live["content"] = body
        client = _Limited()
        await self._run(_Provider(), limit=1, client=client)
        (sent,) = client.sent
        (row,) = [r for rs in self.index.rows.values() for r in rs if r["context_source"] == "llm"]
        stored = row["context_text"]
        self.assertTrue(stored.endswith(body))
        self.assertTrue(sent.endswith(TRUNCATION_MARK))
        self.assertTrue(stored.startswith(sent.removesuffix(TRUNCATION_MARK)))
        self.assertLessEqual(client.count_tokens(sent), _Limited.max_input_tokens)

    async def test_a_rerun_after_a_limit_describes_only_what_is_left(self) -> None:
        await self._run(_Provider(), limit=12)
        provider = _Provider()
        _, summary, _ = await self._run(provider)
        self.assertEqual(provider.calls, 18)
        self.assertIn("18 described, 12 current, 0 remaining;", summary)


class DescribeFlagsTest(unittest.TestCase):
    def test_a_bound_below_zero_is_refused(self) -> None:
        parser = argparse.ArgumentParser()
        code._add_describe_parser(parser.add_subparsers())
        for flag in ("--limit", "--max-usd"):
            err = StringIO()
            with self.subTest(flag), self.assertRaises(SystemExit), redirect_stderr(err):
                parser.parse_args(["describe", flag, "-1"])
            self.assertIn(f"argument {flag}: must be 0 or more", err.getvalue())
        args = parser.parse_args(["describe", "--limit", "3", "--max-usd", "0.5"])
        self.assertEqual((args.limit, args.max_usd), (3, 0.5))
