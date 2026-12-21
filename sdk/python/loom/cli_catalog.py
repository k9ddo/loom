"""`loom sources catalog`: each source's catalogue card in the namespaces you read, and
with `--lint` the findings on the texts of its card (knowledge.catalog).

  loom sources catalog --namespace eng
  loom sources catalog --namespace eng --kind slack --lint
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import sys
from collections.abc import Mapping
from typing import Any, Final

from loom import cli_output
from loom.cli_curator import _line, _session_options
from loom.cli_docs import CLI_TEXT, docs_session
from loom.cli_output import utc_minute
from loom.cli_source_rules import EXIT_OK, EXIT_REFUSED, _say
from loom.errors import LoomError, NotAppliedError, NotFound

OP: Final = "knowledge.catalog"
# The most pages one run reads; a longer catalogue is narrowed with --source or --kind.
MAX_PAGES: Final = 100
# The longest description shown, in characters: its first sentence, cut there.
DESCRIPTION_SHOWN: Final = 120
LINT_NOT_SHOWN: Final = (
    "loom sources catalog: lint findings were not returned (`lint` was ignored): the server "
    "shows them to namespace admins only, and an older server sends none"
)
_CAPPED: Final = (
    "loom sources catalog: more cards than one run reads; narrow with --source or --kind"
)
_SENTENCE_END: Final = re.compile(r"(?<=[.!?])\s")
# The card parts the lines print, sent as `fields` with `include_items` false: the server
# reads no other part and lists no item, each of which takes room on every page. `items`
# keeps the documents counted; `probe` carries the missing fields, and the server fills
# `rate` and `cost_30d` for a namespace admin alone.
PRINTED_PARTS: Final = ("items", "mode", "probe", "rate", "cost_30d")

CATALOG_HELP: Final = """\
Each source's catalogue card in the namespaces you read (knowledge.catalog): its name, kind
and type, the mode it is read at, how current it is, the documents you may read and the
first sentence of its description, a line when its examples found nothing or its fields
are no longer provided, and for a namespace admin its spend over 30 days and its upstream
budget; then the repository document sets and each namespace's largest pushed sets.
--lint adds, for a namespace admin, the findings on each card's texts: `refuse` keeps a
text from being saved or served, `advise` does not. --source and --kind keep the sources
named. --json prints the operation's answers as one JSON array, one answer per page read,
each card with only the parts this command prints and no items.

  loom sources catalog --namespace eng
  loom sources catalog --namespace eng --kind slack --lint

Exit 0 when the cards printed; 1 when the server refused, did not answer, or with --lint a
card holds a refusing finding or the findings were not returned (they are shown to
namespace admins only); 2 for flags that do not go together.
"""


def add_parser(cmds: Any) -> None:
    """`loom sources catalog`, under `loom sources`."""
    p = cmds.add_parser(
        "catalog",
        help="print the catalogue's cards and, with --lint, their findings",
        description=CATALOG_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--namespace", help="the namespace to read (default: the token's)")
    p.add_argument(
        "--source",
        dest="sources",
        action="append",
        default=[],
        metavar="NAME",
        help="keep this source; repeat for more",
    )
    p.add_argument(
        "--kind",
        dest="kinds",
        action="append",
        default=[],
        metavar="KIND",
        help="keep the sources of this kind, such as slack; repeat for more",
    )
    p.add_argument("--lint", action="store_true", help="add the findings on each card's texts")
    p.add_argument("--json", action="store_true", help="print the operation's answers")
    _session_options(p)
    p.set_defaults(command="loom sources catalog")


# ---------------------------------------------------------------- words


def rung_text(rung: Mapping[str, Any]) -> str:
    """A rung of the mode ladder as every surface prints it: `cache(<ttl>s)` and
    `rolling(<days>)` with their bound, any other rung by its name."""
    name = str(rung.get("name") or "")
    if name == "cache" and rung.get("ttl_s"):
        return f"cache({rung['ttl_s']}s)"
    if name == "rolling" and rung.get("days"):
        return f"rolling({rung['days']})"
    return name


def _first_sentence(text: str) -> str:
    first = _SENTENCE_END.split(text.strip(), maxsplit=1)[0]
    return first if len(first) <= DESCRIPTION_SHOWN else first[: DESCRIPTION_SHOWN - 1] + "…"


def _findings(card: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    return [f for f in card.get("card_lint") or [] if isinstance(f, Mapping)]


def _usd(amount: Any) -> str:
    """Dollars to the six places the ledger keeps, trailing zeros cut to two: `$0.42`,
    `$0.0034`."""
    text = f"{float(amount or 0):.6f}".rstrip("0")
    whole, _, cents = text.partition(".")
    return f"${whole}.{cents.ljust(2, '0')}"


def _cost_line(cost: Mapping[str, Any]) -> str:
    """A namespace admin's spend line; a mirrored source's mirror spend is counted for a
    platform admin alone, and the line says when it was left out."""
    left_out = "" if cost.get("includes_mirrors") else " (mirrored spend left out)"
    return (
        f"  cost {cost.get('window_days', 30)}d: {_usd(cost.get('embedding_usd'))} embedding, "
        f"{_usd(cost.get('extraction_usd'))} extraction{left_out}"
    )


def _rate_line(rate: Mapping[str, Any]) -> str:
    """A namespace admin's upstream budget: its state, until when it is paused, the rate
    limits of the last day and the rate it keeps to."""
    parts = [f"  rate: {rate.get('state')}"]
    if paused := rate.get("paused_until"):
        parts[0] += f" until {paused}"
    if limited := rate.get("rate_limited_24h"):
        parts.append(f"{limited} rate limits in 24 h")
    learned, declared = rate.get("learned_rps"), rate.get("declared_rps")
    if (rps := declared if learned is None else learned) is not None:
        parts.append(f"{rps:g} req/s")
    return ", ".join(parts)


def _probe_line(card: Mapping[str, Any]) -> str | None:
    """The examples that found nothing and the fields no longer provided; None when the
    probe flags nothing."""
    probe = card.get("probe") or {}
    missing = [str(f) for f in card.get("missing_fields") or []]
    if not probe.get("failing") and not missing:
        return None
    outcomes = [e.get("outcome") for e in probe.get("examples") or []]
    parts = []
    if found_nothing := sum(o == "no_hit" for o in outcomes):
        parts.append(f"{found_nothing} of {len(outcomes)} examples found nothing")
    if missing:
        parts.append(f"missing fields: {', '.join(missing)}")
    return f"  probe: {'; '.join(parts)}"


def card_lines(card: Mapping[str, Any], *, lint: bool) -> list[str]:
    """One card: its name, kind and type, mode, state and documents; the first sentence of
    its description, or why it is withheld; the spend and the upstream budget when the card
    carries them (a namespace admin's), and the examples' probe when it flags the card; with
    `lint`, one line per finding."""
    computed = (card.get("mode") or {}).get("computed")
    documents = card.get("documents")
    head = (
        f"{card.get('namespace')}/{card.get('name')}  {card.get('kind')} {card.get('type')}"
        f"  mode {rung_text(computed) if computed else '-'}  {card.get('state')}"
        f"  {'-' if documents is None else documents} documents"
    )
    lines = [_line(head)]
    findings = _findings(card)
    if description := card.get("description"):
        lines.append(f"  {_line(_first_sentence(str(description)))}")
    elif any(f.get("action") == "refuse" and f.get("field") == "description" for f in findings):
        lines.append("  (description withheld: a refusing lint finding)")
    if isinstance(cost := card.get("cost_30d"), Mapping):
        lines.append(_cost_line(cost))
    if isinstance(rate := card.get("rate"), Mapping):
        lines.append(_line(_rate_line(rate)))
    if probe := _probe_line(card):
        lines.append(_line(probe))
    if lint:
        lines += [
            _line(
                f"  {f.get('action', ''):<6} {f.get('rule', ''):<22} "
                f"{f.get('field', '')}: {f.get('detail', '')}"
            )
            for f in findings
        ]
    return lines


def pushed_line(pushed: Mapping[str, Any]) -> str:
    """One namespace's pushed set: its tag, its documents and the newest one's date."""
    newest = pushed.get("newest_at")
    return _line(
        f"{pushed.get('namespace')}  pushed set {pushed.get('tag')}  "
        f"{pushed.get('documents')} documents, newest {utc_minute(newest) if newest else '-'}"
    )


def _cards(answers: list[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Every card the pages served, each once: a later page repeats a card it carries
    entries of as a `continued` header, which is no card of its own."""
    return [
        card
        for answer in answers
        for key in ("sources", "repository_sets")
        for card in answer.get(key) or []
        if isinstance(card, Mapping) and not card.get("continued")
    ]


def _without_lint(answer: Mapping[str, Any]) -> Mapping[str, Any]:
    """`answer` with `lint` left out of its `ignored_args`."""
    ignored = answer.get("ignored_args")
    if not isinstance(ignored, list) or "lint" not in ignored:
        return answer
    return {**answer, "ignored_args": [name for name in ignored if name != "lint"]}


# ---------------------------------------------------------------- the calls


def _cursor(answer: Mapping[str, Any]) -> str:
    """The cursor the answer's `next` reads on with; "" for the last page."""
    following = answer.get("next")
    arguments = following.get("arguments") if isinstance(following, Mapping) else None
    cursor = arguments.get("cursor") if isinstance(arguments, Mapping) else None
    return cursor if isinstance(cursor, str) else ""


async def _pages(agent: Any, args: argparse.Namespace) -> tuple[list[Any], bool]:
    """Every page of the catalogue, at most `MAX_PAGES`, and whether more were left."""
    parts = [*PRINTED_PARTS, "card_lint"] if args.lint else list(PRINTED_PARTS)
    body: dict[str, Any] = {"fields": parts, "include_items": False}
    if args.sources:
        body["sources"] = args.sources
    if args.kinds:
        body["kinds"] = args.kinds
    if args.lint:
        body["lint"] = True
    answers: list[Any] = []
    cursor = ""
    while len(answers) < MAX_PAGES:
        answers.append(await agent.call(OP, {**body, "cursor": cursor} if cursor else body))
        if not (cursor := _cursor(answers[-1])):
            break
    return answers, bool(cursor)


def _printed(args: argparse.Namespace, answers: list[Any]) -> list[Mapping[str, Any]]:
    """The answers as --json prints them or as lines; the lint findings of every card."""
    cards = _cards(answers)
    findings = [f for card in cards for f in _findings(card)]
    if args.json:
        print(json.dumps(answers, indent=2, default=str))
        return findings
    lines = [line for card in cards for line in card_lines(card, lint=args.lint)]
    lines += [
        pushed_line(p)
        for a in answers
        for p in a.get("pushed_sets") or []
        if isinstance(p, Mapping)
    ]
    if args.lint:
        refusing = sum(f.get("action") == "refuse" for f in findings)
        advising = len(findings) - refusing
        lines.append(f"{len(cards)} cards; {refusing} refusing and {advising} advising findings")
    _say(sys.stdout, lines or ["No cards."])
    return findings


async def _catalog(args: argparse.Namespace, base_url: str | None) -> int:
    async with docs_session(args, base_url) as agent:
        try:
            answers, capped = await _pages(agent, args)
        except NotAppliedError:
            raise
        except LoomError as e:
            if isinstance(e, NotFound) and not e.detail.get("code"):  # a server that lacks it
                what = CLI_TEXT["cli.not_supported"].format(field=OP, what="read")
                print(f"loom sources catalog: {what}", file=sys.stderr)
            else:
                message = _line(e.detail.get("message") or e)
                print(f"loom sources catalog: {_line(e.code)}: {message}", file=sys.stderr)
            return EXIT_REFUSED
    findings = _printed(args, answers)
    lint_ignored = args.lint and any("lint" in (a.get("ignored_args") or []) for a in answers)
    # An ignored `lint` is said once, by the line that says why.
    cli_output.print_notes(*(_without_lint(a) for a in answers))
    if capped:
        print(_CAPPED, file=sys.stderr)
    if lint_ignored:
        print(LINT_NOT_SHOWN, file=sys.stderr)
        return EXIT_REFUSED
    refused = args.lint and any(f.get("action") == "refuse" for f in findings)
    return EXIT_REFUSED if refused else EXIT_OK


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom sources catalog`."""
    return asyncio.run(_catalog(args, base_url))
