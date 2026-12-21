"""`loom ontology`: list, read and edit a namespace's team vocabulary, its terms: an entity
type, a relation or an attribute, each with its description, usage notes, aliases, code
refs and, for a relation, whether it is transitive.

  loom ontology list --namespace billing
  loom ontology show customer --namespace billing
  loom ontology set customer --usage-notes "Excludes test accounts (is_test)." \\
      --add-code-ref acme/billing:models/customer.py#Customer --namespace billing
  loom ontology retire customer --namespace billing --apply
  loom ontology restore customer --namespace billing --apply
  loom ontology closure depends_on --from checkout --namespace billing
  loom ontology stale --namespace billing
  loom ontology confirm customer --seen 3f2a9c1e0b7d --note "still the paying account" \\
      --namespace billing
  loom ontology try "Why is the invoice total off?" --file models/invoice.py

`list` prints one line per term: KIND (the value --kind takes), NAME, STATUS (accepted,
pending, retired, or rejected for a retired term that was never accepted), DELIVERED
(whether agents are told the term when its name or code comes up: accepted, with usage
notes or code refs), REFS, the code refs you can read with the others counted as hidden,
and STATE: possibly stale when code a ref points at was renamed, changed or removed since
the term was accepted or last confirmed, waiting while a new ref waits for its first
check, else current (not resolved is added, for an admin, while a ref's code could not be
found). Without --status it lists every status; --stale lists the possibly stale terms
only.

`stale` prints each possibly stale term with what changed and the `confirm` command that
records it still holds, with a --seen for each commit you read the change at. `confirm`
re-baselines the changed refs at those commits; the server refuses it while a ref is
Missing or changed at a commit you did not pass, and a namespace admin runs it.

A term is found by its name or an alias with case, `-`, `_`, spaces, CamelCase and
plurals folded, so `show Customers` finds `customer`. Where
several terms of one kind answer, the one whose name is written exactly as given is
taken, else the accepted one, else the latest; the others are named on standard error.
Without --kind, a name of one kind takes that kind, and `set` of a name no term has adds
an entity type.

A code ref is `<repo>:<path>#<Symbol>`: the repository as --repo takes it (owner/name, a
remote, an id or a code namespace; left out when the namespace has one repository), the
path from the repository root, and the symbol, left out for a whole file. The server
checks each new ref against the code index of a repository you can read.

`try` prints what agents would be told for a prompt, and with --file then for opening
that file: the exact text, the terms in it and the terms the prompt names but does not
deliver, with why. It reads no memory, so a governed definition that wins over a term
without code refs is not shown.

`set`, `retire` and `restore` print what they would change and send nothing without
--apply; `set` also prints the line agents would read for the term as edited, and fails
as --apply would on a code ref the server refuses. `set` re-sends the stored description,
cardinality and status, so editing a pending term's notes keeps it pending; --code-ref
and --alias replace a list, --add-... and --remove-... change the stored one, and
--no-code-refs and --no-aliases clear it (refs in repositories you cannot read are
kept). `retire` of a pending term rejects it,
and `restore` brings a rejected term back as pending and any other retired term back as
accepted.

`closure` follows one relation the namespace marks transitive from an entity, in one
direction, through the facts recorded in memories, and prints each entity reached with
the chain of facts behind it.

`--json` prints the operation's answer: the term as listed for `show`, for a run without
--apply `{"register_ontology": <the body --apply sends>}`, with `preview` (the try answer
for the term, null from a server that cannot try one) and `new` for `set`, and for
`stale` `{"namespace": ..., "terms": [...]}`, each term as listed with its
`confirm_command`, or null and the `confirm_refusal` that says why the server would refuse
it.

Exit 0 when the command did what it printed, a run without --apply and a prompt that
delivers nothing included; 1 when the server refused or did not apply the call, no term
has the name, or the listing could not read every code ref a code ref change sends back,
a run without --apply included; 2 for a usage error.
"""

from __future__ import annotations

import argparse
import asyncio
import difflib
import json
import re
import sys
from collections.abc import Callable, Coroutine, Mapping, Sequence
from typing import Any

from loom import _checkout, cli_output
from loom.cli_apply import APPLY_HINT, add_apply_flags
from loom.cli_curator import _line, _session, _session_options
from loom.cli_docs_marks import known_roles
from loom.errors import NotAppliedError, NotFound, Overloaded, PreconditionFailed, ValidationError

LIST_OP = "namespace.list_ontology"
REGISTER_OP = "namespace.register_ontology"
CONFIRM_OP = "namespace.confirm_ontology"
TRAVERSE_OP = "facts.traverse"
TRY_OP = "namespace.try_ontology"
KINDS = ("entity_type", "relation_verb", "attribute")
# A kind as a person reads it, with its article.
KIND_WORD = {"entity_type": "entity type", "relation_verb": "relation", "attribute": "attribute"}
_ARTICLE = {"entity_type": "an", "relation_verb": "a", "attribute": "an"}
# The status words the command takes and prints, and the wire's.
_WIRE_STATUS = {"accepted": "accepted", "pending": "pending", "retired": "tombstoned"}
# The characters of a description the extraction prompt shows.
_DESCRIPTION_SHOWN = 160
_HEADER = ("KIND", "NAME", "STATUS", "DELIVERED", "REFS", "STATE")
_REFS_UNREAD = (
    "the server could not read every code ref the term stores, so a code ref change "
    "could drop the ones it hid; try again when it can"
)
# A ref's state and change as a person reads them, the dashboard's words.
STATE_WORD = {
    "pending": "waiting for a check",
    "current": "current",
    "renamed": "renamed",
    "changed": "changed",
    "missing": "missing",
    "unresolved": "not resolved",
}
CHANGE_WORD = {
    "signature": "signature change",
    "members": "member change",
    "columns": "column change",
}
_STALE = ("renamed", "changed", "missing")
ONTOLOGY_TEXT = {
    "cli.ontology_needs_admin": "confirming this needs admin on {namespace}; ask an admin of it",
    "cli.ontology_missing": (
        "Code ref {ref} is Missing; remove or replace it first: edit it in Structure, or run "
        "`{command}`."
    ),
    "cli.ontology_hidden": (
        "A changed ref is in a repository you cannot read; an admin who can read it confirms it."
    ),
    "cli.ontology_still_stale": (
        "{name} is still possibly stale: editing keeps a Changed ref's flag; read the change "
        "with `{show}` and confirm it."
    ),
}
# Seconds a confirm waits before its one retry when the server names none.
_BUSY_WAIT_S = 10.0
# The fields of a register body that make the line a try of the term renders.
_TRY_FIELDS = (
    "kind",
    "name",
    "status",
    "description",
    "usage_notes",
    "code_refs",
    "transitive",
    "aliases",
)
# Why agents would not be told a term, as the try answer's `why` says it.
_NOT_DELIVERED = {
    "pending": "it is pending; accept it",
    "retired": "it is retired",
    "no_notes_or_refs": "it has no usage notes or code refs",
    "delivery_off": "delivery is off on this server",
    "over_cap": "it is past the delivery limit (vocabulary_entries_max)",
    "over_budget": "its line is longer than a prompt's block holds",
}
# A term a prompt names but does not deliver, in a few words.
_LEFT_OUT = {
    "common_word_guard": "common word",
    "over_budget": "over the budget",
    "entry_cap": "past the 5-term limit",
}
_DELIVERY_OFF = "Delivery is off on this server (vocabulary_section_tokens is 0)"
_NO_TRY = "this server cannot try a prompt yet"
_OLDER_SERVER_ALIASES = (
    "this server cannot store an entity type's aliases yet; try again after the upgrade"
)
_OLDER_SERVER_CLOSURE = "this server cannot follow one relation yet"
_OLDER_SERVER_CONFIRM = "this server cannot confirm a term yet; try again after the upgrade"
# facts.traverse's bound on max_nodes.
_NODES_MAX = 5000
_CLOSURE_HELP = (
    "Follows one transitive relation through the facts recorded in memories, not code\n"
    "imports: for code dependencies use code.impact or code.callers."
)


class _Stop(Exception):
    """A command that ends with `why` on standard error and the exit `code`: 2 for a
    command line the parser took that cannot run, 1 for a term that is not there or a
    refusal the command words itself, 0 for nothing to do."""

    def __init__(self, code: int, why: str) -> None:
        super().__init__(why)
        self.code, self.why = code, why


def add_parser(sub: Any) -> None:
    p = sub.add_parser(
        "ontology",
        help="list, read and edit a namespace's team vocabulary terms",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    actions = p.add_subparsers(dest="action", required=True)
    listing = _action(actions, "list", "one line per term")
    listing.add_argument("--kind", choices=KINDS, metavar="KIND", help=_KIND_HELP)
    statuses = listing.add_mutually_exclusive_group()
    statuses.add_argument(
        "--status", choices=tuple(_WIRE_STATUS), help=_STATUS_HELP + " (default: every status)"
    )
    statuses.add_argument(
        "--retired",
        dest="status",
        action="store_const",
        const="retired",
        help="only retired and rejected terms: --status retired",
    )
    listing.add_argument("--stale", action="store_true", help="only the possibly stale terms")
    show = _action(actions, "show", "every field of one term")
    _name_arguments(show, "the term, or KIND/NAME")
    setting = _action(actions, "set", "add a term or change its fields; a dry run without --apply")
    _name_arguments(setting, "the term; a name no term has adds one")
    _set_arguments(setting)
    add_apply_flags(setting, sends="register the term")
    _action(actions, "stale", "each possibly stale term, what changed and how to confirm it")
    confirm = _action(actions, "confirm", "record that a possibly stale term still holds")
    _name_arguments(confirm, "the term")
    confirm.add_argument(
        "--seen",
        action="append",
        required=True,
        metavar="COMMIT",
        help="a commit you read a change at, as `stale` prints it; one per changed ref",
    )
    confirm.add_argument(
        "--note", default="", metavar="TEXT", help="why it still holds, at most 300 characters"
    )
    for verb, help, sends in (
        ("retire", "retire a term, or reject a pending one", "retire the term"),
        ("restore", "bring a retired or rejected term back", "restore the term"),
    ):
        action = _action(actions, verb, f"{help}; a dry run without --apply")
        _name_arguments(action, "the term")
        add_apply_flags(action, sends=sends)
    _closure_arguments(
        _action(
            actions,
            "closure",
            "what one transitive relation reaches from an entity, with the facts behind each",
            description=f"{_CLOSURE_HELP}\n\n{__doc__}",
        )
    )
    trying = _action(actions, "try", "what agents are told for a prompt, then a file read")
    trying.add_argument("prompt", nargs="?", default="", metavar="PROMPT", help="the prompt")
    trying.add_argument(
        "--file", default="", metavar="PATH", help="a repository-relative path an agent opens"
    )
    trying.add_argument(
        "--repo",
        default="",
        metavar="R",
        type=_checkout.without_user_info,
        help="the repository of --file (default: the namespace's one repository you can read)",
    )


_KIND_HELP = "the term's kind as KIND prints it: entity_type, relation_verb or attribute"
_STATUS_HELP = (
    "accepted, pending or retired (retired: retired and rejected terms, which the wire "
    "calls tombstoned)"
)


def _action(
    actions: Any, name: str, help: str, *, description: str | None = __doc__
) -> argparse.ArgumentParser:
    p: argparse.ArgumentParser = actions.add_parser(
        name,
        help=help,
        description=description,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--namespace", metavar="NS", help="the namespace (default: the session's)")
    p.add_argument("--json", action="store_true", help="print the operation's answer")
    _session_options(p)
    return p


def _name_arguments(p: argparse.ArgumentParser, help: str) -> None:
    p.add_argument("name", metavar="NAME", help=help)
    p.add_argument("--kind", choices=KINDS, metavar="KIND", help=_KIND_HELP)


def _set_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--description",
        metavar="TEXT",
        help="what the name means; the extraction prompt shows its first 160 characters",
    )
    p.add_argument(
        "--usage-notes",
        metavar="TEXT",
        help='operational facts about the term, at most 300 characters; "" clears them',
    )
    refs = p.add_argument_group("code refs, each <repo>:<path>#<Symbol>")
    refs.add_argument("--code-ref", action="append", metavar="REF", help="replace the refs")
    refs.add_argument("--add-code-ref", action="append", metavar="REF", help="add a ref")
    refs.add_argument("--remove-code-ref", action="append", metavar="REF", help="remove a ref")
    refs.add_argument("--no-code-refs", action="store_true", help="clear the refs you can read")
    aliases = p.add_argument_group("aliases: other names of the term")
    aliases.add_argument("--alias", action="append", metavar="ALIAS", help="replace the aliases")
    aliases.add_argument("--add-alias", action="append", metavar="ALIAS", help="add an alias")
    aliases.add_argument(
        "--remove-alias", action="append", metavar="ALIAS", help="remove a stored alias"
    )
    aliases.add_argument("--no-aliases", action="store_true", help="clear the aliases")
    flag = p.add_mutually_exclusive_group()
    flag.add_argument(
        "--transitive",
        dest="transitive",
        action="store_const",
        const=True,
        help="a relation only: A r B and B r C imply A r C",
    )
    flag.add_argument(
        "--no-transitive",
        dest="transitive",
        action="store_const",
        const=False,
        help="not transitive",
    )
    p.add_argument(
        "--status",
        choices=tuple(_WIRE_STATUS),
        help=_STATUS_HELP + " (default: the stored status; accepted for a new term)",
    )


def _nodes_max(text: str) -> int:
    value = int(text)
    if not 1 <= value <= _NODES_MAX:
        raise argparse.ArgumentTypeError(f"between 1 and {_NODES_MAX}")
    return value


def _closure_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument("relation", metavar="RELATION", help="a relation marked transitive")
    p.add_argument(
        "--from", dest="seed", metavar="ENTITY", required=True, help="the entity to start at"
    )
    p.add_argument(
        "--direction",
        choices=("out", "in"),
        default="out",
        help="out: what ENTITY reaches; in: what reaches ENTITY (default: out)",
    )
    p.add_argument(
        "--max-hops", type=int, choices=range(1, 5), metavar="H", help="1 to 4 (default: 4)"
    )
    p.add_argument(
        "--max-nodes",
        type=_nodes_max,
        metavar="N",
        help=f"the most entities listed, up to {_NODES_MAX} (default: 400)",
    )
    p.add_argument("--as-of", metavar="TIME", help="follow only the facts valid at that time")


def status_word(entry: Mapping[str, Any]) -> str:
    """The status a person reads: a tombstoned term is retired, or rejected when it was
    never accepted."""
    status = str(entry.get("status") or "")
    if status != "tombstoned":
        return status
    return "rejected" if entry.get("rejected") else "retired"


def _kind_word(kind: object) -> str:
    return KIND_WORD.get(str(kind), str(kind))


def _refs_cell(entry: Mapping[str, Any]) -> str:
    shown, hidden = len(entry.get("code_refs") or ()), int(entry.get("code_refs_hidden") or 0)
    if not shown and not hidden:
        return "-"
    return f"{shown} (+{hidden} hidden)" if hidden else str(shown)


def _state_cell(entry: Mapping[str, Any]) -> str:
    """possibly stale, else waiting while a ref waits for its first check, else current;
    not resolved added where a ref's code could not be found; - with no ref you can read
    and none stale."""
    states = {str(r.get("state")) for r in entry.get("refs") or () if isinstance(r, Mapping)}
    words = []
    if entry.get("possibly_stale"):
        words.append("possibly stale")
    elif "pending" in states:
        words.append("waiting")
    elif states - {"unresolved"}:
        words.append("current")
    if "unresolved" in states:
        words.append("not resolved")
    return ", ".join(words) or "-"


def _delivered_cell(entry: Mapping[str, Any]) -> str:
    """yes or no; '-' from a server that does not say."""
    if "delivered" not in entry:
        return "-"
    return "yes" if entry["delivered"] else "no"


def render_list(answer: Mapping[str, Any], *, stale: bool = False) -> str:
    """The table, then what keeps the namespace's terms from agents, when the answer's
    `delivery` says so."""
    entries = [e for e in answer.get("entries") or () if isinstance(e, Mapping)]
    if stale:
        entries = [e for e in entries if e.get("possibly_stale")]
    if not entries:
        what = "possibly stale term" if stale else "term"
        return f"No {what} in {_line(answer.get('namespace'))}."
    cells = [_HEADER] + [
        (
            _line(e.get("kind")),
            _line(e.get("name")),
            status_word(e),
            _delivered_cell(e),
            _refs_cell(e),
            _state_cell(e),
        )
        for e in entries
    ]
    widths = [max(len(row[i]) for row in cells) for i in range(len(_HEADER))]
    lines = [
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in cells
    ]
    delivery = answer.get("delivery") or {}
    if delivery.get("enabled") is False:
        lines.append(f"{_DELIVERY_OFF}; an operator turns it on.")
    elif capped := int(delivery.get("capped") or 0):
        lines.append(
            f"{capped} deliverable {'term is' if capped == 1 else 'terms are'} past "
            "vocabulary_entries_max and not delivered; retire some, or ask an operator to "
            "raise the limit."
        )
    return "\n".join(lines)


def render_show(entry: Mapping[str, Any], confirm: str = "") -> str:
    """Every field of a term that holds a value, one per line under its heading line; each
    code ref with its state and what changed, the last confirmation, and `confirm`, the
    confirm line of a possibly stale term."""
    lines = [f"{_kind_word(entry.get('kind'))} {_line(entry.get('name'))} ({status_word(entry)})"]

    def field(label: str, value: object) -> None:
        if value not in (None, "", [], False):
            lines.append(f"  {label}: {_line(value)}")

    field("description", entry.get("description"))
    field("usage notes", entry.get("usage_notes"))
    field("aliases", ", ".join(entry.get("aliases") or ()))
    hidden = int(entry.get("code_refs_hidden") or 0)
    if refs := [r for r in entry.get("refs") or () if isinstance(r, Mapping)]:
        lines.append("  code refs:")
        lines += [f"    {line}" for r in refs for line in _ref_lines(r)]
        if hidden:
            lines.append(f"    +{hidden} in repositories you cannot read")
    else:
        shown = ", ".join(entry.get("code_refs") or ())
        if hidden:
            shown = f"{shown} (+{hidden} in repositories you cannot read)".lstrip()
        field("code refs", shown)
    field("last confirmed", _confirmation(refs))
    field("cardinality", entry.get("cardinality"))
    if entry.get("kind") == "relation_verb":
        field("transitive", "yes" if entry.get("transitive") else "")
        field("inverse", entry.get("inverse"))
        field("direction", entry.get("direction"))
        field("authority class", entry.get("authority_class"))
        field("from types", ", ".join(entry.get("from_types") or ()))
        field("to types", ", ".join(entry.get("to_types") or ()))
        attributes = [a.get("name") for a in entry.get("attributes") or () if isinstance(a, dict)]
        field("attributes", ", ".join(map(str, attributes)))
    if entry.get("origin") == "seed":
        lines.append("  origin: Loom's seed vocabulary, not registered in this namespace")
    else:
        field("changed", f"{entry.get('updated_at')} by {entry.get('created_by') or '-'}")
    if confirm:
        lines.append(f"  {confirm}")
    return "\n".join(lines)


def _ref_lines(ref: Mapping[str, Any]) -> list[str]:
    """A ref with its state and change words, then what changed: where it is now, the
    commit, the signatures or the members before and after."""
    state = str(ref.get("state") or "")
    words = STATE_WORD.get(state, state)
    if change := CHANGE_WORD.get(str(ref.get("change") or "")):
        words += f", {change}"
    lines = [f"{_line(ref.get('ref'))} ({words})"]
    if ref.get("now"):
        lines.append(f"  now: {_line(ref['now'])}")
    if ref.get("commit"):
        lines.append(f"  at commit {_line(str(ref['commit'])[:12])}")
    before, after = ref.get("signature_before") or "", ref.get("signature_now") or ""
    if before != after:
        lines += [f"  - {_line(before)}", f"  + {_line(after)}"]
    was, now = list(ref.get("members_before") or ()), list(ref.get("members_now") or ())
    lines += [f"  - {_line(m)}" for m in was if m not in now]
    lines += [f"  + {_line(m)}" for m in now if m not in was]
    return lines


def _confirmation(refs: Sequence[Mapping[str, Any]]) -> str:
    """The newest confirmation among `refs`: by whom, when, and its note."""
    confirmed = [r for r in refs if r.get("confirmed_at")]
    if not confirmed:
        return ""
    newest = max(confirmed, key=lambda r: str(r["confirmed_at"]))
    said = f"by {newest.get('confirmed_by') or '-'} at {newest['confirmed_at']}"
    return f"{said}: {newest['confirmed_note']}" if newest.get("confirmed_note") else said


def _confirm_argv(entry: Mapping[str, Any], namespace: str) -> list[str] | None:
    """The `loom ontology confirm` words of a possibly stale term, a --seen for each commit
    a readable ref changed at; None where the server would refuse it (`_refusal`)."""
    if _refusal(entry, namespace, []):
        return None
    refs = [r for r in entry.get("refs") or () if r.get("state") in _STALE and r.get("commit")]
    words = ["loom", "ontology", "confirm", str(entry["name"]), "--kind", str(entry["kind"])]
    for commit in dict.fromkeys(str(r["commit"])[:12] for r in refs):
        words += ["--seen", commit]
    return [*words, "--namespace", namespace]


def _refusal(entry: Mapping[str, Any], namespace: str, session: Sequence[str]) -> str:
    """Why the server would refuse to confirm the term: a Missing ref, whose remedy it
    names, or a changed ref in a repository the caller cannot read; "" otherwise."""
    for ref in entry.get("refs") or ():
        if ref.get("state") == "missing":
            remove = ["loom", "ontology", "set", str(entry["name"]), "--kind", str(entry["kind"])]
            remove += ["--remove-code-ref", str(ref["ref"])]
            command = cli_output.printed_command(remove, session, ["--namespace", namespace])
            return ONTOLOGY_TEXT["cli.ontology_missing"].format(
                ref=_line(ref["ref"]), command=command
            )
    if entry.get("stale_hidden"):
        return ONTOLOGY_TEXT["cli.ontology_hidden"]
    return ""


def confirm_line(
    entry: Mapping[str, Any], namespace: str, session: Sequence[str], role: str | None
) -> str:
    """What a reader of a possibly stale term can do: why a confirm would be refused, that
    it needs an admin when the reader's role is known and is not admin, else the confirm
    command; "" for a term that is not possibly stale."""
    if not entry.get("possibly_stale"):
        return ""
    if refused := _refusal(entry, namespace, session):
        return refused
    if role is not None and role != "admin":
        return ONTOLOGY_TEXT["cli.ontology_needs_admin"].format(namespace=_line(namespace))
    argv = _confirm_argv(entry, namespace)
    assert argv is not None  # no refusal
    return cli_output.printed_command(argv[:-2], session, argv[-2:])


async def _role(agent: Any) -> str | None:
    """The caller's role on the agent's namespace when known: None under an admin claim or
    for a role the grants do not show, where the server decides."""
    return (await known_roles(agent, None)).get(agent.namespace)


def _dump(value: object) -> str:
    return json.dumps(value, indent=2, default=str)


def _quoted(text: object) -> str:
    return _line(json.dumps(str(text), ensure_ascii=False))


def _words(name: str) -> str:
    """`name` lower-cased with its separators as spaces: close enough to the server's fold
    to find a typo, which the `names` filter, comparing folded names, does not."""
    return " ".join(re.findall(r"[^\W_]+", name.lower()))


def _kind_of(name: str, given: str | None, terms: Sequence[Mapping[str, Any]]) -> str | None:
    """The kind the command acts on: the one given, else the one kind the terms have;
    None when they have none. Several kinds: a usage error."""
    if given:
        return given
    kinds = list(dict.fromkeys(str(t.get("kind")) for t in terms))
    if len(kinds) > 1:
        named = " and ".join(f"{_ARTICLE.get(k, 'a')} {_kind_word(k)}" for k in kinds)
        raise _Stop(2, f"{_line(name)} is {named}; add --kind")
    return kinds[0] if kinds else None


def _chosen(name: str, terms: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    """The term `name` reaches among `terms` of one kind: the one stored under `name` as
    written, else the accepted one, else the one changed last. The others are named on
    standard error."""
    if not terms:
        return None
    exact = [t for t in terms if t.get("name") == name]
    accepted = [t for t in terms if t.get("status") == "accepted"]
    latest = max(terms, key=lambda t: str(t.get("updated_at") or ""))
    chosen = (exact or accepted or [latest])[0]
    for t in terms:
        if t is not chosen:
            print(f"also matches: {_line(t.get('name'))} ({status_word(t)})", file=sys.stderr)
    return chosen


async def _resolved(
    agent: Any, name: str, kind: str | None
) -> tuple[str | None, Mapping[str, Any] | None, Mapping[str, Any]]:
    """(kind, term) that `name` reaches, the term None when none has the name, and the
    listing of every term, of any status, that `name` names, of `kind` when given."""
    body: dict[str, Any] = {"names": [name], "status": None}
    if kind:
        body["kind"] = kind
    answer: dict[str, Any] = await agent.call(LIST_OP, body)
    terms = [e for e in answer.get("entries") or () if isinstance(e, Mapping)]
    kind = _kind_of(name, kind, terms)
    return kind, _chosen(name, [t for t in terms if t.get("kind") == kind]), answer


async def _existing(agent: Any, args: argparse.Namespace) -> tuple[str, Mapping[str, Any]]:
    """The kind and term `args.name` reaches, said first when the name differs; a stop
    when no term has it."""
    kind, term, _answer = await _resolved(agent, args.name, args.kind)
    if kind is None or term is None:
        raise _Stop(1, f"no term {_line(args.name)} in {_line(agent.namespace)}")
    _using(args, term)
    return kind, term


def _using(args: argparse.Namespace, term: Mapping[str, Any]) -> None:
    """Which term the command reached, when the name given is not the stored one, before
    anything else it prints: on standard error under --json."""
    if term.get("name") == args.name:
        return
    said = f"{_line(args.name)}: using {_kind_word(term.get('kind'))} "
    said += f"{_line(term.get('name'))} ({status_word(term)})."
    print(said, file=sys.stderr if args.json else sys.stdout)


async def _list(args: argparse.Namespace, agent: Any) -> int:
    body: dict[str, Any] = {"status": _WIRE_STATUS[args.status] if args.status else None}
    if args.kind:
        body["kind"] = args.kind
    answer = await agent.call(LIST_OP, body)
    if args.json:
        if args.stale:
            entries = answer.get("entries") or []
            answer = {**answer, "entries": [e for e in entries if e.get("possibly_stale")]}
        print(_dump(answer))
    else:
        print(render_list(answer, stale=args.stale))
    cli_output.print_notes(answer)
    return 0


async def _show(args: argparse.Namespace, agent: Any) -> int:
    name, kind = args.name, args.kind
    prefix, slash, rest = name.partition("/")
    if not kind and slash and prefix in KINDS:
        name, kind = rest, prefix
    _kind, term, answer = await _resolved(agent, name, kind)
    if term is None:
        raise _Stop(1, f"no term {_line(name)} in {_line(agent.namespace)}")
    if args.json:
        print(_dump(term))
    else:
        role = await _role(agent) if term.get("possibly_stale") else None
        session = cli_output.session_words(args)
        print(render_show(term, confirm_line(term, agent.namespace, session, role)))
    cli_output.print_notes(answer)
    return 0


async def _stale(args: argparse.Namespace, agent: Any) -> int:
    """Each possibly stale accepted term: its last confirmation, the refs that changed and
    its confirm line."""
    answer = await agent.call(LIST_OP, {"status": "accepted"})
    terms = [e for e in answer.get("entries") or () if e.get("possibly_stale")]
    session = cli_output.session_words(args)
    if args.json:  # no confirm line is printed, so no role is read
        listed = []
        for t in terms:
            argv = _confirm_argv(t, agent.namespace)
            command = cli_output.shell_command(argv[:-2], session, argv[-2:]) if argv else None
            refusal = _refusal(t, agent.namespace, session) or None
            listed.append({**t, "confirm_command": command, "confirm_refusal": refusal})
        print(_dump({"namespace": agent.namespace, "terms": listed}))
    elif not terms:
        print(f"No possibly stale term in {_line(agent.namespace)}.")
    else:
        print(_stale_blocks(agent.namespace, terms, session, await _role(agent)))
    cli_output.print_notes(answer)
    return 0


def _stale_blocks(
    namespace: str,
    terms: Sequence[Mapping[str, Any]],
    session: Sequence[str],
    role: str | None,
) -> str:
    """One block a possibly stale term: its last confirmation, the refs that changed and
    its confirm line."""
    blocks = []
    for t in terms:
        refs = [r for r in t.get("refs") or () if r.get("state") in _STALE]
        lines = [f"{_kind_word(t.get('kind'))} {_line(t.get('name'))}"]
        if confirmed := _confirmation(t.get("refs") or []):
            lines.append(f"  last confirmed {confirmed}")
        lines += [f"  {line}" for r in refs for line in _ref_lines(r)]
        if t.get("stale_hidden"):
            lines.append("  a changed ref is in a repository you cannot read")
        lines.append(f"  {confirm_line(t, namespace, session, role)}")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


async def _confirm(args: argparse.Namespace, agent: Any) -> int:
    """Confirm the term at the commits given, retrying once while a check of one of its
    repositories holds it. A refusal prints the server's message and each change not
    read."""
    kind, term = await _existing(agent, args)
    name = str(term["name"])
    body = {"kind": kind, "name": name, "seen_commits": args.seen, "note": args.note}
    for attempt in (1, 2):
        try:
            # one retry of its own, after saying so: not the transport's silent ones
            answer = await agent.call(CONFIRM_OP, body, retry={"max_attempts": 1})
            break
        except Overloaded as e:
            if attempt == 2 or (e.detail or {}).get("reason") != "repository_busy":
                raise
            repo = (e.detail or {}).get("repo") or "a repository this term refers to"
            wait = float(e.retry_after_s or _BUSY_WAIT_S)
            print(
                f"A check of {_line(repo)} is running; trying again in {wait:g} s.", file=sys.stderr
            )
            await asyncio.sleep(wait)
        except NotFound as e:
            if e.code == "UNKNOWN_OP":  # a server a release behind
                raise _Stop(1, _OLDER_SERVER_CONFIRM) from e
            raise
        except PreconditionFailed as e:
            unseen = (e.detail or {}).get("unseen") or []
            lines = [
                str((e.detail or {}).get("message") or e),
                *(f"  {_line(u.get('ref'))} at {_line(u.get('commit'))}" for u in unseen),
            ]
            raise _Stop(1, "\n".join(lines)) from e
    if args.json:
        print(_dump(answer))
    elif not answer.get("confirmed"):
        print(f"{_line(name)} is not flagged; nothing to confirm.")
    else:
        commits = ", ".join(_line(str(c)[:12]) for c in answer.get("commits") or ())
        n = int(answer.get("cleared") or 0)
        print(f"Confirmed {_line(name)} at {commits} ({n} {'ref' if n == 1 else 'refs'}).")
    cli_output.print_notes(answer)
    return 0


def _edited(
    args: argparse.Namespace,
    field: str,
    clear: str,
    stored: Sequence[str],
    sent_as: Mapping[str, str],
) -> list[str] | None:
    """The list `set` sends for `field` (`code_ref` or `alias`, whose flag `clear`
    clears it), None when no flag of it was given. `stored` is the stored list in the
    form it is sent back; `sent_as` maps another form a person may type of a stored item
    (a ref's display form) to that one."""
    flag, clear_flag = field.replace("_", "-"), clear.replace("_", "-")
    replace, add, remove = (getattr(args, f"{p}{field}") for p in ("", "add_", "remove_"))
    cleared = getattr(args, clear)
    if replace is not None and cleared:
        raise _Stop(2, f"--{flag} and --{clear_flag} do not combine")
    if (replace is not None or cleared) and (add or remove):
        why = f"--add-{flag} and --remove-{flag} change the stored list"
        raise _Stop(2, f"{why}: not with --{flag} or --{clear_flag}")
    if cleared:
        return []
    if replace is not None:
        return list(dict.fromkeys(sent_as.get(item, item) for item in replace))
    if not add and not remove:
        return None
    removed = {sent_as.get(item, item) for item in remove or ()}
    if missing := [item for item in remove or () if sent_as.get(item, item) not in stored]:
        raise _Stop(2, f"--remove-{flag} {_line(missing[0])}: the term does not store it")
    added = (sent_as.get(item, item) for item in add or ())
    return list(dict.fromkeys([*(item for item in stored if item not in removed), *added]))


def _set_body(
    args: argparse.Namespace, kind: str, term: Mapping[str, Any] | None
) -> dict[str, Any]:
    """The `namespace.register_ontology` body of `set`. A stored term's description,
    cardinality and status are sent back unless a flag changes them: the register replaces
    the first two with what is sent and reads an omitted status as accepted."""
    stored = term or {}
    declared = [str(r) for r in stored.get("code_refs_declared") or ()]
    shown = [str(r) for r in stored.get("code_refs") or ()]
    body: dict[str, Any] = {"kind": kind, "name": str(stored.get("name") or args.name)}
    description = stored.get("description") if args.description is None else args.description
    if description is not None:
        body["description"] = description
    if stored.get("cardinality"):
        body["cardinality"] = stored["cardinality"]
    status = _WIRE_STATUS[args.status] if args.status else stored.get("status")
    if status:
        body["status"] = status
    if args.usage_notes is not None:
        body["usage_notes"] = args.usage_notes
    # A kept ref goes back in its id form, so two repositories of one owner/name never
    # make the server resolve it again.
    refs = _edited(
        args, "code_ref", "no_code_refs", declared, dict(zip(shown, declared, strict=False))
    )
    if refs is not None:
        body["code_refs"] = refs
    aliases = _edited(
        args, "alias", "no_aliases", [str(a) for a in stored.get("aliases") or ()], {}
    )
    if aliases is not None:
        body["aliases"] = aliases
    if args.transitive is not None:
        body["transitive"] = args.transitive
    return body


def _list_changes(label: str, before: Sequence[str], after: Sequence[str]) -> list[str]:
    added = [f"{label}: + {_line(item)}" for item in after if item not in before]
    return added + [f"{label}: - {_line(item)}" for item in before if item not in after]


def _changes(term: Mapping[str, Any] | None, body: Mapping[str, Any]) -> list[str]:
    """One line per field `body` changes, in display form."""
    stored = term or {}
    lines = [
        f"{label}: {_quoted(stored.get(key) or '')} -> {_quoted(body[key])}"
        for label, key in (("description", "description"), ("usage notes", "usage_notes"))
        if key in body and body[key] != (stored.get(key) or "")
    ]
    if "aliases" in body:
        lines += _list_changes("aliases", stored.get("aliases") or [], body["aliases"])
    if "code_refs" in body:
        shown = stored.get("code_refs") or []
        display = dict(zip(stored.get("code_refs_declared") or (), shown, strict=False))
        after = [display.get(ref, ref) for ref in body["code_refs"]]
        lines += _list_changes("code refs", shown, after)
    if "transitive" in body and body["transitive"] != bool(stored.get("transitive")):
        lines.append("transitive: no -> yes" if body["transitive"] else "transitive: yes -> no")
    if term and body.get("status") != term.get("status"):
        lines.append(f"status: {status_word(term)} -> {status_word(body)}")
    return lines


async def _new_term_lines(args: argparse.Namespace, agent: Any, kind: str) -> list[str]:
    """What a dry run of `set` says first for a name no term has: what --apply adds, and
    up to three stored names close to it."""
    status = status_word({"status": _WIRE_STATUS[args.status] if args.status else "accepted"})
    name = _line(args.name)
    line = f"{name} is not registered: --apply adds a new {_kind_word(kind)} {name} ({status})"
    hints = [] if args.kind else ["--kind for another kind"]
    hints += [] if args.status else ["--status pending to hold it"]
    lines = [line + (f"; pass {', or '.join(hints)}." if hints else ".")]
    answer = await agent.call(LIST_OP, {"status": None})
    spellings: dict[str, str] = {}
    for entry in answer.get("entries") or ():
        for spelling in (entry.get("name"), *(entry.get("aliases") or ())):
            spellings.setdefault(_words(str(spelling)), str(entry.get("name")))
    close = difflib.get_close_matches(_words(args.name), list(spellings), n=3, cutoff=0.8)
    if close:
        names = dict.fromkeys(_line(spellings[c]) for c in close)
        lines.append(f"did you mean {', '.join(names)}?")
    return lines


async def _registered(agent: Any, body: Mapping[str, Any]) -> dict[str, Any]:
    """The register's answer. An older server refuses an entity type's aliases as it does
    a relation's fields on another kind: said as what it is. A refused code ref is named
    as sent: its position counts the stored refs too, and a long ref is not quoted."""
    try:
        answer: dict[str, Any] = await agent.call(REGISTER_OP, dict(body))
    except ValidationError as e:
        detail = e.detail or {}
        reason, index = str(detail.get("reason") or ""), detail.get("index")
        refs = body.get("code_refs") or []
        if reason == "relation_fields_on_kind":
            if body.get("kind") == "entity_type" and "aliases" in body:
                raise _Stop(1, _OLDER_SERVER_ALIASES) from e
        elif reason.startswith("ref_") and type(index) is int and 0 < index <= len(refs):
            e.add_note(f"code ref {index} is {_quoted(refs[index - 1])}")
        raise
    return answer


async def _tried(agent: Any, body: Mapping[str, Any]) -> dict[str, Any] | None:
    """The try answer for the term as `body` would leave it, with its refs checked as a
    register checks them (a refusal raises, as --apply would); None from a server without
    the op, which answers its route's 404 with no code."""
    entry = {key: body[key] for key in _TRY_FIELDS if key in body}
    try:
        answer: dict[str, Any] = await agent.call(TRY_OP, {"entry": entry})
    except NotFound as e:
        if (e.detail or {}).get("code"):
            raise
        return None
    return answer


def _code_forms(word: str) -> str:
    """How a prompt writes `word` as code, which the common-word guard lets match."""
    return f"(`{word}`, {word[:1].upper()}{word[1:]} mid-sentence, {word}.id)"


def _preview_lines(name: str, kind: str, answer: Mapping[str, Any]) -> list[str]:
    """The line agents would read for the term, its tokens, why they would not be told it,
    and the common-word sentence when only code names it."""
    preview = answer.get("preview") or {}
    budget = int(answer.get("budget_tokens") or 0)
    tokens = int(preview.get("tokens") or 0)
    held = (
        f"{tokens} of the {budget} tokens a prompt's block holds" if budget else f"{tokens} tokens"
    )
    lines = [f"line ({held}): {_line(preview.get('line'))}"]
    if not preview.get("delivered", True):
        why = str(preview.get("why") or "")
        lines.append(f"not delivered: {_NOT_DELIVERED.get(why, _line(why))}")
    if preview.get("code_only"):
        files = " or the agent opens one of its files" if preview.get("code_refs") else ""
        said = f"{_line(name)} is a common word: agents get this line when a prompt writes it "
        said += f"as code {_code_forms(_line(name))}{files}. To match it in plain prose, "
        if kind == "attribute":
            said += "register it as an attribute named in two or more words."
        else:
            said += "add an alias of two or more words (--add-alias)."
        lines.append(said)
    return lines


async def _set(args: argparse.Namespace, agent: Any) -> int:
    kind, term, listing = await _resolved(agent, args.name, args.kind)
    kind = kind or "entity_type"
    if term is not None:
        _using(args, term)
    edits_refs = args.code_ref is not None or args.no_code_refs
    edits_refs = edits_refs or args.add_code_ref or args.remove_code_ref
    hid = term is not None and term.get("code_refs_hidden") and listing.get("degraded")
    if hid and edits_refs:
        # A hidden ref may be one the register reads, and drops when it is not sent back;
        # the dry run could not show that either.
        cli_output.print_notes(listing)
        raise _Stop(1, _REFS_UNREAD)
    body = _set_body(args, kind, term)
    if args.dry_run:
        tried = await _tried(agent, body)
        if args.json:
            print(_dump({"register_ontology": body, "preview": tried, "new": term is None}))
            cli_output.print_notes(listing)
            return 0
        lines = await _new_term_lines(args, agent, kind) if term is None else []
        lines += _changes(term, body) or ["no change"]
        description = body.get("description") or ""
        stored = (term or {}).get("description") or ""
        if len(description) > _DESCRIPTION_SHOWN and description != stored:
            lines.append(
                f"agents read its first {_DESCRIPTION_SHOWN} characters; "
                "put operational detail in --usage-notes"
            )
        if tried is not None:
            lines += _preview_lines(str(body["name"]), kind, tried)
        print("\n".join([*lines, APPLY_HINT]))
        cli_output.print_notes(listing)
        return 0
    answer = await _registered(agent, body)
    if args.json:
        print(_dump({"new": term is None, **answer}))
    else:
        entry = answer.get("entry") or answer
        verb = "Added" if term is None else "Registered"
        line = f"{verb} {_kind_word(kind)} {_line(body['name'])} ({status_word(entry)})."
        if states := entry.get("refs"):
            shown = (
                f"{_line(r.get('ref'))} ({STATE_WORD.get(r.get('state'), '')})" for r in states
            )
            line += f" Code: {', '.join(shown)}"
        elif refs := entry.get("code_refs"):
            line += f" Code: {', '.join(map(_line, refs))}"
        print(line)
        if entry.get("possibly_stale"):
            print(_still_stale(args, agent, entry, await _role(agent)))
    cli_output.print_notes(listing, answer)
    return 0


def _still_stale(
    args: argparse.Namespace, agent: Any, entry: Mapping[str, Any], role: str | None
) -> str:
    """What `set --apply` says of a term the edit left possibly stale, and its confirm
    line."""
    session = cli_output.session_words(args)
    show = ["loom", "ontology", "show", str(entry["name"]), "--kind", str(entry["kind"])]
    show_cmd = cli_output.printed_command(show, session, ["--namespace", agent.namespace])
    said = ONTOLOGY_TEXT["cli.ontology_still_stale"].format(
        name=_line(entry["name"]), show=show_cmd
    )
    return f"{said}\n{confirm_line(entry, agent.namespace, session, role)}"


async def _retire_or_restore(args: argparse.Namespace, agent: Any) -> int:
    """`retire` or `restore`: a register of the stored term with only its status changed.
    The description and cardinality are sent back, as the register replaces them; the
    vocabulary fields are left out, which keeps them."""
    kind, term = await _existing(agent, args)
    name, restore = str(term["name"]), args.action == "restore"
    if (term.get("status") == "tombstoned") != restore:
        raise _Stop(0, f"{_line(name)} is {status_word(term)}; nothing to {args.action}")
    # A term never accepted comes back pending, so extraction does not read it unreviewed.
    status = ("pending" if term.get("rejected") else "accepted") if restore else "tombstoned"
    body: dict[str, Any] = {
        "kind": kind,
        "name": name,
        "description": term.get("description") or "",
        "status": status,
    }
    if term.get("cardinality"):
        body["cardinality"] = term["cardinality"]
    if args.dry_run:
        said = f"status: {status_word(term)} -> {status_word(body)}\n{APPLY_HINT}"
        print(_dump({"register_ontology": body}) if args.json else said)
        return 0
    answer = await _registered(agent, body)
    if args.json:
        print(_dump(answer))
    elif not restore:
        rejected = (answer.get("entry") or {}).get("rejected")
        then = " (it was pending; restore brings it back as pending)" if rejected else ""
        print(f"{'Rejected' if rejected else 'Retired'} {_line(name)}{then}.")
    elif status == "pending":
        accept = ["loom", "ontology", "set", name, "--kind", kind, "--status", "accepted"]
        accept += ["--namespace", agent.namespace, "--apply"]
        command = cli_output.printed_command(accept, cli_output.session_words(args))
        print(f"Restored {_line(name)} as pending; accept it with `{command}`.")
    else:
        print(f"Restored {_line(name)}.")
    cli_output.print_notes(answer)
    return 0


def render_closure(answer: Mapping[str, Any], seed: str, relation: str, direction: str) -> str:
    """What a closure reached, as a tree: each entity under the one it was reached from,
    with the chain of facts behind it, written in the facts' own direction."""
    seed, relation = _line(seed), _line(relation)
    nodes = [n for n in answer.get("nodes") or () if isinstance(n, Mapping)]
    if not nodes:
        if direction == "out":
            return f"{seed} reaches nothing by {relation}."
        return f"Nothing reaches {seed} by {relation}."
    head = f"What {seed} reaches" if direction == "out" else f"What reaches {seed}"
    lines = [f"{head} by {relation} (facts recorded in memories):"]
    arrow = f" -{relation}-> "
    for node in _tree(nodes):
        path = [_line(name) for name in node.get("path") or ()]
        chain = arrow.join(path if direction == "out" else reversed(path))
        lines.append(f"{'  ' * int(node.get('hop') or 1)}{_line(node.get('entity'))}  via: {chain}")
    if answer.get("truncated"):
        lines.append(f"Stopped at {len(nodes)} nodes; raise --max-nodes (up to {_NODES_MAX}).")
    return "\n".join(lines)


def _tree(nodes: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """`nodes` depth first: each after the node its path reaches it from (`path[-2]`), a
    first hop after the seed."""
    children: dict[str, list[Mapping[str, Any]]] = {}
    for node in nodes:
        path: Sequence[Any] = node.get("path") or ()
        parent = str(path[-2]) if int(node.get("hop") or 1) > 1 and len(path) > 1 else ""
        children.setdefault(parent, []).append(node)
    ordered: list[Mapping[str, Any]] = []

    def visit(parent: str) -> None:
        for node in children.pop(parent, ()):
            ordered.append(node)
            visit(str(node.get("entity")))

    visit("")
    # A node whose parent is not listed still prints, after the tree.
    return ordered + [n for rest in children.values() for n in rest]


async def _closure(args: argparse.Namespace, agent: Any) -> int:
    body: dict[str, Any] = {
        "seed_entity": args.seed,
        "relations": [args.relation],
        "closure": args.direction,
    }
    # Sent only when given: a closure walks 4 hops and lists 400 nodes by default.
    for field, value in (
        ("max_hops", args.max_hops),
        ("max_nodes", args.max_nodes),
        ("as_of", args.as_of),
    ):
        if value is not None:
            body[field] = value
    try:
        answer = await agent.call(TRAVERSE_OP, body)
    except NotAppliedError as e:
        raise _Stop(1, _OLDER_SERVER_CLOSURE) from e
    if args.json:
        print(_dump(answer))
    else:
        print(render_closure(answer, args.seed, args.relation, args.direction))
    cli_output.print_notes(answer)
    return 0


def _how(tried: Mapping[str, Any]) -> str:
    why = str(tried.get("why") or "")
    if why == "file":
        return "points at this file"
    return f"its alias {_line(why.removeprefix('alias:'))}" if why != "name" else "its name"


def _names(entries: Sequence[Mapping[str, Any]]) -> str:
    return ", ".join(_line(e.get("name")) for e in entries)


def _terms_word(n: int) -> str:
    return "1 term" if n == 1 else f"{n} terms"


def _try_summary(answer: Mapping[str, Any], prompted: bool, path: str) -> list[str]:
    """The lines that say what the try found: the prompt's, then the file's."""
    matched, skipped = answer.get("matched") or [], answer.get("skipped") or []
    files = answer.get("file_matched") or []
    lines = []
    if prompted:
        left = ", ".join(f"{_line(s.get('name'))} ({_left_out(s)})" for s in skipped)
        if matched:
            verb = "matches" if len(matched) == 1 else "match"
            line = f"{_terms_word(len(matched))} {verb}: {_names(matched)} "
            line += f"({answer.get('tokens')} of {answer.get('budget_tokens')} tokens)"
            lines.append(line + (f"; {len(skipped)} left out: {left}." if skipped else "."))
        elif skipped:
            lines.append(f"No term is delivered; {len(skipped)} left out: {left}.")
        else:
            lines.append("No term matches this prompt.")
    if path and prompted:
        adds = f"{_terms_word(len(files))}: {_names(files)}" if files else "no term"
        lines.append(f"Opening {_line(path)} then adds {adds}.")
    elif path and files:
        verb = "points" if len(files) == 1 else "point"
        lines.append(f"{_terms_word(len(files))} {verb} at {_line(path)}: {_names(files)}.")
    elif path:
        lines.append(f"No term points at {_line(path)}.")
    return lines


def _left_out(skip: Mapping[str, Any]) -> str:
    """Why a skipped term is left out, in a few words; a reason this client does not know
    (a newer server's) as the server wrote it."""
    reason = str(skip.get("reason") or "")
    return _LEFT_OUT.get(reason) or _line(reason)


def _skip_line(skip: Mapping[str, Any], budget: int, remedy: Callable[[str, str], str]) -> str:
    """A term the prompt names but does not deliver, with why in words; a common word's
    names the key the guard held and, when no other name matches prose, the remedy."""
    name = _line(skip.get("name"))
    reason = skip.get("reason")
    if reason == "over_budget":
        return f"{name}: over the {budget}-token budget of a prompt"
    if reason == "entry_cap":
        return f"{name}: past the 5-term limit of a prompt"
    if reason != "common_word_guard":
        return f"{name}: {_left_out(skip)}"
    why = str(skip.get("why") or "name")
    key = name if why == "name" else _line(why.removeprefix("alias:"))
    said = f"{key} is a common word: it matches only written as code {_code_forms(key)}"
    if not skip.get("code_only"):
        return f"{said}; in plain prose, a prompt names {name} by another of its names."
    kind = str(skip.get("id") or "").partition("/")[0]
    said += f". To match {name} in plain prose, "
    if kind == "attribute":
        return said + "register it as an attribute named in two or more words."
    command = remedy(str(skip.get("name")), kind)
    return said + f"add an alias of two or more words ({command})."


def render_try(
    answer: Mapping[str, Any], *, prompted: bool, path: str, remedy: Callable[[str, str], str]
) -> str:
    """What a try found, in the dashboard's Try a prompt words: the summary, the block
    after the prompt and the one after opening `path`, each with its terms, then the terms
    left out. `remedy(name, kind)` is the command that adds an alias."""
    if not answer.get("enabled"):
        return f"{_DELIVERY_OFF}."
    if not answer.get("entries"):
        return (
            "This namespace delivers no term yet: give an accepted term usage notes or code refs."
        )
    first = "prompt of a session" if prompted else "file an agent opens in a session"
    lines = [
        *_try_summary(answer, prompted, path),
        f"As the first {first}: nothing was delivered before it.",
    ]
    blocks = []
    if prompted:
        blocks.append(("After this prompt", "text", "matched", "for this prompt"))
    if path:
        opens = f"When the agent {'then ' if prompted else ''}opens {_line(path)}"
        beyond = "for this file beyond what the prompt gave" if prompted else "for this file"
        blocks.append((opens, "file_text", "file_matched", beyond))
    for heading, text, terms, none in blocks:
        lines += ["", f"{heading}:"]
        block = str(answer.get(text) or "")
        lines += [_line(row) for row in block.splitlines()] or [
            f"Agents get no vocabulary text {none}."
        ]
        for tried in answer.get(terms) or ():
            lines.append(
                f"  {_line(tried.get('name'))}: {_how(tried)}, {tried.get('tokens')} tokens"
            )
    if skipped := answer.get("skipped") or []:
        budget = int(answer.get("budget_tokens") or 0)
        lines += ["", "Left out:", *(f"  {_skip_line(s, budget, remedy)}" for s in skipped)]
    lines += [
        "",
        "Governed definitions can win for a term without code refs; this does not search memories.",
    ]
    return "\n".join(lines)


async def _try(args: argparse.Namespace, agent: Any) -> int:
    prompted, path = bool(args.prompt.strip()), args.file.strip()
    if not prompted and not path:
        raise _Stop(2, "give a PROMPT, --file PATH or both")
    # the repository as the server resolves it, as every `--repo` is sent
    repo = _checkout.repo_sent(args.repo) if args.repo else ""
    body = {k: v for k, v in (("prompt", args.prompt), ("file_path", path), ("repo", repo)) if v}
    try:
        answer = await agent.call(TRY_OP, body)
    except NotFound as e:
        if (e.detail or {}).get("code"):
            raise
        raise _Stop(1, _NO_TRY) from e
    session = cli_output.session_words(args)

    def remedy(name: str, kind: str) -> str:
        head = cli_output.printed_command(["loom", "ontology", "set", name, "--kind", kind], [])
        tail = cli_output.printed_command(["--namespace", agent.namespace], session)
        return f'`{head} --add-alias "<two words>" {tail}`'

    print(
        _dump(answer)
        if args.json
        else render_try(answer, prompted=prompted, path=path, remedy=remedy)
    )
    cli_output.print_notes(answer)
    return 0


_RUNNERS: dict[str, Callable[[argparse.Namespace, Any], Coroutine[Any, Any, int]]] = {
    "list": _list,
    "show": _show,
    "set": _set,
    "stale": _stale,
    "confirm": _confirm,
    "retire": _retire_or_restore,
    "restore": _retire_or_restore,
    "closure": _closure,
    "try": _try,
}


def run(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom ontology <action>`. A stop of the command's own prints its line and exits
    with its code; a request that fails raises, as every command's does."""

    async def go() -> int:
        async with _session(args, base_url, defaults_namespace=True) as agent:
            return await _RUNNERS[args.action](args, agent)

    try:
        return asyncio.run(go())
    except _Stop as stop:
        # After anything printed, and on standard error.
        sys.stdout.flush()
        print(f"loom ontology {args.action}: {stop.why}", file=sys.stderr)
        return stop.code
