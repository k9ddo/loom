"""`loom ontology` against a fake server: the list's columns, a name resolved to one term
by kind and by the order of the rules, `set` as a field diff before `--apply` and the body
it sends, `retire` and `restore` by the term's history, a possibly stale term's changes and
its confirm line in `show`, `stale` and `set`, `confirm` with its refusals and its one
retry, `--json` per subcommand, and the exit codes."""

from __future__ import annotations

import json
import shlex
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_ontology, cli_output
from loom.cli_apply import APPLY_HINT

from server.identity.domain.vocabulary_fold import key_text
from tests.unit.test_cli_curator import _wired

LIST = "namespace.list_ontology"
REGISTER = "namespace.register_ontology"
CONFIRM = "namespace.confirm_ontology"
MINE = "namespace.list_mine"
TRY = "namespace.try_ontology"
BILLING = "aaaaaaaaaa"
SHOWN = {BILLING: "acme/billing"}


def _term(
    name: str, kind: str = "entity_type", status: str = "accepted", **fields: Any
) -> dict[str, Any]:
    declared = list(fields.pop("code_refs_declared", []))
    return {
        "kind": kind,
        "name": name,
        "status": status,
        "description": "",
        "cardinality": "",
        "created_by": "admin@example.com",
        "updated_at": "2026-05-01T12:00:00Z",
        "aliases": [],
        "origin": "namespace",
        "usage_notes": "",
        "code_refs": [_shown(r) for r in declared],
        "code_refs_declared": declared,
        "code_refs_hidden": 0,
        "transitive": False,
        "rejected": False,
        **fields,
    }


def _shown(ref: str) -> str:
    repo, _, rest = ref.partition(":")
    return f"{SHOWN.get(repo, repo)}:{rest}"


class Server:
    """namespace.list_ontology over `terms` (the names filter folded as the server folds
    it), and a register that answers the term as sent; `refusal` answers the register
    instead. namespace.try_ontology answers `tried`, or the 404 of a server without the
    route. Records each body sent."""

    def __init__(self, *terms: dict[str, Any]) -> None:
        self.terms = list(terms)
        self.sent: list[tuple[str, dict[str, Any]]] = []
        self.refusal: tuple[int, dict[str, Any]] | None = None
        self.ignored: list[str] = []
        self.degraded: list[str] = []
        # The caller's grants, as namespace.list_mine answers them: none known by default.
        self.roles: list[dict[str, Any]] = []
        # The answers of namespace.confirm_ontology, in order.
        self.confirms: list[httpx.Response] = []
        self.tried: tuple[int, dict[str, Any]] = (404, {"detail": "Not Found"})

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        self.sent.append((op, body))
        if op == LIST:
            return httpx.Response(200, json=self._list(body))
        if op == MINE:
            return httpx.Response(200, json={"rows": self.roles})
        if op == CONFIRM:
            return self.confirms.pop(0)
        if op == TRY:
            return httpx.Response(self.tried[0], json=self.tried[1])
        assert op == REGISTER
        if self.refusal is not None:
            return httpx.Response(self.refusal[0], json=self.refusal[1])
        return httpx.Response(200, json=self._register(body))

    def _list(self, body: dict[str, Any]) -> dict[str, Any]:
        wanted = {key_text(n) for n in body.get("names") or ()}
        entries = [
            t
            for t in self.terms
            if body.get("kind") in (None, t["kind"])
            and body.get("status") in (None, t["status"])
            and (not wanted or wanted & {key_text(n) for n in (t["name"], *t["aliases"])})
        ]
        answer = {"entries": entries, "org": "acme", "namespace": "billing"}
        answer |= {"degraded": self.degraded} if self.degraded else {}
        return answer | ({"ignored_args": self.ignored} if self.ignored else {})

    def _register(self, body: dict[str, Any]) -> dict[str, Any]:
        stored = next(
            (t for t in self.terms if (t["kind"], t["name"]) == (body["kind"], body["name"])),
            None,
        )
        status = body.get("status", "accepted")
        entry = _term(body["name"], body["kind"], status) | (stored or {})
        entry |= {k: body[k] for k in ("description", "usage_notes", "aliases") if k in body}
        entry["status"] = status
        if "code_refs" in body:
            entry["code_refs"] = [_shown(r) for r in body["code_refs"]]
        # Retired without ever being accepted, as far as this fake knows.
        entry["rejected"] = status == "tombstoned" and (
            stored is None or stored["status"] == "pending" or stored["rejected"]
        )
        answer = {
            "registered": True,
            "org": "acme",
            "namespace": "billing",
            "kind": body["kind"],
            "name": body["name"],
            "status": status,
            "previous": stored,
            "entry": entry,
        }
        return answer | ({"ignored_args": self.ignored} if self.ignored else {})

    def bodies(self, op: str) -> list[dict[str, Any]]:
        return [b for o, b in self.sent if o == op]


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[..., Server]:
    def wire(*terms: dict[str, Any]) -> Server:
        return _wired(monkeypatch, tmp_path, Server(*terms))

    return wire


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["ontology", *argv, "--org", "acme", "--namespace", "billing"])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _sent(body: dict[str, Any]) -> dict[str, Any]:
    """A register body without the identity the agent adds."""
    identity = ("org", "namespace", "agent", "user_id", "session_id", "run_id")
    return {k: v for k, v in body.items() if k not in identity}


CUSTOMER = _term(
    "customer",
    description="A paying account.",
    code_refs_declared=[f"{BILLING}:models/customer.py#Customer", f"{BILLING}:models/a.py"],
    code_refs_hidden=1,
    aliases=["client"],
)
RETIRED = _term("customers", status="tombstoned", updated_at="2026-04-01T00:00:00Z")


def test_list_prints_one_line_per_term_of_every_status(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    rejected = _term("draft", status="tombstoned", rejected=True)
    server = wired(CUSTOMER, RETIRED, rejected, _term("closes", "relation_verb", "pending"))
    code, out, err = _run(capsys, "list")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "KIND           NAME       STATUS    DELIVERED  REFS           STATE",
        "entity_type    customer   accepted  -          2 (+1 hidden)  -",
        "entity_type    customers  retired   -          -              -",
        "entity_type    draft      rejected  -          -              -",
        "relation_verb  closes     pending   -          -              -",
    ]
    assert _sent(server.bodies(LIST)[0]) == {"status": None}
    for flags in (["--status", "retired"], ["--retired"]):
        _run(capsys, "list", *flags, "--kind", "entity_type")
        assert _sent(server.bodies(LIST)[-1]) == {"status": "tombstoned", "kind": "entity_type"}
    with pytest.raises(SystemExit) as refused:
        cli.main(["ontology", "list", "--status", "tombstoned"])
    assert refused.value.code == 2


def test_show_takes_the_term_a_name_reaches_and_names_the_others(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(CUSTOMER, RETIRED)
    code, out, err = _run(capsys, "show", "Customer")
    assert code == 0
    assert out.splitlines() == [
        "entity type customer (accepted)",
        "  description: A paying account.",
        "  aliases: client",
        "  code refs: acme/billing:models/customer.py#Customer, acme/billing:models/a.py "
        "(+1 in repositories you cannot read)",
        "  changed: 2026-05-01T12:00:00Z by admin@example.com",
    ]
    assert err == "also matches: customers (retired)\n"
    assert _sent(server.bodies(LIST)[0]) == {"names": ["Customer"], "status": None}
    # The name as written goes first, then the accepted one, then the latest.
    code, out, _ = _run(capsys, "show", "customers", "--json")
    assert json.loads(out) == RETIRED
    code, out, _ = _run(capsys, "show", "entity_type/customers", "--json")
    assert json.loads(out)["name"] == "customers"
    assert _sent(server.bodies(LIST)[-1]) == {
        "names": ["customers"],
        "status": None,
        "kind": "entity_type",
    }
    server.terms = [RETIRED, _term("Customers", status="pending")]
    code, out, err = _run(capsys, "show", "CUSTOMER")
    assert out.startswith("entity type Customers (pending)")
    assert err == "also matches: customers (retired)\n"
    code, out, err = _run(capsys, "show", "invoice")
    assert (code, out, err) == (1, "", "loom ontology show: no term invoice in billing\n")
    # What the listing ignored of a field it was not sent follows the term, on stderr.
    server.ignored = ["kind"]
    code, out, err = _run(capsys, "show", "customers")
    ignored = cli_output.ignored_line({"ignored_args": ["kind"]})
    assert (code, err) == (0, f"also matches: Customers (pending)\n{ignored}\n")


def test_a_name_of_two_kinds_needs_kind(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    wired(CUSTOMER, _term("customer", "relation_verb"))
    code, _, err = _run(capsys, "set", "customer", "--usage-notes", "x")
    assert (code, err) == (
        2,
        "loom ontology set: customer is an entity type and a relation; add --kind\n",
    )
    code, out, _ = _run(capsys, "set", "customer", "--kind", "relation_verb", "--usage-notes", "x")
    assert code == 0 and out.startswith('usage notes: "" -> "x"')


def test_set_prints_a_field_diff_and_sends_nothing_without_apply(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(CUSTOMER, RETIRED)
    code, out, err = _run(
        capsys,
        "set",
        "Customer",
        "--usage-notes",
        "Excludes test accounts (is_test).",
        "--add-code-ref",
        "acme/billing:models/invoice.py#Invoice",
        "--remove-code-ref",
        "acme/billing:models/a.py",
        "--add-alias",
        "account holder",
        "--description",
        "d" * 161,
    )
    assert code == 0
    assert out.splitlines() == [
        "Customer: using entity type customer (accepted).",
        f'description: "A paying account." -> "{"d" * 161}"',
        'usage notes: "" -> "Excludes test accounts (is_test)."',
        "aliases: + account holder",
        "code refs: + acme/billing:models/invoice.py#Invoice",
        "code refs: - acme/billing:models/a.py",
        "agents read its first 160 characters; put operational detail in --usage-notes",
        APPLY_HINT,
    ]
    assert err == "also matches: customers (retired)\n"
    assert server.bodies(REGISTER) == []
    code, out, _ = _run(capsys, "set", "customer", "--usage-notes", "", "--json")
    assert json.loads(out) == {
        "register_ontology": {
            "kind": "entity_type",
            "name": "customer",
            "description": "A paying account.",
            "status": "accepted",
            "usage_notes": "",
        },
        "preview": None,
        "new": False,
    }
    code, out, _ = _run(capsys, "set", "customer", "--alias", "client")
    assert out.splitlines() == ["no change", APPLY_HINT]


def test_set_apply_sends_the_stored_fields_back_with_the_changed_ones(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    pending = _term(
        "invoice",
        status="pending",
        cardinality="",
        code_refs_declared=[f"{BILLING}:models/invoice.py#Invoice"],
    )
    server = wired(pending)
    code, out, err = _run(
        capsys,
        "set",
        "invoice",
        "--usage-notes",
        "Net of tax.",
        "--add-code-ref",
        "acme/billing:models/invoice.py#Invoice",
        "--add-code-ref",
        "acme/billing:models/line.py",
        "--apply",
    )
    assert (code, err) == (0, "")
    # A kept ref goes back in its id form, and the pending term stays pending.
    assert _sent(server.bodies(REGISTER)[0]) == {
        "kind": "entity_type",
        "name": "invoice",
        "description": "",
        "status": "pending",
        "usage_notes": "Net of tax.",
        "code_refs": [f"{BILLING}:models/invoice.py#Invoice", "acme/billing:models/line.py"],
    }
    assert out == (
        "Registered entity type invoice (pending). Code: acme/billing:models/invoice.py#Invoice, "
        "acme/billing:models/line.py\n"
    )
    for flags, sent in (
        (["--no-code-refs"], {"code_refs": []}),
        (
            ["--code-ref", "acme/billing:models/invoice.py#Invoice"],
            {"code_refs": [f"{BILLING}:models/invoice.py#Invoice"]},
        ),
        (["--remove-code-ref", f"{BILLING}:models/invoice.py#Invoice"], {"code_refs": []}),
        (["--no-aliases", "--transitive"], {"aliases": [], "transitive": True}),
        (["--status", "retired"], {"status": "tombstoned"}),
    ):
        code, out, _ = _run(capsys, "set", "invoice", *flags, "--json")
        assert code == 0
        assert {k: json.loads(out)["register_ontology"].get(k) for k in sent} == sent


@pytest.mark.parametrize(
    ("flags", "why"),
    [
        (["--remove-alias", "client"], "--remove-alias client: the term does not store it"),
        (
            ["--code-ref", "x.py", "--no-code-refs"],
            "--code-ref and --no-code-refs do not combine",
        ),
        (
            ["--alias", "a", "--add-alias", "b"],
            "--add-alias and --remove-alias change the stored list: not with --alias or "
            "--no-aliases",
        ),
    ],
)
def test_a_list_flag_that_cannot_apply_is_a_usage_error(
    wired: Callable[..., Server],
    capsys: pytest.CaptureFixture[str],
    flags: list[str],
    why: str,
) -> None:
    server = wired(_term("invoice"))
    code, _, err = _run(capsys, "set", "invoice", *flags)
    assert (code, err) == (2, f"loom ontology set: {why}\n")
    assert server.bodies(REGISTER) == []


def test_set_of_a_new_name_says_what_apply_adds(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(CUSTOMER)
    code, out, _ = _run(capsys, "set", "custmer", "--usage-notes", "x")
    assert code == 0
    assert out.splitlines() == [
        "custmer is not registered: --apply adds a new entity type custmer (accepted); pass "
        "--kind for another kind, or --status pending to hold it.",
        "did you mean customer?",
        'usage notes: "" -> "x"',
        APPLY_HINT,
    ]
    assert _sent(server.bodies(LIST)[-1]) == {"status": None}
    code, out, _ = _run(capsys, "set", "custmer", "--kind", "attribute", "--status", "pending")
    assert out.splitlines()[0] == (
        "custmer is not registered: --apply adds a new attribute custmer (pending)."
    )
    code, out, _ = _run(capsys, "set", "custmer", "--json")
    assert json.loads(out) == {
        "register_ontology": {"kind": "entity_type", "name": "custmer"},
        "preview": None,
        "new": True,
    }
    code, out, _ = _run(capsys, "set", "custmer", "--apply")
    assert (code, out) == (0, "Added entity type custmer (accepted).\n")
    assert _sent(server.bodies(REGISTER)[-1]) == {"kind": "entity_type", "name": "custmer"}
    code, out, _ = _run(capsys, "set", "custmer", "--apply", "--json")
    assert json.loads(out)["new"] is True and json.loads(out)["registered"] is True


def test_retire_and_restore_change_the_status_alone(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(CUSTOMER)
    code, out, _ = _run(capsys, "retire", "customer")
    assert (code, out) == (0, f"status: accepted -> retired\n{APPLY_HINT}\n")
    code, out, _ = _run(capsys, "retire", "customer", "--json")
    assert json.loads(out) == {
        "register_ontology": {
            "kind": "entity_type",
            "name": "customer",
            "description": "A paying account.",
            "status": "tombstoned",
        }
    }
    code, out, _ = _run(capsys, "retire", "customer", "--apply")
    assert (code, out) == (0, "Retired customer.\n")
    # The vocabulary fields are not sent, so the register keeps them.
    assert set(_sent(server.bodies(REGISTER)[-1])) == {"kind", "name", "description", "status"}
    code, _, err = _run(capsys, "restore", "customer")
    assert (code, err) == (0, "loom ontology restore: customer is accepted; nothing to restore\n")
    server.terms = [_term("customer", status="tombstoned")]
    code, out, _ = _run(capsys, "restore", "customer", "--apply")
    assert (code, out) == (0, "Restored customer.\n")
    assert server.bodies(REGISTER)[-1]["status"] == "accepted"


def test_a_pending_term_retired_is_rejected_and_restores_as_pending(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(_term("draft", status="pending"))
    code, out, _ = _run(capsys, "retire", "draft", "--apply")
    assert (code, out) == (
        0,
        "Rejected draft (it was pending; restore brings it back as pending).\n",
    )
    server.terms = [_term("draft", status="tombstoned", rejected=True)]
    code, out, _ = _run(capsys, "restore", "draft", "--apply")
    assert server.bodies(REGISTER)[-1]["status"] == "pending"
    assert out == (
        "Restored draft as pending; accept it with `loom ontology set draft --kind entity_type "
        "--status accepted --namespace billing --apply --org acme`.\n"
    )


def test_an_older_server_is_said_as_such(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(CUSTOMER)
    server.refusal = (
        422,
        {
            "detail": {
                "code": "VALIDATION_FAILED",
                "message": "Not registered: ... apply to a relation_verb entry only.",
                "reason": "relation_fields_on_kind",
            }
        },
    )
    code, _, err = _run(capsys, "set", "customer", "--add-alias", "patron", "--apply")
    assert (code, err) == (
        1,
        "loom ontology set: this server cannot store an entity type's aliases yet; try again "
        "after the upgrade\n",
    )
    # A field the server did not apply is reported, never as a success.
    server.refusal, server.ignored = None, ["usage_notes"]
    code, out, err = _run(capsys, "set", "customer", "--usage-notes", "x", "--apply")
    assert (code, out) == (1, "")
    assert err == (
        "loom ontology: not applied by this server: usage_notes; the server stored the call "
        "without it\n"
    )


def test_a_refused_code_ref_is_named_as_sent(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """The position counts the two stored refs sent first, and a ref too long to quote is
    not in the message: the line under it names the ref the user typed."""
    server = wired(CUSTOMER)
    long = "acme/billing:" + "\u00e9" * 900 + ".py"
    server.refusal = (
        422,
        {
            "detail": {
                "code": "VALIDATION_FAILED",
                "message": "Not registered: code ref 3 (name not shown): not in 'acme/billing'.",
                "reason": "ref_path_missing",
                "index": 3,
                "text": long,
            }
        },
    )
    code, out, err = _run(capsys, "set", "customer", "--add-code-ref", long, "--apply")
    assert _sent(server.bodies(REGISTER)[0])["code_refs"][2] == long
    assert (code, out) == (1, "")
    assert err == (
        "loom ontology: [VALIDATION_FAILED] Not registered: code ref 3 (name not shown): "
        "not in 'acme/billing'.\n"
        "  reason: ref_path_missing\n"
        f'  code ref 3 is "{long}"\n'
    )


def test_a_degraded_listing_refuses_a_code_ref_edit_and_says_why(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """A listing that could not read the repository registry shows no stored ref: a list
    sent from it would drop every stored one the register reads, and a dry run would
    show less than the change."""
    server = wired(CUSTOMER | {"code_refs": [], "code_refs_declared": [], "code_refs_hidden": 3})
    server.degraded = ["identity: repo_registry_unread"]
    for flags in (
        ["--add-code-ref", "acme/billing:x.py", "--apply"],
        ["--remove-code-ref", "x", "--apply"],
        ["--code-ref", "acme/billing:x.py", "--apply"],
        ["--no-code-refs", "--apply"],
        ["--add-code-ref", "acme/billing:x.py"],
    ):
        code, out, err = _run(capsys, "set", "customer", *flags)
        assert (code, out) == (1, ""), flags
        assert err == (
            "degraded: identity: repo_registry_unread\nloom ontology set: the server could "
            "not read every code ref the term stores, so a code ref change could drop the "
            "ones it hid; try again when it can\n"
        )
    assert server.bodies(REGISTER) == []
    # A term that hides no ref has none to drop, whatever else the listing could not read.
    server.terms = [CUSTOMER | {"code_refs_hidden": 0}]
    code, _, _ = _run(capsys, "set", "customer", "--add-code-ref", "acme/billing:x.py")
    assert code == 0
    # Another field is sent without the refs, so the stored ones stay; the note follows.
    code, out, err = _run(capsys, "set", "customer", "--usage-notes", "x", "--apply")
    assert code == 0 and "code_refs" not in _sent(server.bodies(REGISTER)[0])
    assert err == "degraded: identity: repo_registry_unread\n"


def test_help_and_output_say_term_never_entry(capsys: pytest.CaptureFixture[str]) -> None:
    for action in ("list", "show", "set", "stale", "confirm", "retire", "restore", "try"):
        with pytest.raises(SystemExit):
            cli.main(["ontology", action, "--help"])
        text = capsys.readouterr().out
        assert "entry" not in text.replace("--kind", "")
        assert "register the term" in text or action != "set"


TRAVERSE = "facts.traverse"


class Walks:
    """facts.traverse answering `answer`; `ignored` names the fields an older server did
    not apply, `refusal` answers instead. Records each body sent."""

    def __init__(self, answer: dict[str, Any]) -> None:
        self.answer = answer
        self.ignored: list[str] = []
        self.refusal: dict[str, Any] | None = None
        self.sent: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.path == f"/v1/{TRAVERSE}"
        self.sent.append(_sent(json.loads(request.content)))
        if self.refusal is not None:
            return httpx.Response(422, json={"detail": self.refusal})
        return httpx.Response(200, json=self.answer | {"ignored_args": self.ignored})


def _reached(entity: str, *path: str) -> dict[str, Any]:
    return {"entity": entity, "hop": len(path) - 1, "path": list(path)}


# What checkout reaches by depends_on, as the server lists it: by hop, then name.
REACHED = {
    "seed": "checkout",
    "nodes": [
        _reached("cart", "checkout", "cart"),
        _reached("ledger", "checkout", "ledger"),
        _reached("pricing", "checkout", "cart", "pricing"),
        _reached("tax", "checkout", "cart", "pricing", "tax"),
    ],
    "truncated": False,
}


@pytest.fixture
def walks(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Callable[..., Walks]:
    def wire(answer: dict[str, Any]) -> Walks:
        return _wired(monkeypatch, tmp_path, Walks(answer))

    return wire


def test_closure_prints_a_tree_with_the_facts_behind_each_entity(
    walks: Callable[..., Walks], capsys: pytest.CaptureFixture[str]
) -> None:
    server = walks(REACHED)
    code, out, err = _run(capsys, "closure", "depends_on", "--from", "checkout")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "What checkout reaches by depends_on (facts recorded in memories):",
        "  cart  via: checkout -depends_on-> cart",
        "    pricing  via: checkout -depends_on-> cart -depends_on-> pricing",
        "      tax  via: checkout -depends_on-> cart -depends_on-> pricing -depends_on-> tax",
        "  ledger  via: checkout -depends_on-> ledger",
    ]
    # No max_hops, max_nodes or as_of unless given: a closure's own defaults apply.
    assert server.sent == [
        {"seed_entity": "checkout", "relations": ["depends_on"], "closure": "out"}
    ]
    flags = ("--max-hops", "2", "--max-nodes", "50", "--as-of", "2026-01-01T00:00:00Z")
    _run(capsys, "closure", "depends_on", "--from", "checkout", "--direction", "in", *flags)
    assert server.sent[-1] == {
        "seed_entity": "checkout",
        "relations": ["depends_on"],
        "closure": "in",
        "max_hops": 2,
        "max_nodes": 50,
        "as_of": "2026-01-01T00:00:00Z",
    }


def test_closure_in_writes_each_chain_in_the_facts_direction(
    walks: Callable[..., Walks], capsys: pytest.CaptureFixture[str]
) -> None:
    walks(
        {
            "seed": "checkout",
            "nodes": [
                _reached("tax", "checkout", "tax"),
                _reached("pricing", "checkout", "tax", "pricing"),
            ],
            "truncated": True,
        }
    )
    code, out, _ = _run(capsys, "closure", "depends_on", "--from", "checkout", "--direction", "in")
    assert code == 0
    assert out.splitlines() == [
        "What reaches checkout by depends_on (facts recorded in memories):",
        "  tax  via: tax -depends_on-> checkout",
        "    pricing  via: pricing -depends_on-> tax -depends_on-> checkout",
        "Stopped at 2 nodes; raise --max-nodes (up to 5000).",
    ]


@pytest.mark.parametrize(
    "direction, line",
    [
        ("out", "checkout reaches nothing by depends_on."),
        ("in", "Nothing reaches checkout by depends_on."),
    ],
)
def test_closure_says_when_nothing_is_reached(
    walks: Callable[..., Walks], capsys: pytest.CaptureFixture[str], direction: str, line: str
) -> None:
    walks({"seed": "checkout", "nodes": [], "truncated": False})
    argv = ("closure", "depends_on", "--from", "checkout", "--direction", direction)
    assert _run(capsys, *argv) == (0, f"{line}\n", "")


def test_closure_json_prints_the_answer(
    walks: Callable[..., Walks], capsys: pytest.CaptureFixture[str]
) -> None:
    walks(REACHED)
    code, out, _ = _run(capsys, "closure", "depends_on", "--from", "checkout", "--json")
    assert code == 0 and json.loads(out)["nodes"] == REACHED["nodes"]


def test_closure_on_an_older_server_or_a_refused_relation_exits_1(
    walks: Callable[..., Walks], capsys: pytest.CaptureFixture[str]
) -> None:
    # Fails when an older server's plain walk, which ignored `closure`, prints as the
    # closure.
    server = walks(REACHED)
    server.ignored = ["closure"]
    code, out, err = _run(capsys, "closure", "depends_on", "--from", "checkout")
    assert (code, out) == (1, "")
    assert err == "loom ontology closure: this server cannot follow one relation yet\n"
    server.ignored, server.refusal = (
        [],
        {
            "code": "VALIDATION_FAILED",
            "message": "relation calls is not marked transitive in namespace billing; ...",
            "reason": "relation_not_transitive",
        },
    )
    code, out, err = _run(capsys, "closure", "calls", "--from", "checkout")
    assert (code, out) == (1, "")
    assert err == (
        "loom ontology: [VALIDATION_FAILED] relation calls is not marked transitive in "
        "namespace billing; ...\n  reason: relation_not_transitive\n"
    )


def test_closure_help_names_what_it_follows(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        cli.main(["ontology", "closure", "--help"])
    text = " ".join(capsys.readouterr().out.split())
    assert (
        "Follows one transitive relation through the facts recorded in memories, not code "
        "imports: for code dependencies use code.impact or code.callers."
    ) in text
    # The direction is worded by what it lists, not by the edge words.
    assert "out: what ENTITY reaches; in: what reaches ENTITY (default: out)" in text
    for bad in (["--max-hops", "5"], ["--max-nodes", "5001"], ["--direction", "up"]):
        with pytest.raises(SystemExit) as usage:
            cli.main(["ontology", "closure", "depends_on", "--from", "checkout", *bad])
        assert usage.value.code == 2


# The commits a ref changed at, as the list serves them.
AT_SIG = "3f2a9c1e0b7d55aa00112233445566778899aabb"
AT_MEMBERS = "0b7d55aa3f2a9c1e00112233445566778899aabb"
CONFIRMED = {
    "confirmed_by": "ann@example.com",
    "confirmed_at": "2026-05-02T09:00:00Z",
    "confirmed_note": "still the paying account",
}


def _ref(ref: str, state: str, **fields: Any) -> dict[str, Any]:
    repo, _, rest = ref.partition(":")
    declared = f"{next(k for k, v in SHOWN.items() if v == repo)}:{rest}"
    return {"ref": ref, "declared": declared, "state": state, **fields}


def _with_refs(name: str, *refs: dict[str, Any], **fields: Any) -> dict[str, Any]:
    """An accepted term with `refs` as the list serves them."""
    return _term(
        name,
        code_refs_declared=[r["declared"] for r in refs],
        refs=list(refs),
        possibly_stale=any(r["state"] in ("renamed", "changed", "missing") for r in refs),
        **fields,
    )


def _stale_term(name: str = "customer", *refs: dict[str, Any], **fields: Any) -> dict[str, Any]:
    refs = refs or (
        _ref(
            "acme/billing:models/customer.py#Customer",
            "changed",
            change="members",
            commit=AT_MEMBERS,
            signature_before="class Customer(Base):",
            signature_now="class Customer(Base):",
            members_before=["name: str", "plan: str"],
            members_now=["name: str", "tier: str"],
            **CONFIRMED,
        ),
        _ref(
            "acme/billing:models/customer.py#save",
            "changed",
            change="signature",
            commit=AT_SIG,
            signature_before="def save(self):",
            signature_now="def save(self, force: bool):",
        ),
        _ref("acme/billing:models/plan.py", "current"),
    )
    return _with_refs(name, *refs, **fields)


def _confirm_command(name: str = "customer", *commits: str) -> str:
    seen = [w for c in commits or (AT_MEMBERS, AT_SIG) for w in ("--seen", c[:12])]
    return shlex.join(
        ["loom", "ontology", "confirm", name, "--kind", "entity_type", *seen]
        + ["--org", "acme", "--namespace", "billing"]
    )


def _role(server: Server, role: str) -> None:
    server.roles = [{"namespace": "billing", "role": role, "status": "active"}]


def test_list_says_which_terms_are_possibly_stale_waiting_or_not_resolved(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a possibly stale term, one whose ref waits for its first check or one
    whose ref's code could not be found reads otherwise, or when --stale lists another."""
    waiting = _with_refs("invoice", _ref("acme/billing:models/invoice.py", "pending"))
    unresolved = _with_refs(
        "plan",
        _ref("acme/billing:models/plan.py", "current"),
        _ref("acme/billing:models/gone.py#Plan", "unresolved"),
    )
    server = wired(_stale_term(), waiting, unresolved, RETIRED)
    code, out, err = _run(capsys, "list")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "KIND         NAME       STATUS    DELIVERED  REFS  STATE",
        "entity_type  customer   accepted  -          3     possibly stale",
        "entity_type  invoice    accepted  -          1     waiting",
        "entity_type  plan       accepted  -          2     current, not resolved",
        "entity_type  customers  retired   -          -     -",
    ]
    code, out, err = _run(capsys, "list", "--stale")
    assert (code, err) == (0, "")
    assert [line.split()[1] for line in out.splitlines()[1:]] == ["customer"]
    code, out, _ = _run(capsys, "list", "--stale", "--json")
    assert [e["name"] for e in json.loads(out)["entries"]] == ["customer"]
    server.terms = [waiting]
    assert _run(capsys, "list", "--stale") == (0, "No possibly stale term in billing.\n", "")


def test_show_prints_each_ref_with_what_changed_the_last_confirmation_and_the_confirm_line(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a ref's state or change word, its members or signature before and
    after, the last confirmation or the confirm command with a --seen per changed commit
    is missing or wrong, or when a term that is not stale prints a confirm line."""
    server = wired(_stale_term())
    code, out, err = _run(capsys, "show", "customer")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "entity type customer (accepted)",
        "  code refs:",
        "    acme/billing:models/customer.py#Customer (changed, member change)",
        f"      at commit {AT_MEMBERS[:12]}",
        "      - plan: str",
        "      + tier: str",
        "    acme/billing:models/customer.py#save (changed, signature change)",
        f"      at commit {AT_SIG[:12]}",
        "      - def save(self):",
        "      + def save(self, force: bool):",
        "    acme/billing:models/plan.py (current)",
        "  last confirmed: by ann@example.com at 2026-05-02T09:00:00Z: still the paying account",
        "  changed: 2026-05-01T12:00:00Z by admin@example.com",
        f"  {_confirm_command()}",
    ]
    # A table's columns read as a column change; a rename says where the code is now.
    renamed = _ref(
        "acme/billing:models/customer.py#save",
        "renamed",
        now="acme/billing:models/customer.py#save_all",
        commit=AT_SIG,
    )
    columns = _ref(
        "acme/billing:schema/customers.sql#customers",
        "changed",
        change="columns",
        commit=AT_MEMBERS,
        members_before=["id UInt64"],
        members_now=["id UInt64", "tier String"],
    )
    server.terms = [_stale_term("customer", renamed, columns)]
    _, out, _ = _run(capsys, "show", "customer")
    assert out.splitlines()[1:9] == [
        "  code refs:",
        "    acme/billing:models/customer.py#save (renamed)",
        "      now: acme/billing:models/customer.py#save_all",
        f"      at commit {AT_SIG[:12]}",
        "    acme/billing:schema/customers.sql#customers (changed, column change)",
        f"      at commit {AT_MEMBERS[:12]}",
        "      + tier String",
        "  changed: 2026-05-01T12:00:00Z by admin@example.com",
    ]
    # Not stale: no confirm line, and no role is read.
    server.terms = [_with_refs("plan", _ref("acme/billing:models/plan.py", "current"))]
    _, out, _ = _run(capsys, "show", "plan")
    assert "ontology confirm" not in out and len(server.bodies(MINE)) == 2


@pytest.mark.parametrize(
    ("role", "line"),
    [
        ("viewer", "confirming this needs admin on billing; ask an admin of it"),
        ("writer", "confirming this needs admin on billing; ask an admin of it"),
        ("admin", _confirm_command()),
    ],
)
def test_a_reader_known_below_admin_is_told_that_confirming_needs_an_admin(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str], role: str, line: str
) -> None:
    """Fails when a viewer or a writer is printed a command the server refuses them, or an
    admin is not printed it."""
    server = wired(_stale_term())
    _role(server, role)
    assert _run(capsys, "show", "customer")[1].splitlines()[-1] == f"  {line}"
    assert _run(capsys, "stale")[1].splitlines()[-1] == f"  {line}"


def test_a_missing_or_unreadable_change_prints_why_confirm_would_be_refused(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a term the server would refuse to confirm is printed a confirm command:
    a Missing ref, whose remedy is named, or a changed ref in a repository the caller
    cannot read, whether or not a readable ref changed beside it."""
    missing = _ref("acme/billing:models/old.py#Old", "missing", commit=AT_SIG)
    server = wired(_stale_term("customer", missing))
    _, out, _ = _run(capsys, "show", "customer")
    remove = shlex.join(
        ["loom", "ontology", "set", "customer", "--kind", "entity_type"]
        + ["--remove-code-ref", "acme/billing:models/old.py#Old"]
        + ["--org", "acme", "--namespace", "billing"]
    )
    assert out.splitlines()[-1] == (
        "  Code ref acme/billing:models/old.py#Old is Missing; remove or replace it first: "
        f"edit it in Structure, or run `{remove}`."
    )
    hidden = (
        "  A changed ref is in a repository you cannot read; an admin who can read it confirms it."
    )
    only_hidden = _term("invoice", possibly_stale=True, stale_hidden=True, code_refs_hidden=1)
    beside = _stale_term("plan", stale_hidden=True, code_refs_hidden=1)
    server.terms = [only_hidden, beside]
    for name in ("invoice", "plan"):
        _, out, _ = _run(capsys, "show", name)
        assert out.splitlines()[-1] == hidden
        assert "ontology confirm" not in out
    _, out, _ = _run(capsys, "stale")
    blocks = out.split("\n\n")
    assert [b.splitlines()[0] for b in blocks] == ["entity type invoice", "entity type plan"]
    assert all(
        b.splitlines()[-2:] == ["  a changed ref is in a repository you cannot read", hidden]
        for b in blocks
    )


def test_stale_prints_each_possibly_stale_term_and_its_json_names_the_commands(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `stale` lists a term that is not possibly stale, leaves out what changed
    or the confirmation, or when its --json reads a role, or holds a command a shell does
    not split back to the confirm words, or none and no reason."""
    missing = _ref("acme/billing:models/old.py#Old", "missing", commit=AT_SIG)
    plan = _with_refs("plan", _ref("acme/billing:models/plan.py", "current"))
    server = wired(_stale_term(), _stale_term("invoice", missing), plan)
    code, out, err = _run(capsys, "stale")
    assert (code, err) == (0, "")
    assert _sent(server.bodies(LIST)[0]) == {"status": "accepted"}
    customer, invoice = out.split("\n\n")
    assert customer.splitlines() == [
        "entity type customer",
        "  last confirmed by ann@example.com at 2026-05-02T09:00:00Z: still the paying account",
        "  acme/billing:models/customer.py#Customer (changed, member change)",
        f"    at commit {AT_MEMBERS[:12]}",
        "    - plan: str",
        "    + tier: str",
        "  acme/billing:models/customer.py#save (changed, signature change)",
        f"    at commit {AT_SIG[:12]}",
        "    - def save(self):",
        "    + def save(self, force: bool):",
        f"  {_confirm_command()}",
    ]
    assert invoice.splitlines()[:2] == [
        "entity type invoice",
        "  acme/billing:models/old.py#Old (missing)",
    ]
    reads = len(server.bodies(MINE))
    code, out, err = _run(capsys, "stale", "--json")
    assert (code, err) == (0, "")
    answer = json.loads(out)
    assert answer["namespace"] == "billing"
    by_name = {t["name"]: t for t in answer["terms"]}
    assert list(by_name) == ["customer", "invoice"]
    assert shlex.split(by_name["customer"]["confirm_command"]) == shlex.split(_confirm_command())
    assert by_name["customer"]["confirm_refusal"] is None
    assert by_name["invoice"]["confirm_command"] is None
    assert by_name["invoice"]["confirm_refusal"].startswith(
        "Code ref acme/billing:models/old.py#Old is Missing"
    )
    assert len(server.bodies(MINE)) == reads
    server.terms = [plan]
    assert _run(capsys, "stale") == (0, "No possibly stale term in billing.\n", "")


def _confirmed(**fields: Any) -> httpx.Response:
    answer = {"confirmed": True, "kind": "entity_type", "name": "customer", "refs": []}
    return httpx.Response(200, json=answer | fields)


def _refused(status: int, code: str, message: str, **detail: Any) -> httpx.Response:
    headers = {"Retry-After": str(detail["retry_after_s"])} if "retry_after_s" in detail else {}
    body = {"detail": {"code": code, "message": message, **detail}}
    return httpx.Response(status, headers=headers, json=body)


def test_confirm_sends_the_commits_read_and_says_what_it_cleared(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when confirm sends other commits or note, or misreports a confirmation, or
    when a term with nothing flagged is not said as such with exit 0, or a confirm of
    another spelling does not open with the term it reached."""
    server = wired(_stale_term())
    server.confirms = [_confirmed(commits=[AT_MEMBERS, AT_SIG], cleared=2)]
    argv = ["confirm", "customer", "--seen", AT_MEMBERS[:12], "--seen", AT_SIG[:12]]
    code, out, err = _run(capsys, *argv, "--note", "still the paying account")
    assert (code, err) == (0, "")
    assert out == f"Confirmed customer at {AT_MEMBERS[:12]}, {AT_SIG[:12]} (2 refs).\n"
    assert _sent(server.bodies(CONFIRM)[0]) == {
        "kind": "entity_type",
        "name": "customer",
        "seen_commits": [AT_MEMBERS[:12], AT_SIG[:12]],
        "note": "still the paying account",
    }
    server.confirms = [_confirmed(confirmed=False, commits=[], cleared=0)]
    code, out, err = _run(capsys, "confirm", "Customer", "--seen", AT_SIG[:12])
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "Customer: using entity type customer (accepted).",
        "customer is not flagged; nothing to confirm.",
    ]
    assert _sent(server.bodies(CONFIRM)[1])["name"] == "customer"


def test_confirm_at_a_commit_not_read_prints_each_change_not_read(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the refusal of a change not read exits 0 or leaves out a ref and its
    commit."""
    server = wired(_stale_term())
    message = (
        "Not confirmed: acme/billing:models/customer.py#save changed at "
        f"{AT_SIG[:12]}, which is not among the commits you read; read the change and "
        "confirm again."
    )
    unseen = [{"ref": "acme/billing:models/customer.py#save", "commit": AT_SIG}]
    server.confirms = [
        _refused(
            409,
            "PRECONDITION_FAILED",
            message,
            reason="ontology_changed_since_seen",
            unseen=unseen,
        )
    ]
    code, out, err = _run(capsys, "confirm", "customer", "--seen", AT_MEMBERS[:12])
    assert (code, out) == (1, "")
    assert err == (
        f"loom ontology confirm: {message}\n  acme/billing:models/customer.py#save at {AT_SIG}\n"
    )


def test_a_server_without_confirm_is_said_as_such(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(_stale_term())
    server.confirms = [_refused(404, "UNKNOWN_OP", "unknown operation namespace.confirm_ontology")]
    code, out, err = _run(capsys, "confirm", "customer", "--seen", AT_SIG[:12])
    assert (code, out) == (1, "")
    assert err == (
        "loom ontology confirm: this server cannot confirm a term yet; try again after the "
        "upgrade\n"
    )


def test_confirm_tries_once_more_while_a_check_holds_the_repository(
    monkeypatch: pytest.MonkeyPatch,
    wired: Callable[..., Server],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fails when a busy repository is not retried once after the wait the server names,
    is retried more than once, or when the transport retries it silently."""
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    monkeypatch.setattr(cli_ontology.asyncio, "sleep", sleep)
    busy = _refused(
        503,
        "OVERLOADED",
        "Not confirmed: a check of acme/billing is running; try again in 10 seconds.",
        reason="repository_busy",
        repo="acme/billing",
        retry_after_s=7,
    )
    server = wired(_stale_term())
    server.confirms = [busy, _confirmed(commits=[AT_SIG], cleared=1)]
    code, out, err = _run(capsys, "confirm", "customer", "--seen", AT_SIG[:12])
    assert (code, out) == (0, f"Confirmed customer at {AT_SIG[:12]} (1 ref).\n")
    assert err == "A check of acme/billing is running; trying again in 7 s.\n"
    assert (waits, len(server.bodies(CONFIRM))) == ([7.0], 2)
    server.confirms = [busy, busy]
    code, out, err = _run(capsys, "confirm", "customer", "--seen", AT_SIG[:12])
    assert (code, out) == (1, "")
    assert len(server.bodies(CONFIRM)) == 4
    assert "Not confirmed: a check of acme/billing is running" in err


def test_set_apply_on_a_term_left_possibly_stale_says_so_and_how_to_confirm(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an edit that leaves a Changed ref's flag reads as if it settled it."""
    wired(_stale_term())
    code, out, err = _run(capsys, "set", "customer", "--usage-notes", "the payer", "--apply")
    assert (code, err) == (0, "")
    show = shlex.join(
        ["loom", "ontology", "show", "customer", "--kind", "entity_type"]
        + ["--org", "acme", "--namespace", "billing"]
    )
    assert out.splitlines() == [
        "Registered entity type customer (accepted). Code: "
        "acme/billing:models/customer.py#Customer (changed), "
        "acme/billing:models/customer.py#save (changed), "
        "acme/billing:models/plan.py (current)",
        "customer is still possibly stale: editing keeps a Changed ref's flag; read the change "
        f"with `{show}` and confirm it.",
        _confirm_command(),
    ]


def test_list_says_which_terms_agents_are_told_and_what_keeps_them_back(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str], monkeypatch: Any
) -> None:
    told = _term("customer", delivered=True, usage_notes="x")
    server = wired(told, _term("invoice", delivered=False))
    delivery = {"enabled": True, "deliverable": 1, "capped": 0}
    real = server._list
    monkeypatch.setattr(server, "_list", lambda body: real(body) | {"delivery": delivery})
    code, out, _ = _run(capsys, "list")
    assert out.splitlines() == [
        "KIND         NAME      STATUS    DELIVERED  REFS  STATE",
        "entity_type  customer  accepted  yes        -     -",
        "entity_type  invoice   accepted  no         -     -",
    ]
    delivery["capped"] = 2
    assert _run(capsys, "list")[1].splitlines()[-1] == (
        "2 deliverable terms are past vocabulary_entries_max and not delivered; retire some, "
        "or ask an operator to raise the limit."
    )
    delivery["enabled"] = False
    assert _run(capsys, "list")[1].splitlines()[-1] == (
        "Delivery is off on this server (vocabulary_section_tokens is 0); an operator turns it on."
    )


def _preview(**fields: Any) -> tuple[int, dict[str, Any]]:
    preview = {
        "line": "customer — A paying account. Notes: Excludes test accounts.",
        "tokens": 15,
        "code": "none",
        "file_line": "customer — A paying account. Notes: Excludes test accounts.",
        "file_tokens": 15,
        "delivered": True,
        "why": "",
        "code_only": False,
        "code_refs": [],
        "code_refs_declared": [],
        **fields,
    }
    return 200, {"enabled": True, "budget_tokens": 250, "preview": preview}


def test_set_prints_the_line_agents_would_read_for_the_term_as_edited(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(_term("customer", description="A paying account.", aliases=["client"]))
    server.tried = _preview()
    code, out, _ = _run(
        capsys, "set", "customer", "--usage-notes", "Excludes test accounts.", "--add-alias", "x"
    )
    assert code == 0
    assert out.splitlines()[-2:] == [
        "line (15 of the 250 tokens a prompt's block holds): customer — A paying account. "
        "Notes: Excludes test accounts.",
        APPLY_HINT,
    ]
    # the try is sent the fields the register would, aliases included, and saves nothing
    assert _sent(server.bodies(TRY)[-1]) == {
        "entry": {
            "kind": "entity_type",
            "name": "customer",
            "description": "A paying account.",
            "status": "accepted",
            "usage_notes": "Excludes test accounts.",
            "aliases": ["client", "x"],
        }
    }
    assert server.bodies(REGISTER) == []
    server.tried = _preview(delivered=False, why="no_notes_or_refs")
    out = _run(capsys, "set", "customer", "--usage-notes", "")[1]
    assert "not delivered: it has no usage notes or code refs" in out.splitlines()
    server.tried = _preview(delivered=False, why="over_budget")
    out = _run(capsys, "set", "customer", "--usage-notes", "Long notes.")[1]
    assert "not delivered: its line is longer than a prompt's block holds" in out.splitlines()
    code, out, _ = _run(capsys, "set", "customer", "--json")
    assert json.loads(out)["preview"] == server.tried[1]


def test_set_says_when_only_code_names_the_term(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(_term("order", usage_notes="One per checkout."))
    server.tried = _preview(code_only=True, code_refs=["acme/billing:models/order.py"])
    out = _run(capsys, "set", "order", "--usage-notes", "Per checkout.")[1]
    assert out.splitlines()[-2] == (
        "order is a common word: agents get this line when a prompt writes it as code "
        "(`order`, Order mid-sentence, order.id) or the agent opens one of its files. To "
        "match it in plain prose, add an alias of two or more words (--add-alias)."
    )
    server.terms = [_term("region", "attribute", usage_notes="x")]
    server.tried = _preview(code_only=True)
    out = _run(capsys, "set", "region", "--usage-notes", "y")[1]
    assert out.splitlines()[-2] == (
        "region is a common word: agents get this line when a prompt writes it as code "
        "(`region`, Region mid-sentence, region.id). To match it in plain prose, register "
        "it as an attribute named in two or more words."
    )


def test_set_fails_on_a_ref_the_server_refuses_as_apply_would(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired(_term("customer"))
    server.tried = (
        422,
        {
            "detail": {
                "code": "VALIDATION_FAILED",
                "message": "Not registered: code ref 1 names no symbol Customr in models/a.py.",
                "reason": "ref_symbol_missing",
            }
        },
    )
    code, out, err = _run(
        capsys, "set", "customer", "--code-ref", "acme/billing:models/a.py#Customr"
    )
    assert code == 1 and APPLY_HINT not in out
    assert "names no symbol Customr" in err
    assert server.bodies(REGISTER) == []


TRIED = {
    "matched": [
        {
            "id": "entity_type/customer",
            "name": "customer",
            "why": "alias:client",
            "line": "customer. Notes: Excludes test accounts.",
            "tokens": 10,
        }
    ],
    "skipped": [
        {
            "id": "entity_type/order",
            "name": "order",
            "reason": "common_word_guard",
            "why": "name",
            "code_only": True,
        },
        {"id": "entity_type/invoice", "name": "invoice", "reason": "over_budget"},
    ],
    "text": "Team vocabulary\nTerms defined.\n- customer. Notes: Excludes test accounts.",
    "tokens": 30,
    "file_matched": [],
    "file_text": "",
    "file_tokens": 0,
    "enabled": True,
    "entries": 3,
    "capped": 0,
    "budget_tokens": 250,
    "preview": None,
}


def test_try_prints_what_agents_are_told_and_what_is_left_out(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired()
    server.tried = (200, TRIED)
    code, out, err = _run(capsys, "try", "a client order invoice", "--file", "models/a.py")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "1 term matches: customer (30 of 250 tokens); 2 left out: order (common word), "
        "invoice (over the budget).",
        "Opening models/a.py then adds no term.",
        "As the first prompt of a session: nothing was delivered before it.",
        "",
        "After this prompt:",
        "Team vocabulary",
        "Terms defined.",
        "- customer. Notes: Excludes test accounts.",
        "  customer: its alias client, 10 tokens",
        "",
        "When the agent then opens models/a.py:",
        "Agents get no vocabulary text for this file beyond what the prompt gave.",
        "",
        "Left out:",
        "  order is a common word: it matches only written as code (`order`, Order "
        "mid-sentence, order.id). To match order in plain prose, add an alias of two or more "
        'words (`loom ontology set order --kind entity_type --add-alias "<two words>" '
        "--namespace billing --org acme`).",
        "  invoice: over the 250-token budget of a prompt",
        "",
        "Governed definitions can win for a term without code refs; this does not search memories.",
    ]
    assert _sent(server.bodies(TRY)[-1]) == {
        "prompt": "a client order invoice",
        "file_path": "models/a.py",
    }
    code, out, _ = _run(capsys, "try", "x", "--json")
    assert json.loads(out) == TRIED


@pytest.mark.parametrize(
    ("answer", "argv", "first"),
    [
        ({"matched": [], "skipped": []}, ["nothing here"], "No term matches this prompt."),
        (
            {"matched": [], "skipped": [TRIED["skipped"][0] | {"code_only": False}]},
            ["the order"],
            "No term is delivered; 1 left out: order (common word).",
        ),
        (
            {"file_matched": [TRIED["matched"][0] | {"why": "file"}], "matched": []},
            ["--file", "models/customer.py"],
            "1 term points at models/customer.py: customer.",
        ),
        ({"file_matched": []}, ["--file", "models/x.py"], "No term points at models/x.py."),
        (
            {"enabled": False},
            ["x"],
            "Delivery is off on this server (vocabulary_section_tokens is 0).",
        ),
        (
            {"entries": 0},
            ["x"],
            "This namespace delivers no term yet: give an accepted term usage notes or code refs.",
        ),
    ],
)
def test_try_says_each_outcome_in_one_line_first(
    wired: Callable[..., Server],
    capsys: pytest.CaptureFixture[str],
    answer: dict[str, Any],
    argv: list[str],
    first: str,
) -> None:
    server = wired()
    server.tried = (200, TRIED | {"skipped": []} | answer)
    code, out, _ = _run(capsys, "try", *argv)
    assert code == 0 and out.splitlines()[0] == first
    if "--file" in argv and answer.get("file_matched"):
        assert "  customer: points at this file, 10 tokens" in out.splitlines()
        assert "As the first file an agent opens in a session" in out
    if answer.get("skipped") and not answer["skipped"][0]["code_only"]:
        assert (
            "  order is a common word: it matches only written as code (`order`, Order "
            "mid-sentence, order.id); in plain prose, a prompt names order by another of its "
            "names."
        ) in out.splitlines()


def test_try_prints_a_skip_reason_it_does_not_know_as_the_server_wrote_it(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired()
    newer = {"id": "entity_type/order", "name": "order", "reason": "governed_definition"}
    server.tried = (200, TRIED | {"skipped": [newer]})
    code, out, err = _run(capsys, "try", "an order")
    assert (code, err) == (0, "")
    lines = out.splitlines()
    assert lines[0].endswith("; 1 left out: order (governed_definition).")
    assert lines[lines.index("Left out:") + 1] == "  order: governed_definition"


def test_try_sends_the_repository_without_the_login_a_url_holds(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired()
    server.tried = (200, TRIED)
    url = "https://ci:made-up@git.example/acme/billing.git"
    assert _run(capsys, "try", "--file", "models/a.py", "--repo", url)[0] == 0
    assert _sent(server.bodies(TRY)[-1]) == {
        "file_path": "models/a.py",
        "repo": "git.example/acme/billing",
    }


def test_try_needs_a_prompt_or_a_file_and_a_server_that_can(
    wired: Callable[..., Server], capsys: pytest.CaptureFixture[str]
) -> None:
    server = wired()
    assert _run(capsys, "try", " ")[0::2] == (
        2,
        "loom ontology try: give a PROMPT, --file PATH or both\n",
    )
    assert server.bodies(TRY) == []
    assert _run(capsys, "try", "x")[0::2] == (
        1,
        "loom ontology try: this server cannot try a prompt yet\n",
    )
