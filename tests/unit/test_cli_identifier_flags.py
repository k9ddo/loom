"""One spelling per identifier across the `loom` command line: a person is `--email`,
`--slack-user-id` or `--speaker-name`; one document is `--document` (or a form of it);
a source is `--source` (or a form of it) as a target or filter, and `--name` on the
commands of one source (`loom sources`, `loom knowledge source`). Reads the parser tree pinned by
`test_cli_surface_snapshot.py`, so a new command that spells one otherwise fails here
with its command and flag."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

TREE = Path(__file__).parent / "snapshots" / "cli_tree.json"

PERSON_DEST = re.compile(r"(^|_)(email|slack_user_id|slack_id|speaker_name)s?($|_)")
PERSON_FLAGS = frozenset({"--email", "--slack-user-id", "--speaker-name"})
DOCUMENT_DEST = re.compile(r"(^|_)(doc|document)$")
DOCUMENT_FLAGS = frozenset(
    {"--document", "--add-document", "--remove-document", "--if-removed-document"}
)
SOURCE_FLAGS = frozenset({"--source", "--add-source", "--remove-source", "--if-removed-source"})
SOURCE_COMMANDS = ("loom sources ", "loom knowledge source ")
# Each spelled otherwise for a reason:
EXCEPTIONS = frozenset(
    {
        # Shipped before the rule: it takes the exclusion rule's id, an address among others.
        ("loom knowledge source exclude", "--id"),
        # They pick a document of a saved preview by the NS/ADDRESS token the preview printed.
        ("loom erasure speaker preview", "--skip-document"),
        ("loom erasure speaker erase", "--keep-title"),
        # Not the person: a member id the preview found from an email that is someone else's.
        ("loom erasure speaker preview", "--leave-out-slack-user-id"),
        # A switch that names no source: the deployment's own stores, moved away from,
        # serve again.
        ("loom deployment move", "--release-source"),
        ("loom lite", "--release-source"),
    }
)


def _commands(tree: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield tree
    for argument in tree["arguments"]:
        for sub in (argument.get("subcommands") or {}).values():
            yield from _commands(sub)


def _source_dest(dest: str) -> bool:
    return dest in ("source", "source_name") or dest.endswith("_source")


def _names_its_source(prog: str, dest: str) -> bool:
    """An option of a command of one source that names that source."""
    return prog.startswith(SOURCE_COMMANDS) and dest in ("name", "source_name")


def violations(tree: dict[str, Any]) -> list[str]:
    """`<command> <flag>: <why>` for each option that spells an identifier otherwise. A
    positional argument (the address `loom audit document` takes) is no option."""
    found: list[str] = []
    for command in _commands(tree):
        prog = str(command["prog"])
        for argument in command["arguments"]:
            flags = [f for f in argument["option_strings"] if f.startswith("--")]
            if not flags:
                continue
            dest, metavar = str(argument["dest"] or ""), str(argument.get("metavar") or "")
            flag = flags[0]
            if (prog, flag) in EXCEPTIONS:
                continue
            if PERSON_DEST.search(dest) and flag not in PERSON_FLAGS:
                found.append(
                    f"{prog} {flag}: a person is --email, --slack-user-id or --speaker-name"
                )
            elif (
                DOCUMENT_DEST.search(dest) or "ADDRESS" in metavar
            ) and flag not in DOCUMENT_FLAGS:
                found.append(f"{prog} {flag}: one document is --document")
            elif _names_its_source(prog, dest):
                if flag != "--name":
                    found.append(f"{prog} {flag}: the commands of one source name it with --name")
            elif _source_dest(dest) and flag not in SOURCE_FLAGS:
                found.append(f"{prog} {flag}: a source is --source")
    return found


def test_every_command_spells_each_identifier_one_way() -> None:
    assert violations(json.loads(TREE.read_text(encoding="utf-8"))) == []


def test_the_rules_reach_the_speaker_preview() -> None:
    """A test that matched no option would pass without checking anything."""
    tree = json.loads(TREE.read_text(encoding="utf-8"))
    [preview] = [c for c in _commands(tree) if c["prog"] == "loom erasure speaker preview"]
    flags = {f for a in preview["arguments"] for f in a["option_strings"]}
    assert {"--email", "--slack-user-id", "--speaker-name", "--skip-document"} <= flags


def test_the_rules_reach_the_erasure_list() -> None:
    tree = json.loads(TREE.read_text(encoding="utf-8"))
    [listing] = [c for c in _commands(tree) if c["prog"] == "loom erasure list"]
    assert "--email" in {f for a in listing["arguments"] for f in a["option_strings"]}


def test_the_source_rule_reaches_the_commands_of_one_source() -> None:
    tree = json.loads(TREE.read_text(encoding="utf-8"))
    named = {
        c["prog"].split(" ")[1]
        for c in _commands(tree)
        for a in c["arguments"]
        if _names_its_source(str(c["prog"]), str(a["dest"] or ""))
    }
    assert named == {"sources", "knowledge"}


def _tree(prog: str, *options: tuple[str, str, str | None]) -> dict[str, Any]:
    """A one-command tree whose options are (flag, dest, metavar)."""
    arguments = [
        {"option_strings": [flag], "dest": dest, "metavar": metavar, "subcommands": None}
        for flag, dest, metavar in options
    ]
    return {
        "prog": "loom",
        "arguments": [
            {
                "option_strings": [],
                "dest": "cmd",
                "subcommands": {"x": {"prog": prog, "arguments": arguments}},
            }
        ],
    }


@pytest.mark.parametrize(
    ("flag", "dest", "metavar"),
    [
        ("--person-email", "person_email", None),
        ("--slack-id", "slack_id", None),
        ("--doc", "doc", None),
        ("--add-doc", "add_doc", None),
        ("--item-address", "item_address", "ADDRESS"),
        ("--source-name", "source_name", None),
    ],
)
def test_another_spelling_fails(flag: str, dest: str, metavar: str | None) -> None:
    [line] = violations(_tree("loom things add", (flag, dest, metavar)))
    assert line.startswith(f"loom things add {flag}: ")


@pytest.mark.parametrize(
    ("prog", "flag", "dest"),
    [
        ("loom sources show", "--source-name", "source_name"),
        ("loom knowledge source inspect", "--source", "source_name"),
        ("loom knowledge source inspect", "--source-name", "name"),
    ],
)
def test_a_command_of_one_source_names_it_with_name(prog: str, flag: str, dest: str) -> None:
    [line] = violations(_tree(prog, (flag, dest, None)))
    assert line == f"{prog} {flag}: the commands of one source name it with --name"
    assert violations(_tree(prog, ("--name", dest, None))) == []


def test_skip_document_belongs_to_the_speaker_preview_only() -> None:
    option = ("--skip-document", "skip_document", "NS/ADDRESS")
    assert violations(_tree("loom things add", option)) != []
    assert violations(_tree("loom erasure speaker erase", option)) != []
    assert violations(_tree("loom erasure speaker preview", option)) == []


def test_keep_title_belongs_to_the_speaker_erase_only() -> None:
    option = ("--keep-title", "keep_title", "NS/ADDRESS")
    assert violations(_tree("loom erasure speaker preview", option)) != []
    assert violations(_tree("loom erasure speaker erase", option)) == []


@pytest.mark.parametrize(
    ("flag", "dest", "metavar"),
    [
        ("--requester", "requester", None),
        ("--memory-id", "memory_id", None),
        ("--reference", "reference", None),
        ("--source-model", "source_model", None),
        ("--source-uri", "source_uri", None),
        ("--max-documents", "max_documents", None),
        ("--delete-documents", "delete_documents", None),
    ],
)
def test_an_option_naming_no_identifier_is_not_matched(
    flag: str, dest: str, metavar: str | None
) -> None:
    assert violations(_tree("loom things add", (flag, dest, metavar))) == []
