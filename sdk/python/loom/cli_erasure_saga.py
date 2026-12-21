"""`loom erasure request` and `loom erasure export`: erase or export what is filed under a
user id, or one or more namespaces; `loom erasure speaker erase`, `loom erasure status` and
`loom erasure list`: erase what a saved speaker preview answered, and follow the erasures.

  loom erasure request --user-id u-42 --reference PRIV-4411 --confirm erase
  loom erasure request --namespace team-x --namespace team-y
  loom erasure export --user-id u-42 --out u-42.json
  loom erasure speaker erase --preview-file ana.json --reference PRIV-4411 --confirm erase
  loom erasure speaker erase --preview-file ana.json --report REPORT_ID --confirm erase
  loom erasure status ERASURE_ID
  loom erasure list --email ana@acme.com

`request` prints what the scope erases, in which org on which server, and asks for the
word before it sends anything; it prints what the erasure did and left, as `status` does,
and exits 1 when it failed. Under --json it prints the server's answer alone on stdout.
`export` writes the server's answer to a new file only you can read and prints its counts.

`erase` reads a file `loom erasure speaker preview --save` wrote and sends the request
built from it (`loom.erasure.speaker_request_from_preview`). Before it asks, it prints the
namespaces the preview did not check, the mirrors whose copies it erases too
(`--leave-mirror CODE` leaves one), the change-history rows that lose their text, and the
selected documents that match by name only. The file is deleted once the erasure started
(`--keep-preview` keeps it). `--report` names the removal request the erasure answers: the
erasure takes it, and resolves it when it finishes. Exit 0 on an answer, 1 when the server
refuses (a changed preview prints the command that previews it again), 2 on a usage error.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import sys
from collections.abc import AsyncIterator, Collection, Mapping, Sequence
from typing import Any, Final, TextIO

from loom import cli_output, cli_text
from loom._address import server_shown
from loom.cli_curator import _line, _session, _session_options
from loom.cli_docs import _escaped, text_out
from loom.errors import LoomError, NotAppliedError

CONFIRM_WORD: Final = "erase"
NAME_ONLY_LINES: Final = 50
LIST_DEFAULT: Final = 20
SECTION_LIMIT: Final = 10_000
# The sections of an export, as its answer names them.
_SECTIONS: Final = (
    "memory",
    "knowledge",
    "conversations",
    "conversation_threads",
    "agent_events",
    "audit_log",
)
_SEP: Final = "  "
_DOT: Final = " · "
_STALE: Final = (
    "This person's words in a selected document changed since the preview, or Loom no "
    "longer holds the preview (it is more than 89 days old)."
)


def add_erase_parser(speaker_cmds: Any) -> None:
    erase = speaker_cmds.add_parser(
        "erase", help="erase what a saved preview answered (admins of its namespaces)"
    )
    erase.add_argument("--preview-file", metavar="FILE", required=True, help="a file --save wrote")
    erase.add_argument(
        "--confirm", metavar="WORD", help=f"{CONFIRM_WORD}, to erase without the prompt"
    )
    erase.add_argument(
        "--delete-naming-decisions",
        action="store_true",
        help="also delete the decisions that name the person without quoting them",
    )
    erase.add_argument(
        "--keep-title",
        action="append",
        default=[],
        metavar="NS/ADDRESS",
        help="keep this title that names the person, as a title line ends (repeatable)",
    )
    erase.add_argument(
        "--leave-mirror",
        action="append",
        default=[],
        metavar="CODE",
        help="leave the copies in this mirror, as a mirror line names it (repeatable)",
    )
    erase.add_argument(
        "--no-retitle-later",
        action="store_true",
        help="keep the titles of later meetings that name the person",
    )
    erase.add_argument(
        "--reference", default="", help="the request's ticket id; never the person's name"
    )
    erase.add_argument(
        "--requester", help="who asked for the erasure (default: the signed-in subject)"
    )
    erase.add_argument(
        "--report",
        default="",
        metavar="REPORT_ID",
        help="the removal request this erasure answers; it resolves when the erasure finishes",
    )
    erase.add_argument(
        "--keep-preview", action="store_true", help="keep the preview file once started"
    )
    _session_options(erase)


def _scope_options(p: argparse.ArgumentParser) -> None:
    scope = p.add_mutually_exclusive_group(required=True)
    scope.add_argument(
        "--user-id", help="what is filed under this user id, in every namespace (org admin)"
    )
    scope.add_argument(
        "--namespace",
        action="append",
        help="a namespace (repeatable; admin on it, an org admin for several)",
    )
    p.add_argument("--requester", help="who asked for it (default: the signed-in subject)")


def add_saga_parsers(cmds: Any) -> None:
    request = cmds.add_parser(
        "request", help="erase what is filed under a user id, or one or more namespaces"
    )
    _scope_options(request)
    request.add_argument(
        "--reference", default="", help="the request's ticket id; never the person's name"
    )
    request.add_argument(
        "--confirm", metavar="WORD", help=f"{CONFIRM_WORD}, to erase without the prompt"
    )
    request.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(request)
    export = cmds.add_parser(
        "export", help="what Loom holds for a user id or namespaces, as one JSON file"
    )
    _scope_options(export)
    export.add_argument(
        "--out", metavar="FILE", required=True, help="a new file to write, readable by you only"
    )
    export.add_argument(
        "--section-limit",
        type=int,
        default=SECTION_LIMIT,
        help=f"rows a section, 1 to 100000 (default {SECTION_LIMIT})",
    )
    _session_options(export)
    status = cmds.add_parser("status", help="one erasure: what it did and what is left")
    status.add_argument("erasure_id", metavar="ERASURE_ID")
    status.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(status)
    listing = cmds.add_parser("list", help="recent erasures, newest first")
    listing.add_argument(
        "--email", default="", help="the speaker erasures of the person with this email"
    )
    listing.add_argument("--status", choices=("in_progress", "completed", "failed"))
    listing.add_argument(
        "--limit", type=int, default=LIST_DEFAULT, help=f"rows, 1 to 500 (default {LIST_DEFAULT})"
    )
    listing.add_argument("--json", action="store_true", help="print the server's answer")
    _session_options(listing)


# ============================================================
# Lines
# ============================================================


def _plural(n: int, one: str, many: str) -> str:
    return f"{n:,} {one if n == 1 else many}"


def _when(value: object) -> str:
    return f"{str(value)[:16].replace('T', ' ')} UTC" if value else ""


def scope_text(scope_type: str, scope_value: str) -> str:
    """A scope as a line reads it: a speaker scope as how many identifiers name the
    person (its record holds only their hashes), any other as its value."""
    if scope_type != "speaker":
        return _line(scope_value)
    try:
        return person_text(json.loads(scope_value).get("identifiers") or {})
    except (ValueError, AttributeError, TypeError):
        return "a person"


def person_text(identifiers: Mapping[str, Any]) -> str:
    """How many identifiers of each kind name a person: "a person (1 email, 1 name)"."""
    kinds = ("emails", "slack_user_ids", "upstream_ids", "speaker_names")
    counts = [int(identifiers.get(k) or 0) for k in kinds]
    words = (
        ("email", "emails"),
        ("Slack ID", "Slack IDs"),
        ("account", "accounts"),
        ("name", "names"),
    )
    parts = [_plural(n, *w) for n, w in zip(counts, words, strict=True) if n]
    return f"a person ({', '.join(parts)})" if parts else "a person"


def _waits(row: Mapping[str, Any]) -> str | None:
    """What a legal hold keeps, or that nothing is left once the erasure completed; None
    while it runs, after it failed, or when the answer holds no hold fields (their read
    failed, or the server predates them)."""
    # A user erasure's census covers only what is filed under the user id.
    nothing = (
        "nothing filed under this user id" if row.get("scope_type") == "user_id" else "nothing"
    )
    waiting = row.get("waiting_on_holds")
    readable = " in the namespaces whose holds you can read" if row.get("holds_partial") else ""
    if not waiting:
        done = waiting is not None and row.get("status") == "completed"
        return f"Left behind: {nothing}{readable}" if done else None
    parts = []
    for w in waiting:
        hold = _line(w.get("hold_id")) if w.get("hold_id") else "a released hold"
        what = _plural(int(w.get("documents") or 0), "document waits", "documents wait")
        turns = int(w.get("turns") or 0)
        parts.append(
            f"{what} on {hold}" + (f" ({_plural(turns, 'turn', 'turns')})" if turns else "")
        )
    return f"Left behind: {nothing} outside legal holds{readable}{_DOT}{_DOT.join(parts)}"


def _written_left_lines(s: Mapping[str, Any]) -> list[str]:
    """For a user erasure, the memories the person wrote under their own account, which
    its scope (the rows filed under the user id) does not reach; nothing when there are
    none, or from a server that does not count them."""
    if s.get("scope_type") != "user_id" or "memories_written_left" not in s:
        return []
    left = s.get("memories_written_left")
    if left is None:
        return [
            "Not erased: unknown; the memories this person wrote under their own "
            "account could not be counted"
        ]
    if not left:
        return []
    total = sum(int(m.get("memories") or 0) for m in left)
    where = ", ".join(f"{_line(m.get('namespace'))} {int(m.get('memories') or 0):,}" for m in left)
    if s.get("memories_written_left_truncated"):
        where += ", and more namespaces"
    who = _line(s.get("scope_value"))
    return [
        f"Not erased: {_plural(total, 'memory', 'memories')} {who} wrote under their own "
        f"account, filed under another user id, usually '-' ({where}); a namespace erasure "
        "removes them"
    ]


# The copies of a person's words a speaker erasure's receipt names as held outside Loom.
_HELD_OUTSIDE: Final = {
    "owner_raw_copy": "a table source owner's raw copy",
    "chat_app_answers": "answers the chat app posted",
    "ask_ai_browser_conversations": "Ask AI conversations a browser keeps",
    "caller_kept_results": "results callers kept",
}


def _speaker_lines(s: Mapping[str, Any]) -> list[str]:
    def n(key: str) -> int:
        return int(s.get(key) or 0)

    lines = [
        _DOT.join(
            [
                f"Documents rewritten {n('documents_rewritten'):,}",
                f"turns removed {n('turns_removed'):,}",
                f"titles rewritten {n('titles_rewritten'):,}",
                f"titles kept {n('titles_kept'):,}",
                f"decisions deleted {n('decisions_purged'):,}",
            ]
        ),
        f"Found after the preview: {n('found_after_preview'):,}{_DOT}not erased (name only, "
        f"preview again to include): {n('name_only_not_erased'):,}",
    ]
    if n("deleted_documents_purged"):
        lines.append(f"Deleted documents purged for good: {n('deleted_documents_purged'):,}")
    gone = [
        f"versions purged where the current text no longer held them {n('copies_purged'):,}",
        f"already removed everywhere {n('already_removed'):,}",
        f"left out {n('left_out'):,}",
    ]
    if n("copies_purged") or n("already_removed") or n("left_out"):
        lines.append("Listed documents: " + _DOT.join(gone))
    if n("code_rows_stripped"):
        lines.append(f"Change-history rows without their text: {n('code_rows_stripped'):,}")
    if ids := s.get("matched_ids"):
        kinds = sorted({_line(i.get("kind")) for i in ids})
        lines.append(f"Accounts matched: {len(ids):,} ({', '.join(kinds)})")
    for m in s.get("mirror_lines") or []:
        count = "" if m.get("count") is None else f" ({int(m['count']):,} documents)"
        verb = "included" if m.get("choice") == "include" else "left"
        lines.append(f"Mirror {_escaped(m.get('code'))}: {verb}{count}")
    if n("decisions_outside_scope"):
        lines.append(
            "Decisions in namespaces this erasure could not reach: "
            f"{n('decisions_outside_scope'):,} (an org admin's erasure deletes them)"
        )
    if holders := s.get("upstream_holders"):
        lines.append(
            f"The upstream system keeps its original: {', '.join(_line(k) for k in holders)}"
        )
    if outside := s.get("held_outside"):
        words = [_HELD_OUTSIDE.get(str(k), _line(k)) for k in outside]
        lines.append(f"Not reached, as Loom holds no record of them: {', '.join(words)}")
    for key in ("unattributed", "scope_sentence"):
        if s.get(key):
            lines.append(_line(s.get(key)))
    return lines


def status_lines(s: Mapping[str, Any]) -> list[str]:
    """`erasure.status` as a person reads it."""
    head = [f"Erasure {_line(s.get('erasure_id'))} {_line(s.get('scope_type'))}"]
    head.append(scope_text(str(s.get("scope_type") or ""), str(s.get("scope_value") or "")))
    if s.get("reference"):
        head.append(_line(s.get("reference")))
    by = cli_text.actor_text(str(s.get("requester") or ""))
    requested = f"requested {_when(s.get('requested_at'))}" + (f" by {_line(by)}" if by else "")
    state = str(s.get("status") or "")
    ended = _when(s.get("completed_at"))
    lines = [_DOT.join(head)]
    lines.append(f"Status: {state}{' ' + ended if ended else ''} ({requested})")
    if s.get("failure_reason"):
        lines.append(f"Failure: {_line(s.get('failure_reason'))}")
    if s.get("scope_type") == "speaker":
        lines += _speaker_lines(s)
    copies = s.get("copies_reached")
    if copies:
        left = [(_store(c), int(c["residue"])) for c in copies if (c.get("residue") or 0) > 0]
    else:
        left = sorted((str(t), int(c)) for t, c in (s.get("residue") or {}).items())
    if left:
        lines.append("Residue found: " + ", ".join(f"{_line(t)} {c:,}" for t, c in left))
    if waits := _waits(s):
        lines.append(waits)
    lines += _written_left_lines(s)
    if copies:
        lines.append("Stores reached:")
        lines += [f"  {_reach_line(c)}" for c in copies]
    return lines


# A store's note in words: why it is counted as it is.
_REACH_NOTES: Final = {
    "no_noncurrent_expiry": "no noncurrent expiry",
    "not_versioned": "not versioned: a delete is final",
    "lifecycle_unreadable": "bucket rules unreadable",
    "keys_not_listed": "keys not listed",
    "ttl": "expire by time",
    "codes_only": "mirrors: codes only",
}


def _store(copy: Mapping[str, Any]) -> str:
    return str(copy.get("label") or copy.get("store") or "")


def _reach_line(copy: Mapping[str, Any]) -> str:
    """One store an erasure reached: its label, what it left, when a copy that expires
    by itself is gone, and why it is counted as it is."""
    residue = copy.get("residue")
    parts = [f"{_line(_store(copy))} {'not counted' if residue is None else f'{int(residue):,}'}"]
    if copy.get("gone_by"):
        parts.append(f"gone by {_when(copy['gone_by'])}")
    note = str(copy.get("note") or "")
    if note.startswith("noncurrent_days:"):
        parts.append(f"expire after {_plural(int(note.partition(':')[2]), 'day', 'days')}")
    elif words := _REACH_NOTES.get(note):
        parts.append(words)
    return _DOT.join(parts)


def list_lines(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """Two lines per erasure: the fields a reader splits on two spaces (the full id,
    status, requested time, scope type), then, indented, the scope, reference and a
    speaker erasure's counts."""
    out: list[str] = []
    for r in rows:
        out.append(
            _SEP.join(
                [
                    _line(r.get("erasure_id")),
                    _line(r.get("status")),
                    _when(r.get("requested_at")),
                    _line(r.get("scope_type")),
                ]
            )
        )
        tail = [scope_text(str(r.get("scope_type") or ""), str(r.get("scope_value") or ""))]
        if r.get("reference"):
            tail.append(_line(r.get("reference")))
        if r.get("scope_type") == "speaker":
            tail.append(
                ", ".join(
                    [
                        _plural(int(r.get("documents_rewritten") or 0), "document", "documents"),
                        _plural(int(r.get("turns_removed") or 0), "turn", "turns"),
                        _plural(int(r.get("decisions_purged") or 0), "decision", "decisions"),
                    ]
                )
            )
        tail.append(f"by {_line(cli_text.actor_text(str(r.get('requester') or '')))}")
        out.append("    " + _DOT.join(tail))
    return out or ["No erasures."]


def warning_lines(
    saved: Mapping[str, Any],
    path: str,
    *,
    session: Sequence[str],
    leave_mirrors: Collection[str] = (),
) -> list[str]:
    """What an erasure of this saved preview leaves, and what it reaches past the listed
    documents, printed before it is confirmed. `session` is the run's session options,
    which a printed command carries; `leave_mirrors` the mirrors `--leave-mirror` names."""
    from loom.cli_erasure import _doc_line, mirror_sources, ordered_documents

    answer = saved.get("answer") or {}
    out: list[str] = []
    if left := answer.get("unchecked_namespaces") or []:
        out.append(
            f"{_plural(len(left), 'namespace was', 'namespaces were')} not checked and "
            f"{'is' if len(left) == 1 else 'are'} not erased: preview them with "
            "--unchecked-from"
        )
    for b in answer.get("namespaces") or []:
        for m in b.get("mirrors") or []:
            kept, retiring = mirror_sources(m)
            code = _escaped(m.get("code"))
            if kept and m.get("code") in leave_mirrors:
                out.append(
                    f"{', '.join(kept)} ({_line(b.get('namespace'))}) keeps per-item copies in "
                    f"mirror {code}: left by --leave-mirror. Removing the source or erasing the "
                    "namespace removes them."
                )
            elif kept:
                out.append(
                    f"{', '.join(kept)} ({_line(b.get('namespace'))}) keeps per-item copies in "
                    f"mirror {code}: this erasure erases the person's words there too; "
                    f"--leave-mirror {code} leaves them."
                )
            if retiring:
                one = len(retiring) == 1
                out.append(
                    f"{', '.join(retiring)} ({_line(b.get('namespace'))}) "
                    f"{'is' if one else 'are'} no longer mirrored: {'its' if one else 'their'} "
                    "copies in a mirror are being retired by the switch and need no action."
                )
        if rows := len(b.get("code_rows") or []) + int(b.get("code_rows_more") or 0):
            out.append(
                f"{_plural(rows, 'change-history row', 'change-history rows')} by the "
                f"person's login ({_line(b.get('namespace'))}) lose their text: each keeps "
                "its number, files and merge commit."
            )
    by_name = [
        f"  {_doc_line(ns, d)}"
        for ns, d in ordered_documents(answer)
        if d.get("match_basis") == "name_only" and d.get("selected_names")
    ]
    if by_name:
        out.append(
            "These match by name only and can be other people with the same name; their "
            "turns are erased:"
        )
        out += by_name[:NAME_ONLY_LINES]
        if (more := len(by_name) - NAME_ONLY_LINES) > 0:
            words = ["loom", "erasure", "speaker", "preview", "--from-preview", path, "--json"]
            out.append(
                f"{_plural(more, 'more name-only document', 'more name-only documents')}; see "
                f"{cli_output.printed_command(words, session)}"
            )
    return out


# ============================================================
# Run
# ============================================================


def _refused(e: LoomError) -> int:
    message = str(e.detail.get("message") or e)
    print(f"loom erasure: {e.code}: {_line(message)}", file=sys.stderr)
    return 1


def _requester(args: argparse.Namespace, base_url: str | None) -> str:
    """`--requester`, else who the server the erasure goes to verifies the caller as,
    asked with the credential the erasure sends (`credentials.whoami`)."""
    if args.requester:
        return str(args.requester)
    from loom import credentials

    return str(credentials.whoami(args.profile, base_url).get("subject") or "")


def _confirmed(args: argparse.Namespace, out: TextIO) -> bool | None:
    """True to erase, False when the person typed something else, None when nothing can
    confirm (no --confirm off a terminal, or a --confirm other than the word). The prompt
    goes to `out`."""
    if args.confirm is not None:
        return True if args.confirm == CONFIRM_WORD else None
    if not sys.stdin.isatty():
        return None
    print(f"Type {CONFIRM_WORD} to confirm: ", end="", file=out, flush=True)
    try:
        return input().strip() == CONFIRM_WORD
    except EOFError:
        return False


@contextlib.asynccontextmanager
async def _agent(args: argparse.Namespace, base_url: str | None) -> AsyncIterator[Any]:
    """An agent on `--org`, else the token's org, with the stored session: an erasure call
    names no namespace of its own."""
    async with _session(argparse.Namespace(**{**vars(args), "namespace": ""}), base_url) as a:
        yield a


async def _erase(
    args: argparse.Namespace, base_url: str | None, saved: Mapping[str, Any], requester: str
) -> Any:
    from loom.erasure import ErasureClient

    async with _agent(args, base_url) as agent:
        return await ErasureClient(agent).request_speaker_from_preview(
            saved,
            requester=requester,
            keep_titles=list(args.keep_title),
            include_naming_decisions=args.delete_naming_decisions,
            retitle_later=not args.no_retitle_later,
            reference=args.reference,
            report_id=args.report,
            leave_mirrors=list(args.leave_mirror),
        )


def run_erase(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure speaker erase`."""
    from loom.cli_erasure import _read_saved
    from loom.erasure import speaker_request_from_preview

    path = args.preview_file
    try:
        saved = _read_saved(path)
        requester = _requester(args, base_url)
        # Built once before the prompt, so a usage error refuses before anything is asked.
        speaker_request_from_preview(
            saved,
            requester=requester,
            keep_titles=args.keep_title,
            leave_mirrors=args.leave_mirror,
        )
    except (OSError, ValueError) as e:
        print(f"loom erasure: {_line(e)}", file=sys.stderr)
        return 2
    except LoomError as e:
        return _refused(e)
    session = cli_output.session_words(args)
    if warnings := warning_lines(saved, path, session=session, leave_mirrors=args.leave_mirror):
        print("\n".join(warnings))
    confirmed = _confirmed(args, sys.stdout)
    if confirmed is None:
        print(f"loom erasure: erase needs --confirm {CONFIRM_WORD}", file=sys.stderr)
        return 2
    if not confirmed:
        print("Nothing was erased.")
        return 1
    try:
        answer = asyncio.run(_erase(args, base_url, saved, requester))
    except LoomError as e:
        if e.detail.get("reason") == "preview_stale":
            preview = ["loom", "erasure", "speaker", "preview", "--from-preview", path]
            again = cli_output.printed_command([*preview, "--save", path], session)
            print(f"{_STALE} Preview again: {again}", file=sys.stderr)
            return 1
        if e.detail.get("reason") == "rollout_incomplete":
            cli_output.report("erasure speaker erase", e)
            return 1
        return _refused(e)
    line = f"Erasure {_line(answer.get('erasure_id'))}"
    if args.reference:
        line += f" ({_line(args.reference)})"
    if args.report:
        line += f" for removal request {_line(args.report)}"
    line += " started."
    if not args.keep_preview:
        with contextlib.suppress(FileNotFoundError):
            os.remove(path)
        line += f" Deleted {_escaped(path)}."
    status = cli_output.printed_command(
        ["loom", "erasure", "status", str(answer.get("erasure_id") or "")], session
    )
    print(f"{line} Follow it with: {status}")
    cli_output.print_notes(answer)
    return 0


def scope_of(args: argparse.Namespace) -> tuple[str, str]:
    """The scope `--user-id` or `--namespace` names: a user id, one namespace, or several
    as a JSON list."""
    if args.user_id is not None:
        return "user_id", args.user_id
    names = list(dict.fromkeys(args.namespace))
    return ("namespace", names[0]) if len(names) == 1 else ("namespace_list", json.dumps(names))


def erase_words(scope_type: str, scope_value: str, *, org: str, server: str) -> str:
    """What an erasure of the scope deletes, and in which org on which server, printed
    before it is confirmed."""
    org_on = f"org {_line(org)} on {_line(server)}"
    if scope_type == "user_id":
        return (
            f"Erases every row filed under user id {_line(scope_value)} in every namespace of "
            f"{org_on}. What the person wrote under their own account is filed under another "
            'user id and stays: the "Not erased" line counts it. Nothing can be restored.'
        )
    names = json.loads(scope_value) if scope_type == "namespace_list" else [scope_value]
    where = (
        f"namespace {_line(names[0])} of {org_on}"
        if len(names) == 1
        else f"{len(names):,} namespaces of {org_on}: {', '.join(_line(n) for n in names)}"
    )
    return (
        f"Erases every memory, document, conversation and event in {where}. Nothing can be "
        "restored."
    )


async def _target(args: argparse.Namespace, base_url: str | None) -> tuple[str, str]:
    """The org and server an erasure call goes to, read before anything is sent."""
    async with _agent(args, base_url) as agent:
        return str(agent.org), server_shown(agent.transport.base_url)


async def _request(
    args: argparse.Namespace, base_url: str | None, scope: tuple[str, str], requester: str
) -> Any:
    from loom.erasure import ErasureClient

    async with _agent(args, base_url) as agent:
        return await ErasureClient(agent).request(
            scope_type=scope[0], scope_value=scope[1], requester=requester, reference=args.reference
        )


def run_request(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure request`."""
    scope = scope_of(args)
    out = text_out(args)
    try:
        requester = _requester(args, base_url)
        org, server = asyncio.run(_target(args, base_url))
    except LoomError as e:
        return _refused(e)
    print(erase_words(*scope, org=org, server=server), file=out)
    confirmed = _confirmed(args, out)
    if confirmed is None:
        print(f"loom erasure: request needs --confirm {CONFIRM_WORD}", file=sys.stderr)
        return 2
    if not confirmed:
        print("Nothing was erased.", file=out)
        return 1
    # The org the sentence named, whatever the token says by the time it is sent.
    sent = argparse.Namespace(**{**vars(args), "org": org})
    try:
        answer = asyncio.run(_request(sent, base_url, scope, requester))
    except LoomError as e:
        return _refused(e)
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
    else:
        shown = {
            "scope_type": scope[0],
            "scope_value": scope[1],
            "requester": requester,
            "reference": args.reference,
            **answer,
        }
        lines = status_lines(shown)
        if answer.get("status") == "in_progress":
            follow = ["loom", "erasure", "status", str(answer.get("erasure_id") or "")]
            words = cli_output.printed_command(follow, cli_output.session_words(args))
            lines.append(f"Follow it with: {words}")
        print("\n".join(lines))
        cli_output.print_notes(answer)
    return 1 if answer.get("status") == "failed" else 0


async def _export(
    args: argparse.Namespace, base_url: str | None, scope: tuple[str, str], requester: str
) -> Any:
    from loom.erasure import ErasureClient

    async with _agent(args, base_url) as agent:
        return await ErasureClient(agent).export(
            scope_type=scope[0],
            scope_value=scope[1],
            requester=requester,
            section_limit=args.section_limit,
        )


def export_lines(path: str, answer: Mapping[str, Any]) -> list[str]:
    """The counts of an export written to `path`, and the sections cut at the limit."""
    counts = answer.get("counts") or {}
    found = ", ".join(f"{key.replace('_', ' ')} {int(counts.get(key) or 0):,}" for key in _SECTIONS)
    lines = [f"Exported to {_escaped(path)}: {found}"]
    cut = [key.replace("_", " ") for key in _SECTIONS if (answer.get(key) or {}).get("truncated")]
    if cut:
        lines.append(
            f"Stopped at the limit in {', '.join(cut)}: raise --section-limit for the rest"
        )
    return lines


def _write_new(path: str, data: Any) -> None:
    """Write `data` as JSON to a new file only its owner can read: an existing file or a
    link at `path` is refused, never followed or overwritten."""
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
    with os.fdopen(os.open(path, flags, 0o600), "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, default=str)


def run_export(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure export`."""
    if not 1 <= args.section_limit <= 100_000:
        print("loom erasure: --section-limit takes 1 to 100000", file=sys.stderr)
        return 2
    if os.path.lexists(args.out):
        print(f"loom erasure: {_escaped(args.out)} exists: name a new file", file=sys.stderr)
        return 2
    scope = scope_of(args)
    try:
        requester = _requester(args, base_url)
        answer = asyncio.run(_export(args, base_url, scope, requester))
    except LoomError as e:
        return _refused(e)
    try:
        _write_new(args.out, answer)
    except OSError as e:
        print(f"loom erasure: {_line(e)}", file=sys.stderr)
        return 1
    print("\n".join(export_lines(args.out, answer)))
    cli_output.print_notes(answer)
    return 0


BY_EMAIL_NOT_READY: Final = (
    "Not every Loom replica can find erasures by email yet; retry in a minute."
)


async def _status(args: argparse.Namespace, base_url: str | None) -> Any:
    from loom.erasure import ErasureClient

    async with _agent(args, base_url) as agent:
        return await ErasureClient(agent).status(args.erasure_id)


async def _list(args: argparse.Namespace, base_url: str | None) -> Any:
    from loom.erasure import ErasureClient

    async with _agent(args, base_url) as agent:
        return await ErasureClient(agent).list(
            limit=args.limit, status=args.status, person_email=args.email
        )


def run_status(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure status`."""
    try:
        answer = asyncio.run(_status(args, base_url))
    except LoomError as e:
        return _refused(e)
    if answer is None:
        print(f"loom erasure: no erasure {_line(args.erasure_id)} you can read", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return 0
    print("\n".join(status_lines(answer)))
    cli_output.print_notes(answer)
    return 0


def run_list(args: argparse.Namespace, base_url: str | None) -> int:
    """Run `loom erasure list`."""
    if not 1 <= args.limit <= 500:
        print("loom erasure: --limit takes 1 to 500", file=sys.stderr)
        return 2
    try:
        answer = asyncio.run(_list(args, base_url))
    except NotAppliedError as e:
        if "person_email" not in e.fields:
            return _refused(e)
        # A replica a release behind answers every erasure, which are not all the person's.
        print(f"loom erasure: {BY_EMAIL_NOT_READY}", file=sys.stderr)
        return 1
    except LoomError as e:
        return _refused(e)
    if args.json:
        print(json.dumps(answer, indent=2, default=str))
        return 0
    print("\n".join(list_lines(answer.get("rows") or [])))
    cli_output.print_notes(answer)
    return 0


__all__ = [
    "add_erase_parser",
    "add_saga_parsers",
    "erase_words",
    "export_lines",
    "list_lines",
    "person_text",
    "run_erase",
    "run_export",
    "run_list",
    "run_request",
    "run_status",
    "scope_of",
    "scope_text",
    "status_lines",
    "warning_lines",
]
