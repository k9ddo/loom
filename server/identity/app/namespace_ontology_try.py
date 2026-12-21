"""namespace.try_ontology: which team vocabulary terms a prompt, then a read of a file,
would give an agent, with the exact text the plugins and context.pack deliver; and the
line of one term as an edit would leave it, checked as a register checks it and saved
nowhere (docs/features/team-vocabulary.md#try-a-prompt)."""

from __future__ import annotations

import posixpath
from typing import Any, Final

from server.code.app.repo_scope import Repository
from server.code.domain.index.repos import RegistryUnread
from server.core.errors import ValidationError
from server.core.listed_names import quoted_name, quoted_names
from server.identity.api.models_namespace_catalog import NamespaceRegisterOntologyInput
from server.identity.api.models_ontology_try import (
    NamespaceTryOntologyInput,
    NamespaceTryOntologyOutput,
    TryEntry,
    TryPreview,
    _SkippedEntry,
    _TriedEntry,
)
from server.identity.app import code_refs, vocabulary
from server.identity.app.namespace_ontology import preview_entry, shown_refs
from server.identity.domain import vocabulary_render as render
from server.identity.domain.vocabulary import deliverable
from server.identity.domain.vocabulary_compile import CompiledVocabulary, compile_entry
from server.identity.domain.vocabulary_match import Match
from server.settings import settings

# A try answers a read, not a write: its texts take no "Not registered: " prefix.
_TEXT: Final = {
    "try_entry_with_prompt": (
        "Send entry alone: a preview of one term takes no prompt or file_path."
    ),
    "ref_repository_required": (
        "No repository named for {file_path}, and this namespace does not have exactly one "
        "you can read; choose one{readable}."
    ),
    "ref_repository_unknown": "No repository {repo} that you can read; choose another.",
    "ref_repository_ambiguous": (
        "{repo} names {n} repositories you can read; choose one by id: {candidates}."
    ),
}


async def handle_namespace_try_ontology(
    input: NamespaceTryOntologyInput,
) -> NamespaceTryOntologyOutput:
    """The prompt's block and the file's block as agents would get them, or with `entry`
    the line of one term as an edit would leave it."""
    if input.entry is not None:
        if input.prompt or input.file_path:
            raise ValidationError(_TEXT["try_entry_with_prompt"], reason="try_entry_with_prompt")
        return await _preview(input, input.entry)
    budget = vocabulary.section_tokens("task")
    if not budget:
        return NamespaceTryOntologyOutput(enabled=False)
    repo = await _file_repository(input) if input.file_path else None
    v = await vocabulary.load_vocabulary(input.org, input.namespace)
    if v is None:
        return NamespaceTryOntologyOutput(enabled=True, budget_tokens=budget)
    view = await vocabulary.reader_view(input.org, input.namespace, v)
    seen = frozenset(input.seen)
    scan = v.matcher.scan(input.prompt)
    block = render.prompt_block(v, scan.found, view, tokens=budget, seen=seen)
    why = {v.entries[m.entry].id: _why(m) for m in scan.found}
    out = NamespaceTryOntologyOutput(
        matched=[
            _tried(v, i, text, why[i]) for i, text in zip(block.served, block.lines, strict=True)
        ],
        skipped=_skipped(v, scan.found, scan.held, block, seen),
        text=block.text,
        tokens=block.tokens,
        enabled=True,
        entries=len(v.entries),
        capped=v.capped,
        budget_tokens=budget,
    )
    if repo is not None:
        path = posixpath.normpath(input.file_path.strip()).lstrip("/")
        files = render.file_block(
            v, v.by_path.get((repo.repo_id, path), ()), view, seen=seen | set(block.served)
        )
        out.file_matched = [
            _tried(v, i, text, "file") for i, text in zip(files.served, files.lines, strict=True)
        ]
        out.file_text, out.file_tokens = files.text, files.tokens
    return out


def _why(m: Match) -> str:
    return f"alias:{m.alias}" if m.alias else "name"


def _tried(v: CompiledVocabulary, entry_id: str, text: str, why: str) -> _TriedEntry:
    return _TriedEntry(
        id=entry_id,
        name=v.by_id[entry_id].name,
        why=why,
        line=text,
        tokens=render.shown_tokens(text),
    )


def _skipped(
    v: CompiledVocabulary,
    found: tuple[Match, ...],
    held: tuple[Match, ...],
    block: render.Block,
    seen: frozenset[str],
) -> list[_SkippedEntry]:
    """The terms the prompt names that it does not deliver: those the common-word guard
    held, with the key it held; those whose line did not fit; and those past the five a
    prompt delivers. A term the session holds is no skip."""
    out = [
        _SkippedEntry(
            id=e.id, name=e.name, reason="common_word_guard", why=_why(m), code_only=e.code_only
        )
        for m in held
        if (e := v.entries[m.entry]).id not in seen
    ]
    out += [_SkippedEntry(id=i, name=v.by_id[i].name, reason="over_budget") for i in block.left_out]
    unseen = [e for m in found if (e := v.entries[m.entry]).id not in seen]
    out += [
        _SkippedEntry(id=e.id, name=e.name, reason="entry_cap")
        for e in unseen[render.PROMPT_ENTRIES :]
    ]
    return out


async def _file_repository(input: NamespaceTryOntologyInput) -> Repository:
    """The readable repository of `file_path`: the one `repo` names, else the namespace's
    one repository the caller reads; refused as a register refuses a ref's repository,
    in a try's words."""
    defaults: list[Repository] = []
    if not input.repo:
        try:
            defaults = await code_refs.namespace_repositories(input.org, input.namespace)
        except RegistryUnread:  # unread: closed, as a namespace with none
            pass

    def refused(reason: str, **detail: Any) -> ValidationError:
        # What the call sent stands quoted, as in a ref refusal: the call ledger keeps the
        # message with quoted text removed, so a credential typed into `repo` stays out.
        words = dict(detail, file_path=quoted_name(input.file_path))
        if "repo" in detail:
            words["repo"] = quoted_name(detail["repo"])
        if reason == "ref_repository_required":
            listed = quoted_names(detail["readable"])
            words["readable"] = f": {listed}" if listed else ""
        elif reason == "ref_repository_ambiguous":
            words["candidates"] = ", ".join(
                f"{c['id']} ({c['remote']})" for c in detail["candidates"]
            )
        field = "file_path" if reason == "ref_repository_required" else "repo"
        return ValidationError(_TEXT[reason].format(**words), reason=reason, field=field, **detail)

    return await code_refs.repository_of(input.org, input.repo, refused, defaults)


async def _preview(input: NamespaceTryOntologyInput, sent: TryEntry) -> NamespaceTryOntologyOutput:
    """The line of `sent` merged over the stored entry, rendered from the request and the
    stored rows, never the cache, so it shows the edit; checked as a register checks it,
    and nothing written. The entry cap is checked only against a build this process holds."""
    register = NamespaceRegisterOntologyInput(
        org=input.org,
        namespace=input.namespace,
        kind=sent.kind,
        name=sent.name,
        usage_notes=sent.usage_notes,
        code_refs=sent.code_refs,
        transitive=sent.transitive,
        aliases=sent.aliases,
    )
    row, view, live = await preview_entry(
        register, status=sent.status, description=sent.description
    )
    # each kept ref where its live row found the code, marked as agents read it; only an
    # accepted entry's refs are followed
    entry = compile_entry(row, live if row["status"] == "accepted" else (), repo_names=view.names)
    reader = render.ReaderView(view.readable, admin=False)
    budget = vocabulary.section_tokens("task")
    # The line as a block of this one term prints it, or the whole line when none fits.
    room = budget * 4 - render.shown_chars(render.HEAD)
    fitted = render.prompt_line(entry, reader, room=room)
    whole: render.CodeForm = "full" if render.readable_refs(entry, reader) else "none"
    text, code = fitted or (render.line(entry, reader, code=whole), whole)
    file_line = render.line(entry, reader, code="none")
    why = _not_delivered(input, row) or ("" if fitted else "over_budget")
    shown, declared = shown_refs(row["code_refs"], view)
    return NamespaceTryOntologyOutput(
        enabled=bool(budget),
        budget_tokens=budget,
        preview=TryPreview(
            line=text,
            tokens=render.shown_tokens(text),
            code=code,
            file_line=file_line,
            file_tokens=render.shown_tokens(file_line),
            delivered=not why,
            why=why,
            code_only=entry.code_only,
            code_refs=shown,
            code_refs_declared=declared,
        ),
    )


def _not_delivered(input: NamespaceTryOntologyInput, row: dict[str, Any]) -> str:
    """Why agents would not be told the entry, '' when they would. The cap is read from
    the build this process holds: its last compiled entry, in kind and name order."""
    status = row["status"]
    if status != "accepted":
        return "pending" if status == "pending" else "retired"
    if not deliverable(status, row["usage_notes"], row["code_refs"]):
        return "no_notes_or_refs"
    if not settings.vocabulary_section_tokens:
        return "delivery_off"
    held = vocabulary.cached(input.org, input.namespace)
    if held is not None and held.last_id:
        last = tuple(held.last_id.split("/", 1))
        if (row["kind"], row["name"]) > last:
            return "over_cap"
    return ""
