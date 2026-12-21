"""The text agents read of a team vocabulary: one line per entry, the startup index, the
blocks of a prompt and of a file, and the manifest a coding-agent plugin matches with
(docs/architecture/team-vocabulary.md#delivery).

Every budget counts `shown_chars`, the length once the pack escapes `<` and `>`, against
four characters a token, so a section never outgrows what `put` trims it to. Pure: no
I/O.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final, Literal

from server.code.domain.anchor import bare_name
from server.identity.domain.code_refs import shown_ref
from server.identity.domain.vocabulary_compile import (
    STALE_STATES,
    CompiledVocabulary,
    VocabEntry,
    VocabRef,
)
from server.identity.domain.vocabulary_match import Match, MatchKey
from server.memory.domain.context_layout import tokens_of

LABEL: Final = "Team vocabulary"
LEAD: Final = "Terms defined by this namespace's admins. Where the code disagrees, the code wins."
# The startup index's tokens, the entries of a prompt's block and of a file's, and the
# refs a line lists before "+N more": what an agent reads, the same from every replica.
INDEX_TOKENS: Final = 100
PROMPT_ENTRIES: Final = 5
FILE_ENTRIES: Final = 3
# not a setting: the plugins' file hook applies the same bound to the manifest's lines
LINE_TOKENS_MAX: Final = 200
CODE_REFS_SHOWN: Final = 3
# What one plugin hook parses per event, in the manifest's match index, its lines, and
# its paths with the file lines.
MANIFEST_KEYS_BYTES: Final = 256 * 1024
MANIFEST_LINES_BYTES: Final = 128 * 1024
MANIFEST_PATHS_BYTES: Final = 128 * 1024

HEAD: Final = f"{LABEL}\n{LEAD}"  # the first two lines of every block
_STOPS: Final = (".", "!", "?", "…", ":")
# The JSON overhead of one manifest key and one entry, beside their text.
_KEY_BYTES: Final = 48
_ENTRY_BYTES: Final = 64

CodeForm = Literal["full", "count", "none"]


@dataclass(frozen=True, slots=True)
class ReaderView:
    readable: frozenset[str]  # repo ids the reader may read
    admin: bool  # admin of the namespace: only decides whether stale counts are reported


@dataclass(frozen=True, slots=True)
class Block:
    text: str  # joined(lines)
    served: tuple[str, ...]  # entry ids, in block order
    lines: tuple[str, ...]  # the line of each of `served`, its Code form chosen
    tokens: int
    left_out: tuple[str, ...]  # entry ids whose line did not fit the budget


@dataclass(frozen=True, slots=True)
class ManifestKey:
    rest: tuple[str, ...]  # the key's tokens after the first
    code_only: bool
    entry: int
    alias: str


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    id: str
    has_refs: bool
    line: str
    file_line: str
    tokens: int
    file_tokens: int


@dataclass(frozen=True, slots=True)
class ManifestData:
    entries: tuple[ManifestEntry, ...]
    first: Mapping[str, tuple[ManifestKey, ...]]
    paths: Mapping[str, tuple[int, ...]]
    complete: bool
    lines_complete: bool
    paths_complete: bool
    bytes: int  # the estimated size of the manifest's JSON


def shown_chars(text: str) -> int:
    """The length of `text` once the pack escapes it (`context_layout.escape_data`
    writes `<` and `>` as `&lt;` and `&gt;`)."""
    return len(text) + 3 * (text.count("<") + text.count(">"))


def shown_tokens(text: str) -> int:
    return tokens_of(shown_chars(text))


def lookup(name: str) -> str:
    """The hint that reads one entry: the op call as JSON an agent copies, through
    `loom_op`, the route every MCP roster has. `<` and `>` are written `\\u003c` and
    `\\u003e`, which the pack does not escape and JSON reads back."""
    call = json.dumps(
        {"op": "namespace.list_ontology", "arguments": {"names": [name]}}, ensure_ascii=False
    )
    return "loom_op " + call.replace("<", "\\u003c").replace(">", "\\u003e")


def stale_phrase(ref: VocabRef) -> str:
    """What changed at a Changed or Missing ref, named by its symbol (or its path for a
    file ref), since it was accepted or since an admin last confirmed it."""
    name = bare_name(ref.symbol) if ref.symbol else ref.path
    when = "this was last confirmed" if ref.confirmed else "this was accepted"
    if ref.shown_state == "missing":
        return f"{name} was removed since {when}"
    if ref.change_kind == "signature":
        return f"{name}'s signature changed since {when}"
    return f"{name} changed since {when}"


def readable_refs(e: VocabEntry, view: ReaderView) -> list[VocabRef]:
    """The entry's refs its line shows this reader: those in repositories the reader may
    read, under a repository name."""
    return [r for r in e.refs if r.repo_id in view.readable and r.repo_name]


def line(e: VocabEntry, view: ReaderView, *, code: CodeForm) -> str:
    """The entry as an agent reads it: `{name}[ (relation[, transitive])][ — {description}]`
    `{stop}[ Notes: {notes}{stop}][ Code: ...][ {marker}]`, as one line.
    `code` "full" lists the refs the reader may read at their current place, "count"
    gives their number and the lookup hint, "none" leaves the Code part out (a file
    line). A stop is added after a text that does not end in one, so the parts never
    read as one clause."""
    text = _flat(e.name)
    if e.kind == "relation_verb":
        text += " (relation, transitive)" if e.transitive else " (relation)"
    if e.description:
        text += f" — {e.description}"
    text = _stopped(text)
    notes = _flat(e.usage_notes)
    if notes:
        text += f" Notes: {_stopped(notes)}"
    readable = readable_refs(e, view)
    if readable and code == "full":
        shown = [shown_ref(r.repo_name, r.path, r.symbol) for r in readable[:CODE_REFS_SHOWN]]
        more = len(readable) - len(shown)
        text += " Code: " + ", ".join(shown) + (f", +{more} more" if more else "")
    elif readable and code == "count":
        n = len(readable)
        them = "1 ref; read it" if n == 1 else f"{n} refs; read them"
        text += f" Code: {them} with {lookup(e.name)}"
    marker = _marker(e.refs, view)
    return f"{text} {marker}" if marker else text


def _stopped(text: str) -> str:
    return text if text.endswith(_STOPS) else text + "."


def _flat(text: str) -> str:
    """`text` with its whitespace folded to single spaces: a name, an alias or notes that
    hold a newline never split a line or start another `- ` item."""
    return " ".join(text.split())


def _marker(refs: Sequence[VocabRef], view: ReaderView) -> str:
    """The possibly-stale marker from Changed and Missing refs: the first the reader may
    read named, the others counted; one the reader may not read named nowhere. Renamed,
    pending and unresolved refs mark nothing."""
    stale = [r for r in refs if r.shown_state in STALE_STATES]
    if not stale:
        return ""
    readable = [r for r in stale if r.repo_id in view.readable]
    if not readable:
        return "[possibly stale; read the code before relying on it]"
    phrase = stale_phrase(readable[0])
    if more := len(readable) - 1:
        phrase += f", and {more} more {'ref' if more == 1 else 'refs'} changed"
    return f"[possibly stale: {phrase}; read the code before relying on it]"


def joined(lines: Sequence[str]) -> str:
    """The block of `lines`: the label, the lead and one `- {line}` each; '' for none."""
    if not lines:
        return ""
    return HEAD + "".join(f"\n- {text}" for text in lines)


def index_body(v: CompiledVocabulary, *, tokens: int) -> tuple[str, bool]:
    """The startup index within `tokens`, label and lead included: the names in kind and
    name order, each with its aliases (and a verb's kind flag), then the lookup tail. A
    name that does not fit ends the list with how many are left. The text and whether
    every name is in it."""
    if not v.entries:
        return "", True
    tail = f"; read one with {lookup('NAME')}"
    head = HEAD + "\n"
    listed: list[str] = []
    used = shown_chars(head)
    for i, e in enumerate(v.entries):
        name = _index_name(e)
        rest = len(v.entries) - i - 1
        end = tail if not rest else f", and {rest} more{tail}"
        cost = shown_chars(f", {name}" if listed else name)
        if used + cost + shown_chars(end) > tokens * 4:
            break
        listed.append(name)
        used += cost
    left = len(v.entries) - len(listed)
    if not listed:
        return f"{head}{left} {'term' if left == 1 else 'terms'}{tail}", False
    names = ", ".join(listed)
    if left:
        return f"{head}{names}, and {left} more{tail}", False
    return f"{head}{names}{tail}", True


def _index_name(e: VocabEntry) -> str:
    name = _flat(e.name)
    also = f"also: {', '.join(_flat(a) for a in e.aliases)}" if e.aliases else ""
    if e.kind == "relation_verb":
        flag = "relation, transitive" if e.transitive else "relation"
        return f"{name} ({flag}; {also})" if also else f"{name} ({flag})"
    return f"{name} ({also})" if also else name


def prompt_block(
    v: CompiledVocabulary,
    matches: Sequence[Match],
    view: ReaderView,
    *,
    tokens: int,
    seen: frozenset[str],
) -> Block:
    """The lines of the first PROMPT_ENTRIES matched entries the session does not hold,
    in match order, within `tokens` with the label and the lead (`prompt_line`)."""
    lines: list[str] = []
    served: list[str] = []
    left_out: list[str] = []
    used = shown_chars(HEAD)
    unseen = [v.entries[m.entry] for m in matches if v.entries[m.entry].id not in seen]
    for e in unseen[:PROMPT_ENTRIES]:
        fitted = prompt_line(e, view, room=tokens * 4 - used)
        if fitted is None:
            left_out.append(e.id)
            continue
        lines.append(fitted[0])
        served.append(e.id)
        used += shown_chars(f"\n- {fitted[0]}")
    return _block(lines, served, left_out)


def prompt_line(e: VocabEntry, view: ReaderView, *, room: int) -> tuple[str, CodeForm] | None:
    """The entry's line as a prompt's block prints it in `room` shown characters, its
    `\n- ` included, with its Code form: the refs listed, else their count; None when
    neither fits. Notes are never cut."""
    forms: tuple[CodeForm, ...] = ("full", "count") if readable_refs(e, view) else ("none",)
    for code in forms:
        text = line(e, view, code=code)
        if shown_chars(f"\n- {text}") <= room:
            return text, code
    return None


def file_block(
    v: CompiledVocabulary, entries: Sequence[int], view: ReaderView, *, seen: frozenset[str]
) -> Block:
    """The lines, without their Code part, of the first FILE_ENTRIES of `entries` (indexes
    of entries whose refs point at a file) the session does not hold, each within
    LINE_TOKENS_MAX."""
    lines: list[str] = []
    served: list[str] = []
    left_out: list[str] = []
    for i in entries:
        e = v.entries[i]
        if e.id in seen or e.id in served:
            continue
        if len(served) == FILE_ENTRIES:
            break
        text = line(e, view, code="none")
        if shown_tokens(text) > LINE_TOKENS_MAX:
            left_out.append(e.id)
            continue
        lines.append(text)
        served.append(e.id)
    return _block(lines, served, left_out)


def _block(lines: list[str], served: list[str], left_out: list[str]) -> Block:
    text = joined(lines)
    return Block(text, tuple(served), tuple(lines), shown_tokens(text), tuple(left_out))


def manifest(
    v: CompiledVocabulary,
    view: ReaderView,
    *,
    keys_bytes: int = MANIFEST_KEYS_BYTES,
    lines_bytes: int = MANIFEST_LINES_BYTES,
    paths_bytes: int = MANIFEST_PATHS_BYTES,
) -> ManifestData:
    """What a coding-agent plugin matches with, for this reader, in entry order: the
    first-token index of the keys, each entry's line and file line, and the paths of the
    refs the reader may read. Past a byte bound the later entries go without keys
    (`complete` false), lines (`lines_complete` false) or paths (`paths_complete` false)."""
    keyed, keys_used = len(v.entries), 0
    for key in v.keys:  # in entry order
        cost = _KEY_BYTES + len(key.alias.encode()) + sum(len(t.encode()) + 3 for t in key.tokens)
        if keys_used + cost > keys_bytes:
            keyed = key.entry
            break
        keys_used += cost
    first = {
        token: kept
        for token, keys in v.matcher.by_first.items()
        if (kept := tuple(_manifest_key(k) for k in keys if k.entry < keyed))
    }
    entries: list[ManifestEntry] = []
    paths: dict[str, list[int]] = {}
    lines_used = paths_used = 0
    lines_complete = paths_complete = True
    for i, e in enumerate(v.entries):
        text = line(e, view, code="full") if lines_complete else ""
        cost = _ENTRY_BYTES + len(e.id.encode()) + len(text.encode())
        if text and lines_used + cost > lines_bytes:
            lines_complete, text = False, ""
        elif text:
            lines_used += cost
        file_line = ""
        places = _readable_paths(e, view)
        if places and paths_complete:
            file_line = line(e, view, code="none")
            cost = len(file_line.encode()) + sum(len(p.encode()) + 8 for p in places)
            if paths_used + cost > paths_bytes:
                paths_complete, file_line = False, ""
            else:
                paths_used += cost
                for place in places:
                    paths.setdefault(place, []).append(i)
        entries.append(
            ManifestEntry(
                id=e.id,
                has_refs=bool(readable_refs(e, view)),
                line=text,
                file_line=file_line,
                tokens=shown_tokens(text),
                file_tokens=shown_tokens(file_line),
            )
        )
    return ManifestData(
        entries=tuple(entries),
        first=first,
        paths={k: tuple(p) for k, p in paths.items()},
        complete=keyed == len(v.entries),
        lines_complete=lines_complete,
        paths_complete=paths_complete,
        bytes=keys_used + lines_used + paths_used,
    )


def _manifest_key(k: MatchKey) -> ManifestKey:
    return ManifestKey(k.tokens[1:], k.code_only, k.entry, k.alias)


def _readable_paths(e: VocabEntry, view: ReaderView) -> list[str]:
    """'<repo_id>:<path>' of the entry's refs the reader may read, current and declared."""
    return list(
        dict.fromkeys(
            f"{r.repo_id}:{p}"
            for r in e.refs
            if r.repo_id in view.readable
            for p in (r.path, r.declared_path)
        )
    )
