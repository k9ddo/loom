"""memory.instructions_plan: the edit that brings a repository's instruction file up to date
with the rules Loom holds for it.

The client sends the repository's instruction files (the plugins redact them first) and
names the target. The plan reads the memories tagged for the repository in up to four
namespaces, keeps the decided rules a person stated (`_judge`), ranks them by the days they
were served in the last two weeks, then reinforcement, then recency, and drops the ones a
file the client loads at session start already states. It rewrites a line Loom wrote
earlier whose memory changed, removes one whose memory went away or is out of date (a PR
or issue its text calls unfinished merged or closed since), and marks a line that already
states a rule with that rule's marker. Rules close in meaning to a file line are listed,
not added: an embedding cannot tell a paraphrase from a contradiction.

It writes nothing. The answer is line edits of the target as received, the new text and a
diff; the client applies them to its own file while that file still hashes to
`base_sha256`. File text is never logged or stored.
"""

from __future__ import annotations

import asyncio
import hashlib
import posixpath
import re
import shlex
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

import numpy as np

from server.code.app.index.instructions_lint import is_instruction_file
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import ValidationError
from server.embedding.documents import fit_inputs
from server.embedding.embedder import get_embedder, no_semantic_embedder
from server.identity.app.namespace import namespace_is_own
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import row_in_read_scope
from server.memory.api.models_instructions import (
    MAX_FILE_BYTES,
    InstructionEdit,
    InstructionLine,
    InstructionRefusal,
    InstructionsPlanInput,
    InstructionsPlanOutput,
    PlanReason,
    RefusalReason,
)
from server.memory.app.conflicts import _resolve_threshold
from server.memory.app.embedder_calibration import resolve_calibration
from server.memory.app.event_ref_reads import marked_memories
from server.memory.app.instruction_hide import BOTH, CLIENT_BIT, client_mask
from server.memory.app.instructions import normalise_repo, resolve_namespaces
from server.memory.domain import served_label
from server.memory.domain.event_refs import EventFlag, phrase
from server.memory.domain.instruction_lines import (
    NIL_ID,
    REDACTED,
    Doc,
    Edits,
    TextRefusal,
    apply,
    default_target,
    ends_with_marker,
    file_markers,
    id12,
    marker_for,
    parse,
    render,
    restates_tokens,
    rule_lines,
    rule_text,
    rule_tokens,
    startup_paths,
    unified_diff,
)
from server.memory.domain.memory_stage import person_attested, said_by_of, stage_of
from server.memory.domain.sensitivity import HIGH, MEDIUM, detect_sensitivity
from server.memory.domain.trust import hash_is_set, row_content_sha256
from server.memory.store import instructions as store
from server.memory.store.curator import served_days_of
from server.memory.store.instructions import Located, LocateTooBroad, RefRow
from server.memory.store.reads import heads_by_ids, memory_rows_by_identity_keys
from server.memory.store.rows import IdentityKey, MemoryRow
from server.observability import degradations
from server.observability.metrics import record_instruction_plan
from server.observability.otel import traced
from server.operations.base import Role

_PLAN = "memory.instructions_plan"
# Keys the locate returns, newest first; past it the scan is cut (`truncated`).
LOCATE_CAP = 20_000  # not a setting: the op's p99 budget is sized on it
# Automatic candidates whose served days are read, best by reinforcement and recency.
PRE_RANK = 2_000
# Automatic candidates whose current version is read, best by served days.
HEAD_POOL = 200
SERVED_WINDOW_DAYS = 14  # not a setting: the ranking counts the last two weeks
# File lines compared with the rules, the startup files' first.
MAX_RULE_LINES = 400  # not a setting: the op's p99 budget is sized on it
EMBED_TIMEOUT_S = 3.0  # not a setting: fits inside the op's p99 budget
# Codex stops reading an instruction file here; a line past it must not hide a memory.
CODEX_MAX_BYTES = 32_768  # not a setting: Codex's own read limit
LONG_FILE_LINES = 200
# Candidates past `limit` the selection looks at, so `more_ready` can say more are ready.
_LOOKAHEAD = 10

_ID12 = re.compile(r"^[0-9a-f]{12}$")
_CHANGED = "that memory changed since it was added"
# The statuses a located memory counts in `repo_tagged` with.
_SCANNED_STATUSES = ("active", "conflicted", "proposed")
_SKILL_COMMAND = (
    "loom skill save --from-memory {target} --namespace {namespace} --name <name> "
    "--description '<when to use it>'"
)
# The refusal detail of a memory whose namespace's out-of-date check could not be read.
_OUT_OF_DATE_UNREAD = "out-of-date check unavailable; run the plan again"
# The X3 cause of a failed out-of-date read, by exception class name, so the memory app
# needs no import from the code domain (`RegistryUnread`); any other failure reads
# "the check could not be read".
_OOD_CAUSE = {
    "RegistryUnread": "the server has not read its repository list since it started",
    "IncompleteRead": "too many event references to check",
}

Key = tuple[str, str]  # (namespace, memory_id)


class IncompleteRead(Exception):
    """The out-of-date read came back full: a memory it left out may be out of date too."""


def _gap(feature: str, cause: str, fix: str) -> str:
    """An X3 line for a check the plan could not run."""
    return f"unavailable: {feature} — {cause}; {fix}"


def _partial(feature: str, cause: str, fix: str) -> str:
    """An X3 line for a check the plan ran in part."""
    return f"partial: {feature} — {cause}; {fix}"


# ---- the request's files


@dataclass(frozen=True, slots=True)
class _Files:
    texts: dict[str, str]  # path → text as received
    target: str
    new_file: bool  # the target was not sent: the plan creates it
    docs: dict[str, Doc]  # every sent file and the target
    startup: set[str]  # the files the client loads at session start, the target among them

    @property
    def old_text(self) -> str:
        return self.texts.get(self.target, "")

    def editable(self, path: str, index: int) -> bool:
        """Whether the plan edits line `index` of `path`: a target line outside a generated
        block, which `loom instructions sync` rewrites from its source."""
        return path == self.target and index not in self.docs[path].generated


def _read_files(input: InstructionsPlanInput) -> _Files:
    """The request's files, checked: each an instruction file, each path once, each text at
    most 256 KiB in UTF-8, the target an instruction file. A client bug is a 422, never a
    reason."""
    texts: dict[str, str] = {}
    for f in input.files:
        if not is_instruction_file(f.path):
            raise ValidationError(f"files: {f.path} is not an instruction file")
        if f.path in texts:
            raise ValidationError(f"files: {f.path} is sent twice")
        if len(f.text.encode()) > MAX_FILE_BYTES:
            raise ValidationError(f"files: {f.path} is over 256 KiB")
        texts[f.path] = f.text
    target = input.target_path or default_target(texts, input.client)
    if not is_instruction_file(target):
        raise ValidationError(f"target_path: {target} is not an instruction file")
    docs = {path: parse(text) for path, text in texts.items()}
    docs.setdefault(target, parse(""))
    return _Files(
        texts=texts,
        target=target,
        new_file=target not in texts,
        docs=docs,
        startup=startup_paths(texts, input.client, target),
    )


def _named_ids(memory_ids: Iterable[str]) -> list[tuple[str, str]]:
    """(as named, the id or its 12 hex digits in lower case) for each named memory."""
    out = []
    for raw in memory_ids:
        lowered = raw.strip().lower()
        if _ID12.match(lowered):
            out.append((raw, lowered))
            continue
        try:
            out.append((raw, str(UUID(lowered))))
        except ValueError:
            raise ValidationError(
                f"memory_ids: {raw[:40]} is neither a memory id nor its first 12 hex digits"
            ) from None
    return out


# ---- memories


@dataclass(frozen=True, slots=True)
class _Memory:
    """A memory the plan may read: its namespace, id and identity key."""

    namespace: str
    memory_id: str
    identity: IdentityKey  # (org, namespace, agent, user_id, session_id, memory_key)
    reinforcement: int = 0
    updated: float = 0.0  # epoch seconds of its newest tagged version

    @property
    def key(self) -> Key:
        return self.namespace, self.memory_id

    @property
    def memory_key(self) -> str:
        return self.identity[5]

    @property
    def user_id(self) -> str:
        return self.identity[3]

    @classmethod
    def of_located(cls, org: str, r: Located) -> _Memory:
        return cls(
            namespace=r.namespace,
            memory_id=r.memory_id,
            identity=(org, r.namespace, r.agent, r.user_id, r.session_id, r.memory_key),
            reinforcement=r.reinforcement_count,
            updated=r.updated_at.timestamp(),
        )

    @classmethod
    def of_ref(cls, org: str, r: RefRow) -> _Memory:
        return cls(
            namespace=r.namespace,
            memory_id=r.memory_id,
            identity=(org, r.namespace, r.agent, r.user_id, r.session_id, r.memory_key),
        )

    @classmethod
    def of_head(cls, head: MemoryRow) -> _Memory:
        return cls(
            namespace=head.namespace,
            memory_id=str(head.memory_id),
            identity=(
                head.org,
                head.namespace,
                head.agent,
                head.user_id,
                head.session_id,
                head.memory_key,
            ),
        )


@dataclass(frozen=True, slots=True)
class _Reading:
    """What a memory's current version says as a rule."""

    sha: str  # the stored content hash, the one a marker carries
    said_by: str
    stage: str
    text: str  # the line's text as a reader is served it; "" when `refusal` is set
    refusal: TextRefusal  # rule_text's refusal of the value


def _reading(head: MemoryRow) -> _Reading:
    sha = row_content_sha256(head)
    stage = stage_of(
        head.memory_type,
        head.tags,
        person_attested=person_attested(head.verified_by, head.verified_sha256, sha),
        pinned=head.pinned,
    )
    text, refusal = rule_text(head.value)
    if text:
        # A decided idea keeps its hedge in storage; the file gets the option alone.
        text = served_label.text(text, stage, head.memory_type, json_text=False)
    return _Reading(sha, said_by_of(head.tags), stage, text, refusal)


def _gone(memory: _Memory, head: MemoryRow) -> bool:
    """A deleted version, or another memory now under its key (a restore)."""
    return (
        head.tombstoned_at is not None
        or head.status == "tombstoned"
        or str(head.memory_id) != memory.memory_id
    )


def _expired(head: MemoryRow) -> bool:
    now = naive_utc_now()
    ends = (head.expires_at, head.valid_to, head.invalid_at)
    return any(end is not None and to_naive_utc(end) <= now for end in ends)


def _sensitive_line(text: str, marker: str) -> bool:
    return detect_sensitivity(render(text, marker)) in (MEDIUM, HIGH)


def declined_at(ref: RefRow | None, sha8: str) -> bool:
    """A review refused the memory at this hash: a declined rewrite beside a line that stays,
    or a declined line."""
    return ref is not None and (
        ref.declined_sha8 == sha8 or (ref.state == "declined" and ref.content_sha8 == sha8)
    )


@dataclass(slots=True)
class _Rule:
    """An eligible memory and the line it writes."""

    memory: _Memory
    text: str
    sha: str
    named: bool
    also_in: str = ""

    @property
    def marker(self) -> str:
        return marker_for(self.memory.memory_id, self.sha)


@dataclass(frozen=True, slots=True)
class _Cited:
    """A line of a startup file whose marker names exactly one memory the plan may read."""

    path: str
    index: int
    sha8: str  # the hash the line's marker carries
    memory: _Memory


@dataclass(frozen=True, slots=True)
class _FileLine:
    path: str
    index: int
    text: str  # the rule text of the line (rule_lines)
    tokens: tuple[str, ...]  # its rule_tokens


# ---- the plan


class _Planner:
    """One plan, step by step. `_plan` calls the steps in order; each
    fills the answer `out` and the state the later steps read."""

    def __init__(
        self,
        input: InstructionsPlanInput,
        tag: str,
        namespaces: list[str],
        files: _Files,
        named_ids: list[tuple[str, str]],
        out: InstructionsPlanOutput,
    ) -> None:
        self.input = input
        self.named_ids = named_ids
        self.org = input.org
        self.tag = tag
        self.namespaces = namespaces
        self.files = files
        self.out = out
        self.scanned = out.scanned
        self.scope = request_scope()
        self.too_broad = False
        self.located: list[Located] = []
        self.by_id12: dict[str, dict[Key, Located]] = defaultdict(dict)
        self.refs: dict[Key, RefRow] = {}
        self.refs_by_id12: dict[str, list[RefRow]] = defaultdict(list)
        self.named: list[tuple[str, _Memory]] = []
        self.in_scan: set[Key] = set()
        self.auto: list[_Memory] = []
        self.pool: list[_Memory] = []
        self.served: dict[str, int] = {}
        self.cited: list[_Cited] = []
        self.heads: dict[IdentityKey, MemoryRow] = {}
        self.eligible: list[_Rule] = []
        self.edits = Edits()
        self.rewritten: set[str] = set()
        self.start_lines: list[_FileLine] = []
        self.thresholds: dict[tuple[str, str], float] = {}
        # The flag of each out-of-date memory the plan read, and the namespaces whose
        # out-of-date check was read (or had nothing to check).
        self.out_of_date: dict[Key, EventFlag] = {}
        self.out_of_date_read: set[str] = set()

    # -- 1. find the repository's memories

    async def locate(self) -> None:
        """The keys tagged for the repository, under the request's read scope. Past the
        locate's row ceiling the plan goes on with none: named full ids and cited lines
        that refs know still work."""
        try:
            with traced("instructions.locate"):
                self.located = await store.locate_repo_keys(
                    self.org, self.namespaces, self.tag, scope=self.scope, cap=LOCATE_CAP
                )
        except LocateTooBroad as e:
            degradations.partial(_PLAN, "locate_too_broad", e)
            self.too_broad = True
            self.scanned.truncated = True
            self.out.unavailable.append(
                _partial(
                    "rules from Loom",
                    f"{self._names()} {self._holds()} too many memories for this "
                    "repository to scan",
                    'name one: open it on the Memories page, click Copy id, and say "add <id>"',
                )
            )
        self.scanned.truncated |= len(self.located) >= LOCATE_CAP
        for r in self.located:
            self.by_id12[id12(r.memory_id)][(r.namespace, r.memory_id)] = r

    def _names(self) -> str:
        return ", ".join(self.namespaces)

    def _holds(self) -> str:
        return "holds" if len(self.namespaces) == 1 else "hold"

    async def read_refs(self) -> None:
        """The repository's refs in the plan's namespaces, watermark rows left out. Under a
        token narrowed to one user only that user's: a ref copies its memory's identity, so
        another user's memory never shapes this plan."""
        stored = await store.refs_for_repo(self.org, self.tag.removeprefix("repo:"))
        for key, ref in stored.items():
            if (
                key[0] in self.namespaces
                and key[1] != NIL_ID
                and row_in_read_scope(self.scope, ref.user_id, ref.session_id)
            ):
                self.refs[key] = ref
                self.refs_by_id12[id12(key[1])].append(ref)

    # -- 2. the named memories and the automatic candidates

    async def resolve_named(self) -> None:
        """Each named id as one memory, or refused: a 12-hex prefix through the located
        keys, a full id through them or, when not located, through the head of its id in
        the plan's namespaces."""
        unlocated: list[tuple[str, str]] = []
        for as_named, wanted in self.named_ids:
            if len(wanted) == 12:
                self._name_by_prefix(as_named, wanted)
                continue
            found = [m for m in self.by_id12[id12(wanted)].values() if m.memory_id == wanted]
            if found:
                self._add_named(as_named, _Memory.of_located(self.org, self._first(found)))
            else:
                unlocated.append((as_named, wanted))
        if unlocated:
            await self._name_by_head(unlocated)

    def _first(self, rows: Sequence[Located]) -> Located:
        """The row of the earliest namespace in the plan's order."""
        return min(rows, key=lambda r: self.namespaces.index(r.namespace))

    def _name_by_prefix(self, as_named: str, prefix: str) -> None:
        found = list(self.by_id12[prefix].values())
        if len(found) == 1:
            self._add_named(as_named, _Memory.of_located(self.org, found[0]))
        elif found:
            self._refuse(as_named, "ambiguous_prefix")
        elif self.too_broad:
            detail = (
                f"{self._names()} {self._holds()} too many memories for this repository to "
                "look up a 12-character id; copy the full id from the Memories page (Copy id)"
            )
            self._refuse(as_named, "not_found", detail)
        else:
            self._refuse(as_named, "not_found")

    async def _name_by_head(self, unlocated: list[tuple[str, str]]) -> None:
        ids = [wanted for _, wanted in unlocated]
        found = await asyncio.gather(*(heads_by_ids(self.org, ns, ids) for ns in self.namespaces))
        for as_named, wanted in unlocated:
            head = next((heads[wanted] for heads in found if wanted in heads), None)
            # Another user's row under a narrowed token answers as a missing one.
            if head is None or not row_in_read_scope(self.scope, head.user_id, head.session_id):
                self._refuse(as_named, "not_found")
                continue
            memory = _Memory.of_head(head)
            self.heads[memory.identity] = head
            self._add_named(as_named, memory)

    def _add_named(self, as_named: str, memory: _Memory) -> None:
        if all(m.key != memory.key for _, m in self.named):
            self.named.append((as_named, memory))

    def _refuse(self, as_named: str, reason: RefusalReason, detail: str = "") -> None:
        self.out.refused.append(
            InstructionRefusal(memory_id=as_named, reason=reason, detail=detail)
        )

    def classify(self) -> None:
        """Each live located memory counts in `repo_tagged`, then once more: in a count
        (waiting for review, conflicted, said by the assistant or nobody known), or as an
        automatic candidate. A named one is counted when its head is judged."""
        named = {m.key for _, m in self.named}
        for r in self.located:
            if not r.live or r.status not in _SCANNED_STATUSES:
                continue
            key = (r.namespace, r.memory_id)
            self.scanned.repo_tagged += 1
            self.in_scan.add(key)
            if key in named:
                continue
            if r.status == "proposed":
                self.scanned.waiting_review += 1
            elif r.status == "conflicted":
                self.scanned.other += 1
            elif said_by_of(r.tags) in ("assistant", ""):
                self.scanned.said_by_assistant += 1
            else:
                self.auto.append(_Memory.of_located(self.org, r))

    async def rank(self) -> None:
        """Best first, by reinforcement and recency, then by the days served in the last two
        weeks for the first `PRE_RANK`; the first `HEAD_POOL` are read. Under count_only the
        served days are not read."""
        self.auto.sort(key=lambda m: (-m.reinforcement, -m.updated, m.memory_id))
        pre = self.auto[:PRE_RANK]
        if not self.input.count_only:
            await self._read_served([*pre, *(m for _, m in self.named)])
            pre.sort(
                key=lambda m: (
                    -self.served.get(m.memory_id, 0),
                    -m.reinforcement,
                    -m.updated,
                    m.memory_id,
                )
            )
        self.pool = pre[:HEAD_POOL]
        self.scanned.looked_at = len(self.pool)
        self.scanned.truncated |= len(self.auto) > HEAD_POOL

    async def _read_served(self, memories: list[_Memory]) -> None:
        by_ns: dict[str, list[str]] = defaultdict(list)
        for m in memories:
            by_ns[m.namespace].append(m.memory_id)
        found = await asyncio.gather(
            *(
                served_days_of(self.org, ns, ids, window_days=SERVED_WINDOW_DAYS)
                for ns, ids in by_ns.items()
            )
        )
        for days in found:
            self.served.update(days)

    # -- 3. the lines Loom wrote earlier

    def find_cited(self) -> None:
        """The marked lines of the sent startup files whose marker names exactly one memory
        the plan may read: one located, or one a ref knows. A memory filed under another
        user is never one: its line is foreign and stays as it is."""
        sent = [p for p in self.files.startup if p in self.files.texts]
        for path in sorted(sent):
            for index, marker_id, sha8 in file_markers(self.files.docs[path]):
                found = self._memories_of(marker_id)
                if len(found) == 1:
                    self.cited.append(_Cited(path, index, sha8, found[0]))

    def _memories_of(self, marker_id: str) -> list[_Memory]:
        found = {key: _Memory.of_located(self.org, r) for key, r in self.by_id12[marker_id].items()}
        for ref in self.refs_by_id12[marker_id]:
            found.setdefault(ref.key, _Memory.of_ref(self.org, ref))
        return [m for m in found.values() if m.user_id in ("-", "", self.input.user_id)]

    async def read_heads(self) -> None:
        """The current version of each candidate and cited memory, deleted ones included;
        Postgres heads when that authority is on."""
        wanted = [m for _, m in self.named] + self.pool + [c.memory for c in self.cited]
        keys = list(dict.fromkeys(m.identity for m in wanted if m.identity not in self.heads))
        with traced("instructions.heads"):
            self.heads |= await memory_rows_by_identity_keys(keys, include_tombstoned=True)

    async def read_out_of_date(self) -> None:
        """Which named, pool and cited memories are out of date: one read per namespace
        that holds any, side by side. A namespace whose read failed stays out of
        `out_of_date_read`: nothing from it is added, rewritten or removed as out of date,
        an `unavailable` line names it, and the note `out_of_date_unread` lets a CI plan
        write nothing."""
        by_namespace: dict[str, list[_Memory]] = {ns: [] for ns in self.namespaces}
        for memory in [
            *(m for _, m in self.named),
            *self.pool,
            *(c.memory for c in self.cited),
        ]:
            by_namespace.setdefault(memory.namespace, []).append(memory)
        groups = {ns: memories for ns, memories in by_namespace.items() if memories}
        # A namespace with nothing to check is read: nothing in it can be out of date.
        self.out_of_date_read = set(self.namespaces) - groups.keys()
        with traced("instructions.out_of_date"):
            results = await asyncio.gather(
                *(_out_of_date(self.org, ns, memories) for ns, memories in groups.items())
            )
        for ns, flags, cause in results:
            if flags is None:
                self.out.unavailable.append(
                    _gap(
                        "out-of-date check",
                        cause,
                        f"run the plan again in a minute (rules from {ns} were left out)",
                    )
                )
                continue
            self.out_of_date_read.add(ns)
            self.out_of_date.update(((ns, memory_id), flag) for memory_id, flag in flags.items())
        if len(self.out_of_date_read) < len(self.namespaces):
            self.out.notes.append("out_of_date_unread")

    def _out_of_date_words(self, memory: _Memory) -> str:
        """The label of an out-of-date memory, such as `out of date: PR #812 merged
        2026-12-09`; empty for any other."""
        flag = self.out_of_date.get(memory.key)
        return f"out of date: {phrase(flag)}" if flag is not None else ""

    # -- 4. which memories may become rules

    def judge_all(self) -> None:
        """Named memories first, then the pool in rank order. A named one refused is listed
        in `refused`; every refusal counts in `scanned` once."""
        for as_named, memory in self.named:
            self._judge_one(memory, as_named=as_named)
        for memory in self.pool:
            self._judge_one(memory, as_named=None)

    def _judge_one(self, memory: _Memory, *, as_named: str | None) -> None:
        head = self.heads.get(memory.identity)
        named = as_named is not None
        verdict = self._judge(memory, head, named=named)
        if isinstance(verdict, _Rule):
            self.eligible.append(verdict)
            self.scanned.eligible += 1
            return
        reason, detail = verdict
        if as_named is not None:
            self._refuse(as_named, reason, detail)
        if not named or memory.key in self.in_scan:
            self._count_refusal(reason, head)

    def _judge(
        self, memory: _Memory, head: MemoryRow | None, *, named: bool
    ) -> _Rule | tuple[RefusalReason, str]:
        """The rule of an eligible memory, else (reason, detail) of the first check it
        fails, in order."""
        if head is None or _gone(memory, head) or head.status != "active":
            proposed = head is not None and head.status == "proposed"
            return "not_active", "waiting for review" if proposed else ""
        read = _reading(head)
        if not hash_is_set(read.sha):
            return "not_text", ""
        refusal = self._refusal(memory, head, read, named=named)
        if refusal is not None:
            return refusal
        return _Rule(memory, read.text, read.sha, named)

    def _refusal(
        self, memory: _Memory, head: MemoryRow, read: _Reading, *, named: bool
    ) -> tuple[RefusalReason, str] | None:
        if _expired(head):
            return "expired", ""
        if self.tag not in head.tags:
            return "not_tagged_for_repo", ""
        if read.said_by not in ("user", "mixed") and not (named and read.said_by == ""):
            return "said_by_assistant", ""
        if read.stage not in ("decided", ""):
            return "undecided", ""
        if head.memory_type == "procedural":
            command = _SKILL_COMMAND.format(
                target=shlex.quote(f"{memory.namespace}/{memory.memory_key}"),
                namespace=shlex.quote(memory.namespace),
            )
            return "procedural", command
        if head.sensitivity in (MEDIUM, HIGH):
            return "sensitive", ""
        if head.user_id not in ("-", "", self.input.user_id):
            return "another_user", ""
        if read.refusal:
            return read.refusal, ""
        if _sensitive_line(read.text, marker_for(memory.memory_id, read.sha)):
            return "sensitive", ""
        if declined_at(self.refs.get(memory.key), read.sha[:8]):
            return "declined", ""
        if len(self.by_id12[id12(memory.memory_id)]) > 1:
            return "id_prefix_collision", ""
        if memory.namespace not in self.out_of_date_read:
            return "out_of_date", _OUT_OF_DATE_UNREAD
        if words := self._out_of_date_words(memory):
            return "out_of_date", words
        return None

    def _count_refusal(self, reason: str, head: MemoryRow | None) -> None:
        if reason == "said_by_assistant":
            self.scanned.said_by_assistant += 1
        elif reason == "undecided":
            self.scanned.undecided += 1
        elif reason == "declined":
            self.scanned.declined += 1
        elif reason == "not_active" and head is not None and head.status == "proposed":
            self.scanned.waiting_review += 1
        else:
            self.scanned.other += 1

    # -- 5. rewrite and remove the lines Loom wrote

    def plan_cited(self) -> None:
        """For each cited line, from facts about its memory only: remove the line of a
        memory that went away or is out of date, rewrite the line of one that changed,
        else leave it (the file wins on wording). A line whose namespace's out-of-date
        check could not be read is neither removed as out of date nor rewritten. Only
        target lines outside a generated block are edited; the others are listed with
        `applied` false."""
        for cited in self.cited:
            head = self.heads.get(cited.memory.identity)
            ref = self.refs.get(cited.memory.key)
            line_text = self.files.docs[cited.path].lines[cited.index]
            applied = self.files.editable(cited.path, cited.index)
            reason = _removal(cited.memory, head) or self._out_of_date_words(cited.memory)
            if reason:
                # A reviewer kept this line when a Loom PR proposed removing it.
                if ref is None or ref.state != "kept" or ref.content_sha8 != cited.sha8:
                    self._remove(cited, line_text, reason, applied=applied)
                continue
            if cited.memory.namespace not in self.out_of_date_read:
                continue  # a rewrite writes the memory's text, which may be out of date
            assert head is not None  # `_removal` answers for a missing head
            read = _reading(head)
            sha8 = read.sha[:8]
            # A version waiting for review or in conflict is never written into the file.
            if (
                cited.sha8 != sha8
                and head.status == "active"
                and not declined_at(ref, sha8)
                and REDACTED not in line_text
            ):
                self._rewrite(cited, line_text, read, applied=applied)

    def _remove(self, cited: _Cited, line_text: str, reason: str, *, applied: bool) -> None:
        marker = f"loom:{id12(cited.memory.memory_id)}.{cited.sha8}"
        self.out.removed.append(
            self._entry(
                cited.memory,
                marker,
                text=line_text,
                path=cited.path,
                line=cited.index + 1,
                reason=reason,
                applied=applied,
            )
        )
        if applied:
            self.edits.remove.add(cited.index)

    def _rewrite(self, cited: _Cited, line_text: str, read: _Reading, *, applied: bool) -> None:
        marker = marker_for(cited.memory.memory_id, read.sha)
        self.out.updated.append(
            self._entry(
                cited.memory,
                marker,
                text=read.text,
                path=cited.path,
                line=cited.index + 1,
                line_text=line_text,
                reason=_CHANGED,
                applied=applied,
            )
        )
        self.rewritten.add(cited.memory.memory_id)
        if applied:
            self.edits.replace[cited.index] = render(read.text, marker)

    def _entry(self, memory: _Memory, marker: str, **fields: Any) -> InstructionLine:
        return InstructionLine(
            memory_id=memory.memory_id,
            marker=marker,
            key=memory.memory_key,
            namespace=memory.namespace,
            **fields,
        )

    # -- 6. what is already stated, and what to add

    def select(self) -> list[_Rule]:
        """The eligible rules no loaded file holds yet, in rank order: every named one and
        at most `limit + _LOOKAHEAD` automatic ones. A rule whose marker a sent startup
        file carries is skipped (`marked`); one a ref holds in a file the client loads, at
        any path, is listed and never added again; one a startup line already states is
        marked on that line when the line is in the target. Only startup files count: a
        rule stated elsewhere alone is added, and `also_in` names that line."""
        self.start_lines, other_lines = self._file_lines()
        stated = {
            marker_id
            for path in self.files.startup
            for _, marker_id, _ in file_markers(self.files.docs[path])
        }
        need = CLIENT_BIT.get(self.input.client, BOTH)
        seen: set[tuple[str, ...]] = set()
        batch: list[_Rule] = []
        automatic = 0
        for rule in self.eligible:
            if id12(rule.memory.memory_id) in stated:
                if rule.memory.memory_id not in self.rewritten:
                    self.scanned.marked += 1
                continue
            ref = self.refs.get(rule.memory.key)
            if ref is not None and ref.state in ("present", "kept"):
                if client_mask(ref.loaded_by) & need == need:
                    self._stated_on_default_branch(rule, ref)
                    continue
            tokens = rule_tokens(rule.text)
            if tokens in seen:  # two memories, one rule
                continue
            seen.add(tokens)
            hit = next((f for f in self.start_lines if restates_tokens(tokens, f.tokens)), None)
            if hit is not None:
                self._stated_in_file(rule, hit)
            else:
                elsewhere = next(
                    (f for f in other_lines if restates_tokens(tokens, f.tokens)), None
                )
                if elsewhere is not None:
                    rule.also_in = f"{elsewhere.path}:{elsewhere.index + 1}"
                batch.append(rule)
                automatic += not rule.named
                if automatic == self.input.limit + _LOOKAHEAD:
                    break
        return batch

    def _file_lines(self) -> tuple[list[_FileLine], list[_FileLine]]:
        """The rule lines of the startup files and of the other sent files, the first
        `MAX_RULE_LINES` of them all, the startup files' first. A target line this plan
        removes or rewrites states nothing: its memory's replacement must not read as
        already stated or close by it."""
        gone = self.edits.remove | set(self.edits.replace)
        order = sorted(self.files.docs, key=lambda path: path not in self.files.startup)
        found = [
            (path, index, text)
            for path in order
            for index, text in rule_lines(self.files.docs[path])
            if not (path == self.files.target and index in gone)
        ]
        if len(found) > MAX_RULE_LINES:
            self.out.unavailable.append(
                _partial(
                    "close-match check",
                    f"over {MAX_RULE_LINES} rule lines",
                    f"only the first {MAX_RULE_LINES} were compared, so check the added "
                    "rules against the rest of the file by hand",
                )
            )
        lines = [_FileLine(p, i, t, rule_tokens(t)) for p, i, t in found[:MAX_RULE_LINES]]
        start = [line for line in lines if line.path in self.files.startup]
        return start, [line for line in lines if line.path not in self.files.startup]

    def _stated_on_default_branch(self, rule: _Rule, ref: RefRow) -> None:
        """A rule the default branch holds in a file the client loads that the client did
        not send (a line a reviewer moved into .claude/rules/ or a nested AGENTS.md):
        never added again, and never edited there."""
        self.scanned.already_stated += 1
        entry = self._entry(
            rule.memory, rule.marker, text=rule.text, path=ref.path, line=0, applied=False
        )
        if ref.content_sha8 == rule.sha[:8]:
            self.out.already_stated.append(entry)
        else:
            entry.reason = _CHANGED
            self.out.updated.append(entry)

    def _stated_in_file(self, rule: _Rule, hit: _FileLine) -> None:
        """A startup line states the rule: mark it in place when it is an editable target line
        the server saw whole and no marker ends it yet."""
        self.scanned.already_stated += 1
        line_text = self.files.docs[hit.path].lines[hit.index]
        markable = (
            self.files.editable(hit.path, hit.index)
            and REDACTED not in line_text
            and not ends_with_marker(line_text)
            and hit.index not in self.edits.mark
        )
        self.out.already_stated.append(
            self._entry(
                rule.memory,
                rule.marker,
                text=line_text,
                path=hit.path,
                line=hit.index + 1,
                applied=markable,
            )
        )
        if markable:
            self.edits.mark[hit.index] = rule.marker

    # -- 7. close matches

    async def drop_close(self, batch: list[_Rule]) -> list[_Rule]:
        """`batch` without the unnamed rules whose embedding is at or past their close cut
        (`_threshold`) against a startup line: those are listed in `close`, since an
        embedding cannot tell a paraphrase from a contradiction. A named rule is never
        checked: naming it is the decision to add it."""
        unnamed = [r for r in batch if not r.named]
        if not unnamed or not self.start_lines:
            return batch
        vectors = await self._embed([r.text for r in unnamed] + [f.text for f in self.start_lines])
        if vectors is None:
            return batch
        rules = _unit(np.asarray(vectors[: len(unnamed)], dtype=np.float32))
        lines = _unit(np.asarray(vectors[len(unnamed) :], dtype=np.float32))
        similarity = rules @ lines.T
        close_ids: set[str] = set()
        for i, rule in enumerate(unnamed):
            j = int(similarity[i].argmax())
            if similarity[i, j] >= await self._threshold(rule):
                hit = self.start_lines[j]
                self.out.close.append(
                    self._entry(
                        rule.memory,
                        rule.marker,
                        text=rule.text,
                        path=hit.path,
                        line=hit.index + 1,
                        line_text=self.files.docs[hit.path].lines[hit.index],
                        applied=False,
                    )
                )
                close_ids.add(rule.memory.memory_id)
        return [r for r in batch if r.memory.memory_id not in close_ids]

    async def _embed(self, texts: list[str]) -> list[list[float]] | None:
        """One vector per text, or None with the X3 line that says why."""
        if no_semantic_embedder():
            self.out.unavailable.append(
                _gap(
                    "close-match check",
                    "the server has no embedder that embeds by meaning",
                    "the Loom operator fixes the embedder problem `loom doctor` names, to "
                    "catch reworded rules",
                )
            )
            return None
        try:
            with traced("instructions.embed"):
                embedder = get_embedder()
                return await asyncio.wait_for(
                    embedder.embed_many(await fit_inputs(embedder, texts, path="memory")),
                    timeout=EMBED_TIMEOUT_S,
                )
        except Exception as e:  # noqa: BLE001 — the close-match check is additive; lexical tiers stand
            degradations.partial(_PLAN, "close_match_unavailable", e)
            self.out.unavailable.append(
                _gap(
                    "close-match check",
                    "embedder unreachable",
                    "run the plan again later to catch reworded rules",
                )
            )
            return None

    async def _threshold(self, rule: _Rule) -> float:
        """The close cut for the rule, read once per plan for its namespace and type: the
        calibration's `instruction_close_threshold` (the namespace's calibration, else the
        cluster's), which is derived from rule lines. Without one (calibration off or not
        ready, or published by a build before the cut) the namespace's conflict gate for
        the rule's type. A namespace's own `conflict_threshold` is a write-time gate and
        does not move the cut."""
        key = (rule.memory.namespace, self.heads[rule.memory.identity].memory_type)
        if key not in self.thresholds:
            calibration = await resolve_calibration(self.org, rule.memory.namespace)
            if calibration is not None and calibration.instruction_close_threshold > 0:
                self.thresholds[key] = calibration.instruction_close_threshold
            else:
                self.thresholds[key] = await _resolve_threshold(self.org, *key)
        return self.thresholds[key]

    # -- 8. what fits

    def fit(self, ready: list[_Rule]) -> tuple[list[_Rule], int]:
        """The rules to add: every named one of `ready`, then automatic ones up to `limit`
        in all, and for Codex only while the new text stays within the 32 KiB it reads.
        Returns them and how many the 32 KiB cut. A named one cut is refused `past_32_kib`;
        an automatic one adds the note `cut_at_32_kib`."""
        named = [r for r in ready if r.named]
        auto = [r for r in ready if not r.named]
        adds = named + auto[: max(0, self.input.limit - len(named))]
        self.scanned.more_ready = len(ready) - len(adds)
        if self.input.client != "codex":
            return adds, 0
        doc = self.files.docs[self.files.target]
        for n in range(len(adds)):
            trial = replace(self.edits, add=[render(r.text, r.marker) for r in adds[: n + 1]])
            if len(apply(doc, trial)[0].encode()) > CODEX_MAX_BYTES:
                self._cut(adds[n:])
                return adds[:n], len(adds) - n
        return adds, 0

    def _cut(self, rules: list[_Rule]) -> None:
        for rule in rules:
            if rule.named:
                as_named = next(a for a, m in self.named if m.key == rule.memory.key)
                self._refuse(as_named, "past_32_kib")
            elif "cut_at_32_kib" not in self.out.notes:
                self.out.notes.append("cut_at_32_kib")

    # -- 9. the answer

    async def build(self, adds: list[_Rule], cut: int) -> None:
        """The edits, the new text and the diff, the added entries, notes and reason."""
        for rule in adds:
            self.out.added.append(
                self._entry(rule.memory, rule.marker, text=rule.text, also_in=rule.also_in)
            )
        self.edits.add = [render(r.text, r.marker) for r in adds]
        with traced("instructions.render"):
            self._render()
        await self._label_entries()
        self.out.reason = self._reason(adds, cut)

    def _render(self) -> None:
        files, out = self.files, self.out
        old = files.old_text
        new, line_edits = apply(files.docs[files.target], self.edits)
        if new != old:
            out.new_text = new
            out.diff = unified_diff(files.target, old, new, new_file=files.new_file)
            out.edits = [
                InstructionEdit(op=e.op, line=e.line, lines=list(e.lines), marker=e.marker)
                for e in line_edits
            ]
        out.lines_after = len(new.splitlines())
        if out.lines_after > LONG_FILE_LINES:
            out.notes.append("over_200_lines")
        if (
            len(new.encode()) > CODEX_MAX_BYTES
            and posixpath.basename(files.target).startswith("AGENTS")
            and self.input.client != "codex"
        ):
            out.notes.append("over_32_kib")

    async def _label_entries(self) -> None:
        """Each entry's served days and whether its namespace is the caller's own."""
        entries = [
            *self.out.added,
            *self.out.updated,
            *self.out.removed,
            *self.out.already_stated,
            *self.out.close,
        ]
        namespaces = sorted({e.namespace for e in entries})
        own = await asyncio.gather(*(namespace_is_own(self.org, ns) for ns in namespaces))
        is_own = dict(zip(namespaces, own, strict=True))
        for entry in entries:
            entry.own_namespace = is_own[entry.namespace]
            entry.served_days = self.served.get(entry.memory_id, 0)

    def _reason(self, adds: list[_Rule], cut: int) -> PlanReason:
        """Why nothing was added, "" when something was. `updated` and `removed` may hold
        entries under any reason: the edits carry them. A scan cut at the locate's ceiling
        found memories it could not read, never none."""
        if adds:
            return ""
        if self.scanned.repo_tagged == 0 and not self.cited and not self.too_broad:
            return "no_repo_tagged_memories"
        if self.scanned.eligible == 0:
            return "none_eligible"
        if cut:
            return "no_room"
        if self.out.close:
            return "only_close"
        return "all_stated"


async def _out_of_date(
    org: str, ns: str, memories: Sequence[_Memory]
) -> tuple[str, dict[str, EventFlag] | None, str]:
    """(ns, {memory_id: flag} for the out-of-date memories among `memories`, ""), or
    (ns, None, the cause in words) when the check could not be read. `marked_memories`
    applies the caller's read gate on code namespaces, so a caller who may not read the
    repository's code namespace gets no flag."""
    ids = {m.memory_id for m in memories}
    try:
        marked, lower = await marked_memories(
            org,
            ns,
            keys=tuple(sorted({m.memory_key for m in memories})),
            # One past what `where` can keep, so the walk never stops early.
            limit=len(ids) + 1,
            # The keys match every identity of the namespace; only these memories count.
            where=lambda head: str(head["mid"]) in ids,
        )
        if lower:  # the refs read came back full: a memory it left out proves nothing
            raise IncompleteRead("over 10,000 event references")
    except Exception as e:  # noqa: BLE001 — the out-of-date check must not fail the plan
        degradations.partial(_PLAN, "out_of_date_unread", e)
        return ns, None, _OOD_CAUSE.get(type(e).__name__, "the check could not be read")
    return ns, {str(m.head["mid"]): m.flag for m in marked}, ""


def _removal(memory: _Memory, head: MemoryRow | None) -> str:
    """Why a cited line goes, in words, from a fact about its memory; "" when it stays."""
    if head is None or _gone(memory, head):
        return "deleted in Loom"
    if head.status == "rejected":
        return "rejected in Loom"
    if head.status in ("superseded", "duplicate"):
        return "replaced by a newer memory"
    if _expired(head):
        return "expired in Loom"
    if head.sensitivity in (MEDIUM, HIGH):
        return "holds contact or secret details"
    if head.memory_type == "procedural":
        return "is a procedure now; save it as a skill"
    read = _reading(head)
    if read.said_by == "assistant":
        return "no longer a rule a person stated"
    if read.stage == "undecided":
        return "no longer a decided rule"
    if read.refusal:
        return "no longer one line of text"
    if _sensitive_line(read.text, marker_for(memory.memory_id, read.sha)):
        return "holds contact or secret details"
    return ""


def _unit(m: np.ndarray) -> np.ndarray:
    """Rows scaled to length 1; a zero row stays zero."""
    norms = np.linalg.norm(m, axis=1, keepdims=True)
    return m / np.where(norms == 0, 1.0, norms)


def _outcome(out: InstructionsPlanOutput) -> str:
    if out.added:
        return "added"
    if out.edits:
        return "changed"
    return out.reason


async def handle_instructions_plan(input: InstructionsPlanInput) -> InstructionsPlanOutput:
    tag = normalise_repo(input.repo)
    files = _read_files(input)
    named_ids = _named_ids(input.memory_ids)
    base = hashlib.sha256(files.old_text.encode()).hexdigest() if not files.new_file else ""
    out = InstructionsPlanOutput(repo=tag, target_path=files.target, base_sha256=base)
    namespaces, refused, _ = await resolve_namespaces(
        input.org,
        input.namespaces,
        optional=input.optional_namespaces,
        include_taken_up=input.include_taken_up,
        role=Role.VIEWER,
        op=_PLAN,
    )
    if refused:
        out.reason, out.refused_namespace = "not_readable", refused[0]
    elif not namespaces:
        out.reason = "no_namespace"
    else:
        out.scanned.namespaces = namespaces
        out = await _plan(_Planner(input, tag, namespaces, files, named_ids, out))
    # A refused count_only call shows under its reason, as any refused plan does.
    counted = input.count_only and out.reason not in ("not_readable", "no_namespace")
    record_instruction_plan(outcome="counted" if counted else _outcome(out))
    return out


async def _plan(p: _Planner) -> InstructionsPlanOutput:
    await p.locate()
    await p.read_refs()
    await p.resolve_named()
    p.classify()
    await p.rank()
    p.find_cited()
    await p.read_heads()
    await p.read_out_of_date()
    p.judge_all()
    p.plan_cited()
    batch = p.select()
    if p.input.count_only:
        return _counted(p, batch)
    ready = await p.drop_close(batch)
    adds, cut = p.fit(ready)
    await p.build(adds, cut)
    return p.out


def _counted(p: _Planner, batch: list[_Rule]) -> InstructionsPlanOutput:
    """The count_only answer: the counts and the reason, no edit and no entry."""
    p.scanned.addable = len(batch)
    return InstructionsPlanOutput(
        repo=p.out.repo,
        target_path=p.out.target_path,
        base_sha256=p.out.base_sha256,
        refused=p.out.refused,
        reason=p._reason(batch, 0),
        scanned=p.scanned,
        unavailable=p.out.unavailable,
    )
