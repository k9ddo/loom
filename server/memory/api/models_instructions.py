"""memory.instructions_plan and memory.instructions_sync — the rules a repository's
instruction files carry.

`memory.instructions_plan` reads the memories tagged for a repository and the instruction
files a client sends, and returns the edit that adds the decided rules a person stated to
the target file (`AGENTS.md` or `CLAUDE.md`), rewrites the lines of memories that changed
and removes the lines of memories that went away. It writes nothing: the client applies
the edit to its working tree.

A line Loom adds to `AGENTS.md` or `CLAUDE.md` ends with a marker,
`<!-- loom:<12 hex>.<8 hex> -->`: the first 12 hex digits of the memory's id and the first
8 of its content hash. A client reads the markers on the repository's default branch and
sends them; the server records each memory's ref in `loom.memory_instruction_refs`, per
namespace: `present` while a line carries it, `declined` when the line went away or a
review refused it, `kept` when a reviewer kept a line Loom proposed to remove. Each
namespace keeps a watermark, the newest default-branch commit applied there, so a stale
checkout never undoes a newer sync. `memory.get` and `memory.get_by_id` show a memory's
refs as `instruction_refs`.
"""

from __future__ import annotations

from typing import Annotated, Literal, Self

from pydantic import BaseModel, Field, StringConstraints, model_validator

from server.code.domain.index.remote import RepoReference
from server.core.content_tag import CONTENT
from server.memory.api.models_common import IdentityName
from server.memory.domain.instruction_lines import parse_marker
from server.operations.reply_shape import ReplyResume

MARKER_PATTERN = r"^loom:[0-9a-f]{12}\.[0-9a-f]{8}$"
# A file's text in the plan, in UTF-8 bytes.
MAX_FILE_BYTES = 262_144  # not a setting: the generated wire schema holds it


class InstructionFile(BaseModel):
    # The file's path from the repository's root, with "/" separators: an instruction
    # file such as AGENTS.md, CLAUDE.md or .claude/CLAUDE.md.
    path: str = Field(min_length=1, max_length=256)
    # The file's text, at most 256 KiB in UTF-8. The plugins send it with secrets replaced
    # by a "[redacted …]" placeholder.
    text: str = Field(max_length=MAX_FILE_BYTES)


class InstructionsPlanInput(ReplyResume):
    """Plan the rules from Loom for one instruction file of a repository."""

    org: str
    # 1–4 namespaces to read rules from. Empty answers reason "no_namespace".
    namespaces: list[str] = Field(default_factory=list, max_length=4)
    # Namespaces read after `namespaces` while fewer than 4 are listed, and skipped when the
    # token may not read them (the plugin sends the checkout's code namespace here).
    optional_namespaces: list[str] = Field(default_factory=list, max_length=3)
    # Also read the memory namespaces the caller took up, after the others, while fewer
    # than 4 are listed. Never for a token narrowed to one user or session.
    include_taken_up: bool = True
    # The repository: its "repo:<10 hex>" tag, or a remote URL the tag is computed from.
    repo: RepoReference = Field(min_length=1, max_length=512)
    # The repository's instruction files the client loads at session start, the target
    # among them when it exists.
    files: list[InstructionFile] = Field(default_factory=list, max_length=8)
    # The file to edit: one of `files[].path`, or a file that does not exist yet (the plan
    # creates it). "" chooses: AGENTS.md or CLAUDE.md, as the client loads them.
    target_path: str = Field(default="", max_length=256)
    # The client the file is for: "claude-code", "codex" or another; it decides which sent
    # files count as loaded at session start.
    client: str = Field(default="", max_length=32)
    # Memories to add even when nobody else said them (full ids or their first 12 hex
    # digits); each one refused is listed in `refused`.
    memory_ids: list[str] = Field(default_factory=list, max_length=20)
    # The most ranked rules to add, best first; every named memory is added on top.
    limit: int = Field(default=5, ge=1, le=20)
    # Only count the rules a plan would add (scanned.addable), with no edit.
    count_only: bool = False
    # Epoch seconds of the session-start offer the plugin last printed for this
    # repository; 0 for none, and from CI and MCP clients. The plan ignores it: the
    # ledger keeps it, so a plan that followed an offer is one query.
    offer_shown_at: int = Field(default=0, ge=0, le=4_294_967_295)
    # Identity-tuple convention; a token pinned to one user plans that user's memories.
    user_id: IdentityName = "-"


class InstructionLine(BaseModel):
    # The memory's id.
    memory_id: str
    # The marker its line carries: "loom:<12 hex>.<8 hex>".
    marker: str
    # The memory's key.
    key: str
    # The namespace the memory lives in.
    namespace: str
    # True when that namespace is the caller's own (a private one).
    own_namespace: bool = False
    # Days the memory was served in the last 14.
    served_days: int = 0
    # The rule's text (added, updated, close), or the file line as received (removed,
    # already_stated).
    text: str = ""
    # The file that holds the line; "" for an added one.
    path: Annotated[str, CONTENT] = ""
    # The line's 1-based number in `path` before the edit; 0 for an added line, and for a
    # line Loom knows only from the default branch.
    line: int = 0
    # close: the file line the rule is close to; updated: the line it replaces.
    line_text: Annotated[str, CONTENT] = ""
    # removed and updated: why, in words ("deleted in Loom").
    reason: str = ""
    # False when the line is in a file other than the target, which the plan never edits.
    applied: bool = True
    # added: "path:line" of a line that states the rule in a file the client does not load
    # at session start.
    also_in: Annotated[str, CONTENT] = ""


class InstructionEdit(BaseModel):
    """One line edit of the target's text as received, in the order to apply: descending
    `line`, so each applied in turn leaves the later line numbers valid. A replaced or
    marked line keeps its line end; an inserted line takes the file's (CRLF when most of
    its lines end so); the file's last line keeps whether it ended with a line end, and an
    empty file gains one."""

    # insert: put `lines` before `line`; replace: `line` becomes `lines[0]`; remove: drop
    # `line`; mark: append " <!-- marker -->" to `line`, trailing spaces dropped.
    op: Literal["insert", "replace", "remove", "mark"]
    # 1-based; for insert, one past the last line appends.
    line: int
    lines: Annotated[list[str], CONTENT] = Field(default_factory=list)
    marker: str = ""


RefusalReason = Literal[
    "not_found",
    "not_tagged_for_repo",
    "said_by_assistant",
    "undecided",
    "not_active",
    "expired",
    "out_of_date",
    "declined",
    "sensitive",
    "another_user",
    "procedural",
    "not_text",
    "multi_line",
    "too_long",
    "has_html_comment",
    "id_prefix_collision",
    "ambiguous_prefix",
    "past_32_kib",
]


class InstructionRefusal(BaseModel):
    # The id as the request named it.
    memory_id: str
    reason: RefusalReason
    # Words to print in place of the reason's own; for "procedural", the command that
    # saves the memory as a skill. Always set for "out_of_date": "out of date: PR #812
    # merged 2026-12-09", or "out-of-date check unavailable; run the plan again" when the
    # check could not be read.
    detail: str = ""


class InstructionsScanned(BaseModel):
    """What the plan looked at. Each memory counted in `repo_tagged` is counted once more,
    in `eligible` or in one refusal count, unless `truncated`."""

    # The namespaces read, taken-up ones included.
    namespaces: list[str] = Field(default_factory=list)
    # Live memories tagged for the repository.
    repo_tagged: int = 0
    # Memories that may become rules (named ones included).
    eligible: int = 0
    # Eligible, and its marker is already in a sent file the client loads.
    marked: int = 0
    # Eligible, and a line of a loaded file already states it.
    already_stated: int = 0
    # Declined in review at their current text.
    declined: int = 0
    # Said by the assistant, or by nobody known and not named.
    said_by_assistant: int = 0
    # Put forward, never decided.
    undecided: int = 0
    # Refused for any other reason: conflicted, expired, out of date (or its check could
    # not be read), sensitive, another user's, a procedure, not one line of text.
    other: int = 0
    # Waiting for review.
    waiting_review: int = 0
    # count_only: rules a plan would add (close matches not checked).
    addable: int = 0
    # Ready, and left out by `limit` alone (at least this many).
    more_ready: int = 0
    # Automatic candidates whose current version was read.
    looked_at: int = 0
    # A bound cut the scan, so the counts may not add up.
    truncated: bool = False


PlanReason = Literal[
    "",
    "no_namespace",
    "not_readable",
    "no_repo_tagged_memories",
    "none_eligible",
    "no_room",
    "only_close",
    "all_stated",
]
PlanNote = Literal["over_200_lines", "over_32_kib", "cut_at_32_kib", "out_of_date_unread"]


class InstructionsPlanOutput(BaseModel):
    # The repository as "repo:<10 hex>".
    repo: str
    # The file the edit is for.
    target_path: Annotated[str, CONTENT]
    # sha256 of the target's text as received; "" for a file that does not exist yet. A
    # client applies `edits` only to a text that still has this hash.
    base_sha256: str
    # The edit as line edits of the received text.
    edits: list[InstructionEdit] = Field(default_factory=list)
    # The received text with `edits` applied; null when nothing changes (never write it
    # then). A plugin's redacted text holds placeholders: apply `edits` to the real text.
    new_text: Annotated[str | None, CONTENT] = None
    # The same edit as a unified diff `git apply` accepts; "" when nothing changes.
    diff: Annotated[str, CONTENT] = ""
    added: list[InstructionLine] = Field(default_factory=list)
    updated: list[InstructionLine] = Field(default_factory=list)
    removed: list[InstructionLine] = Field(default_factory=list)
    # Rules a loaded file already states: marked in place when the line is in the target.
    already_stated: list[InstructionLine] = Field(default_factory=list)
    # Rules left out as close to a file line: the same rule reworded, or a conflict.
    close: list[InstructionLine] = Field(default_factory=list)
    # Named memories that cannot become rules.
    refused: list[InstructionRefusal] = Field(default_factory=list)
    # Why nothing was added: no_namespace, not_readable, no_repo_tagged_memories,
    # none_eligible, no_room (the 32 KiB Codex reads), only_close, all_stated.
    reason: PlanReason = ""
    # With not_readable: the first named namespace the token cannot read.
    refused_namespace: str = ""
    scanned: InstructionsScanned = Field(default_factory=InstructionsScanned)
    # A check the plan could not run or ran in part, as "unavailable: …" or "partial: …".
    unavailable: list[str] = Field(default_factory=list)
    # over_200_lines, over_32_kib (an AGENTS file past what Codex reads), cut_at_32_kib,
    # out_of_date_unread (a namespace's out-of-date check failed: its rules were left out).
    notes: list[PlanNote] = Field(default_factory=list)
    # The target's line count after the edit.
    lines_after: int = 0


class InstructionMarker(BaseModel):
    # The marker as a file carries it: "loom:<12 hex>.<8 hex>".
    marker: str = Field(pattern=MARKER_PATTERN)
    # The file holding the marker, relative to the repository's root. Required in `markers`,
    # where a marker counts only in a file Claude Code or Codex loads (AGENTS.md, CLAUDE.md,
    # AGENTS.override.md, .claude/rules/**/*.md) and the others answer as unmatched; '' in
    # `declined` and `kept` keeps the stored path.
    path: str = Field(default="", max_length=256)
    # In `markers`: the clients that load a file holding the marker at `commit`. Empty:
    # present, but it hides the memory from no client. Ignored in `declined` and `kept`.
    loaded_by: list[Literal["claude-code", "codex"]] = Field(default_factory=list, max_length=2)

    @property
    def id12(self) -> str:
        """The 12 hex digits of the memory id the marker names."""
        return parse_marker(self.marker)[0]

    @property
    def sha8(self) -> str:
        """The 8 hex digits of the content hash the marker carries."""
        return parse_marker(self.marker)[1]


class InstructionsSyncInput(BaseModel):
    """Record which memories a repository's instruction files carry at one default-branch
    commit, and the lines a reviewer declined or kept."""

    org: str
    # The repository: its "repo:<10 hex>" tag, or a remote URL the tag is computed from.
    repo: RepoReference = Field(min_length=1, max_length=512)
    # The repository's "owner/name", shown beside a memory's refs; '' keeps the stored one.
    repo_name: RepoReference = Field(default="", max_length=200)
    # The default-branch commit the markers were read at; '' when `markers` is empty.
    commit: str = Field(default="", pattern=r"^([0-9a-f]{40}|[0-9a-f]{64})?$")
    # The commit's time, in epoch seconds; with `commit`. More than a day ahead of the
    # server's clock is refused.
    committed_at: int = Field(default=0, ge=0, le=4_294_967_295)
    # Every marker in a loaded file on the default branch at `commit`. A namespace whose
    # watermark is at or past `committed_at` ignores them.
    markers: list[InstructionMarker] = Field(default_factory=list, max_length=2000)
    # Markers a review refused (a removed line, a closed rules PR, "decline N").
    declined: list[InstructionMarker] = Field(default_factory=list, max_length=200)
    # Markers of lines a reviewer kept where a Loom PR proposed removing them.
    kept: list[InstructionMarker] = Field(default_factory=list, max_length=200)
    # Declines to undo, each the 12 hex digits of a memory id; one with no stored ref is
    # unmatched.
    undeclined: list[Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{12}$")]] = Field(
        default_factory=list, max_length=200
    )
    # The namespaces to record in, each needing writer access. Empty: the namespaces the
    # token writes, at most 16.
    namespaces: list[str] = Field(default_factory=list, max_length=16)
    # Namespaces recorded in when the token may write them and skipped otherwise.
    optional_namespaces: list[str] = Field(default_factory=list, max_length=3)
    # Also record in the memory namespaces the caller took up, when the token may write them.
    include_taken_up: bool = False

    @model_validator(mode="after")
    def _commit_pairs(self) -> Self:
        if bool(self.commit) != bool(self.committed_at):
            raise ValueError("commit and committed_at go together")
        if self.markers and not self.commit:
            raise ValueError("markers need the commit they were read at")
        # A marker with no path would count as outside the loaded files, and its memory's
        # present ref would be declined.
        if any(not m.path for m in self.markers):
            raise ValueError("markers need the path of the file that holds them")
        return self


class InstructionsSyncOutput(BaseModel):
    # True when at least one namespace's watermark was older than `committed_at`.
    applied: bool = False
    # Refs this call wrote as present.
    present: int = 0
    # Refs this call wrote as declined, or whose rewrite it declined.
    declined: int = 0
    # Refs this call wrote as kept.
    kept: int = 0
    # Declines this call undid.
    undeclined: int = 0
    # Entries that resolved to no memory, to several, or sat outside a loaded file.
    unmatched: int = 0
    # Why nothing was recorded: no_namespace (no namespace to write), not_writable (every
    # named namespace refuses writes; `refused_namespace` names one the token reads), or
    # too_many_namespaces (send `namespaces`). '' when the call ran.
    reason: Literal["", "no_namespace", "not_writable", "too_many_namespaces"] = ""
    # With not_writable: the first named namespace the token reads but cannot write.
    refused_namespace: str = ""
    # Namespaces the call tried that the token reads but cannot write and that hold a memory
    # of an entry left unmatched; for a `markers` entry only while that namespace's
    # watermark is older than `committed_at`. At most 4.
    unwritable_namespaces: list[str] = Field(default_factory=list, max_length=4)


class InstructionRef(BaseModel):
    # The repository, as "repo:<10 hex>".
    repo: str
    # The repository's "owner/name"; '' when no sync named it.
    repo_name: str = ""
    # The file holding the memory's line; '' when unknown.
    path: Annotated[str, CONTENT] = ""
    # The default-branch commit the ref was recorded at; '' for a review's decline or keep.
    commit: str = ""
    # present: a loaded file carries the memory's marker; kept: present, and a reviewer kept
    # the line when a Loom PR proposed removing it; declined: the line went away or a
    # review refused it.
    state: Literal["present", "kept", "declined"]
    # True when the ref's hash is the memory's current hash.
    current: bool
    # True when the line holds an older version and a review declined the rewrite to the
    # memory's current version.
    rewrite_declined: bool = False
