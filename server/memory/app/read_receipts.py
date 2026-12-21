"""Read receipts: the revision of each item an agent read's answer carried.

`loom.read_receipts` holds one row per memory row or document chunk an answer carried:
the item, the revision the read held, and who read it in which request and run. It
answers "which revision of this did that run see" after the item has changed, which the
exposure ledger (keys only) cannot. It holds identifiers and a hash, never content or
query text.

Two halves meet in the op's wrapper (`records_receipts`), applied where the op is
declared:

- The code that holds a row while the op runs notes its revision (`note_memory`,
  `note_document` and the helpers over them). A note is kept only while a receipted op
  is running.
- When the handler returns, the wrapper asks the answer which items it carried
  (`items_of`) and writes a row for each, with a row for each live leg the answer served
  from and each hit it served (`_live_legs` on the answer). An item the op trimmed has no
  row. A revision comes from the answer or from a note made while the op ran, never from
  a later read.
- Under a reply budget the transport may cut the reply after the handler returns, so the
  wrapper holds the answer (`deferring`) and the transport commits it once the reply is
  fitted (`flush_deferred`): an item the cut left out has no row, and a refused reply
  records nothing. So does a call that continues a cut answer (`reply_offset`), whose
  reply leaves out the items earlier pages served and recorded. The answer's items are
  read from it with each list cut as the reply cut it (`_kept_view`), and an item only a
  dropped entry names is left out too. A
  direct answer and a held one commit through the same synchronous step (`_record`), a
  held one under the private work it was made in.

The write is gated: `read_receipts_enabled`, and every live replica on the migration that
added the private table and the reader columns or later (an older one's erasure knows
neither). An answer that read a mirror, ran or noted under private work or carried an
item under a reserved name writes all its rows to `loom.read_receipts_private` instead
(`is_private_answer`). The rows join the process's read batch (`read_batch`), which sends
them one insert an interval, so receipts hold a fixed insert rate whatever the read rate,
and a slow store drops receipts instead of refusing reads. A missing receipt reads as "not
recorded".
"""

from __future__ import annotations

import copy
import dataclasses
import functools
import logging
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from typing import Any, Literal, Protocol

from server.core import instances, request_work
from server.core.ch import own_write_reads
from server.core.diagnostics import codes_only, private_work, public_diagnostics
from server.core.hashing import as_valid_unicode, hash_text
from server.core.naming import is_reserved_name, named
from server.core.past_time import record_bound_ns
from server.core.read_envelope import Coverage, current_budget
from server.memory.app import read_batch, recall_credit
from server.memory.app.served_reads import reader, stack_keys
from server.memory.domain.read_receipts import (
    CODE_CATCH_UP,
    DOCUMENT,
    LIST_ENTRY,
    MEMORY,
    SKILL,
    SOURCE_COPY,
    Item,
    Noted,
    Notes,
    ReceiptedDocument,
    add_note,
    every_noted,
    live_receipt_items,
    receipts,
)
from server.memory.domain.redaction_lineage import is_content_hash
from server.memory.domain.search_types import hit_row
from server.memory.domain.trust import row_content_sha256
from server.memory.store import read_receipts as store
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)


@dataclasses.dataclass
class _Bag:
    """What a receipted op noted while it ran, under private work (`private_notes`) and
    outside it. An answer with a note made under private work depends on what that work
    read, so its rows all go to the private store."""

    notes: Notes = dataclasses.field(default_factory=dict)
    private_notes: Notes = dataclasses.field(default_factory=dict)

    @property
    def private(self) -> bool:
        return bool(self.private_notes)

    def copy(self) -> _Bag:
        """The notes held now: a background task of the request keeps the bag and can note
        more after the answer it belongs to was made."""
        return _Bag(
            {key: dict(held) for key, held in self.notes.items()},
            {key: dict(held) for key, held in self.private_notes.items()},
        )

    def paired(self) -> Notes:
        """The notes an answer's items take: each made outside private work, and each made
        under it of a revision no other note names. A render under private work that the
        op then dropped (a source's copy lost before it was served) can note the address
        the answer serves at the copy's stored version."""
        if not self.private_notes:
            return self.notes
        notes = {key: dict(held) for key, held in self.private_notes.items()}
        for key, held in self.notes.items():
            notes.setdefault(key, {}).update(held)
        return notes


# The running receipted op's notes; None outside one. A note mutates the bag and never
# sets the variable, so every task the handler starts shares it.
_notes: ContextVar[_Bag | None] = ContextVar("loom_read_receipt_notes", default=None)

# Each table's rows in the process's read batch, which counts and logs those it loses.
RECEIPTS = read_batch.register(store.TABLE, store.insert)
PRIVATE = read_batch.register(
    store.PRIVATE_TABLE, functools.partial(store.insert, table=store.PRIVATE_TABLE)
)
# The migration of the private store and the person and audience columns: every receipt
# write waits for it on every live replica, and so does a person erasure's confirmation.
MIGRATION_V2 = store.MIGRATION_V2
# What the process did not record since it started, before the rows reached the batch.
# Only its log lines report these, so each line carries its total and two lines subtract
# to the loss between them. Each kind is logged at most once a minute, through the table.
_unrecorded = 0  # answers, while the replica gate was closed
_raised = 0  # answers, whose rows could not be built or queued

# What an answer's items are, from the op's input and output; None for every noted row.
ItemsOf = Callable[[Any, Any], Iterable[Item] | None]


@dataclasses.dataclass(frozen=True)
class _Answer:
    """A receipted answer whose receipts wait for the reply to be fitted."""

    name: str
    input: Any
    out: Any
    items_of: ItemsOf | None
    bag: _Bag
    # Made under private work: committed under it too, so its reader names no one from the
    # transport's identity, as a receipt committed as the answer is made (`_request_reader`).
    private: bool


@dataclasses.dataclass
class _Deferred:
    """The receipted answers a request made under a reply budget, held until the transport
    knows what its fitted reply carries."""

    answers: list[_Answer] = dataclasses.field(default_factory=list)


_deferred: ContextVar[_Deferred | None] = ContextVar("loom_deferred_receipts", default=None)


@contextmanager
def deferring() -> Iterator[None]:
    """Hold the receipts of the answers made in the block under a reply budget until
    `flush_deferred`. An answer still held when the block ends, as under a refused reply or
    an error, records nothing."""
    scope = _Deferred()
    token = _deferred.set(scope)
    try:
        yield
    finally:
        _deferred.reset(token)
        scope.answers.clear()


def flush_deferred(
    kept_payload: Mapping[str, Any] | None,
    *,
    dropped: Sequence[Any] = (),
    kept: Mapping[str, tuple[int, int, int]] | None = None,
) -> None:
    """Commit the receipts of the request's held answers, less the items a cut left out.
    `kept` names each list the reply holds less of by its path in the reply, with the
    items it holds, as (first, end), of those the answer held: an answer's items are read
    with its own list at each path cut as the reply's was (`_kept_view`), so a receipt
    follows the reply's items by position, whatever fields a row carries. `dropped` (the
    items the reply left out, as sent) covers items an answer reads from elsewhere: one a
    dropped entry names and `kept_payload`, the reply as sent, does not has no receipt."""
    scope = _deferred.get()
    if scope is None:
        return
    answers, scope.answers = scope.answers, []
    keep = _not_left_out(dropped, kept_payload) if dropped else None
    for answer in answers:
        with private_work() if answer.private else nullcontext():
            _record(
                answer.name,
                answer.input,
                answer.out,
                answer.items_of,
                answer.bag,
                keep=keep,
                kept=kept,
            )


def _kept_view(out: Any, kept: Mapping[str, tuple[int, int, int]]) -> Any:
    """`out` with the list at each path of `kept` cut to the items the reply kept, where
    `out` holds a list there as long as the answer's was: HTTP's reply is `out`'s dump, and
    MCP's lean shape keeps a list's items one for one. A list of another length, one the
    reply reshaped, is left whole. Copies are shallow, so private attributes stay."""
    for path, (first, end, held) in kept.items():
        out = _cut_at(out, path.split("."), slice(first, end), held)
    return out


def _cut_at(node: Any, keys: Sequence[str], kept: slice, held: int) -> Any:
    """`node` with the list under `keys` cut to its `kept` items, copying the nodes on the
    way; `node` itself when there is no list of `held` items there."""
    key = keys[0]
    child = node.get(key) if isinstance(node, Mapping) else getattr(node, key, None)
    if len(keys) > 1:
        new = _cut_at(child, keys[1:], kept, held)
    elif isinstance(child, list | tuple) and len(child) == held:
        new = list(child[kept])
    else:
        return node
    if new is child:
        return node
    if isinstance(node, Mapping):
        return {**node, key: new}
    copied = copy.copy(node)
    setattr(copied, key, new)
    return copied


def _not_left_out(
    dropped: Sequence[Any], kept_payload: Mapping[str, Any] | None
) -> Callable[[Item], bool]:
    """Whether an item is not one a cut left out: no dropped entry names it, or a kept one
    does too. An entry as sent names a passage's chunk only when the reply carries
    `chunk_idx`, which the MCP lean shape drops: one without it names every chunk of its
    address, so a passage is matched by its address alone there."""
    gone, kept = _addresses(dropped), _addresses([kept_payload])

    def named(item: Item, addresses: set[tuple[str, int | None]]) -> bool:
        return (item.key, item.chunk_idx) in addresses or (item.key, None) in addresses

    return lambda item: not named(item, gone) or named(item, kept)


def _addresses(values: Iterable[Any]) -> set[tuple[str, int | None]]:
    """The (key, chunk) of every item `values` hold at any depth: a document passage by its
    address and chunk (None when the entry names no chunk), a memory row by its key with
    chunk -1 (a passage of a row by the row's)."""
    found: set[tuple[str, int | None]] = set()
    stack = list(values)
    while stack:
        value = stack.pop()
        if isinstance(value, dict):
            uri = value.get("source_uri")
            key = uri or value.get("parent_memory_key") or value.get("memory_key")
            if isinstance(key, str) and key:
                chunk = value.get("chunk_idx") if uri else -1
                found.add((key, chunk if isinstance(chunk, int) else None))
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)
    return found


# ------------------------------------------------------------------------- noting


def _open_notes() -> Notes | None:
    """The running op's notes, those of private work under it; None outside a receipted
    op."""
    bag = _notes.get()
    if bag is None:
        return None
    return bag.notes if public_diagnostics() else bag.private_notes


def _never_fails[**P](note: Callable[P, None]) -> Callable[P, None]:
    """A note runs inside the read it describes and must not fail it."""

    @functools.wraps(note)
    def safe(*args: P.args, **kwargs: P.kwargs) -> None:
        try:
            note(*args, **kwargs)
        except Exception as e:  # noqa: BLE001 — a note must not fail the read
            log.warning("read-receipt note failed (non-fatal): %s", e)

    return safe


@_never_fails
def note_memory(
    namespace: str,
    key: str,
    *,
    version: int,
    sha256: str = "",
    high: bool = False,
    redacted: bool = False,
) -> None:
    """Note the revision of a memory row the running op holds. `sha256` is the hash the
    read holds; it is left out for a high-sensitivity row (a short secret's hash names it
    as well as the value does) and a redacted one (its stored hash is the removed
    text's)."""
    notes = _open_notes()
    if notes is not None and namespace and key:
        noted = Noted(
            int(version or 0),
            sha256 if is_content_hash(sha256) else "",
            withheld=high or redacted,
        )
        add_note(notes, MEMORY, namespace, key, noted)


@_never_fails
def note_row(row: Any, *, high: bool = False) -> None:
    """Note a `loom.memory` row a read holds, with its content hash as stored: the hash
    an attestation binds to (`row_content_sha256`), the same from every op and table.
    `memory.get` serves a hash of the decoded value, which differs for some objects.
    `high` says the row's key is `high` in another version: a read at another time
    serves a version labelled lower that can hold the same text, and its hash is left
    out as a `high` row's is."""
    if _open_notes() is None:
        return
    note_memory(
        str(row.namespace),
        str(row.memory_key),
        version=int(row.version or 0),
        sha256=row_content_sha256(row),
        high=high or str(getattr(row, "sensitivity", "") or "") == "high",
        redacted=getattr(row, "redacted_at", None) is not None,
    )


@_never_fails
def note_selected(namespace: str, rows: Iterable[Mapping[str, Any]]) -> None:
    """Note rows as a statement selected them from `loom.memory` or its search documents:
    each row's `memory_key` and `version`, with `content_sha256` when it was selected.
    The hash of a redacted row is left out, and of a high-sensitivity one when the
    statement selected `sensitivity`; a statement that does not must exclude those rows."""
    notes = _open_notes()
    if notes is None:
        return
    for row in rows:
        key = str(row.get("memory_key") or "")
        if not key:
            continue
        text = hash_text(row.get("content_sha256"))
        noted = Noted(
            int(row.get("version") or 0),
            text if is_content_hash(text) else "",
            withheld=row.get("redacted_at") is not None
            or str(row.get("sensitivity") or "") == "high",
        )
        add_note(notes, MEMORY, str(row.get("namespace") or namespace), key, noted)


@_never_fails
def note_document(namespace: str, source_uri: str, *, revision: int, doc_version: int = 0) -> None:
    """Note the revision of a document the running op holds."""
    notes = _open_notes()
    if notes is not None and namespace and source_uri:
        noted = Noted(int(revision or 0), "", int(doc_version or 0))
        add_note(notes, DOCUMENT, namespace, source_uri, noted)


@_never_fails
def note_skill(namespace: str, name: str, *, revision: int, sha256: str) -> None:
    """Note the revision of a namespace's skill the running op serves, with the hash of
    its files."""
    notes = _open_notes()
    if notes is not None and namespace and name:
        noted = Noted(int(revision or 0), sha256 if is_content_hash(sha256) else "")
        add_note(notes, SKILL, namespace, name, noted)


# ------------------------------------------------------------------------ the wrapper


class _KeepsSignature(Protocol):
    """A decorator that returns a handler of the same input and output."""

    def __call__[I, O](
        self, handler: Callable[[I], Awaitable[O]], /
    ) -> Callable[[I], Awaitable[O]]: ...


def records_receipts(items_of: ItemsOf | None = None) -> _KeepsSignature:
    """Wrap an op's handler so each item of its answer (`items_of`) gets a receipt, and so
    does each live leg it served from. With no `items_of`, or one that answers None, the
    answer is every row the handler noted: a key lookup notes exactly the rows it
    serves."""

    def wrap[I, O](handler: Callable[[I], Awaitable[O]]) -> Callable[[I], Awaitable[O]]:
        @functools.wraps(handler)
        async def handle(input: I) -> O:
            # Through `__wrapped__` (the handler, set by functools.wraps), so a test can
            # stand in the answer of a registered op and check what the op records.
            if _notes.get() is not None or not settings.read_receipts_enabled:
                # Inside a receipted op, that op writes what its own answer carries.
                # While the setting is off, nothing is noted either.
                return await handle.__wrapped__(input)
            bag = _Bag()
            token = _notes.set(bag)
            try:
                out = await handle.__wrapped__(input)
            finally:
                _notes.reset(token)
            # No await from here to the scheduled write or the copy of the notes: a note a
            # background task of the request makes later is not this answer's.
            scope = _deferred.get()
            if scope is not None and (current_budget().chars is not None or _continues(input)):
                held = _Answer(
                    handler.__name__, input, out, items_of, bag.copy(), private=codes_only()
                )
                scope.answers.append(held)
            else:
                _record(handler.__name__, input, out, items_of, bag)
            return out

        return handle

    return wrap


def _continues(input: Any) -> bool:
    """Whether `input` continues a cut answer (`reply_offset`): its reply leaves out what
    earlier pages served, so its receipts wait for the fitted reply as under a budget."""
    return getattr(input, "reply_offset", None) is not None


def _replicas_can_erase() -> bool:
    """Whether every live replica can erase a receipt, so an answer's rows may be written:
    each is at the migration that added the private table and the person and audience
    columns, which an older replica's erasure does not reach. Asked for an answer that has
    rows: one refused is counted, and logged with its cause."""
    global _unrecorded
    if instances.every_live_replica_at(MIGRATION_V2):
        return True
    _unrecorded += 1
    if not RECEIPTS.log_due("gate"):
        return False
    if instances.live_rows():
        log.warning(
            "read receipts not written: a live replica is older than migration %d "
            "(answers not recorded since the process started: %d)",
            MIGRATION_V2,
            _unrecorded,
        )
    else:
        # The process's own heartbeat reads the list, on a connection slot of its own:
        # the gate closes here when no beat read it inside the live window.
        log.warning(
            "read receipts not written: no recent read of the replica list "
            "(answers not recorded since the process started: %d)",
            _unrecorded,
        )
    return False


def is_private_answer(served: Sequence[tuple[Item, Noted]], *, noted_private: bool) -> bool:
    """Whether an answer's receipts go to the private store: its request read a mirror,
    it ran as private work or noted a revision under it (`noted_private`), or it carried
    an item under a reserved name (a mirror's or a code store's), which the ordinary table
    refuses with every row of its insert. Such an answer is routed whole, so one request's
    rows are never split between the two."""
    return (
        noted_private
        or request_work.mirror_marked()
        or not public_diagnostics()
        or any(is_reserved_name(item.namespace) for item, _ in served)
    )


def _record(
    name: str,
    input: Any,
    out: Any,
    items_of: ItemsOf | None,
    bag: _Bag,
    *,
    keep: Callable[[Item], bool] | None = None,
    kept: Mapping[str, tuple[int, int, int]] | None = None,
) -> None:
    """The one step after a receipted answer, held or not: queue its receipts, those of
    the items `keep` accepts, read from `out` cut as `kept` names (`_kept_view`). Never
    raises: a receipt must not fail a read."""
    global _raised
    try:
        if kept:
            out = _kept_view(out, kept)
        notes = bag.paired()
        items = None if items_of is None else items_of(input, out)
        served = every_noted(notes) if items is None else receipts(items, notes)
        served += receipts(live_receipt_items(getattr(out, "_live_legs", ())), notes)
        if keep is not None:
            served = [(item, noted) for item, noted in served if keep(item)]
        if not served or not _replicas_can_erase():
            return
        private = is_private_answer(served, noted_private=bag.private)
        reader = dataclasses.replace(_request_reader(input), as_of_ns=as_of_ns(out))
        rows = store.build_rows(reader, served, private=private)
        (PRIVATE if private else RECEIPTS).enqueue(rows)
    except Exception as e:  # noqa: BLE001 — a receipt must not fail the read
        _raised += 1
        # Every handler shares the minute: an incident is one line, not one for each op.
        if RECEIPTS.log_due("record"):
            log.warning(
                "read receipts of %s not recorded (non-fatal; answers lost this way "
                "since the process started: %d): %s",
                name,
                _raised,
                e,
            )


def as_of_ns(out: Any) -> int:
    """The record time an answer was read at, in epoch nanoseconds: that of its coverage
    block, which only a read that carried a time field has; 0 otherwise. The block is
    the answer's field typed as `Coverage`: `coverage`, or `history_coverage` on an
    answer whose `coverage` is another report (a document's extraction). A block that
    names no record instant covers a read of the present."""
    for name in ("history_coverage", "coverage"):
        block = getattr(out, name, None)
        if isinstance(block, Coverage) and block.known_as_of is not None:
            return record_bound_ns(block.known_as_of)
    return 0


def _reset_for_tests() -> None:
    """Forget the counters (test seam); `read_batch` forgets when each loss was logged."""
    global _unrecorded, _raised
    _unrecorded, _raised = 0, 0


def _caller_subject() -> str:
    """The subject of the request's token, '' with authentication off: the `actor` a
    receipt names, and the caller a request match (`recorded`) is made for."""
    from server.auth.context import current_auth

    return str(getattr(current_auth(), "subject", "") or "")


async def recorded(
    org: str, namespace: str, request_id: str, items: Sequence[tuple[str, str]]
) -> set[tuple[str, str]]:
    """The `(kind, key)` pairs among `items` that the read record holds now in the
    namespace, written within the last day under `request_id` for the caller's own
    subject: another caller's request id matches nothing. With read receipts off it
    reads nothing and matches nothing. A failed read raises."""
    if not settings.read_receipts_enabled or not items:
        return set()
    return await store.request_items(org, namespace, request_id, _caller_subject(), items)


# ------------------------------------------------------------- catch-up positions


async def catch_up_watermark(org: str, namespace: str, item_key: str) -> int:
    """The caller's newest catch-up position for the scope `item_key` in the code
    namespace, 0 for none, for one older than the receipt retention
    (`retention_read_receipts_days`), and with read receipts off. Read with sequential
    consistency: a "mark as caught up, then reload" lands on any replica and must see the
    position it just kept. A failed read raises."""
    if not settings.read_receipts_enabled:
        return 0
    with own_write_reads():
        return await store.cursor_watermark(
            org, namespace, CODE_CATCH_UP, item_key, _caller_subject()
        )


# Why a catch-up position was not kept.
NotKept = Literal["", "receipts_off", "replicas_behind", "already_past", "write_failed"]


async def note_catch_up(
    input: Any, org: str, namespace: str, item_key: str, watermark: int, *, past_kept: bool
) -> tuple[bool, NotKept]:
    """Keep `watermark` as the caller's catch-up position for the scope `item_key` in the
    code namespace: one receipt row, its `actor` the token's subject (the column user
    erasure matches) and its run `-`, so no run's reads list it. The insert is waited on,
    never queued with the read batch, which can drop rows under load: a caller told the
    position is kept reads it back next. A position not past the kept one is not written
    (`already_past`), since the read takes the highest; `past_kept` says the caller listed
    from the kept position, so its newest is past it without a read. (kept, why not):
    `receipts_off`, `replicas_behind`, `already_past` or `write_failed`."""
    if not settings.read_receipts_enabled:
        return False, "receipts_off"
    if not _replicas_can_erase():
        return False, "replicas_behind"
    try:
        if not past_kept and await catch_up_watermark(org, namespace, item_key) >= watermark:
            return False, "already_past"
        reader = dataclasses.replace(_request_reader(input), org=org, run_id="", as_of_ns=0)
        item = Item(CODE_CATCH_UP, namespace, item_key)
        await store.insert_cursor(store.build_rows(reader, [(item, Noted(version=watermark))]))
    except Exception as e:  # noqa: BLE001 — the list was served; the position stays where it was
        degradations.partial("code_catch_up", "cursor_write_failed", e)
        log.warning("catch-up position of %s not kept (non-fatal): %s", namespace, e)
        return False, "write_failed"
    return True, ""


def _request_reader(input: Any) -> store.Reader:
    """Who read, from the request: the token's subject and id, the agent the read counts
    as, the user and session it read as (`_read_as`), the run, the op the caller invoked,
    the consumer the request named and the unmapped person a trusted caller named."""
    from server.auth import unmapped_person
    from server.auth.context import current_auth
    from server.core.logging_config import request_id_var
    from server.observability.genai import admitted_identity, current_operation
    from server.observability.run_context import ledger_run_for

    auth = current_auth()
    # A receipt under private work names no one from the transport's identity.
    named_to_transport = {} if codes_only() else admitted_identity()
    subject = _caller_subject()
    user_id, session_id = _read_as(input, subject, named_to_transport)
    # A token's claim can hold a lone surrogate (a request that names its run, agent,
    # user or session with one is refused by the transports): an insert cannot encode
    # one, and fails with every row it carries.
    return store.Reader(
        org=str(input.org),
        operation=current_operation(),
        request_id=request_id_var.get() or "",
        # The run the op ledger and the exposure ledger file this request under, so
        # the three join on it: the request's own `run_id`, else the run bound to it.
        run_id=as_valid_unicode(ledger_run_for(getattr(input, "run_id", None))),
        actor=subject,
        token_id=str(getattr(auth, "token_id", "") or ""),
        agent=as_valid_unicode(reader(input) or named(named_to_transport.get("agent")) or ""),
        user_id=as_valid_unicode(user_id),
        session_id=as_valid_unicode(session_id),
        # The client's name, never the subject-class fallback, so "named none" is one
        # value. A token's claim binds it; otherwise it is the request's own word.
        consumer=as_valid_unicode(recall_credit.current_named_consumer()),
        person=unmapped_person.person(),
    )


def _read_as(input: Any, subject: str, named_to_transport: Mapping[str, Any]) -> tuple[str, str]:
    """The user and session a read ran as ('' is none): the input's, else the token's
    read scope, else what the request named to the transport (not every op's input has
    them: a document op's has neither).

    A read served under a narrowed token whose scope did not resolve ran as neither:
    nothing validated the user and session its request names, so they are not read, and
    the receipt names the token's subject alone. Any other failure to read the scope
    raises, and the answer has no receipt."""
    from server.core.errors import AuthInsufficientError, IdentityIncompleteError
    from server.identity.app.request_scope import request_scope

    try:
        scope = request_scope()
    except (AuthInsufficientError, IdentityIncompleteError):
        return "", ""
    # A transport traces a request that names no user under the token's subject. That is
    # `actor` on the receipt: a read made as no end user says so. A request that names
    # the token's own subject as its user, on an op whose input has no `user_id`, is
    # filed under `-` too: the two are one string when the receipt is built.
    traced_user = named(named_to_transport.get("user_id"))
    user_id = (
        named(getattr(input, "user_id", None))
        or scope.user_id
        or (traced_user if traced_user != subject else None)
    )
    session_id = (
        named(getattr(input, "session_id", None))
        or scope.session_id
        or named(named_to_transport.get("session_id"))
    )
    return user_id or "", session_id or ""


# ------------------------------------------------- what each op's answer carried

# The search planes whose hit is a stored memory row; a chunk is a passage of one.
_ROW_SOURCES = frozenset({"fact", "anchor"})
_PASSAGE_SOURCE = "chunk"


def _field(hit: Any) -> Callable[[str], Any]:
    """A reader of a hit's fields, for a hit object and a wire hit dict alike."""
    return hit.get if isinstance(hit, dict) else lambda name: getattr(hit, name, None)


def hit_item(hit: Any, namespace: str) -> Item | None:
    """The stored row a search hit is, at the version the hit carries (none when the hit
    carries none); a chunk hit is its parent row at version 0 (the read held the passage,
    not the row). None for a hit of another plane (a summary, a record, a computed row):
    it is no stored memory row. `hit` is the search's own model: a dumped hit has lost
    the private version."""
    get = _field(hit)
    source = str(get("source") or "fact")
    if source == _PASSAGE_SOURCE:
        if not get("parent_memory_key"):
            return None
        return Item(MEMORY, *hit_row(hit, namespace), 0)
    if source not in _ROW_SOURCES or not get("memory_key"):
        return None
    # The private version is the stored row the answer's text came from, when that is
    # not the hit's own: a tier row, a governed definition's shared copy, a whole body
    # read after the search.
    version = int(get("_row_version") or get("version") or 0)
    return Item(MEMORY, *hit_row(hit, namespace), version or None)


def cited_versions(keys: Sequence[str], hits: Iterable[Any], namespace: str) -> list[str]:
    """For each of `keys`, the memory keys an answer cites, the version the answer's
    receipt records for that row, as decimal text: that of the first hit `hit_item`
    reads as a row of `namespace` under the key with a version. "0" for a key with no
    such hit: one cited from a passage of its row, or from a hit of another namespace.
    `hits` are the search's own models, as for `hit_item`."""
    versions: dict[str, int] = {}
    for hit in hits:
        item = hit_item(hit, namespace)
        if item is not None and item.namespace == namespace and item.version:
            versions.setdefault(item.key, item.version)
    return [str(versions.get(key, 0)) for key in keys]


def other_claims(guidance: Any, namespace: str) -> list[Item]:
    """The other definitions the dispute mark in a hit's `guidance` carries, as rows of
    the hit's `namespace`, each at the version the mark names: an answer that serves
    the guidance serves their text."""
    detail = _field(guidance)("definition_dispute") if guidance else None
    if not detail:
        return []
    others = [_field(other) for other in _field(detail)("others") or []]
    return [
        Item(MEMORY, namespace, str(get("memory_key")), int(get("version") or 0)) for get in others
    ]


def _hit_items(hits: Iterable[Any], namespace: str) -> list[Item]:
    items: list[Item] = []
    for hit in hits:
        if (item := hit_item(hit, namespace)) is not None:
            items.append(item)
        items.extend(other_claims(_field(hit)("use_guidance"), hit_row(hit, namespace)[0]))
    return items


def document_item(hit: Any, namespace: str) -> Item | None:
    """The document chunk a knowledge hit is, at the revision the hit carries, under the
    namespace that holds the document (`namespace` for a hit that names none). None for
    a hit with no address."""
    get = _field(hit)
    uri, idx = get("source_uri"), get("chunk_idx")
    holder = str(get("namespace") or namespace)
    if not uri or not holder:
        return None
    return Item(
        DOCUMENT, holder, str(uri), int(get("revision") or 0), -1 if idx is None else int(idx)
    )


def _document_items(hits: Iterable[Any], namespace: str) -> list[Item]:
    return [item for hit in hits if (item := document_item(hit, namespace)) is not None]


def search_items(input: Any, out: Any) -> list[Item]:
    """memory.search: the hits the answer returns, its taken-up hits with them, each
    under the namespace that holds it."""
    return _hit_items([*out.results, *getattr(out, "taken_up_results", ())], input.namespace)


def ask_items(input: Any, out: Any) -> list[Item]:
    """memory.ask: the hits the answer returns, and the document passages of the block
    the model was given (`_knowledge_passages`): none for an answer no model made."""
    return search_items(input, out) + _document_items(out._knowledge_passages, input.namespace)


def brief_items(input: Any, out: Any) -> list[Item]:
    """memory.brief: the hits its evidence was made from, and the document passages its
    ask gave the model. Its evidence carries no dispute mark, so the other claims of one
    are no item of it."""
    hits = out._evidence_hits
    return [
        item for hit in hits if (item := hit_item(hit, input.namespace)) is not None
    ] + _document_items(out._knowledge_passages, input.namespace)


def search_query_items(input: Any, out: Any) -> list[Item]:
    """search.query: the hits its memory and knowledge sections kept. The memory hits are
    the search's models (`_memory_hits`, one per row of the section in its order), not the
    section's dumped rows, as many as the section holds: a reply cut to its budget holds
    fewer (`_kept_view`)."""
    rows = (out.memory or {}).get("results") or []
    knowledge = [h for h in (out.knowledge or {}).get("results") or [] if isinstance(h, dict)]
    return _hit_items(out._memory_hits[: len(rows)], input.namespace) + _document_items(
        knowledge, input.namespace
    )


def pack_items(input: Any, out: Any) -> list[Item]:
    """context.pack: the rows its `rendered` answer prints (`_served_items`): one a search
    hit was printed from at that hit's version, any other by its key. With them, the
    other definitions carried by the guidance the pack lists for those rows, and the
    document passages its knowledge and stack sections print."""
    return list(out._served_items)


def knowledge_items(input: Any, out: Any) -> list[Item]:
    """knowledge.search: the chunks the answer returns."""
    return _document_items(out.results, input.namespace)


def _stored_item(kind: str, doc: ReceiptedDocument) -> Item:
    return Item(kind, doc.namespace, doc.source_uri, doc.revision, source_id=doc.source_id)


def source_copy_item(copy: ReceiptedDocument) -> Item:
    """A source's copy a fetch served, where its mirror stores it."""
    return _stored_item(SOURCE_COPY, copy)


def knowledge_get_items(input: Any, out: Any) -> list[Item] | None:
    """knowledge.get: the source's copy the answer serves (`_source_copy`); None for a
    namespace's own document, which the handler notes."""
    copy = out._source_copy
    return None if copy is None else [source_copy_item(copy)]


def knowledge_list_items(input: Any, out: Any) -> list[Item]:
    """knowledge.list: each document listed, where it is stored, at its revision, with its
    source's id (`_receipt`); a row that names none, at its listed address."""
    return [
        _stored_item(
            LIST_ENTRY, row._receipt or ReceiptedDocument(row.namespace, row.source_uri, 0)
        )
        for row in out.rows
    ]


def memory_list_items(input: Any, out: Any) -> list[Item]:
    """memory.list: each entry listed, at its version. A count or an unchanged poll lists
    none."""
    return [Item(LIST_ENTRY, input.namespace, e.memory_key, e.version) for e in out.entries]


def memory_rows(keys_of: Callable[[Any, Any], Iterable[tuple[str, str]]]) -> ItemsOf:
    """The stored rows an answer names without a version, from the extractor that names
    them for the served-reads log (`served_reads`)."""

    def items(input: Any, out: Any) -> list[Item]:
        return [Item(MEMORY, namespace, key) for namespace, key in keys_of(input, out)]

    return items


def stack_items(input: Any, out: Any) -> list[Item]:
    """memory.stack: the stored rows of its entries, by key, then the document passage
    of each knowledge entry (`_document`)."""
    rows = [Item(MEMORY, namespace, key) for namespace, key in stack_keys(input, out)]
    return rows + [e._document for e in out.entries if e._document is not None]
