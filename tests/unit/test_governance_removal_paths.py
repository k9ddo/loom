"""Every delete path on a content table is classified in `REMOVAL_PATHS`.

Static: the path literals `server/` passes to the journal, the rules' reasons and tables,
and each function that deletes from a content table (`delete_sites`: its own statements,
the constants it names, or a delete helper it calls with the table), which `DELETE_SITES`
maps to its path, whose tables hold every table the function deletes from. A new delete
function fails here until it is classified: a removal, which records before it writes,
or a replace or housekeeping delete with its reason."""

from __future__ import annotations

import ast
import functools
import re
from collections.abc import Collection, Iterable, Iterator, Mapping
from pathlib import Path
from typing import NamedTuple

from server.core import governance_journal
from server.core.governance_journal import ALL, PathRule
from server.erasure.store import census
from tests.unit._table_mentions import is_postgres_module

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "server"

# The calls whose first argument names a path: the journal's, and the plane helpers that
# hand their literal over to `governance_journal.removal`.
PATH_CALLS = frozenset({"removal", "removal_change", "not_journalled", "journalled_by", "_removal"})
DELETE = re.compile(
    r"\bDELETE\s+FROM\b|\bDELETE\s+WHERE\b|\bDROP\s+PARTITION\b|\bTRUNCATE\b", re.IGNORECASE
)
# A statement's words can sit in separate string literals of one call.
MAY_DELETE = re.compile(r"\bDELETE\b|\bPARTITION\b|\bTRUNCATE\b", re.IGNORECASE)
# A module constant's name, which the scan follows into the module it is imported from.
CONSTANT = re.compile(r"_?[A-Z][A-Z0-9_]*")
# An f-string's `{name}` part, as `_text` writes it.
REF = re.compile(r"\{([\w.]+)\}")
# A Postgres statement's parameter, and a ClickHouse one's.
PG_PARAM = re.compile(r"\$\d")
CH_PARAM = re.compile(r"\{\w+:\w")
# The table a delete statement takes rows from: a name, or an f-string's `{name}`.
TARGET = re.compile(
    r"\b(?:DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?(?:\s+IF\s+EXISTS)?)\s+([\w.]*\{[\w.?]+\}|[\w.]+)"
    r"|\bALTER\s+TABLE\s+([\w.]*\{[\w.?]+\}|[\w.]+)(?:\s+ON\s+CLUSTER\s+\S+)?"
    r"\s+(?:DELETE|DROP\s+PARTITION)\b",
    re.IGNORECASE,
)
# Every step of an erasure saga runs under `journalled_by("erasure.request")`.
ERASURE_STEPS = re.compile(r"^server\.erasure\.store\.steps_\w+:")

# "<module>:<function>" -> the path its deletes belong to.
DELETE_SITES: dict[str, str] = {
    "server.code.store.coverage_watches:clear_watches": "store.settled",
    "server.code.store.index.answers:delete_answer_entry": "code.answer_cache",
    "server.code.store.index.base:delete_state_keys": "store.settled",
    "server.code.store.index.paths_staging:delete_paths_parts": "store.settled",
    "server.code.store.index.pg_paths_jobs:drop_unrecorded": "store.settled",
    "server.core.idempotency:_pg_release": "store.settled",
    "server.core.idempotency:check_owned": "store.settled",
    "server.core.idempotency:sweep_expired": "pg.retention_sweep",
    "server.core.jobs:delete_ids": "erasure.request",
    "server.core.jobs:delete_quiet": "pg.retention_sweep",
    "server.core.jobs:erase_fenced": "erasure.request",
    "server.core.jobs:erase_finished": "erasure.request",
    "server.core.jobs:finish_held": "store.settled",
    "server.core.jobs:sweep": "pg.retention_sweep",
    "server.core.jobs:sweep_enqueued": "pg.retention_sweep",
    "server.core.jobs:sweep_expired": "pg.retention_sweep",
    "server.core.jobs:withdraw": "store.settled",
    "server.erasure.store.hold_waits:delete_done": "store.settled",
    "server.erasure.store.org_scope:_batch_sql": "org.delete",
    "server.erasure.store.speaker_suppressions:delete_entries_by_namespace": "erasure.request",
    "server.erasure.store.stamped:_delete_user_stamped": "erasure.fence",
    "server.erasure.store.stamped:delete_stamped": "erasure.fence",
    "server.identity.store.instance_transfers:drop_older_versions": "store.superseded",
    "server.identity.store.instance_transfers:drop_parts": "store.settled",
    "server.identity.store.instance_transfers:drop_transfers": "store.settled",
    "server.identity.store.ontology_refs:delete_code_namespace": "code.repo.remove",
    "server.identity.store.skills:remove_below": "skill.delete",
    "server.knowledge.app.conversations:_unsave_message": "conversation.unsave",
    "server.knowledge.app.state_restore:_remove_released": "conversation.state_reconcile",
    "server.knowledge.app.state_restore:_undo_lost_compactions": "conversation.state_reconcile",
    "server.knowledge.app.state_retention:_finish": "conversation.state_retention",
    "server.knowledge.store.blobs:_delete_in_postgres": "knowledge.document_purge",
    "server.knowledge.store.blobs:delete": "knowledge.document_purge",
    "server.knowledge.store.blobs:forget_uploads": "knowledge.document_purge",
    "server.knowledge.store.blobs:free_bytes": "knowledge.document_purge",
    "server.knowledge.store.blobs:unwrite": "knowledge.reingest",
    "server.knowledge.store.catalog:delete_namespaces": "erasure.request",
    "server.knowledge.store.catalog:purge_index_tombstones": "knowledge.catalog_index_purge",
    "server.knowledge.store.chunk_terms:delete_version_ids": "knowledge.retired_purge",
    "server.knowledge.store.chunks:delete_versions": "erasure.fence",
    "server.knowledge.store.connected_accounts:erase": "connected_account.remove",
    "server.knowledge.store.conversations:unsave_message": "conversation.unsave",
    "server.knowledge.store.datasets:forget": "knowledge.reingest",
    "server.knowledge.store.datasets:forget_published": "knowledge.delete",
    "server.knowledge.store.datasets:forget_snapshot": "knowledge.reingest",
    "server.knowledge.store.discussion_turns:delete_revisions": "knowledge.reingest",
    "server.knowledge.store.document_drafts:delete": "erasure.request",
    "server.knowledge.store.document_purge:_purge_retracted": "knowledge.source.held",
    "server.knowledge.store.document_purge:_purge_slice": "knowledge.document_purge",
    "server.knowledge.store.gaps:delete_build": "erasure.fence",
    "server.knowledge.store.gaps:delete_builds": "knowledge.gaps_off",
    "server.knowledge.store.gaps:delete_miss": "erasure.fence",
    "server.knowledge.store.gaps:delete_misses": "knowledge.gaps_off",
    "server.knowledge.store.held_items:drop_superseded": "knowledge.source.held",
    "server.knowledge.store.held_items:restore": "knowledge.reingest",
    "server.knowledge.store.held_items:retire_absent": "knowledge.reingest",
    "server.knowledge.store.ingestions:clear_uploads": "store.settled",
    "server.knowledge.store.legal_holds:delete_older_versions": "store.superseded",
    "server.knowledge.store.pg_blobs:delete": "knowledge.document_purge",
    "server.knowledge.store.pg_blobs:delete_uploads": "knowledge.document_purge",
    "server.knowledge.store.pg_blobs:forget_uploads": "knowledge.document_purge",
    "server.knowledge.store.pg_blobs:unwrite": "knowledge.reingest",
    "server.knowledge.store.pg_conversation_states:delete_keys": "conversation.state_reconcile",
    "server.knowledge.store.pg_conversation_states:delete_landed": "store.settled",
    "server.knowledge.store.pg_conversation_states:delete_older": "conversation.state_retention",
    "server.knowledge.store.pg_conversation_states:undo_compaction": "conversation.state_reconcile",
    "server.knowledge.store.pg_datasets:forget": "knowledge.reingest",
    "server.knowledge.store.pg_datasets:forget_published": "knowledge.delete",
    "server.knowledge.store.pg_documents:_purge_by_uris": "knowledge.document_purge",
    "server.knowledge.store.pg_documents:complete_own": "store.settled",
    "server.knowledge.store.pg_documents:drop_unbacked": "erasure.fence",
    "server.knowledge.store.pg_documents:drop_version": "knowledge.reingest",
    "server.knowledge.store.pg_documents:sweep_settled": "pg.retention_sweep",
    "server.knowledge.store.pg_jobs:expire": "pg.retention_sweep",
    "server.knowledge.store.pg_mcp_worker_enrollment:_delete_subject": "erasure.request",
    "server.knowledge.store.pg_mcp_worker_enrollment:delete_accounts": "erasure.request",
    "server.knowledge.store.pg_mcp_worker_enrollment:drop_link": "store.settled",
    "server.knowledge.store.pg_mcp_worker_enrollment:issue_challenge": "store.settled",
    "server.knowledge.store.pg_schema_checks:copy": "pg.boot_copy",
    "server.knowledge.store.pg_schema_checks:drop": "schema_check.detach",
    "server.knowledge.store.pg_threads:expire": "pg.retention_sweep",
    "server.knowledge.store.pg_uploads:expire": "pg.retention_sweep",
    "server.knowledge.store.restore:delete_row": "knowledge.restore_undo",
    "server.knowledge.store.retired_purge:delete_chunks": "knowledge.retired_purge",
    "server.knowledge.store.source_controls:delete_namespaces": "erasure.request",
    "server.knowledge.store.source_rules:delete_namespaces": "erasure.request",
    "server.knowledge.store.sources:erase_connected_owner": "connected_account.remove",
    "server.knowledge.store.sources:erase_worker_accounts": "connected_account.remove",
    "server.knowledge.store.sources:erase_worker_owner": "connected_account.remove",
    "server.memory.app.code_links:sweep_unlinkable": "store.derived",
    "server.memory.app.entity_communities:retire_passes": "store.derived",
    "server.memory.app.extraction_queue:clear_queue": "store.settled",
    "server.memory.app.facts:handle_facts_expire_by_adapter": "facts.expire_by_adapter",
    "server.memory.app.projection_failures:clear_failures": "store.settled",
    "server.memory.domain.pg_followers:delete_deliveries_sql": "decision.purge",
    "server.memory.domain.pg_followers:delete_followers_sql": "decision.purge",
    "server.memory.store.code_links:_drop_unlinkable": "store.derived",
    "server.memory.store.code_links:insert": "erasure.fence",
    "server.memory.store.code_links:sweep_page": "store.derived",
    "server.memory.store.decision_purge:delete_after_graph": "decision.purge",
    "server.memory.store.decision_purge:delete_embeddings": "decision.purge",
    "server.memory.store.decision_purge:delete_entity_rows": "decision.purge",
    "server.memory.store.decision_purge:delete_heads": "decision.purge",
    "server.memory.store.decision_purge:delete_links": "decision.purge",
    "server.memory.store.decision_purge:delete_rows": "decision.purge",
    "server.memory.store.decision_purge:delete_versions": "decision.purge",
    "server.memory.store.decision_reviews:delete_by_memory_ids": "decision.purge",
    "server.memory.store.decision_reviews:delete_by_review_ids": "erasure.fence",
    "server.memory.store.decision_sources:_delete_keys": "store.derived",
    "server.memory.store.decision_sources:drop_edges": "store.derived",
    "server.memory.store.decision_sources:set_edge_state": "store.derived",
    "server.memory.store.edge_row_links:delete_links": "store.derived",
    "server.memory.store.edge_row_links:delete_links_outside": "store.derived",
    "server.memory.store.entity_repair:delete_ends": "store.derived",
    "server.memory.store.event_refs:insert": "erasure.fence",
    "server.memory.store.instructions:_drop_refs_of_erased": "erasure.fence",
    "server.memory.store.learnings:delete_candidate_through": "store.settled",
    "server.memory.store.lifecycle:delete_procedure_runs_by_key": "memory.delete",
    "server.memory.store.link_suggestions:purge_redacted_text": "memory.redact",
    "server.memory.store.pg_conflict_allowlist:remove": "conflict.unallow",
    "server.memory.store.pg_context_offloads:delete_heads": "context_offload.reconcile",
    "server.memory.store.pg_context_offloads:sweep_expired": "pg.retention_sweep",
    "server.memory.store.pg_delete_checks:close": "store.settled",
    "server.memory.store.pg_journal:trim_redactions": "pg.retention_sweep",
    "server.memory.store.pg_learnings:delete_candidate_through": "store.settled",
    "server.memory.store.pg_memory:_complete_in": "store.settled",
    "server.memory.store.pg_memory:delete_markers": "store.settled",
    "server.memory.store.pg_memory:delete_pg_memory_keys": "decision.purge",
    "server.memory.store.pg_memory:redact": "memory.redact",
    "server.memory.store.pg_memory:sweep_staged": "pg.retention_sweep",
    "server.memory.store.pg_records:_delete_orphan_heads_sql": "record.retire",
    "server.memory.store.pg_records:purge_decision_heads": "decision.purge",
    "server.memory.store.pg_records:purge_records": "memory.redact",
    "server.memory.store.pg_records:restamp_heads": "store.superseded",
    "server.memory.store.pg_records:write": "record.write",
    "server.memory.store.record_rewrites:delete_below": "store.superseded",
    "server.memory.store.pg_shared:commit": "memory.promote",
    "server.memory.store.pg_shared:delete_below": "pg.delivery",
    "server.memory.store.pg_shared:delete_off_heads": "shared.reconcile",
    "server.memory.store.pg_working_memory:write": "working_memory.delete",
    "server.memory.store.redaction:delete_ask_precedents_by_key": "memory.redact",
    "server.memory.store.redaction:delete_code_answers_by_key": "memory.redact",
    "server.memory.store.redaction:delete_code_answers_quoting": "memory.redact",
    "server.memory.store.redaction:delete_llm_response_cache_by_key": "memory.redact",
    "server.memory.store.redaction:key_derivative_scrubs": "memory.redact",
    "server.memory.store.redaction:kind_record_scrubs": "memory.redact",
    "server.memory.store.redaction:run_scrubs": "memory.redact",
    "server.memory.store.redaction:scrub_shared_copies": "memory.redact",
    "server.memory.store.refusals:_delete_old_shared": "memory.demote",
    "server.memory.store.refusals:_delete_old_vector": "erasure.fence",
    "server.memory.store.term_freq:_rebuild_spellings": "store.derived",
    "server.memory.store.term_freq:rebuild": "store.derived",
    "server.memory.store.webhooks:clear_outbox": "store.settled",
    "server.tasks.domain.outbox:delete_unsent": "tasks.reminder_posted",
    "server.tasks.store.inbox_notices:remove_event": "erasure.fence",
    "server.tasks.store.pg_task_outbox:delete_sent": "store.settled",
    "server.tasks.store.pg_tasks:delete_ended": "pg.retention_sweep",
    "server.tasks.store.reminders:_remove_pg": "tasks.reminder_posted",
    "server.tasks.store.reminders:remove_posted": "tasks.reminder_posted",
    "server.tasks.store.runs:delete_claim": "store.settled",
    "server.tasks.store.runs:truncate_keeper_claims": "store.settled",
}


def _module(path: Path) -> str:
    return ".".join(path.relative_to(ROOT).with_suffix("").parts)


@functools.cache
def _sources() -> tuple[tuple[str, Path, str], ...]:
    return tuple((_module(p), p, p.read_text()) for p in sorted(SERVER.rglob("*.py")))


def path_literals(source: str) -> set[str]:
    """The literal path ids a module passes to the journal's calls."""
    found = set()
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        func = node.func
        name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
        owner = func.value if isinstance(func, ast.Attribute) else None
        journal_call = isinstance(owner, ast.Name) and owner.id == "governance_journal"
        if name not in PATH_CALLS or not (journal_call or name == "_removal"):
            continue
        first = node.args[0]
        if isinstance(first, ast.Constant) and isinstance(first.value, str):
            found.add(first.value)
    return found


class Code(NamedTuple):
    """A function's own code, nested functions and classes left to themselves: its string
    literals (the docstring left out, an f-string as one text, `_text`), the names it reads
    (`alias.NAME` for an attribute of a name) and its calls."""

    strings: list[str]
    names: set[str]
    calls: list[ast.Call]


def _own_code(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> Code:
    first = fn.body[0]
    docstring = (
        id(first.value)
        if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant)
        else None
    )
    code = Code([], set(), [])
    stack = list(ast.iter_child_nodes(fn))
    while stack:
        node = stack.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            continue
        if isinstance(node, ast.JoinedStr):
            code.strings.append(_text(node))
            stack.extend(v.value for v in node.values if isinstance(v, ast.FormattedValue))
            continue
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) != docstring:
            code.strings.append(node.value)
        elif ref := _ref(node):
            code.names.add(ref)
        elif isinstance(node, ast.Call):
            code.calls.append(node)
        stack.extend(ast.iter_child_nodes(node))
    return code


def _ref(node: ast.AST) -> str:
    """A name as written, `alias.NAME` for an attribute of one; '' for anything else."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
        return f"{node.value.id}.{node.attr}"
    return ""


def _text(node: ast.AST, strings: Mapping[str, str] | None = None) -> str:
    """A string expression's text: an f-string's parts as written (`{name}`, `{alias.NAME}`,
    `{?}` for any other value), a sum's parts joined, and with `strings`, a name of one of
    them, alone or in an f-string, as its string; '' for anything else."""
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else ""
    if isinstance(node, ast.JoinedStr):
        return "".join(_text(v, strings) for v in node.values)
    if isinstance(node, ast.FormattedValue):
        ref = _ref(node.value)
        return strings[ref] if strings and ref in strings else "{" + (ref or "?") + "}"
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _text(node.left, strings) + _text(node.right, strings)
    if strings is not None and isinstance(node, ast.Name):
        return strings.get(node.id, "")
    return ""


def _called(call: ast.Call) -> str:
    func = call.func
    return func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")


class Function(NamedTuple):
    """A function, its lines, and whether they may delete: a delete word, or the name of a
    module constant that holds a delete statement."""

    node: ast.FunctionDef | ast.AsyncFunctionDef
    text: str
    may_delete: bool


class Module(NamedTuple):
    """A parsed module. `strings`: each module-level name bound to a string (`_text`);
    `listed`: each bound to a tuple, list, set or dict, or a call on one (`frozenset({...})`),
    with the strings it holds; `deleting`: the names of either whose strings hold a delete
    statement; `imports`: each imported name and what it names, dotted."""

    name: str
    functions: list[Function]
    strings: Mapping[str, str]
    listed: Mapping[str, list[str]]
    deleting: frozenset[str]
    imports: Mapping[str, str]
    postgres: bool


def _parse(name: str, path: Path, source: str) -> Module:
    tree = ast.parse(source)
    strings: dict[str, str] = {}
    listed: dict[str, list[str]] = {}
    imports: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module:
            imports.update({a.asname or a.name: f"{node.module}.{a.name}" for a in node.names})
            continue
        if isinstance(node, ast.Import):
            imports.update({a.asname: a.name for a in node.names if a.asname})
            continue
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            targets, value = [node.target], node.value
        else:
            continue
        names = [t.id for t in targets if isinstance(t, ast.Name)]
        if text := _text(value, strings):
            strings.update(dict.fromkeys(names, text))
            continue
        if isinstance(value, ast.Call) and value.args:
            value = value.args[0]
        if isinstance(value, ast.Tuple | ast.List | ast.Set | ast.Dict):
            held = [t for n in ast.walk(value) if (t := _text(n, strings))]
            listed.update(dict.fromkeys(names, held))
    deleting = frozenset(
        n
        for n, held in [*((n, [s]) for n, s in strings.items()), *listed.items()]
        if DELETE.search(" ".join(held))
    )
    lines = source.splitlines()
    functions = []
    for fn in _function_nodes(tree):
        text = "\n".join(lines[fn.lineno - 1 : fn.end_lineno])
        may_delete = MAY_DELETE.search(text) or any(n in text for n in deleting)
        functions.append(Function(fn, text, bool(may_delete)))
    return Module(
        name,
        functions,
        strings,
        listed,
        deleting,
        imports,
        is_postgres_module(path),
    )


def _function_nodes(node: ast.AST) -> Iterator[ast.FunctionDef | ast.AsyncFunctionDef]:
    """The functions under `node`, through statements only: expressions hold none."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, ast.stmt | ast.excepthandler | ast.match_case):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                yield child
            yield from _function_nodes(child)


def _calls(text: str, names: Collection[str]) -> bool:
    """Whether `text` may call one of `names`."""
    return any(f"{name}(" in text for name in names)


class Helper(NamedTuple):
    """A function that deletes from the table one of its parameters names (`position`
    among the positional ones, None for a keyword-only one): each call deletes from the
    table its argument there names."""

    position: int | None
    keyword: str
    store: bool | None


class Site(NamedTuple):
    """A delete function: the content tables it names, and those its delete statements
    take rows from, each by its census name."""

    tables: list[str]
    targets: frozenset[str]


def _store(statement: str) -> bool | None:
    """Whether a statement is Postgres's, by its parameters: True for `$n`, False for
    ClickHouse's `{name:Type}`, None with neither."""
    if PG_PARAM.search(statement):
        return True
    return False if CH_PARAM.search(statement) else None


def _params(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> tuple[list[str], set[str]]:
    """A function's positional parameters, in order, and its keyword-only ones."""
    args = fn.args
    return [a.arg for a in (*args.posonlyargs, *args.args)], {a.arg for a in args.kwonlyargs}


def _helper(
    fn: ast.FunctionDef | ast.AsyncFunctionDef, param: str, store: bool | None
) -> Helper | None:
    """`fn` as a helper on `param`, when `param` is one of its parameters."""
    positional, keyword_only = _params(fn)
    if param in positional:
        return Helper(positional.index(param), param, store)
    return Helper(None, param, store) if param in keyword_only else None


def _defaults(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> dict[str, ast.expr]:
    """Each parameter with a default, and the default."""
    args = fn.args
    positional = [*args.posonlyargs, *args.args]
    given = zip(positional[len(positional) - len(args.defaults) :], args.defaults, strict=True)
    keyword = zip(args.kwonlyargs, args.kw_defaults, strict=True)
    return {a.arg: d for a, d in (*given, *keyword) if d is not None}


def _argument(call: ast.Call, helper: Helper) -> ast.expr | None:
    """The argument a call passes for a helper's table parameter."""
    if helper.position is not None and len(call.args) > helper.position:
        return call.args[helper.position]
    return next((k.value for k in call.keywords if k.arg == helper.keyword), None)


class _Scan:
    """The delete sites of `sources` (`delete_sites`)."""

    def __init__(self, sources: Iterable[tuple[str, Path, str]], tables: frozenset[str]):
        self.sources = {name: (name, path, source) for name, path, source in sources}
        self.by_store = {
            False: {t for t in tables if not t.startswith("pg:")},
            True: {t.removeprefix("pg:") for t in tables if t.startswith("pg:")},
        }
        self.mentions = {
            store: re.compile(
                "|".join(re.escape(t) + r"(?!\w)" for t in sorted(names, key=len, reverse=True))
            )
            for store, names in self.by_store.items()
        }
        self.parsed: dict[str, Module] = {}
        self.codes: dict[int, Code] = {}

    def parse(self, name: str) -> Module:
        if name not in self.parsed:
            self.parsed[name] = _parse(*self.sources[name])
        return self.parsed[name]

    def constant(self, module: Module, ref: str) -> str:
        """The string a name or `alias.NAME` holds, in `module` or the module it is
        imported from; '' for none."""
        if ref in module.strings:
            return module.strings[ref]
        if not CONSTANT.fullmatch(ref.rpartition(".")[2]):
            return ""
        alias, _, attr = ref.partition(".")
        origin = module.imports.get(alias, "")
        owner, name = (origin, attr) if attr else origin.rpartition(".")[::2]
        if owner not in self.sources:
            return ""
        return self.parse(owner).strings.get(name, "")

    def expanded(self, module: Module, statement: str) -> str:
        """A statement with each `{name}` part a constant holds written out."""
        return REF.sub(lambda m: self.constant(module, m[1]) or m[0], statement)

    def stores(self, store: bool | None, module: Module) -> tuple[bool, ...]:
        """The stores a statement may run on, the likelier first: the one its parameters
        name, else its module's (`is_postgres_module`) and then the other."""
        if store is not None:
            return (store,)
        return (module.postgres, not module.postgres)

    def census_name(self, table: str, stores: tuple[bool, ...]) -> str:
        """`table` by its census name in the first of `stores` that holds it as a content
        table; '' for none."""
        for store in stores:
            if table in self.by_store[store]:
                return f"pg:{table}" if store else table
        return ""

    def functions(
        self, modules: Iterable[Module], helpers: Collection[str] = ()
    ) -> Iterator[tuple[Module, ast.FunctionDef | ast.AsyncFunctionDef]]:
        """Each function whose lines may delete or call one of `helpers`: walking every
        function is the slow part."""
        for module in modules:
            for fn in module.functions:
                if fn.may_delete or _calls(fn.text, helpers):
                    yield module, fn.node

    def code(self, fn: ast.FunctionDef | ast.AsyncFunctionDef) -> Code:
        if id(fn) not in self.codes:
            self.codes[id(fn)] = _own_code(fn)
        return self.codes[id(fn)]

    def helpers(self, modules: Iterable[Module]) -> dict[str, Helper]:
        """Each function whose delete statement takes its table from a parameter, by name."""
        found: dict[str, Helper] = {}
        for _module, fn in self.functions(modules):
            for statement in self.code(fn).strings:
                for prefix, ref in _statement_tables(statement):
                    if not prefix and (helper := _helper(fn, ref, _store(statement))):
                        found[fn.name] = helper
        return found

    def forwarders(
        self, modules: Iterable[Module], helpers: Mapping[str, Helper]
    ) -> dict[str, Helper]:
        """Each function that passes one of its parameters to a helper as its table."""
        found: dict[str, Helper] = {}
        for _module, fn in self.functions(modules, helpers):
            for call in self.code(fn).calls:
                called = helpers.get(_called(call))
                arg = _argument(call, called) if called else None
                if called and isinstance(arg, ast.Name):
                    if forwarder := _helper(fn, arg.id, called.store):
                        found[fn.name] = forwarder
        return found

    def sites(self) -> dict[str, Site]:
        modules = {
            name: self.parse(name)
            for name, _, source in self.sources.values()
            if MAY_DELETE.search(source)
        }
        helpers = self.helpers(modules.values())
        while True:  # a helper's forwarders are helpers too
            for name, _, source in self.sources.values():
                if name not in modules and _calls(source, helpers):
                    modules[name] = self.parse(name)
            more = self.forwarders(modules.values(), helpers)
            if more.keys() <= helpers.keys():
                break
            helpers = {**more, **helpers}
        found = {}
        for module, fn in self.functions(modules.values(), helpers):
            if site := self.site(module, fn, helpers):
                found[f"{module.name}:{fn.name}"] = site
        return found

    def site(
        self,
        module: Module,
        fn: ast.FunctionDef | ast.AsyncFunctionDef,
        helpers: Mapping[str, Helper],
    ) -> Site | None:
        code = self.code(fn)
        named = [v for n in code.names if (v := self.constant(module, n))]
        listed = [s for n in code.names for s in module.listed.get(n, ())]
        pool = [*code.strings, *named, *listed]
        bare = {s.strip() for s in pool}  # the table names a local can hold
        params = set().union(*_params(fn))
        defaults = _defaults(fn)
        statements = [(s, _statement_tables(s)) for s in pool]
        # A delete whose table the scan cannot name (its words split over literals, or a
        # local that holds no bare table name) makes a site of a function naming a content
        # table anywhere.
        unresolved = not any(r for _, r in statements) and bool(DELETE.search(" ".join(pool)))
        targets: set[str] = set()
        for statement, refs in statements:
            stores = self.stores(_store(self.expanded(module, statement)), module)
            for prefix, ref in refs:
                value = self.constant(module, ref) if ref else ""
                if ref and not value and ref in params:  # a helper: its callers name it
                    continue
                names = {prefix + value} if value or not ref else {prefix + t for t in bare}
                held = {self.census_name(t, stores) for t in names} - {""}
                unresolved = unresolved or bool(ref and not value and not held)
                targets |= held
        for call in code.calls:
            helper = helpers.get(_called(call))
            arg = _argument(call, helper) if helper else None
            if helper is None or arg is None:
                continue
            arg = defaults.get(_ref(arg), arg)  # a forwarded parameter: its default table
            if _ref(arg) in params:  # a forwarder: its callers name the table
                continue
            value = _text(arg) or self.constant(module, _ref(arg))
            names = {value} if value else bare if _ref(arg) else set()
            stores = self.stores(helper.store, module)
            targets |= {self.census_name(t, stores) for t in names} - {""}
        tables = set(targets)
        if unresolved:
            for statement in pool:
                for store in self.stores(_store(self.expanded(module, statement)), module):
                    tables |= {
                        self.census_name(t, (store,))
                        for t in self.mentions[store].findall(statement)
                    }
        tables.discard("")
        return Site(sorted(tables), frozenset(targets)) if tables else None


def _statement_tables(text: str) -> list[tuple[str, str]]:
    """The table each delete statement in `text` takes rows from, as (prefix, ref): a name
    is ("loom.memory", ""), an f-string's `{name}` ("", "name"), `loom.{name}` ("loom.",
    "name")."""
    found = []
    for m in TARGET.finditer(text):
        prefix, _, ref = (m.group(1) or m.group(2)).partition("{")
        found.append((prefix, ref.removesuffix("}")))
    return found


def delete_sites(
    sources: Iterable[tuple[str, Path, str]], tables: frozenset[str]
) -> dict[str, Site]:
    """ "<module>:<function>" -> each function that deletes (`DELETE FROM`,
    `ALTER TABLE … DELETE`, `DROP PARTITION`, `TRUNCATE`) and names a content table: in its
    own statements or the constants it names (its module's, or one it imports), or by
    calling a delete helper with the table (`_Scan.helpers`). A `{name}` table resolves
    through those constants; one a local holds, as in a loop over tables, to every bare
    table name among the function's strings, the constants it names and the tuples, lists,
    sets and dicts of its module it reads. A statement runs on Postgres or ClickHouse as
    its parameters say, and with none, as its module's name says (`is_postgres_module`),
    else on the other store."""
    return _Scan(sources, tables).sites()


def unclassified(found: Mapping[str, Site], classified: Mapping[str, str]) -> list[str]:
    return sorted(s for s in found if s not in classified and not ERASURE_STEPS.match(s))


def unused_paths(paths: Mapping[str, PathRule], literals: Iterable[str]) -> list[str]:
    """Paths no code enters: a delete site mapped to a path runs in no scope unless some
    `removal`, `not_journalled` or `journalled_by` call names that path."""
    return sorted(set(paths) - set(literals))


@functools.cache
def _sites() -> dict[str, Site]:
    return delete_sites(_sources(), census.content_tables())


@functools.cache
def _literals() -> frozenset[str]:
    found: set[str] = set()
    for _module_name, _path, source in _sources():
        if "governance_journal" in source:
            found |= path_literals(source)
    return frozenset(found)


def test_every_path_literal_is_a_rule():
    assert sorted(_literals() - set(governance_journal.REMOVAL_PATHS)) == []


def test_every_rule_is_used():
    assert unused_paths(governance_journal.REMOVAL_PATHS, _literals()) == []


def test_rules_are_complete():
    for path, rule in governance_journal.REMOVAL_PATHS.items():
        if rule.cls == "removal" and not rule.through:
            assert rule.kind == path, path
            assert not rule.reason, f"{path}: a recording removal needs no reason"
        else:
            assert rule.reason, f"{path} says why it records nothing"
            assert not rule.kind, path
        if rule.through:
            target = governance_journal.REMOVAL_PATHS[rule.through]
            assert target.cls == "removal" and target.kind, path


def test_rule_tables_are_content_tables():
    tables = census.content_tables()
    for path, rule in governance_journal.REMOVAL_PATHS.items():
        assert rule.tables, path
        assert sorted(rule.tables - tables - {ALL}) == [], path


def outside_rule(found: Site, rule: PathRule) -> list[str]:
    """The tables a site's delete statements take rows from that `rule`'s tables do not
    hold ({ALL}: every content table). A module with no `pg` part in its name may hold
    Postgres statements too, so its table counts under either store's name."""
    if ALL in rule.tables:
        return []
    return sorted(t for t in found.targets if not {t, f"pg:{t}"} & rule.tables)


def test_each_delete_site_deletes_only_from_its_paths_tables():
    outside = {}
    for site, found in _sites().items():
        path = "erasure.request" if ERASURE_STEPS.match(site) else DELETE_SITES[site]
        if tables := outside_rule(found, governance_journal.REMOVAL_PATHS[path]):
            outside[site] = (path, tables)
    assert outside == {}, "add each table to the tables of the site's path"


def test_every_delete_site_is_classified():
    found = _sites()
    assert unclassified(found, DELETE_SITES) == [], (
        "a function deletes from a content table: map it in DELETE_SITES to its path in "
        "governance_journal.REMOVAL_PATHS (a removal that records, or a replace or "
        "housekeeping delete with its reason)"
    )
    assert sorted(set(DELETE_SITES) - set(found)) == [], "a DELETE_SITES entry deletes nothing"
    assert sorted(set(DELETE_SITES.values()) - set(governance_journal.REMOVAL_PATHS)) == []


def test_the_checks_catch_a_seeded_miss():
    module = (
        "async def drop_rows(ch):\n"
        "    await ch.execute('DELETE FROM loom.memory WHERE org = {org:String}')\n"
        "\n"
        "async def kept(ch):\n"
        "    '''DELETE FROM loom.memory in a docstring is not a statement.'''\n"
    )
    found = delete_sites(
        [("server.memory.store.seeded", Path("seeded.py"), module)], census.content_tables()
    )
    site = "server.memory.store.seeded:drop_rows"
    assert found == {site: Site(["loom.memory"], frozenset({"loom.memory"}))}
    assert unclassified(found, DELETE_SITES) == [site]
    # A path whose tables leave out the table it deletes from names that table.
    narrow = PathRule("replace", frozenset({"loom.chunks"}), "op", reason="x")
    assert outside_rule(found[site], narrow) == ["loom.memory"]
    assert outside_rule(found[site], PathRule("replace", frozenset({ALL}), "op", reason="x")) == []

    seeded = {
        **governance_journal.REMOVAL_PATHS,
        "seeded.unused": PathRule("housekeeping", frozenset({"loom.memory"}), "worker", reason="x"),
    }
    assert unused_paths(seeded, _literals()) == ["seeded.unused"]
    assert path_literals("governance_journal.not_journalled('seeded.path')") == {"seeded.path"}


def test_the_scan_follows_constants_loops_and_helpers():
    """A delete through a module constant, an imported one, a loop over a module tuple, or
    a delete helper given the table is a site of the function that names it; the helper is
    not, and a Postgres statement in a module with no `pg` part counts on Postgres."""
    helpers = (
        "_PURGE = 'DELETE FROM loom.memory_chunks'\n"
        "TABLE = 'loom.memory_records'\n"
        "_KEY = 'org = $1'\n"
        "_HEADS = f'DELETE FROM loom.memory_current WHERE {_KEY}'\n"
        "_RECORDS = ('loom.memory_record_fields', 'loom.memory_record_versions')\n"
        "\n"
        "async def by_key(table, where, ch):\n"
        "    await ch.execute(f'ALTER TABLE {table} DELETE WHERE {where}')\n"
        "\n"
        "async def purge(ch):\n"
        "    await ch.execute(_PURGE)\n"
        "\n"
        "async def heads(conn):\n"
        "    await conn.execute(_HEADS, 'acme')\n"
        "\n"
        "async def records(ch):\n"
        "    for table in _RECORDS:\n"
        "        await ch.execute(f'DELETE FROM {table} WHERE org = {{org:String}}')\n"
    )
    callers = (
        "from server.memory.store import seeded\n"
        "from server.memory.store.seeded import TABLE\n"
        "\n"
        "async def cache(ch):\n"
        "    return await seeded.by_key('loom.llm_response_cache', 'org = 1', ch)\n"
        "\n"
        "async def kinds(ch):\n"
        "    return await seeded.by_key(TABLE, 'org = 1', ch)\n"
    )
    found = delete_sites(
        [
            ("server.memory.store.seeded", Path("seeded.py"), helpers),
            ("server.memory.app.seeded", Path("seeded.py"), callers),
        ],
        census.content_tables(),
    )
    assert {site: sorted(s.targets) for site, s in found.items()} == {
        "server.memory.store.seeded:purge": ["loom.memory_chunks"],
        "server.memory.store.seeded:heads": ["pg:loom.memory_current"],
        "server.memory.store.seeded:records": [
            "loom.memory_record_fields",
            "loom.memory_record_versions",
        ],
        "server.memory.app.seeded:cache": ["loom.llm_response_cache"],
        "server.memory.app.seeded:kinds": ["loom.memory_records"],
    }


def test_the_outbox_reasons_bound_how_long_ids_stay_plain():
    from server.erasure.store.steps_pg import PG_NO_MEMORY_CONTENT

    for reason in (
        census.NO_MEMORY_CONTENT["loom.governance_outbox"],
        PG_NO_MEMORY_CONTENT["loom.governance_outbox"],
    ):
        assert "keep period (the longest backup interval plus 7 days)" in reason
