"""Every ClickHouse write of a governance table runs inside `governed_write`: a function
that inserts into one, or names one in a write statement, calls `governed_write` or
`ungoverned`, or a function it is nested in does, or it is listed here with the path that
journals it. The guard counts what a static scan cannot see (a table named at run time, a
Postgres head's statements); this catches a new write site before it runs."""

from __future__ import annotations

import ast
import functools
import re
from pathlib import Path

from server.core.governance_fields import GOVERNANCE_TABLES
from tests.unit._table_mentions import module_strings

ROOT = Path(__file__).resolve().parents[2]
TABLES = {t.removeprefix("loom.") for t in GOVERNANCE_TABLES}
WRITE = re.compile(
    r"\b(?:INSERT\s+INTO|ALTER\s+TABLE|DELETE\s+FROM|TRUNCATE(?:\s+TABLE)?|UPDATE)\s+"
    r"(?:IF\s+EXISTS\s+)?\{?([\w.]+)\}?",
    re.IGNORECASE,
)
# A module that may write a table, through a literal or a constant it imports.
MAY_WRITE = re.compile(r"\.insert\(|\b(?:INSERT|ALTER|UPDATE|DELETE|TRUNCATE)\b")
# A module-level constant bound to a string literal, as a table name is.
CONSTANT = re.compile(r'^([A-Z_][A-Z0-9_]*)(?:: *[\w\[\]]+)? *= *"([^"\n]*)" *$', re.MULTILINE)
# A `from server.… import …` statement, its names on one line or in parentheses.
IMPORT = re.compile(r"^[ \t]*from (server\.[\w.]+) import (\([^)]*\)|[^\n]+)", re.MULTILINE)
# The calls under which a function's governance writes run.
GOVERNING = frozenset({"governed_write", "ungoverned"})
_ERASURE = "an erasure step, which runs under the erasure's removal scope"
_INNER = "the inner write of a function that calls governed_write"
_IMPORT = "an instance import, under `ungoverned`"
# module.function -> why it writes without calling governed_write itself.
JOURNALLED_ELSEWHERE = {
    "server.auth.machines._save": _INNER,
    "server.code.app.index.maintainers._write_grants": _INNER,
    "server.code.store.index.code_repos._deactivate": _INNER,
    "server.core.org_admins._insert_admin": _INNER,
    "server.core.runtime_overrides._store": _INNER,
    "server.identity.store.invites._put": _INNER,
    "server.knowledge.store.sources._reseal_crawl_approval": _INNER,
    "server.knowledge.store.sources._invalidate_crawl_approvals": _INNER,
    "server.cli.instance_import._narrow": _IMPORT,
    "server.cli.instance_import._links": _IMPORT,
    "server.cli.instance_import._insert_admitted": _IMPORT,
    "server.erasure.store.steps_ledgers.scrub_released_holds_by_namespace": _ERASURE,
    "server.knowledge.store.source_rules.delete_namespaces": _ERASURE,
    "server.knowledge.store.sources.erase_connected_owner": _ERASURE,
    "server.knowledge.store.sources.erase_worker_owner": _ERASURE,
    "server.knowledge.store.sources.erase_worker_accounts": (
        "an offline restore's removal of the worker sources it restored, under `ungoverned`"
    ),
    "server.knowledge.store.sources.retire_frozen": _ERASURE,
    "server.knowledge.store.legal_holds.delete_older_versions": (
        "drops versions below a hold's newest, under `store.superseded`"
    ),
    "server.core.org_admins:<module>": (
        "the Postgres statements `grant` and `revoke` run inside governed_write"
    ),
    "server.cli.absorb_revocations_pg:<module>": (
        "an absorb's copy of the source's revocations: `carry` runs `_CARRY` on the "
        "absorb's own connection (`move_pg.connect`), outside the pool the guard watches"
    ),
}


def _is_postgres_head(path: Path) -> bool:
    # A Postgres head's statements: the guard sees each one on the pool.
    return path.name.startswith("pg_") or path.name == "steps_pg.py"


@functools.cache
def _write_sites() -> dict[str, set[str]]:
    found: dict[str, set[str]] = {}
    for path in sorted((ROOT / "server").rglob("*.py")):
        if _is_postgres_head(path):
            continue
        src = path.read_text()
        if MAY_WRITE.search(src):
            found.update(_sites(".".join(path.relative_to(ROOT).with_suffix("").parts), src))
    return found


def _sites(module: str, src: str) -> dict[str, set[str]]:
    """Each function of `module`'s source `src` that writes a governance table outside
    `governed_write` (and outside a function that calls it), with the tables it writes."""
    tree = ast.parse(src)
    consts = _imported(src) | module_strings(tree)
    if not any(f"loom.{t}" in text for text in (src, *consts.values()) for t in TABLES):
        return {}
    parents = {c: n for n in ast.walk(tree) for c in ast.iter_child_nodes(n)}
    found: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        tables = _tables(node, consts)
        if not tables:
            continue
        chain = []
        up = parents.get(node)
        while up is not None:
            if isinstance(up, ast.FunctionDef | ast.AsyncFunctionDef):
                chain.append(up)
            up = parents.get(up)
        if any(_governs(f) for f in chain):
            continue
        name = f"{module}.{chain[-1].name}" if chain else f"{module}:<module>"
        found.setdefault(name, set()).update(tables)
    return found


def _governs(function: ast.AST) -> bool:
    """Whether `function` calls `governed_write` or `ungoverned`: a call, never a mention in
    a comment or a docstring."""
    for node in ast.walk(function):
        if isinstance(node, ast.Call):
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            if name in GOVERNING:
                return True
    return False


def _imported(src: str) -> dict[str, str]:
    """The string constants `src` imports from a server module, by the name it binds."""
    out = {}
    for m in IMPORT.finditer(src):
        theirs = _module_strings(m[1])
        for part in re.sub(r"#.*", "", m[2]).strip("()").split(","):
            name, _, alias = part.strip().partition(" as ")
            if name in theirs:
                out[alias.strip() or name] = theirs[name]
    return out


@functools.cache
def _module_strings(module: str) -> dict[str, str]:
    """A server module's module-level constants bound to a string literal."""
    path = ROOT.joinpath(*module.split(".")).with_suffix(".py")
    return dict(CONSTANT.findall(path.read_text())) if path.is_file() else {}


def _tables(node: ast.AST, consts: dict[str, str]) -> set[str]:
    text = ""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        text = node.value
    elif isinstance(node, ast.JoinedStr):
        for part in node.values:
            if isinstance(part, ast.Constant):
                text += str(part.value)
            elif isinstance(part, ast.FormattedValue) and isinstance(part.value, ast.Name):
                text += consts.get(part.value.id, "{}")
    elif (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "insert"
        and node.args
    ):
        arg = node.args[0]
        if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
            text = f"INSERT INTO {arg.value}"
        elif isinstance(arg, ast.Name) and arg.id in consts:
            text = f"INSERT INTO {consts[arg.id]}"
    out = set()
    for m in WRITE.finditer(text):
        name = consts.get(m.group(1), m.group(1)).removeprefix("loom.")
        if name in TABLES:
            out.add(name)
    return out


def test_every_governance_write_runs_inside_governed_write() -> None:
    sites = _write_sites()
    unlisted = {site: sorted(t) for site, t in sites.items() if site not in JOURNALLED_ELSEWHERE}
    assert not unlisted, (
        "governance writes outside governed_write (route them through "
        f"governance_journal.governed_write, or list the path that journals them): {unlisted}"
    )


def test_every_listed_site_still_writes() -> None:
    stale = sorted(set(JOURNALLED_ELSEWHERE) - set(_write_sites()))
    assert not stale, f"listed sites that no longer write a governance table: {stale}"


SEEDED = """
TABLE = "loom.namespace_grants"


async def grant_route(ch, row):
    await ch.insert("loom.namespace_grants", [row])


async def constant_route(ch, row):
    await ch.insert(TABLE, [row])


async def imported_route(ch, row):
    from server.identity.store.grants import TABLE as GRANTS

    await ch.insert(GRANTS, [row])


async def visibility_worker(ch):
    await ch.execute("ALTER TABLE loom.namespaces UPDATE visibility = 'public' WHERE 1")


async def lightweight_update(ch):
    await ch.execute("UPDATE loom.legal_holds SET state = 'released' WHERE 1")


async def journalled(ch, row):
    async def write():
        await ch.insert(TABLE, [row])

    await governance_journal.governed_write(TABLE, [row], write)


async def mentioned(ch, row):
    '''Not through governed_write, nor ungoverned.'''
    await ch.insert(TABLE, [row])  # governed_write would journal it
"""


def test_a_seeded_write_outside_governed_write_is_reported() -> None:
    """A route, a worker and a lightweight update that write a governance table directly,
    through a literal, a module constant or an imported one, are each reported, as is one
    whose docstring and comment only name governed_write; a write nested in a function
    that calls governed_write is not."""
    assert _sites("seeded", SEEDED) == {
        "seeded.grant_route": {"namespace_grants"},
        "seeded.constant_route": {"namespace_grants"},
        "seeded.imported_route": {"namespace_grants"},
        "seeded.visibility_worker": {"namespaces"},
        "seeded.lightweight_update": {"legal_holds"},
        "seeded.mentioned": {"namespace_grants"},
    }
