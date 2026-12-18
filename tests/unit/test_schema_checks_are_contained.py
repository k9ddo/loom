"""A schema check is evidence about a source, kept beside the content: nothing that
serves, ranks, expires, pins or authorizes content reads it, and the one reader outside
the op group asks only whether a result a report cites exists. A source scan holds that."""

from __future__ import annotations

from pathlib import Path

SERVER = Path(__file__).resolve().parents[2] / "server"

# The modules that name the table: its repositories in both stores, the erasure steps and
# census rows that cover it, an org deletion's batch of it, its class in the authority
# migration, the delete paths on it the governance journal classifies, and its class in an
# absorb's Postgres copy, which copies its rows unread.
_NAMES_THE_TABLE = {
    "knowledge/store/schema_checks.py",
    "knowledge/store/pg_schema_checks.py",
    "erasure/store/census.py",
    "erasure/store/steps_ledgers.py",
    "erasure/store/steps_pg.py",
    "erasure/store/org_scope.py",
    "core/authority_copy.py",
    "core/governance_journal.py",
    "cli/consolidate_pg.py",
}
# The modules whose own names hold the table's: the module that registers the command, the
# command that calls the op group over HTTP, and the boot that names the first Postgres
# boot's copy and the module that runs it. None spells the table.
_NAMED_LIKE_THE_TABLE = {
    "cli/knowledge.py",
    "cli/knowledge_schema_checks.py",
    "boot.py",
    "knowledge/app/schema_checks_boot.py",
}
# The modules that import the repository: the handler of the op group, the reader of a
# report's references, which asks only whether a result a report cites exists, and the
# first Postgres boot's copy of the definitions.
_IMPORTS_THE_STORE = {
    "knowledge/app/schema_checks.py",
    "knowledge/app/report_refs.py",
    "knowledge/app/schema_checks_boot.py",
}


def test_only_the_repository_and_erasure_name_the_table() -> None:
    """A read path, ranker, sweep, pin path or gate that named the table, or imported
    its repository, could act on a check; only the modules listed above do."""
    modules = {str(p.relative_to(SERVER)): p.read_text() for p in SERVER.rglob("*.py")}
    assert {m for m, text in modules.items() if "knowledge_schema_checks" in text} == (
        _NAMES_THE_TABLE | _NAMED_LIKE_THE_TABLE
    )
    assert not [m for m in _NAMED_LIKE_THE_TABLE if "loom.knowledge_schema_checks" in modules[m]]
    assert {
        m for m, text in modules.items() if "server.knowledge.store import schema_checks" in text
    } == _IMPORTS_THE_STORE
