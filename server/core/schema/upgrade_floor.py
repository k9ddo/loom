"""The release this build upgrades from in place (docs/operations/upgrades.md): the one
before it. A store whose ledger stops short of that release's newest migration is older,
and `loom migrate` refuses it with the release to upgrade to first; an empty ledger is a
new deployment. Each release sets these to the release it follows."""

from __future__ import annotations

from collections.abc import Iterable

from server.core.schema.journal import migration_number

UPGRADES_FROM = "1.4"
# The newest migration of each store that release line shipped: every 1.4 build ends at
# ClickHouse migration 119 (docs/operations/upgrades.md, "The full stop from 1.4").
CLICKHOUSE = 119
POSTGRES = 14


def refusal(store: str, applied: Iterable[str], floor: int) -> str | None:
    """Why a migration of `store` refuses the ledger `applied` (its file names), or None."""
    held = [n for n in map(migration_number, applied) if n is not None]
    if not held or max(held) >= floor:
        return None
    return (
        f"this deployment is older than Loom {UPGRADES_FROM}, the release this version "
        f"upgrades from: its {store} ledger stops at migration {max(held)}, before {floor}. "
        f"Upgrade it to {UPGRADES_FROM} first and let it migrate, then to this version "
        "(docs/operations/upgrades.md)"
    )
