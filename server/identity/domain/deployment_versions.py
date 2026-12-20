"""Which Loom version a deployment's stores are at, and the rules that version sets for an
upgrade, a move and a consolidation (docs/operations/upgrades.md).

A deployment's version is what its stores applied: each store's migration ledger against
the migrations a build carries. An upgrade keeps a deployment's type, from the release
before to this one (`server.core.schema.upgrade_floor`); a move changes the type of a
deployment already at this version; an absorb or a merge brings orgs in from a deployment
of this deployment's type and version.
So no step changes a type and a version at once, and none reads rows another version
wrote."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass

from server.core.lite_command import lite_move, named
from server.identity.domain.deployment_shapes import CLICKHOUSE, LITE, POSTGRES, RANK

_NUMBER = re.compile(r"\d+")
# An absorb into a deployment on ClickHouse and Postgres that names no source Postgres.
NAME_THE_POSTGRES = (
    "this deployment runs on ClickHouse and Postgres: name the source's Postgres, where its "
    "live memory is (a source on ClickHouse alone moves to ClickHouse and Postgres first: "
    "`loom deployment move --to-postgres DSN`, run on the source)"
)
SHAPE_NAMES = {LITE: "Loom Lite", CLICKHOUSE: "ClickHouse", POSTGRES: "ClickHouse and Postgres"}
# What the move of a deployment of the first type up to the second takes, run on it: Loom
# Lite's `--move`, or `loom deployment move` for a server deployment (`move_command`).
MOVES = {
    (LITE, CLICKHOUSE): " --to-clickhouse URL",
    (LITE, POSTGRES): " --to-clickhouse URL --to-postgres DSN",
    (CLICKHOUSE, POSTGRES): " --to-postgres DSN",
}


@dataclass(frozen=True)
class Standing:
    """One store's migrations against a build's: those it has not applied, and those it
    applied that the build does not carry (a newer release's)."""

    store: str  # "ClickHouse" or "Postgres"
    pending: tuple[str, ...] = ()
    newer: tuple[str, ...] = ()

    @property
    def current(self) -> bool:
        return not self.pending and not self.newer


def _newest(names: Sequence[str]) -> str:
    """The newest of migration file names, by their number (`99_x` before `265_y`)."""
    return max(names, key=lambda n: (int(m.group()) if (m := _NUMBER.match(n)) else -1, n))


def _gap(s: Standing) -> str:
    if s.pending:
        return f"its {s.store} lacks {len(s.pending)} of them (the newest: {_newest(s.pending)})"
    return (
        f"its {s.store} applied {len(s.newer)} a newer release added (the newest: "
        f"{_newest(s.newer)})"
    )


def move_refusal(standings: Sequence[Standing]) -> str | None:
    """Why `loom deployment move` refuses the deployment it moves, or None: a move changes
    a deployment's type only once the deployment runs this version on the type it has."""
    off = [s for s in standings if not s.current]
    if not off:
        return None
    gaps = "; ".join(_gap(s) for s in off)
    if any(s.pending for s in off):
        return (
            f"this deployment is not on this command's Loom version: {gaps}. An upgrade "
            "keeps a deployment's type and a move changes it, never both at once: upgrade "
            "the deployment in place first (run this version on it as it is, which migrates "
            "it; docs/operations/upgrades.md), then move it"
        )
    return (
        f"this deployment runs a newer Loom version than this command: {gaps}. Run the move "
        "with the version the deployment runs"
    )


def source_refusal(standings: Sequence[Standing]) -> str | None:
    """Why an absorb or a merge refuses a source whose stores are at another version than
    this build's, or None."""
    off = [s for s in standings if not s.current]
    if not off:
        return None
    gaps = "; ".join(_gap(s) for s in off)
    if any(s.pending for s in off):
        return (
            f"the source is on an older Loom version than this deployment: {gaps}. "
            "Consolidation brings in a deployment of this deployment's version and type: "
            "upgrade the source in place to this version first (docs/operations/upgrades.md), "
            "then bring it in"
        )
    return (
        f"the source runs a newer Loom version than this deployment: {gaps}. Upgrade this "
        "deployment to the source's version first, then bring the source in"
    )


def here_refusal(standings: Sequence[Standing]) -> str | None:
    """Why a command run against this deployment's stores refuses them, or None: they are
    at another version than the command's build."""
    off = [s for s in standings if not s.current]
    if not off:
        return None
    gaps = "; ".join(_gap(s) for s in off)
    return (
        f"this deployment is not at this command's Loom version: {gaps}. Run the command "
        "with the version the deployment runs, once its migrations ran"
    )


def shape_refusal(source: str, here: str, lite_flags: str = "") -> str | None:
    """Why a consolidation refuses a source of another type than this deployment, with the
    move that settles it, or None. Moves go up the ladder alone, so the lower of the two
    moves to the other's type; `lite_flags`, the `--path` of a Lite directory other than the
    default, goes into the move of the one on Loom Lite."""
    if source == here:
        return None
    if source not in RANK:
        return (
            f"the source runs on a deployment type this release does not know ({source!r}), "
            "a later release's: consolidation brings in a deployment of this deployment's "
            "type and version, so upgrade this deployment to the source's release first"
        )
    them, us = SHAPE_NAMES[source], SHAPE_NAMES[here]
    head = (
        f"the source runs on {them} and this deployment on {us}: consolidation brings in a "
        "deployment of this deployment's type and version"
    )
    if RANK[source] < RANK[here]:
        move = move_command(source, here, lite_flags)
        return (
            f"{head}. Move the source to {us} first ({move}, run on the source; "
            "docs/operations/deployment-moves.md), then bring it in"
        )
    return (
        f"{head}. No move goes back down from {them}: move this deployment to {them} first "
        f"({move_command(here, source, lite_flags)}; docs/operations/deployment-moves.md), then "
        "bring the source in"
    )


def move_command(lower: str, upper: str, lite_flags: str = "") -> str:
    """The command that moves a deployment of type `lower` up to `upper`, named: Loom Lite's
    move of the directory `lite_flags` names, or `loom deployment move`."""
    if lower == LITE:
        return named(lite_move(lite_flags, MOVES[lower, upper]))
    return named(f"loom deployment move{MOVES[lower, upper]}")


def absorb_on_lite(lite_flags: str, *, postgres: bool = False) -> str:
    """Why Loom Lite takes in no absorb, with the move of its directory (`lite_flags`) that
    settles it: an absorb lands in a deployment that serves from a ClickHouse server, under
    the Postgres authority when it names the source's Postgres (`postgres`), as both
    deployments are of one type."""
    upper = POSTGRES if postgres else CLICKHOUSE
    return (
        "an absorb runs on a deployment that serves from a ClickHouse server: move this one "
        f"first ({move_command(LITE, upper, lite_flags)})"
    )
