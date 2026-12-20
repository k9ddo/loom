"""A deployment's shapes and the moves up them (docs/operations/deployment-moves.md).

    lite                  Loom Lite: the server on embedded chDB, one data directory
    clickhouse            a ClickHouse server: the bundled one, self-managed or ClickHouse Cloud
    clickhouse+postgres   the Postgres memory authority beside ClickHouse

A deployment moves up the ladder or sideways, never down: `loom deployment move` refuses
any other move, and `deployment.status` lists the moves open to a deployment with the
command that makes each."""

from __future__ import annotations

import urllib.parse
from dataclasses import dataclass
from typing import Literal

LITE: Literal["lite"] = "lite"
CLICKHOUSE: Literal["clickhouse"] = "clickhouse"
POSTGRES: Literal["clickhouse+postgres"] = "clickhouse+postgres"
Shape = Literal["lite", "clickhouse", "clickhouse+postgres"]
RANK: dict[str, int] = {LITE: 0, CLICKHOUSE: 1, POSTGRES: 2}

_CH_URL = "https://default@<host>:8443"
# Loom Lite's own command, which a pipx or uv install of Loom Lite alone puts on PATH:
# `loom lite` with the `loom` CLI.
LITE_COMMAND = "clickhouse-loom-lite"
_PG_DSN = "postgres://<user>@<host>:5432/<database>"


@dataclass(frozen=True)
class NextMove:
    to_shape: Shape
    what: str
    command: str


def named(command: str) -> str:
    """`command` in backticks, with the `loom` CLI's form beside Loom Lite's own command."""
    lite = f"{LITE_COMMAND} "
    if command.startswith(lite):
        return f"`{command}` (`loom lite {command.removeprefix(lite)}` with the `loom` CLI)"
    return f"`{command}`"


def shape_of(storage: str, authority: str) -> Shape:
    """The shape the settings `storage` and `storage_authority` give."""
    if storage == "chdb":
        return LITE
    return POSTGRES if authority == "postgres" else CLICKHOUSE


def next_moves(shape: str, lite_flags: str = "") -> list[NextMove]:
    """The moves open to a deployment of `shape`, each with its command, a dry run until
    `--apply` is added. A password goes in LOOM_MOVE_CH_PASSWORD and the DSN may go in
    LOOM_MOVE_PG_DSN instead of the command line. A Lite directory moves with the Lite
    package's command (`loom lite` with the `loom` CLI) and `lite_flags`, the `--path` of a
    directory other than the default."""
    if shape == LITE:
        move = f"{LITE_COMMAND} --move{lite_flags} --to-clickhouse {_CH_URL}"
        return [
            NextMove(
                CLICKHOUSE,
                "onto a ClickHouse server: the bundled one, self-managed or ClickHouse Cloud",
                move,
            ),
            NextMove(
                POSTGRES,
                "onto a ClickHouse server with the Postgres memory authority beside it",
                f"{move} --to-postgres {_PG_DSN}",
            ),
        ]
    if shape == CLICKHOUSE:
        return [
            NextMove(
                CLICKHOUSE,
                "onto another ClickHouse server, such as ClickHouse Cloud",
                f"loom deployment move --to-clickhouse {_CH_URL}",
            ),
            NextMove(
                POSTGRES,
                "the Postgres memory authority beside this ClickHouse",
                f"loom deployment move --to-postgres {_PG_DSN}",
            ),
            NextMove(
                POSTGRES,
                "onto another ClickHouse server with the Postgres memory authority beside it",
                f"loom deployment move --to-clickhouse {_CH_URL} --to-postgres {_PG_DSN}",
            ),
        ]
    return [
        NextMove(
            POSTGRES,
            "onto another Postgres, such as a managed one, beside this ClickHouse",
            f"loom deployment move --to-postgres {_PG_DSN}",
        ),
        NextMove(
            POSTGRES,
            "onto another ClickHouse server and another Postgres",
            f"loom deployment move --to-clickhouse {_CH_URL} --to-postgres {_PG_DSN}",
        ),
    ]


@dataclass(frozen=True)
class BringIn:
    what: str
    command: str


def bring_in(shape: str) -> list[BringIn]:
    """The ways to bring another installation's orgs into a deployment of `shape`, each
    with its command, a dry run until `--apply` is added (docs/operations/consolidation.md).
    Each takes a deployment of this type and version alone (`deployment_versions`). On
    Loom Lite the page offers none: Lite takes in another Lite directory from the command
    line (`loom instance merge --from-lite`)."""
    merge = BringIn(
        "another installation's orgs, of this deployment's type and version, into orgs that "
        "exist here, or under other names; its memory history, conversations, tasks and runs "
        "stay behind",
        "loom instance merge --from https://<loom-host> --from-token-file <platform-admin-token>"
        " --org <org>",
    )
    if shape == LITE:
        return []
    absorb = f"loom instance absorb --from-clickhouse {_CH_URL}/loom"
    if shape == POSTGRES:
        # Its live memory is in its Postgres: a deployment of this shape is absorbed whole.
        absorb += " --from-postgres postgres://<user>@<host>:5432/<database>"
    what = (
        "every row of another deployment of this type and version, history included, as orgs "
        "new here: passes while it serves, then a last one once it stopped"
    )
    return [BringIn(what, f"{absorb} --source-secret-file <its-root-secret> --live"), merge]


def postgres_address(dsn: str) -> str:
    """`host:port/database` of a Postgres URL, with no user or password; '' for a DSN
    in another form, whose parts this does not read."""
    parsed = urllib.parse.urlsplit(dsn)
    if parsed.scheme not in ("postgres", "postgresql") or not parsed.hostname:
        return ""
    database = parsed.path.strip("/")
    return f"{parsed.hostname}:{parsed.port or 5432}" + (f"/{database}" if database else "")


def postgres_requires_tls(dsn: str) -> bool:
    """Whether a Postgres URL's `sslmode` refuses a connection without TLS."""
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(dsn).query)
    return (query.get("sslmode") or [""])[-1] in ("require", "verify-ca", "verify-full")
