"""`deployment.status`: the deployment's shape, its stores, its memory authority, the moves
its stores took part in, and the moves open to it (docs/operations/deployment-moves.md).
It names the deployment's store addresses, never a credential: with auth on, only a token
that wields platform_admin reads it; with auth off it is served as the admin routes are
(`server.insights.app.admin_routes.require_admin`), so Loom Lite's one user sees the way
up. A move itself runs from the CLI with every process stopped (`loom deployment move`,
`loom lite --move`), so no op starts one."""

from __future__ import annotations

from server import __version__
from server.auth import authz
from server.core import pg, pg_profile
from server.core.ch_target import ch_secure
from server.core.lite_command import lite_flags
from server.core.repo_base import _default_client
from server.identity.api.models_deployment import (
    DeploymentBringIn,
    DeploymentMove,
    DeploymentNextMove,
    DeploymentStatusInput,
    DeploymentStatusOutput,
    DeploymentStore,
)
from server.identity.domain import deployment_shapes as shapes
from server.identity.store import deployment_moves as store
from server.observability.instance import build_commit
from server.settings import settings


async def handle_deployment_status(inp: DeploymentStatusInput) -> DeploymentStatusOutput:
    if settings.auth_actually_required():
        authz.require_platform_admin(
            "the deployment's status needs a token that wields platform_admin"
        )
    return await deployment_status(inp.moves_limit)


async def deployment_status(moves_limit: int) -> DeploymentStatusOutput:
    """What `deployment.status` answers, which `loom deployment status` prints too."""
    ch = _default_client()
    shape = shapes.shape_of(settings.storage, pg.authority())
    record = await pg_profile.ch_record_if_migrated(ch, warn=False) or {}
    return DeploymentStatusOutput(
        shape=shape,
        deployment_id=str(record.get("deployment_id") or ""),
        authority="postgres" if pg.enabled() else "clickhouse",
        authority_epoch=int(record.get("epoch") or 0),
        clickhouse=await _clickhouse(shape),
        postgres=await _postgres() if pg.enabled() else None,
        version=__version__,
        build_commit=build_commit(),
        moves=[DeploymentMove(**row) for row in await store.recent(moves_limit, ch=ch)],
        next_moves=[
            DeploymentNextMove(to_shape=m.to_shape, what=m.what, command=m.command)
            for m in _next_moves(shape)
        ],
        bring_in=[
            DeploymentBringIn(what=b.what, command=b.command) for b in shapes.bring_in(shape)
        ],
    )


def _next_moves(shape: str) -> list[shapes.NextMove]:
    """The moves open to this deployment; a Lite one's name the directory it serves."""
    lite = lite_flags(settings.chdb_path) if shape == shapes.LITE else ""
    return shapes.next_moves(shape, lite)


async def _clickhouse(shape: str) -> DeploymentStore:
    version = await store.clickhouse_version()
    if shape == shapes.LITE:
        return DeploymentStore(
            kind="chdb", address=settings.chdb_path, version=version, secure=False
        )
    address = f"{settings.ch_host}:{settings.ch_port}/{settings.ch_database}"
    return DeploymentStore(kind="clickhouse", address=address, version=version, secure=ch_secure())


async def _postgres() -> DeploymentStore:
    dsn = settings.pg_dsn
    return DeploymentStore(
        kind="postgres",
        address=shapes.postgres_address(dsn),
        version=await store.postgres_version(),
        secure=shapes.postgres_requires_tls(dsn),
    )
