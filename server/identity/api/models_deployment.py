"""Wire models of `deployment.status`: a platform admin's view of the deployment's shape,
stores, memory authority and moves (docs/operations/deployment-moves.md)."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

ShapeName = Literal["lite", "clickhouse", "clickhouse+postgres"]


class DeploymentStatusInput(BaseModel):
    """This deployment's shape, stores, memory authority and moves (platform admin)."""

    moves_limit: int = Field(
        default=20, ge=1, le=200, description="The latest moves listed, at most; 1 to 200."
    )


class DeploymentStore(BaseModel):
    kind: Literal["chdb", "clickhouse", "postgres"] = Field(
        description="chdb for Loom Lite's embedded engine."
    )
    address: str = Field(
        description="host:port/database with no user or password; Loom Lite's data "
        "directory; empty for a Postgres DSN that is not a URL."
    )
    version: str = Field(description="The server's version.")
    secure: bool = Field(
        description="Whether the connection requires TLS: for Postgres, a DSN whose sslmode "
        "is require, verify-ca or verify-full; false for chdb."
    )


class DeploymentMove(BaseModel):
    move_id: str
    role: Literal["source", "target"] = Field(
        description="Whether these stores were the move's source or its target."
    )
    source: str = Field(description="The stores moved from, with no password.")
    target: str = Field(description="The stores moved to, with no password.")
    from_shape: ShapeName
    to_shape: ShapeName
    state: Literal["copying", "copied", "moved", "released"] = Field(
        description="copying and copied: a run that has not completed (rerun it to resume); "
        "moved: done, and a source refuses to serve; released: a source let serve again."
    )
    started_at: datetime
    updated_at: datetime
    actor: str = Field(
        description="Who ran it: `process:cli:<user>` for the CLI, the platform admin's "
        "subject for an absorb asked for through `instance.absorb`."
    )


class DeploymentNextMove(BaseModel):
    to_shape: ShapeName
    what: str = Field(description="Where the move takes the deployment.")
    command: str = Field(
        description="The command, a dry run until --apply is added; run it with every "
        "process of the deployment stopped."
    )


class DeploymentBringIn(BaseModel):
    what: str = Field(description="What comes in, and what stays behind.")
    command: str = Field(
        description="The command, run here with this deployment's settings: a dry run until "
        "--apply is added."
    )


class DeploymentStatusOutput(BaseModel):
    shape: ShapeName = Field(
        description="lite (Loom Lite), clickhouse, or clickhouse+postgres (the Postgres "
        "memory authority beside ClickHouse)."
    )
    deployment_id: str = Field(
        description="The id the stores record at the first boot; empty until then."
    )
    authority: Literal["clickhouse", "postgres"] = Field(
        description="Where live memory is kept: the memory authority."
    )
    authority_epoch: int = Field(
        description="Raised by each switch and move of the authority; 0 before one is recorded."
    )
    clickhouse: DeploymentStore
    postgres: DeploymentStore | None = Field(description="Null without the Postgres authority.")
    version: str = Field(description="This server's release.")
    build_commit: str = Field(description="This server's build commit.")
    moves: list[DeploymentMove] = Field(
        description="The moves these stores took part in, the latest first."
    )
    next_moves: list[DeploymentNextMove] = Field(
        description="The moves open to this deployment: up the ladder or sideways, never down."
    )
    bring_in: list[DeploymentBringIn] = Field(
        description="The ways to bring another installation's orgs into this deployment."
    )
