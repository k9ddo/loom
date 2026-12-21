"""Wire models of `insights.sql_access`: the SQL users of the SQL surface whose
grant covers one namespace (docs/reference/sql-surface.md#access)."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from server.operations.reply_shape import ReplyResume


class InsightsSqlAccessInput(ReplyResume):
    org: str
    namespace: str


class SqlAccessGrant(BaseModel):
    # The SQL user's name; null for a caller who does not administer the namespace.
    user: str | None = None
    # The views the user holds, by the short names `loom sql-access grant --views`
    # takes, in the surface's order; null when ClickHouse would not show its grants.
    views: list[str] | None = None
    # How the grant covers this namespace: a row that names it, a row for every
    # namespace of the org, or a row for the whole deployment. The widest the user holds.
    scope: Literal["namespace", "organization", "deployment"]
    # When that row was last written.
    updated_at: datetime


class InsightsSqlAccessOutput(BaseModel):
    # One entry for each SQL user whose grant covers the namespace, by user name. No
    # entry names another namespace the user reads.
    grants: list[SqlAccessGrant] = Field(default_factory=list)
    # How many SQL users `grants` lists.
    total: int = 0
    # More SQL users are granted than the 500 listed.
    truncated: bool = False
    # ClickHouse refused the read of the users' grants: every entry's `views` is null.
    views_unread: bool = False
    # The namespace is restricted: the SQL views leave it out, so `grants` is empty.
    restricted: bool = False
    # Only the server's repository configuration restricts the namespace; the SQL
    # views still serve it, and `grants` lists who reads it.
    restricted_in_configuration_only: bool = False
    # The answer in one or two sentences, the same on every surface.
    statement: str
