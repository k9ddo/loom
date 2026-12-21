"""Wire models of the `instance.*` operations: exports, uploads, imports and absorbs of
whole orgs that a platform admin runs on the server (docs/operations/consolidation.md)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field

from server.core.content_tag import CONTENT
from server.operations.base import CREDENTIAL

# The largest part of a bundle one call carries, before base64.
BUNDLE_PART_BYTES = 4 * 1024 * 1024

TransferKind = Literal["export", "upload", "import", "absorb"]
TransferStatus = Literal[
    "receiving", "queued", "running", "ready", "expired", "done", "failed", "deleted"
]


def _id() -> Any:
    return Field(min_length=1, max_length=64, description="The transfer's id.")


_SEQ = "The part's number: parts 0 to `parts` - 1 make the bundle's tar."


class AbsorbSource(BaseModel):
    clickhouse: str = Field(description="The source deployment's ClickHouse, with no password.")
    postgres: str = Field(
        description="The source's Postgres under the Postgres authority, with no password; "
        "empty under the ClickHouse authority."
    )
    live: bool = Field(
        description="A pass while the source serves, holding back its accounts, bots, grants and "
        "sign-in links; false: the last pass, with the source stopped."
    )


class Transfer(BaseModel):
    id: str = Field(description="The transfer's id.")
    kind: TransferKind = Field(
        description="`export`: the server writes a bundle of `orgs`; `upload`: a bundle "
        "sent in parts; `import`: a stored bundle (`bundle_id`) planned, and written with "
        "`apply`, here; `absorb`: another deployment's orgs copied here from its stores "
        "(`source`), planned, and copied with `apply`."
    )
    status: TransferStatus = Field(
        description="`receiving` (an upload taking parts), `queued`, `running`, `ready` (a "
        "bundle is stored: download or import it), `expired` (its retention ran out), "
        "`done` (an import ran), `failed`, `deleted`."
    )
    requested_by: str = Field(description="The platform admin who asked; an import writes as them.")
    orgs: list[str] = Field(
        description="The orgs the bundle carries; an import's are its bundle's."
    )
    namespaces: list[str] = Field(
        description="The namespaces an export selected; empty selects every one of `orgs`."
    )
    bundle_id: str = Field(description="An import's bundle: the export or upload that stored it.")
    map_yaml: str = Field(
        description="An import's map file (YAML): how source orgs, namespaces and subjects "
        "land; empty in a list."
    )
    apply: bool = Field(description="An import that writes once its plan is `expect_plan`.")
    expect_plan: str = Field(description="The plan digest an applying import was reviewed as.")
    parts: int = Field(description="The stored bundle's part count, once stored or received.")
    size: int = Field(description="The stored bundle's tar size in bytes, once `ready`.")
    sha256: str = Field(description="The SHA-256 (hex) of the stored bundle's tar, once `ready`.")
    result: dict[str, Any] = Field(
        description="An export's or upload's manifest summary, an import's plan lines, "
        "digest and, once written, receipt, or an absorb's report lines (`lines`), the rows "
        "it copied (`rows`), whether the orgs are served here now (`landed`) and what the "
        "source's queues still owe (`owed`); empty in a list."
    )
    error: str = Field(
        description="Why it failed, or the error its last run stopped with; empty while a "
        "run is under way and after a run that was cut off."
    )
    attempts: int = Field(description="How many runs it took; the third that stops fails it.")
    created_at: datetime = Field(description="When it was asked for (UTC).")
    updated_at: datetime = Field(description="When it last changed (UTC).")
    expires_at: datetime = Field(
        description="When a stored bundle's parts expire (UTC): the retention from when an "
        "export stored them, or from an upload's first part."
    )
    source: AbsorbSource | None = Field(
        default=None, description="An absorb's source deployment; null for other kinds."
    )


class InstanceExportInput(BaseModel):
    """Queue an export of whole orgs into a bundle the server stores (platform admin)."""

    orgs: list[str] = Field(min_length=1, max_length=100, description="The orgs to export.")
    namespaces: list[str] | None = Field(
        default=None,
        max_length=10000,
        description="Only these namespaces of `orgs` carry content; unset carries every one.",
    )


class InstanceImportInput(BaseModel):
    """Queue an import of a stored bundle: a plan, or the reviewed plan written (platform admin)."""

    bundle_id: str = Field(
        min_length=1, max_length=64, description="The export or upload whose bundle to import."
    )
    map_yaml: str = Field(
        default="",
        max_length=1_000_000,
        description="The map file (YAML) the plan follows; empty lands every name as it is.",
    )
    apply: bool = Field(
        default=False,
        description="Write the plan; false (the default) only plans, and the result names "
        "its digest.",
    )
    expect_plan: str = Field(
        default="",
        pattern=r"^([0-9a-f]{16})?$",
        description="The digest of the plan reviewed; an apply of another plan is refused.",
    )


class InstanceAbsorbInput(BaseModel):
    """Queue an absorb of another deployment's orgs, read from its stores (platform admin).

    A plan, a pass while the source serves (`live`), or the last pass with it stopped, which
    lands its accounts and fences it."""

    from_clickhouse: str = Field(
        min_length=1,
        max_length=2048,
        description="The source's ClickHouse, https://user@host:8443[/database] (http:// for "
        "no TLS); on the same release as this deployment.",
    )
    clickhouse_password: str = Field(
        default="",
        max_length=4096,
        description="Its password; kept sealed until the pass ends, never returned.",
        json_schema_extra=CREDENTIAL,
    )
    from_postgres: str = Field(
        default="",
        max_length=2048,
        description="The source's Postgres, postgres://user@host:5432/database, with sslmode "
        "and sslrootcert as query parameters where its TLS asks for them, when both "
        "deployments run the Postgres memory authority; empty under the ClickHouse one.",
    )
    postgres_password: str = Field(
        default="",
        max_length=4096,
        description="Its password; kept sealed until the pass ends, never returned.",
        json_schema_extra=CREDENTIAL,
    )
    orgs: list[str] = Field(
        default_factory=list,
        max_length=100,
        description="The source's orgs to bring, new here; empty brings every org it holds.",
    )
    source_secret: str = Field(
        default="",
        max_length=4096,
        description="The source's root secret (its LOOM_JWT_SECRET): the credentials it "
        "sealed are sealed again here; without it they stay behind. Kept sealed until the "
        "pass ends, never returned.",
        json_schema_extra=CREDENTIAL,
    )
    live: bool = Field(
        default=False,
        description="Copy while the source serves, holding back its accounts, bots, grants and "
        "sign-in links; run it as often as wanted, then once with false and the source stopped.",
    )
    apply: bool = Field(
        default=False,
        description="Copy; false (the default) only plans, reporting what the orgs hold and "
        "what the source still owes.",
    )


class TransferGetInput(BaseModel):
    """One instance transfer, with its map and result (platform admin)."""

    transfer_id: str = _id()


class TransferListInput(BaseModel):
    """The newest instance transfers first, without maps or results (platform admin)."""

    limit: int = Field(default=50, ge=1, le=200, description="At most this many; 1 to 200.")


class TransferListOutput(BaseModel):
    transfers: list[Transfer] = Field(description="Newest first, without maps or results.")


class TransferDeleteInput(BaseModel):
    """Drop an instance transfer's stored bundle, map and result (platform admin)."""

    transfer_id: str = _id()


class BundlePutPartInput(BaseModel):
    """Store one part of an uploaded bundle's tar; the last queues its check (platform admin)."""

    transfer_id: str = Field(
        default="",
        max_length=64,
        description="The upload to add the part to; empty with `seq` 0 starts a new upload.",
    )
    seq: int = Field(
        ge=0,
        le=1_000_000,
        description="The part's number: parts 0 to `parts` - 1 make the bundle's tar, sent in "
        "order; resend one freely.",
    )
    data_b64: str = Field(
        min_length=1,
        max_length=(BUNDLE_PART_BYTES // 3 + 1) * 4,
        description="The part's bytes, base64; 1 byte to 4 MiB before encoding.",
    )
    last: bool = Field(
        default=False, description="The last part: the server then checks and stores the bundle."
    )
    sha256: str = Field(
        default="",
        pattern=r"^([0-9a-f]{64})?$",
        description="With `last`, optional: the SHA-256 (hex) of the whole tar, checked.",
    )


class BundleGetPartInput(BaseModel):
    """One part of a stored bundle's tar, base64 (platform admin)."""

    transfer_id: str = _id()
    seq: int = Field(ge=0, le=1_000_000, description=_SEQ)


class BundlePart(BaseModel):
    transfer_id: str = Field(description="The transfer's id.")
    seq: int = Field(description=_SEQ)
    parts: int = Field(description="The bundle's part count.")
    data_b64: Annotated[str, CONTENT] = Field(description="The part's bytes, base64.")
