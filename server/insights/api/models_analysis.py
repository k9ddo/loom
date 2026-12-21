"""Wire models of `insights.query` and `insights.catalog`: read-only SQL over
the analysis allowlist, held to the token's org and namespace by ClickHouse."""

from __future__ import annotations

import re
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

from server.core.read_envelope import Coverage, Cut
from server.knowledge.api.models_docset import DocSetSpec
from server.operations.reply_shape import ReplyChars

# A document set's name: its statement reads it as the table `docs_<name>`. Checked by a
# validator, not a key type, so each SDK types the sets' values.
DOC_SET_NAME = re.compile(r"[a-z][a-z0-9_]{0,30}")
# The most sets one request may name: the maximum of `insights_doc_sets_max`, which bounds
# each call at run time.
DOC_SETS_WIRE_MAX = 32  # not a setting: the wire bound of the setting


class InsightsQueryInput(ReplyChars):
    org: str
    namespace: str
    sql: str = Field(
        ...,
        min_length=1,
        max_length=20_000,
        description=(
            "One SELECT or WITH statement over the tables insights.catalog lists; it reads "
            "only this namespace's rows. A trailing FORMAT is a syntax error, and SETTINGS "
            "cannot raise a cap or change the scope."
        ),
    )
    limit: int = Field(
        default=100,
        ge=1,
        le=10_000,
        description=(
            "Rows to return at most (default 100); the deployment's cap "
            "(LOOM_CH_ANALYSIS_MAX_RESULT_ROWS) wins when lower."
        ),
    )
    doc_sets: dict[str, DocSetSpec] | None = Field(
        default=None,
        max_length=DOC_SETS_WIRE_MAX,
        fail_fast=True,
        description=(
            "Named document sets the statement reads as tables `docs_<name>` (source_uri, "
            "title, tags, source_link, dated_at, created_at; no text), each the documents "
            "the caller may read that its fields keep, newest first, up to a cap. Every set "
            "must be read after FROM or JOIN, and every `docs_<name>` read so must be named "
            "here. At most `insights_doc_sets_max` sets (8 by default). A name is a "
            "lower-case letter, then up to 30 lower-case letters, digits or underscores."
        ),
    )

    @field_validator("doc_sets")
    @classmethod
    def _set_names(cls, sets: dict[str, DocSetSpec] | None) -> dict[str, DocSetSpec] | None:
        if any(not DOC_SET_NAME.fullmatch(name) for name in sets or ()):
            raise ValueError(
                "a doc_sets name is a lower-case letter, then up to 30 lower-case letters, "
                "digits or underscores"
            )
        return sets


class AnalysisColumn(BaseModel):
    name: str
    type: str


class DocSetReport(BaseModel):
    """What one named set held when the statement read it."""

    name: str
    # The rows of `docs_<name>`.
    documents: int = 0
    # Of them, the documents only a mirror holds: this namespace's `documents` table does
    # not list them.
    from_mirrors: int = 0
    # How the set reached the statement: an external table, or a parameter where the
    # analyst user reads none.
    form: Literal["external", "parameter"] = "external"
    # More documents matched than the set holds.
    truncated: bool = False
    # Why it holds fewer: `cap` (its document or byte cap) or `deadline` (it was still
    # resolving when the resolve timeout passed).
    cut: Cut | None = None
    # How long the set took to resolve, in milliseconds.
    resolve_ms: int = 0


class InsightsQueryOutput(BaseModel):
    # The statement's result columns, each with its ClickHouse type.
    columns: list[AnalysisColumn] = Field(default_factory=list)
    # One list per row, in `columns` order, read from ClickHouse's copy, which can trail
    # a commit under the Postgres memory authority; dates, UUIDs and decimals as strings.
    rows: list[list[Any]] = Field(default_factory=list)
    # How many rows `rows` holds, at most `limit`.
    row_count: int = 0
    # More rows matched than `limit`; narrow the statement or aggregate.
    truncated: bool = False
    # The digest of `statement` (`sha256:<hex>/<length>`), which a citation of the
    # statement is checked against; with no document set, the one the request ledger
    # records for `sql`.
    sql_digest: str = ""
    # The document sets the statement read, in name order; empty without `doc_sets`.
    doc_sets: list[DocSetReport] = Field(default_factory=list)
    # The statement that ran: the SQL headed by one comment line per document set naming
    # what it selects; '' without `doc_sets`.
    statement: str = ""
    # What the document sets' reads covered; null without `doc_sets`.
    coverage: Coverage | None = None


class InsightsCatalogInput(ReplyChars):
    org: str
    namespace: str


class CatalogColumn(BaseModel):
    name: str
    type: str
    comment: str


class CatalogTable(BaseModel):
    name: str
    comment: str
    # How to read it correctly: one live row per key or one row per event, a sum to take.
    notes: str
    columns: list[CatalogColumn]


class InsightsCatalogOutput(BaseModel):
    # The tables insights.query reads, with their columns and how to read them;
    # `documents` lists a document's `tags`, `source_link` and `dated_at` to count by,
    # and no column of its text.
    tables: list[CatalogTable]
    # The most rows one statement returns; past it the answer is truncated.
    max_result_rows: int
    # The longest one statement runs before ClickHouse stops it (this replica's cap;
    # during a roll the stored caps profile may differ).
    max_execution_s: float
    # The most rows one statement may read; add a time or key filter past it.
    max_rows_to_read: int
