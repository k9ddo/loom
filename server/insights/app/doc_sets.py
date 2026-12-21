"""The named document sets of one `insights.query`: their checks, their resolution under
the caller's reach, and the tables or parameters the analyst statement reads them from.

The checks run before anything is read: the number of sets, then whether the statement
reads every set it names and names every set it reads (`domain.doc_sets.referenced_sets`),
then each set's own fields (`doc_set_resolve.check`). The sets are then resolved at once
by the service user, each within its cap, its share of the request's bytes and the
resolve timeout (`doc_set_resolve.resolve`), and travel with the statement in the form
this replica's analyst user reads.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from clickhouse_connect.driver.external import ExternalData

from server.core.errors import DocSetRefusedError, LimitExceededError
from server.core.read_envelope import Coverage, Cut
from server.insights.api.models_analysis import DocSetReport, InsightsQueryInput
from server.insights.domain import doc_sets as domain
from server.insights.domain.doc_sets import DocSetForm
from server.knowledge.api.models_docset import DocSetSpec
from server.knowledge.api.models_query import MAX_LIST_BYTES, sent_bytes
from server.knowledge.app import doc_set_resolve
from server.knowledge.domain.docset import DocSetRow
from server.settings import settings

# What a parameter spends on a member beyond its texts: the two times, the tuple's
# brackets and the separators.
_PARAM_ROW_OVERHEAD = 48  # not a setting: the parameter's own syntax


@dataclass(frozen=True)
class Sets:
    """A request's resolved sets: what the answer reports and what the statement reads."""

    reports: list[DocSetReport]
    # The `WITH` entries of the parameter form; none for external tables.
    ctes: tuple[str, ...]
    params: dict[str, Any] | None
    external: ExternalData | None
    coverage: Coverage


def checked(input: InsightsQueryInput) -> dict[str, DocSetSpec]:
    """The sets `input` names, by name, once its statement and its sets match: at most
    `insights_doc_sets_max` of them, every `docs_<name>` the statement reads after FROM
    or JOIN named, then every set named read so. {} without sets, and then nothing is
    checked: a statement that reads an unknown `docs_x` gets ClickHouse's refusal."""
    specs = input.doc_sets or {}
    if len(specs) > (most := settings.insights_doc_sets_max):
        raise LimitExceededError(
            field="doc_sets", setting="insights_doc_sets_max", limit=most, sent=len(specs)
        )
    if not specs:
        return {}
    used = domain.referenced_sets(input.sql)
    for name in sorted(used - specs.keys()):
        raise DocSetRefusedError(
            f"the statement reads docs_{name}, but doc_sets names no set {name!r}: add it to "
            "doc_sets, or rename that table or take it out of the statement",
            reason="doc_set_unsupplied",
            name=name,
        )
    for name in sorted(specs.keys() - used):
        raise DocSetRefusedError(
            f"doc_sets names {name!r}, but the statement never reads docs_{name}: read it "
            f"(FROM docs_{name}) or drop the set",
            reason="doc_set_unreferenced",
            name=name,
        )
    return {name: specs[name] for name in sorted(specs)}


def statement_of(sql: str, specs: Mapping[str, DocSetSpec]) -> str:
    """The statement an answer reports: `sql` headed by each set's sent fields."""
    return domain.statement_of(
        sql, {name: spec.model_dump(exclude_defaults=True) for name, spec in specs.items()}
    )


def param_row_bytes(row: DocSetRow) -> int:
    """What a member adds to its set's parameter, in bytes, as every list parameter is
    measured (`sent_bytes`)."""
    texts = (row.source_uri, row.title, row.source_link, *row.tags)
    return sum(sent_bytes(t) for t in texts) + _PARAM_ROW_OVERHEAD


def external_row_bytes(row: DocSetRow) -> int:
    """What a member adds to its set's external table: its line."""
    return len(domain.external_line(row))


async def resolve(
    org: str, namespace: str, specs: Mapping[str, DocSetSpec], *, form: DocSetForm
) -> Sets:
    """Resolve `specs` (from `checked`) under the caller's reach in `form`: each set's own
    fields are checked first, so a refusal comes before any document is read."""
    chosen = {
        name: (spec, await doc_set_resolve.check(org, namespace, name, spec))
        for name, spec in specs.items()
    }
    share = domain.set_byte_share(len(specs))
    cap = int(settings.insights_doc_set_max_documents)
    if form == "parameter":
        cap, share, measure = (
            min(cap, domain.PARAM_MAX_DOCUMENTS),
            min(share, MAX_LIST_BYTES),
            param_row_bytes,
        )
    else:
        measure = external_row_bytes
    resolved = await doc_set_resolve.resolve(
        org,
        namespace,
        chosen,
        cap=cap,
        byte_cap=share,
        measure=measure,
        timeout_s=float(settings.insights_doc_set_resolve_timeout_s),
    )
    reports = [_report(name, out, form) for name, out in resolved.sets.items()]
    if form == "parameter":
        params = {
            domain.table(name): [domain.param_value(r) for r in out.rows.values()]
            for name, out in resolved.sets.items()
        }
        ctes = tuple(domain.param_cte(name) for name in resolved.sets)
        return Sets(reports, ctes, params, None, resolved.coverage())
    return Sets(reports, (), None, _external_tables(resolved.sets), resolved.coverage())


def _report(name: str, out: doc_set_resolve.Collected, form: DocSetForm) -> DocSetReport:
    cut = Cut(reason="deadline") if out.cut_off else Cut(reason="cap") if out.more else None
    return DocSetReport(
        name=name,
        documents=len(out.rows),
        from_mirrors=out.from_mirrors,
        form=form,
        truncated=cut is not None,
        cut=cut,
        resolve_ms=out.ms,
    )


def _external_tables(sets: Mapping[str, doc_set_resolve.Collected]) -> ExternalData:
    """One external table a set, `docs_<name>`, in JSONEachRow; `sets` holds at least one."""
    (first, data), *rest = [
        (domain.table(name), domain.external_data(out.rows.values())) for name, out in sets.items()
    ]
    structure = domain.DOC_SET_STRUCTURE
    tables = ExternalData(file_name=first, data=data, fmt="JSONEachRow", structure=structure)
    for name, data in rest:
        tables.add_file(file_name=name, data=data, fmt="JSONEachRow", structure=structure)
    return tables


__all__ = ["Sets", "checked", "external_row_bytes", "param_row_bytes", "resolve", "statement_of"]
