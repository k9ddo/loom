"""An answer's facts on its ledger row: counts, states and codes, never text.

The facts ride the answer's request work bag (`RequestWork.answer_facts`), which the
ledger flattens onto the row as `out_<key>` (`event_args.request_work_columns`): the op
transport's row and the chat route's row each write with that bag current, so both carry
them, whatever the request body held.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from server.core.read_envelope import Coverage
from server.core.request_work import RequestWork
from server.observability.event_args import RESULT_PREFIX, coverage_columns

log = logging.getLogger(__name__)


def facts(*, searched: Sequence[str], coverage: Coverage | None) -> dict[str, str]:
    """`searched_count`, how many distinct searches the answer ran, and, with a coverage
    block, `coverage_complete` and `coverage_legs` as a search's own row has them
    (`event_args.coverage_columns`): leg states and reasons, never a source's name."""
    out = {"searched_count": str(len(searched))}
    if coverage is not None:
        columns = coverage_columns({"coverage": coverage.model_dump(mode="json")})
        out |= {key.removeprefix(RESULT_PREFIX): value for key, value in columns.items()}
    return out


def record(work: RequestWork | None, *, searched: Sequence[str], coverage: Coverage | None) -> None:
    """Add the answer's `facts` to `work`, its request work bag; nothing without one."""
    if work is None:
        return
    try:
        work.answer_facts.update(facts(searched=searched, coverage=coverage))
    except Exception as e:  # noqa: BLE001 — a ledger fact must not fail an answer
        log.debug("assistant ledger facts not recorded: %s", type(e).__name__)


__all__ = ["facts", "record"]
