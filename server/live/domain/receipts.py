"""The receipt digest of a live result: what a call ran (its operation address and the
digest of its bound parameters), the columns it answered, and every row it read, in
order, whatever the format and however much of it a reply carried.

The rows are folded in as they are read (`jsonrows.TableBuilder`), so a reply's digest
needs no pass over them. Anyone holding the rows (a reply with every page of its handle,
an answer's chart) recomputes it with `result_digest`, and altered data does not match.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Sequence

from server.live.domain.jsonrows import rows_sha256
from server.live.domain.model import JsonValue


def result_digest_of(
    op_address: str, params_digest: str, columns: Sequence[tuple[str, str]], rows_sha: str
) -> str:
    """The receipt digest, from the sha256 of the rows (`jsonrows.rows_sha256`): the
    sha256 hex of the JSON of the address, the parameters' digest, the (name, type)
    columns in order and the rows' sha256."""
    canonical = json.dumps([op_address, params_digest, [list(c) for c in columns], rows_sha])
    return hashlib.sha256(canonical.encode()).hexdigest()


def result_digest(
    op_address: str,
    params_digest: str,
    columns: Sequence[tuple[str, str]],
    rows: Iterable[Sequence[JsonValue]],
) -> str:
    """The receipt digest recomputed from the rows themselves, each in column order."""
    return result_digest_of(op_address, params_digest, columns, rows_sha256(rows))
