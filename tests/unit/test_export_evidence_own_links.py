"""memory.export_evidence `own`: with `kind: edges` the handler reads the links the calling
token's subject holds a live row of (the rows of no author for a call with no token, never
every author's) and its answer says `own`; a call without the field reads every author's
and its answer does not; any other kind refuses the field."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from server.auth.context import current_auth_var
from server.auth.jwt import AuthInfo
from server.memory.api.models_evidence_transfer import MemoryExportEvidenceInput
from server.memory.app import evidence_transfer
from server.memory.store import operator_edges

_ROW = {"from_key": "a", "to_key": "b", "relation": "supports", "explanation": "ana wrote it"}


@pytest.mark.parametrize("kind", ["chunks", "digests"])
def test_own_is_refused_with_a_kind_that_lists_no_link(kind: str) -> None:
    with pytest.raises(ValidationError, match="own lists the caller's typed links"):
        MemoryExportEvidenceInput(org="o", namespace="team", kind=kind, own=True)
    assert MemoryExportEvidenceInput(org="o", namespace="team", kind=kind).own is False


async def test_own_reads_the_calling_subjects_rows_and_the_answer_says_so(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    read: list[str | None] = []

    async def list_live(_org: str, _namespace: str, **asked: Any) -> list[dict[str, Any]]:
        read.append(asked["author"])
        return [_ROW]

    monkeypatch.setattr(operator_edges, "list_live", list_live)
    claims = {"org": "o", "namespaces": ("team",), "roles": (), "is_service_account": True}
    said = []
    for subject, own in (("ana", True), ("", True), ("ana", False)):
        was = current_auth_var.set(AuthInfo(subject=subject, **claims) if subject else None)
        try:
            page = await evidence_transfer._export_edges(
                MemoryExportEvidenceInput(org="o", namespace="team", kind="edges", own=own)
            )
        finally:
            current_auth_var.reset(was)
        assert [(e.from_key, e.to_key, e.explanation) for e in page.edges] == [
            ("a", "b", "ana wrote it")
        ]
        said.append(page.own)
    # The token's subject, the author of a write with no token, and no author filter.
    assert read == ["ana", "", None] and said == [True, True, False]
