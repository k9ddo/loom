"""Wire models of `namespace.confirm_ontology`: an admin records that a possibly stale
vocabulary entry still matches its code, at the commits they read."""

from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, Field

from server.identity.api.models_namespace_catalog import _OntologyKind, _OntologyRef
from server.identity.domain.vocabulary import CODE_REFS_MAX
from server.operations.arguments import PerItemInput

# what the confirmation's note holds at most
CONFIRM_NOTE_MAX = 300


class NamespaceConfirmOntologyInput(PerItemInput):
    """Record that a possibly stale vocabulary entry still matches its code: its changed
    refs are re-baselined at the commits you read, and the entry stops being flagged.
    Refused when a ref changed at a commit you did not read, or a ref is Missing."""

    org: str
    namespace: str
    # The entry's kind and name.
    kind: _OntologyKind
    name: str = Field(min_length=1, max_length=200)
    # Every commit you read a change at (7 to 40 hex each), as `namespace.list_ontology`
    # shows them in the stale refs' `commit`: one per stale ref at most, in any order.
    seen_commits: list[Annotated[str, Field(pattern=r"^[0-9a-f]{7,40}$")]] = Field(
        min_length=1, max_length=CODE_REFS_MAX
    )
    # Why it still holds; optional, at most 300 characters, shown with the entry.
    note: str = Field(default="", max_length=CONFIRM_NOTE_MAX)


class NamespaceConfirmOntologyOutput(BaseModel):
    # False when nothing was flagged: no write was made.
    confirmed: bool
    kind: str
    name: str
    # The change commits the confirmation covers (full shas); empty when nothing was
    # flagged.
    commits: list[str] = Field(default_factory=list)
    # Refs re-baselined.
    cleared: int = 0
    # The entry's refs as list_ontology now serves them.
    refs: list[_OntologyRef] = Field(default_factory=list)
