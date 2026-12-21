"""The relation registry the link writer tests read: the seed vocabulary, under a
namespace that limits `references` to items, adds `tracks` (strong, with a typed
`weight` attribute) and may retire relations by name."""

from __future__ import annotations

from server.identity.domain import relations
from server.identity.domain.relations import AttributeDef, RelationDef, RelationIndex


def world(*, retired: tuple[str, ...] = ()) -> RelationIndex:
    """The seed with the namespace's own entries, `retired` registered tombstoned."""
    rows = [
        RelationDef("references", inverse="referenced_by", from_types=("item",), to_types=("item",)),
        RelationDef(
            "tracks",
            inverse="tracked_by",
            authority_class="strong",
            attributes=(AttributeDef("weight", "number"),),
        ),
        *(RelationDef(name, status="tombstoned") for name in retired),
    ]
    return relations.index(rows)
