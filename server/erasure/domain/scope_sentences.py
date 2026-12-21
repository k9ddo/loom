"""The fixed words a person erasure's receipt carries: what each kind of view's erasure
covers, and what it leaves inside a unit another author is credited with. Every receipt of
a view carries the same bytes, whatever the person holds and whether the person is a Loom
user, so the words tell nobody what the person holds. Pure: no I/O.
"""

from __future__ import annotations

from typing import Final, Literal

# The requester's view, which decides what the erasure covers.
View = Literal["namespace_admin", "org_admin", "platform_admin"]

# The receipts and ledger rows no person erasure erases, which every view's words end with.
SCOPE_TAIL: Final = (
    " Read receipts and ledger rows naming a Loom user id, in every namespace, are erased by"
    " a user erasure, not by this erasure; where none runs, and for those naming anyone else"
    " in namespaces the preview did not search, the receipts leave when the receipt"
    " retention expires and the ledger rows with the ledger's retention, never while it is"
    " 0, as it is by default."
)

SCOPE_SENTENCES: Final[dict[View, str]] = {
    "namespace_admin": (
        "This erasure covers the namespaces its preview searched among those this admin"
        " administers; the person's items and the copies of their words in any other"
        " namespace are erased only by a preview and confirmation of an admin of that"
        " namespace or of an org-wide admin." + SCOPE_TAIL
    ),
    "org_admin": (
        "This erasure covers the namespaces its preview searched in this org-wide admin's"
        " view, which leaves out the restricted namespaces without this admin's direct admin"
        " grant and literal claim and the collections without an admin grant in their tree;"
        " the person's items there are erased only by an admin who holds them." + SCOPE_TAIL
    ),
    "platform_admin": (
        "This erasure covers the namespaces its preview searched in this platform admin's"
        " view, which leaves out the restricted namespaces other than repositories without"
        " this admin's direct admin grant and literal claim; the person's items there are"
        " erased only by an admin who holds them." + SCOPE_TAIL
    ),
}

# A unit is what the source credits to one author: a message, a comment, a wiki block. The
# code host and the tracker keep no editor of a comment, so another author's comment the
# person edited is not found.
UNATTRIBUTED_CLAUSE: Final = (
    "The person's words inside a message, comment or block that the source attributes to"
    " another author are not erased; for code-host and tracker items, edits by others not"
    " checked."
)

__all__ = ["SCOPE_SENTENCES", "SCOPE_TAIL", "UNATTRIBUTED_CLAUSE", "View"]
