"""The originals an absorb brings that the source keeps as objects in its document bucket
(`document_object_store: s3`): each is copied inside the store into this deployment's
bucket, under this deployment's prefix, before the row naming it lands, and the row's
`location` names the copy. This deployment then reads and erases its own objects alone,
and the source deleting its copy of an org deletes none of them.

Below a deployment's prefix an original's key is `<org>/<namespace>/<sha256>/<write id>`
(`server.core.object_store.new_location`), so the copy keeps those four segments under
this deployment's root: a later pass maps an original to the same key, and copies it
again in place."""

from __future__ import annotations

import time
from collections.abc import Iterable
from dataclasses import dataclass, field

# The key segments below a deployment's prefix.
TAIL = 4
# The tables whose `location` names an original's object, in ClickHouse and, under the
# Postgres authority, in Postgres.
CH_TABLES = ("document_blobs", "blob_uploads")
PG_TABLES = ("document_catalog", "document_uploaders")
# `Relocation.target` over the column `location` in ClickHouse, for the root bound as
# `{root:String}`; `t` is the source table's alias, which keeps the alias the select gives
# the result from naming the column it reads.
CH_TARGET = (
    "if(t.location = '', '', concat({root:String}, '/', "
    "arrayStringConcat(arraySlice(splitByChar('/', t.location), -4), '/')))"
)
# A location's root (`s3://<bucket>/<prefix>`) in ClickHouse.
CH_ROOT = (
    "arrayStringConcat(arraySlice(splitByChar('/', location), 1, "
    "length(splitByChar('/', location)) - 4), '/')"
)
# A location's root in Postgres.
PG_ROOT = (
    "array_to_string((string_to_array(location, '/'))"
    "[1:array_length(string_to_array(location, '/'), 1) - 4], '/')"
)


def pg_target(root_param: str) -> str:
    """`Relocation.target` over the column `location` in Postgres, the root bound as
    `root_param` (`$2`)."""
    return (
        f"CASE WHEN location = '' THEN '' ELSE {root_param} || '/' || array_to_string("
        "(string_to_array(location, '/'))[array_length(string_to_array(location, '/'), 1) - 3:], "
        "'/') END"
    )


def root_of(uri: str) -> str:
    """The `s3://<bucket>/<prefix>` an original's location sits under."""
    return uri.rsplit("/", TAIL)[0]


@dataclass
class Relocation:
    """This deployment's root for originals; the source objects copied there this run, and
    when each was copied until the rows naming it land."""

    root: str
    copied: set[str] = field(default_factory=set)
    unlanded: dict[str, float] = field(default_factory=dict)

    def target(self, uri: str) -> str:
        return f"{self.root}/{'/'.join(uri.split('/')[-TAIL:])}"

    def copy(self, uri: str) -> None:
        """Copy the original at `uri` to its place here, once a run."""
        if uri in self.copied:
            return
        self._copy(uri)
        self.copied.add(uri)

    def landed(self) -> int:
        """Once the rows naming the copies landed: copy again each one copied long enough
        ago that this deployment's blob GC, which deletes an original no row names once
        it is document_blob_min_age_seconds old, may have taken it before they did. How
        many it copied again."""
        from server.settings import settings

        stale = time.monotonic() - settings.document_blob_min_age_seconds / 2
        again = [uri for uri, at in self.unlanded.items() if at < stale]
        for uri in again:
            self._copy(uri)
        self.unlanded.clear()
        return len(again)

    def _copy(self, uri: str) -> None:
        from server.core import object_store as objects

        objects.copy_between(objects.Location.parse(uri), objects.Location.parse(self.target(uri)))
        self.unlanded[uri] = time.monotonic()


def here() -> Relocation | None:
    """This deployment's place for originals; None without a document bucket."""
    from server.settings import settings

    if not settings.document_s3_bucket:
        return None
    return Relocation(f"s3://{settings.document_s3_bucket}/{settings.document_s3_prefix}")


def refusal(count: int, roots: Iterable[str], reloc: Relocation | None) -> str | None:
    """Why the originals the source keeps as objects cannot be copied here, or None."""
    if not count:
        return None
    held = sorted(set(roots))
    if reloc is None:
        return (
            f"{count:,} originals of these orgs are objects in the source's document bucket "
            f"({', '.join(held)}), and this deployment has none to copy them into: set "
            "document_s3_bucket here, or merge with `loom instance merge`, which carries each "
            "original's bytes"
        )
    if shared := [r for r in held if _overlap(r, reloc.root)]:
        return (
            f"the source keeps these orgs' originals under {', '.join(shared)}, which shares "
            f"keys with this deployment's own {reloc.root}: an erasure deletes an org's "
            "originals by prefix, so each deployment needs a document_s3_prefix that neither "
            "holds nor sits under the other's; merge with `loom instance merge` instead"
        )
    return None


def _overlap(a: str, b: str) -> bool:
    """Whether a key below one root can sit below the other: the same root, or one under
    the other (a deployment's keys are `<prefix>/<org>/...`, so `s3://b/loom` holds every
    key of `s3://b/loom/team`)."""
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")
