"""The objects an absorb brings that the source keeps in its document bucket
(`document_object_store: s3`), originals and, under the Postgres authority, context
offloads: each is copied inside the store into this deployment's bucket, under this
deployment's prefix, before the row naming it lands, and the row's `location` names the
copy. This deployment then reads and erases its own objects alone, and the source deleting
its copy of an org deletes none of them.

Below a deployment's prefix an original's key is `<org>/<namespace>/<sha256>/<write id>`
(`server.core.object_store.new_location`), and an offload's, below the offloads' root
beside it, `<org>/<namespace>/<user_id>/<write id>` (`object_store.offload_location`). So
the copy keeps those four segments under this deployment's root of the same kind: a later
pass maps an object to the same key, and copies it again in place. An offload whose bytes
are a ClickHouse row (`ch:<key>`) keeps its location: the ClickHouse passes copy that
row."""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field

# The key segments below a deployment's prefix.
TAIL = 4
# What an offloads' root adds to a deployment's (`object_store.offload_root`).
OFFLOADS = "-offloads"
# The tables whose `location` names an object, in ClickHouse and, under the Postgres
# authority, in Postgres, each with what its objects' root adds to the deployment's
# (`s3://<bucket>/<prefix>`): originals sit at it, offloads beside it.
CH_TABLES = ("document_blobs", "blob_uploads")
PG_TABLES: Mapping[str, str] = {
    "document_catalog": "",
    "document_uploaders": "",
    "context_offloads": OFFLOADS,
}
# A Postgres row's location that names an object.
OBJECT = "location LIKE 's3://%'"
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
    """`Relocation.target` over the column `location` in Postgres, the root of the table's
    kind bound as `root_param` (`$2`); a location that names no object stays."""
    return (
        f"CASE WHEN {OBJECT} THEN {root_param} || '/' || array_to_string("
        "(string_to_array(location, '/'))[array_length(string_to_array(location, '/'), 1) - 3:], "
        "'/') ELSE location END"
    )


def root_of(uri: str) -> str:
    """The `s3://<bucket>/<prefix>` an original's location sits under."""
    return uri.rsplit("/", TAIL)[0]


@dataclass
class Relocation:
    """This deployment's root for originals; the source objects copied this run, and when
    each was copied, with what its root adds (`PG_TABLES`), until the rows naming it land."""

    root: str
    copied: set[str] = field(default_factory=set)
    unlanded: dict[str, tuple[str, float]] = field(default_factory=dict)

    def target(self, uri: str, kind: str = "") -> str:
        return f"{self.root}{kind}/{'/'.join(uri.split('/')[-TAIL:])}"

    def copy(self, uri: str, kind: str = "") -> None:
        """Copy the object at `uri` to its place here, once a run."""
        if uri in self.copied:
            return
        self._copy(uri, kind)
        self.copied.add(uri)

    def landed(self) -> int:
        """Once the rows naming the copies landed: copy again each one copied long enough
        ago that this deployment's blob GC, which deletes an original no row names once
        it is document_blob_min_age_seconds old, may have taken it before they did (the
        offloads' GC waits a day). How many it copied again."""
        from server.settings import settings

        stale = time.monotonic() - settings.document_blob_min_age_seconds / 2
        again = [(uri, kind) for uri, (kind, at) in self.unlanded.items() if at < stale]
        for uri, kind in again:
            self._copy(uri, kind)
        self.unlanded.clear()
        return len(again)

    def _copy(self, uri: str, kind: str) -> None:
        from server.core import object_store as objects

        objects.copy_between(
            objects.Location.parse(uri), objects.Location.parse(self.target(uri, kind))
        )
        self.unlanded[uri] = (kind, time.monotonic())


def here() -> Relocation | None:
    """This deployment's place for originals; None without a document bucket."""
    from server.core import object_store as objects
    from server.settings import settings

    if not settings.document_s3_bucket:
        return None
    # The originals' root, less the '/' it ends in: the settings refuse a prefix with one.
    return Relocation(f"s3://{settings.document_s3_bucket}/{objects.root_prefix()[:-1]}")


def refusal(count: int, roots: Iterable[str], reloc: Relocation | None) -> str | None:
    """Why the objects the source keeps in its bucket cannot be copied here, or None."""
    if not count:
        return None
    held = sorted(set(roots))
    if reloc is None:
        return (
            f"{count:,} rows of these orgs name objects in the source's document bucket "
            f"({', '.join(held)}), originals or context offloads, and this deployment has "
            "none to copy them into: set document_s3_bucket here, or merge with "
            "`loom instance merge`, which carries their bytes"
        )
    ours = _beside(reloc.root)
    if shared := [r for r in held if any(_overlap(a, b) for a in _beside(r) for b in ours)]:
        return (
            f"the source keeps these orgs' objects under {', '.join(shared)}, which shares "
            f"keys with this deployment's own {reloc.root} or its offloads beside it: an "
            "erasure deletes an org's objects by prefix, so each deployment needs a "
            "document_s3_prefix whose roots neither hold nor sit under the other's; merge "
            "with `loom instance merge` instead"
        )
    return None


def _beside(root: str) -> tuple[str, str]:
    """A deployment's two roots from its originals' root: that one and its offloads' beside
    it, each of which an erasure deletes an org's objects under."""
    return root, root + OFFLOADS


def _overlap(a: str, b: str) -> bool:
    """Whether a key below one root can sit below the other: the same root, or one under
    the other (a deployment's keys are `<prefix>/<org>/...`, so `s3://b/loom` holds every
    key of `s3://b/loom/team`)."""
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")
