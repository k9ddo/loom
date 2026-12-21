"""The tracker half of a parked page's serve-time check: each parked record read again by
its number, in the tracker namespace of the org it was read in, while the caller still
reads that namespace.

A record is listed as a general tracker search lists one (`handlers.search_record`).
A record of a duplicate check also keeps the check's reading of it, parked with its ref,
each linked fix's title read again with the records and cut as the check cuts it, and the
records of a page are served under the check's verdict, or `related` when none of them is
a duplicate (`served_verdict`). A ref whose namespace the caller no longer reads, or whose
record is not found, fails. A tracker that cannot answer fails the page's tracker leg, as
it fails a search's.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

from server.tracker.api.models import ITEM_NUMBERS_MAX, TrackerItemInput
from server.tracker.app.dupcheck_fanout import readable_of
from server.tracker.app.dupcheck_links import PR_TITLE_CHARS
from server.tracker.app.handlers import search_record, tracker_records

# A parked ref of a tracker record, with its index in the parked list.
Ref = tuple[int, Mapping[str, Any]]


async def serve_parked_records(refs: Sequence[Ref]) -> tuple[list[tuple[int, Any]], int]:
    """The records of the parked refs `refs` the caller reads now, each with its ref's
    index, in the order of `refs`, as the first answer listed them; and how many refs
    failed. Each tracker is gated once, and read `ITEM_NUMBERS_MAX` numbers at a time,
    the linked fixes of a duplicate check's records with them. A tracker that cannot
    answer raises (`tracker_records`)."""
    names: dict[str, set[str]] = {}
    for _, ref in refs:
        org, namespace = _place(ref)
        names.setdefault(org, set()).add(namespace)
    readable = {(org, ns) for org, held in names.items() for ns in await readable_of(org, held)}
    wanted: dict[tuple[str, str], dict[int, None]] = {}
    for _, ref in refs:
        number = str(ref.get("item") or "")
        if _place(ref) in readable and number.isdigit():
            numbers = wanted.setdefault(_place(ref), {})
            numbers[int(number)] = None
            numbers.update(dict.fromkeys(int(link["number"]) for link in _links(ref)))
    reads = [
        (place, list(numbers)[start : start + ITEM_NUMBERS_MAX])
        for place, numbers in wanted.items()
        for start in range(0, len(numbers), ITEM_NUMBERS_MAX)
    ]
    outputs = await asyncio.gather(
        *(
            tracker_records(TrackerItemInput(org=org, namespace=ns, numbers=nums))
            for (org, ns), nums in reads
        )
    )
    found = {
        (*place, str(item["number"]), str(item["kind"])): item
        for (place, _), items in zip(reads, outputs, strict=True)
        for item in items
    }
    served: list[tuple[int, Any]] = []
    for i, ref in refs:
        place = _place(ref)
        item = found.get((*place, str(ref.get("item") or ""), str(ref.get("kind") or "")))
        if item is None:
            continue
        record = {**search_record(str(ref["ns"]), item), **(ref.get("reading") or {})}
        if links := _links(ref):
            record["links"] = [
                _titled(link, found.get((*place, str(link["number"]), "pr"))) for link in links
            ]
        served.append((i, record))
    return served, len(refs) - len(served)


def served_verdict(verdict: str, records: Sequence[Mapping[str, Any]]) -> str:
    """The verdict a page serves a duplicate check's `records` under: the check's, but
    `related` for a `duplicate_of` check none of whose records on the page is a duplicate.
    The check serves its duplicates first, so a cut mostly leaves out related records."""
    if verdict == "duplicate_of" and all(r.get("relation") != "duplicate" for r in records):
        return "related"
    return verdict


def _links(ref: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The linked fixes of a parked record's reading that name a number."""
    links = (ref.get("reading") or {}).get("links") or []
    return [link for link in links if str(link.get("number") or "").isdigit()]


def _titled(link: dict[str, Any], pr: Mapping[str, Any] | None) -> dict[str, Any]:
    """A parked linked fix with its pull request's title as read now, cut as the check
    cuts it; as parked when the pull request is not read."""
    return link if pr is None else {**link, "title": str(pr["title"])[:PR_TITLE_CHARS]}


def _place(ref: Mapping[str, Any]) -> tuple[str, str]:
    """The org and tracker namespace a parked record was read in."""
    return str(ref.get("org") or ""), str(ref.get("ns") or "")


__all__ = ["serve_parked_records", "served_verdict"]
