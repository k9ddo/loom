"""The class of a background pass's failure: the item's own (`item`), or a dependency's
that did not answer (`dependency`: the embedder, an extractor, a store or the upstream).

An ingest job records its class as `failure_class`; a sync item's class is read from
the reason its `file_waits` entry keeps (`[revision, passes, reason]`), so the entry's
shape is the same for every build. A dependency failure holds the pass only once the
dependency is confirmed down (`server.knowledge.app.dependency_holds`); one whose
dependency answers is charged to the item, with class `dependency`.

Pure: an exception names its dependency through a `failure_dependency` attribute (a
class attribute, or a property where the answer depends on a status), so this module
imports neither the clients nor the stores.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, get_args

FailureClass = Literal["item", "dependency"]
Dependency = Literal["embedder", "extractor", "store", "upstream"]
FAILURE_CLASSES: frozenset[str] = frozenset(get_args(FailureClass))
DEPENDENCIES: frozenset[str] = frozenset(get_args(Dependency))
# The dependencies every source and job share: a hold of one stops the whole pass.
SHARED: frozenset[str] = frozenset({"embedder", "extractor", "store"})
# The first hold, doubling on each renewal up to the longest. Bound by the recovery
# objective: an item held through an outage is written within 15 minutes of its end.
HOLD_FIRST_S = 30.0  # not a setting: the recovery objective bounds it
HOLD_MAX_S = 300.0  # not a setting: at most this long from recovery to a hold's end
# Passes one item's failure that may pass (a 5xx, a timeout, its extractor call, its
# write) holds a sync turn before the item is given up on its revision: about 45 minutes
# at the default interval, past a restart or a redeploy of the service it needs, and
# short enough that one item cannot hold a source's stamp for good.
GIVE_UP_PASSES = 3  # not a setting: a bound on how long one item may stall a stamp
# Dependency failures in a row, with no item written between them, that stop a sync
# turn so the dependency is checked before it fetches more.
STREAK = 3  # not a setting: costs at most this many fetches per held turn

# Failure class names, as a wait reason records them (`failed_reason`), by the dependency
# each says did not answer. A unit test holds every class whose `failure_dependency` is a
# class attribute to the same dependency here, itself or through its nearest named
# ancestor. OverloadedError is not named: a stored reason cannot tell a busy pool from a
# contended claim, which is the item's to retry.
DEPENDENCY_BY_NAME: Mapping[str, Dependency] = {
    "ProviderUnavailableError": "embedder",
    "EmbedTimeoutError": "embedder",
    "RetryBudgetExhaustedError": "embedder",
    "BackendUnavailableError": "store",
    "BackendTimeoutError": "store",
    "PostgresUnavailableError": "store",
    "HoldsUnreadableError": "store",
    "ExtractorUnavailable": "extractor",
    "ExtractorBusy": "extractor",
    "TimeoutError": "upstream",
    "ConnectError": "upstream",
    "ConnectTimeout": "upstream",
    "ReadTimeout": "upstream",
    "ReadError": "upstream",
    "RemoteProtocolError": "upstream",
    "Unreachable": "upstream",
}
# The steps of a wait reason that name the failure's class after the colon.
_NAMED_STEPS = frozenset({"fetch_failed", "write_failed"})


def dependency_of(exc: BaseException) -> Dependency | None:
    """The dependency a failure says did not answer, from its `failure_dependency`;
    None for an item's own failure."""
    dep = getattr(exc, "failure_dependency", None)
    return dep if dep in DEPENDENCIES else None


def failure_class(exc: BaseException) -> FailureClass:
    return "dependency" if dependency_of(exc) else "item"


def failed_reason(step: str, exc: BaseException) -> str:
    """The wait reason of a failure at `step` (`fetch_failed`, `write_failed`):
    `<step>:<class name>`. A failure that names a dependency records the nearest class of
    its MRO that DEPENDENCY_BY_NAME holds for that dependency (an `ObjectStoreError` as
    `BackendUnavailableError`), so the stored reason reads back with the class the failure
    had when it was handled (`dependency_of_reason`)."""
    if (dep := dependency_of(exc)) is not None:
        for cls in type(exc).__mro__:
            if DEPENDENCY_BY_NAME.get(cls.__name__) == dep:
                return f"{step}:{cls.__name__}"
    return f"{step}:{type(exc).__name__}"


def dependency_of_reason(reason: str) -> Dependency | None:
    """`dependency_of` from a stored wait reason: `http_5NN` and `unreachable` (the
    upstream), `extractor_unavailable`, or `<step>_failed:<class name>` with the name in
    DEPENDENCY_BY_NAME; None for any other reason."""
    if reason == "unreachable" or (reason.startswith("http_5") and reason[5:].isdigit()):
        return "upstream"
    if reason == "extractor_unavailable":
        return "extractor"
    step, _, name = reason.partition(":")
    return DEPENDENCY_BY_NAME.get(name) if step in _NAMED_STEPS else None


def reason_class(reason: str) -> FailureClass:
    return "dependency" if dependency_of_reason(reason) else "item"


def failed_counts(waits: Mapping[str, Any]) -> dict[str, int]:
    """A source's failed items from its `file_waits`: those given up (an entry whose
    passes reached GIVE_UP_PASSES) by class, and `queued`, the entries still waiting for
    another try, an item a retry request or a recovery re-queued included."""
    counts = {"item": 0, "dependency": 0, "queued": 0}
    for entry in waits.values():
        if not (isinstance(entry, list) and len(entry) == 3 and isinstance(entry[1], int)):
            continue
        if entry[1] >= GIVE_UP_PASSES:
            counts[reason_class(str(entry[2]))] += 1
        else:
            counts["queued"] += 1
    return counts


def retry_classes(detail: Mapping[str, Any]) -> list[str]:
    """The failure classes the request waiting in a sync state asks to re-queue, sorted;
    [] for a plain request. The classes count only beside the stamp they were asked with
    (`retry_for`): a build that knows no classes clears a served request's stamp alone,
    and its next full request must reset every wait."""
    asked = detail.get("retry_classes")
    if not isinstance(asked, list) or detail.get("retry_for") != detail.get("requested_at"):
        return []
    return sorted({c for c in asked if c in FAILURE_CLASSES})


def next_hold_s(previous_s: float | None) -> float:
    """A hold's length: HOLD_FIRST_S, then twice the previous one, at most HOLD_MAX_S."""
    if not previous_s or previous_s <= 0:
        return HOLD_FIRST_S
    return min(previous_s * 2, HOLD_MAX_S)
