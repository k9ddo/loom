"""Whose fault a background pass's failure is: the item's own, or a dependency's that did
not answer (`server.knowledge.domain.failures`)."""

from __future__ import annotations

import importlib
import inspect
from types import ModuleType

import httpx
import pytest

from server.clients import _vendor
from server.core import errors, pg
from server.knowledge.app import extractors
from server.knowledge.domain import failures

# Every module that declares a `failure_dependency`.
_DECLARING: tuple[ModuleType, ...] = (errors, pg, extractors, _vendor)


def _classes() -> dict[str, type[BaseException]]:
    """Every exception class the declaring modules define, by name."""
    return {
        name: cls
        for module in _DECLARING
        for name, cls in inspect.getmembers(module, inspect.isclass)
        if issubclass(cls, BaseException) and cls.__module__ == module.__name__
    }


def _subclasses(cls: type[BaseException]) -> list[type[BaseException]]:
    return [c for sub in cls.__subclasses__() for c in (sub, *_subclasses(sub))]


def test_a_class_that_declares_its_dependency_is_read_the_same_from_a_stored_reason() -> None:
    """A sync item's wait keeps its failure's class name, so a class attribute and the
    map by name must agree, or a held item would be charged after a restart."""
    declared = {
        name: cls.__dict__["failure_dependency"]
        for name, cls in _classes().items()
        if isinstance(cls.__dict__.get("failure_dependency"), str)
    }
    assert declared, "no class declares a dependency"
    for name, dep in declared.items():
        assert failures.DEPENDENCY_BY_NAME.get(name) == dep, name
        assert failures.dependency_of_reason(f"write_failed:{name}") == dep


def test_every_failure_class_is_read_back_from_its_reason_with_the_class_ingest_gives_it() -> None:
    """Ingest classes a failure by its `failure_dependency`, inherited or its own; a sync
    item by the reason its wait stores (`failed_reason`). Every subclass the server
    defines (an `ObjectStoreError`, a `SwitchUnread`) reads back with the same class."""
    # Every module a pass can raise from, so each subclass is loaded and walked.
    for module in ("server.operations.registry", "server.workers.registry"):
        importlib.import_module(module)
    checked = 0
    for root in _classes().values():
        for cls in (root, *_subclasses(root)):
            dep = inspect.getattr_static(cls, "failure_dependency", None)
            if isinstance(dep, property):  # a status decides those
                continue
            reason = failures.failed_reason("write_failed", cls.__new__(cls))
            assert failures.dependency_of_reason(reason) == dep, (cls, reason)
            checked += 1
    assert checked > len(_classes()), "no subclass was walked"


def test_a_named_class_of_these_modules_names_the_same_dependency_itself() -> None:
    classes = _classes()
    for name, dep in failures.DEPENDENCY_BY_NAME.items():
        found = inspect.getattr_static(classes.get(name), "failure_dependency", None)
        if found is not None and not isinstance(found, property):  # a status decides those
            assert found == dep, name


def test_every_named_dependency_is_one_of_the_four() -> None:
    assert set(failures.DEPENDENCY_BY_NAME.values()) <= failures.DEPENDENCIES
    assert failures.SHARED == failures.DEPENDENCIES - {"upstream"}


@pytest.mark.parametrize(
    ("exc", "dep"),
    [
        (errors.BackendUnavailableError("down"), "store"),
        (errors.ProviderUnavailableError("down", provider="p", model="m"), "embedder"),
        (pg.PostgresUnavailableError("down"), "store"),
        (extractors.ExtractorUnavailable("no answer"), "extractor"),
        (extractors.ExtractorBusy("every slot is taken", 5.0), "extractor"),
        (extractors.FormatUnavailable("none declares it"), None),
        (errors.OverloadedError("the pool is full"), "store"),
        # A refused key or an unknown model: a configuration, no outage to wait out.
        (errors.ProviderRefusedError("refused", provider="p", model="m"), None),
        (errors.OverloadedError("claimed", reason="source_busy"), None),
        (_vendor.VendorError("no status"), "upstream"),
        (_vendor.VendorError("bad gateway", status=502), "upstream"),
        (_vendor.Unreachable("no answer"), "upstream"),
        (_vendor.NotFound("gone", status=404), None),
        (_vendor.RateLimited("slow down", status=429), None),
        (_vendor.TooLarge("too large"), None),
        (_vendor.TooLarge("too large", status=502), None),
        (ValueError("a defect"), None),
        (httpx.ConnectError("no route"), None),
    ],
)
def test_an_exception_names_its_dependency_or_none(exc: BaseException, dep: str | None) -> None:
    assert failures.dependency_of(exc) == dep
    assert failures.failure_class(exc) == ("dependency" if dep else "item")


def test_an_unknown_dependency_name_is_the_item_s_failure() -> None:
    class Odd(Exception):
        failure_dependency = "the moon"

    assert failures.dependency_of(Odd()) is None


def _object_store_error() -> BaseException:
    from server.core.object_store import ObjectStoreError

    return ObjectStoreError("object store write failed (ServiceUnavailable)", operation="write")


@pytest.mark.parametrize(
    ("exc", "reason"),
    [
        (ValueError("a defect"), "write_failed:ValueError"),
        (errors.BackendTimeoutError("slow"), "write_failed:BackendTimeoutError"),
        (_object_store_error(), "write_failed:BackendUnavailableError"),
        (extractors.ExtractorBusy("busy", 5.0), "write_failed:ExtractorBusy"),
        (extractors.FormatUnavailable("none declares it"), "write_failed:FormatUnavailable"),
        (errors.OverloadedError("the pool is full"), "write_failed:OverloadedError"),
    ],
)
def test_a_failure_s_reason_names_the_class_its_dependency_is_read_back_from(
    exc: BaseException, reason: str
) -> None:
    assert failures.failed_reason("write_failed", exc) == reason


@pytest.mark.parametrize(
    ("reason", "dep"),
    [
        ("http_503", "upstream"),
        ("http_500", "upstream"),
        ("http_5xx", None),
        ("http_404", None),
        ("unreachable", "upstream"),
        ("extractor_unavailable", "extractor"),
        ("write_failed:BackendUnavailableError", "store"),
        ("write_failed:ProviderUnavailableError", "embedder"),
        ("fetch_failed:ReadTimeout", "upstream"),
        ("fetch_failed:ExtractorBusy", "extractor"),
        # A stored reason cannot tell a busy pool from a contended claim.
        ("write_failed:OverloadedError", None),
        ("write_refused:BackendUnavailableError", None),
        ("write_refused:TOO_LARGE", None),
        ("too_large", None),
        ("", None),
    ],
)
def test_a_stored_reason_names_its_dependency_or_none(reason: str, dep: str | None) -> None:
    assert failures.dependency_of_reason(reason) == dep
    assert failures.reason_class(reason) == ("dependency" if dep else "item")


def test_failed_counts_split_the_given_up_by_class_and_count_the_rest_queued() -> None:
    spent = failures.GIVE_UP_PASSES
    waits = {
        "a": ["r", spent, "http_503"],
        "b": ["r", spent, "write_failed:BackendTimeoutError"],
        "c": ["r", spent, "write_refused:TOO_LARGE"],
        "d": ["r", spent - 1, "http_503"],
        "e": ["r", 1, "too_large"],
        "f": "not an entry",
        "g": ["r", "2", "http_503"],
    }
    assert failures.failed_counts(waits) == {"item": 1, "dependency": 2, "queued": 2}
    assert failures.failed_counts({}) == {"item": 0, "dependency": 0, "queued": 0}


_FOR = {"requested_at": "t0", "retry_for": "t0"}


@pytest.mark.parametrize(
    ("detail", "classes"),
    [
        ({}, []),
        ({"retry_classes": [], **_FOR}, []),
        ({"retry_classes": "dependency", **_FOR}, []),
        ({"retry_classes": ["item", "dependency", "item", "x"], **_FOR}, ["dependency", "item"]),
        # Classes asked with an earlier request: a build that knows none cleared its stamp.
        ({"retry_classes": ["item"], "retry_for": "t0"}, []),
        ({"retry_classes": ["item"], "retry_for": "t0", "requested_at": "t1"}, []),
    ],
)
def test_retry_classes_are_the_known_classes_once_and_sorted(
    detail: dict[str, object], classes: list[str]
) -> None:
    assert failures.retry_classes(detail) == classes


@pytest.mark.parametrize(
    ("previous", "nxt"),
    [(None, 30.0), (0.0, 30.0), (30.0, 60.0), (120.0, 240.0), (200.0, 300.0), (300.0, 300.0)],
)
def test_a_hold_doubles_from_the_first_up_to_the_longest(
    previous: float | None, nxt: float
) -> None:
    assert failures.HOLD_FIRST_S == 30.0 and failures.HOLD_MAX_S == 300.0
    assert failures.next_hold_s(previous) == nxt
