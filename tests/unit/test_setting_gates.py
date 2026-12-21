"""A gated setting value waits for the fleet: `outbound_hosts_mode=enforce`,
`outbound_hosts_implicit=false`, a `knowledge_source_max_documents` above 200,000 and an
`erasure_keep_out_max_entries` above 10,000 are refused at save (409,
`fleet_not_ready`) while a live process runs a release before the setting's gate
migration, with nothing stored or audited; an allowed value, a clear and an invalid value
need no read. `enforce` waits for the listing's migration while the listing is off in the
process that takes the save, which reads the stored overrides first. So does a save or a
clear of any outbound host setting that leaves `enforce` in force with no allowlist entry,
the pair only the listing off admits."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from server.core import hosts, settings_overrides
from server.core.errors import PreconditionFailedError, ValidationError
from server.erasure.domain.keep_out import KEEP_OUT_BEFORE_GATE, KEEP_OUT_UIDS_MIGRATION
from server.insights.app import setting_gates, settings_changes
from server.knowledge.domain.sources import DOCUMENTS_BEFORE_GATE, MAX_DOCUMENTS_MIGRATION
from server.settings import (
    KEEP_OUT_MAX_SETTING,
    MAX_DOCUMENTS_SETTING,
    OUTBOUND_HOSTS_ALLOWLIST_SETTING,
    OUTBOUND_HOSTS_IMPLICIT_SETTING,
    OUTBOUND_HOSTS_MODE_SETTING,
    settings,
)

ROOT = Path(__file__).resolve().parents[2]
# The newest migration of a release that runs the outbound host check and still lists
# the endpoint hosts whatever `outbound_hosts_implicit` says.
BEFORE_LISTING = hosts.EGRESS_IMPLICIT_MIGRATION - 1

ALLOWLIST = OUTBOUND_HOSTS_ALLOWLIST_SETTING

# Each gated setting with a value it refuses before its migration.
GATED = [
    pytest.param(OUTBOUND_HOSTS_MODE_SETTING, "Enforce", hosts.EGRESS_MIGRATION, id="enforce"),
    pytest.param(
        OUTBOUND_HOSTS_IMPLICIT_SETTING,
        "false",
        hosts.EGRESS_IMPLICIT_MIGRATION,
        id="implicit-off",
    ),
    pytest.param(
        MAX_DOCUMENTS_SETTING, DOCUMENTS_BEFORE_GATE + 1, MAX_DOCUMENTS_MIGRATION, id="bound"
    ),
    pytest.param(
        KEEP_OUT_MAX_SETTING, KEEP_OUT_BEFORE_GATE + 1, KEEP_OUT_UIDS_MIGRATION, id="keep-out"
    ),
]


class _Fleet:
    """`machines.fleet_at`: `at` for every migration, or, given the migration `oldest` of
    the oldest live process, whether that process runs the one asked for."""

    def __init__(self, at: bool, oldest: int | None = None) -> None:
        self.at = at
        self.oldest = oldest
        self.reads: list[int] = []

    async def __call__(self, ch: Any, migration: int) -> bool:
        self.reads.append(migration)
        return self.at if self.oldest is None else migration <= self.oldest


def _fleet(monkeypatch: pytest.MonkeyPatch, at: bool = False, oldest: int | None = None) -> _Fleet:
    fleet = _Fleet(at, oldest)
    monkeypatch.setattr(setting_gates.machines, "fleet_at", fleet)
    return fleet


@pytest.fixture(autouse=True)
def stored(monkeypatch: pytest.MonkeyPatch) -> dict[tuple[str, ...], Any]:
    """The stored overrides, which a gated save reads before its gate: none until a test
    adds a row. What an `adopt` changes in the module is this test's own."""
    rows: dict[tuple[str, ...], Any] = {}

    async def load(*, ch: Any = None) -> dict[str, dict[tuple[str, ...], Any]]:
        return {settings_overrides.KIND: dict(rows)}

    monkeypatch.setattr(settings_overrides.ro, "load", load)
    for name in ("_applied", "_started_with", "_left_out"):
        monkeypatch.setattr(settings_overrides, name, {})
    monkeypatch.setattr(settings_overrides, "_warned", set())
    for name in ("_derived", "_adopted"):  # `adopt` rebinds both: put back after the test
        monkeypatch.setattr(settings_overrides, name, getattr(settings_overrides, name))
    return rows


def _writes(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """What a change stores and audits, recorded in place of both."""
    done: list[str] = []

    async def change(name: str, *args: Any, **kwargs: Any) -> Any:
        done.append(name)
        raise AssertionError("stored")

    async def emit(*args: Any, **kwargs: Any) -> None:
        done.append("audit")

    monkeypatch.setattr(settings_overrides, "change", change)
    monkeypatch.setattr(settings_changes.audit, "emit", emit)
    return done


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "value", "migration"), GATED)
async def test_a_gated_value_is_refused_while_an_older_process_serves(
    name: str, value: Any, migration: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    fleet = _fleet(monkeypatch, at=False)
    with pytest.raises(PreconditionFailedError) as refused:
        await setting_gates.refuse_early(name, value, clear=False, ch=object())
    assert refused.value.status_code == 409
    body = refused.value.to_detail()
    assert body.get("reason") == "fleet_not_ready" and body.get("setting") == name
    assert fleet.reads == [migration]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "value", "written"),
    [
        pytest.param(OUTBOUND_HOSTS_MODE_SETTING, "Enforce", "enforce", id="enforce"),
        pytest.param(OUTBOUND_HOSTS_IMPLICIT_SETTING, False, "false", id="implicit-off"),
        pytest.param(
            MAX_DOCUMENTS_SETTING,
            str(DOCUMENTS_BEFORE_GATE + 1),
            str(DOCUMENTS_BEFORE_GATE + 1),
            id="bound",
        ),
    ],
)
async def test_the_refusal_names_the_value_as_a_save_writes_it(
    name: str, value: Any, written: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sentence is what `loom settings set` prints: the value reads as the operator
    writes it in a save or in the environment, not as the checked Python value."""
    _fleet(monkeypatch, at=False)
    with pytest.raises(PreconditionFailedError) as refused:
        await setting_gates.refuse_early(name, value, clear=False, ch=object())
    assert refused.value.message == (
        f"{name}={written} needs every live process on the release that applies it; an "
        f"older one is still serving. Set {name} once the rollout ends."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "value", "migration"), GATED)
async def test_a_gated_value_saves_once_every_process_runs_its_release(
    name: str, value: Any, migration: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    fleet = _fleet(monkeypatch, at=True)
    await setting_gates.refuse_early(name, value, clear=False, ch=object())
    assert fleet.reads == [migration]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "value", "clear"),
    [
        (OUTBOUND_HOSTS_MODE_SETTING, "report", False),
        (OUTBOUND_HOSTS_MODE_SETTING, "off", False),
        (OUTBOUND_HOSTS_MODE_SETTING, None, True),
        (OUTBOUND_HOSTS_IMPLICIT_SETTING, "true", False),
        (OUTBOUND_HOSTS_IMPLICIT_SETTING, True, False),
        (OUTBOUND_HOSTS_IMPLICIT_SETTING, None, True),
        (MAX_DOCUMENTS_SETTING, DOCUMENTS_BEFORE_GATE, False),
        (MAX_DOCUMENTS_SETTING, None, True),
        (KEEP_OUT_MAX_SETTING, KEEP_OUT_BEFORE_GATE, False),
        (KEEP_OUT_MAX_SETTING, 1_000, False),
        (KEEP_OUT_MAX_SETTING, None, True),
        (ALLOWLIST, "api.example.com", False),
        ("http_client_timeout_s", 30, False),
    ],
)
async def test_what_an_older_process_handles_alike_needs_no_read(
    name: str, value: Any, clear: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    fleet = _fleet(monkeypatch, at=False)
    reads: list[Any] = []

    async def load(*args: Any, **kwargs: Any) -> dict[tuple[str, ...], Any]:
        reads.append(args)
        return {}

    monkeypatch.setattr(settings_overrides.ro, "load", load)
    await setting_gates.refuse_early(name, value, clear=clear, ch=object())
    assert fleet.reads == [] and reads == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "value"),
    [
        (OUTBOUND_HOSTS_MODE_SETTING, "block"),
        (OUTBOUND_HOSTS_IMPLICIT_SETTING, "sometimes"),
        (MAX_DOCUMENTS_SETTING, "many"),
        (KEEP_OUT_MAX_SETTING, "many"),
        (KEEP_OUT_MAX_SETTING, 999),
        (KEEP_OUT_MAX_SETTING, 50_001),
    ],
)
async def test_an_invalid_value_is_refused_by_its_own_check_first(
    name: str, value: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    fleet = _fleet(monkeypatch, at=False)
    with pytest.raises(ValidationError):
        await setting_gates.refuse_early(name, value, clear=False, ch=object())
    assert fleet.reads == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("value", "rule"),
    [
        pytest.param("*", "never `*`", id="wildcard"),
        pytest.param("https://api.example.com", "is not a CIDR", id="url"),
        pytest.param("example.com:443", "is not a hostname or IP literal", id="port"),
        pytest.param("0.0.0.0/0", "is a range of every address", id="every-address"),
        pytest.param(" , ,*", "never `*`", id="wildcard-after-separators"),
    ],
)
async def test_an_allowlist_entry_its_setting_refuses_is_answered_by_that_rule(
    value: str, rule: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under `enforce` with the listing off, where the allowlist emptied waits for the
    fleet: a list with an entry the setting refuses is not an empty one. The gate reads it
    as written and passes it with no fleet read, and the change's own check answers 422
    with the entry's rule, nothing stored or audited."""
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_IMPLICIT_SETTING, False)
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_MODE_SETTING, "enforce")
    monkeypatch.setattr(settings, ALLOWLIST, "api.example.com")
    fleet = _fleet(monkeypatch, oldest=BEFORE_LISTING)
    done: list[str] = []

    async def put(*args: Any, **kwargs: Any) -> None:
        done.append("stored")

    async def emit(*args: Any, **kwargs: Any) -> None:
        done.append("audit")

    monkeypatch.setattr(settings_overrides.ro, "put", put)
    monkeypatch.setattr(settings_changes.audit, "emit", emit)
    with pytest.raises(ValidationError) as refused:
        await settings_changes.change(ALLOWLIST, value, actor="admin@example.com", ch=object())
    assert refused.value.status_code == 422
    assert refused.value.message.startswith(f"{ALLOWLIST}: ") and rule in refused.value.message
    assert done == [] and fleet.reads == []
    assert settings.outbound_hosts_allowlist == "api.example.com"


@pytest.mark.asyncio
@pytest.mark.parametrize(("name", "value", "migration"), GATED)
async def test_a_refused_change_stores_and_audits_nothing(
    name: str, value: Any, migration: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    fleet = _fleet(monkeypatch, at=False)
    stored = _writes(monkeypatch)
    with pytest.raises(PreconditionFailedError):
        await settings_changes.change(name, value, actor="admin@example.com", ch=object())
    assert stored == [] and fleet.reads == [migration]


def _listing_off_in_the_environment(
    monkeypatch: pytest.MonkeyPatch, stored: dict[tuple[str, ...], Any]
) -> None:
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_IMPLICIT_SETTING, False)


def _listing_off_stored(
    monkeypatch: pytest.MonkeyPatch, stored: dict[tuple[str, ...], Any]
) -> None:
    """The listing turned off by a stored override this process adopted."""
    _listing_off_through_another_replica(monkeypatch, stored)
    settings_overrides.adopt({settings_overrides.KIND: dict(stored)})


def _listing_off_through_another_replica(
    monkeypatch: pytest.MonkeyPatch, stored: dict[tuple[str, ...], Any]
) -> None:
    """The listing stored off and not adopted here yet: this process still lists."""
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_IMPLICIT_SETTING, True)
    stored[(OUTBOUND_HOSTS_IMPLICIT_SETTING,)] = False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("listing_off", "in_force_before"),
    [
        pytest.param(_listing_off_in_the_environment, False, id="environment"),
        pytest.param(_listing_off_stored, False, id="stored"),
        pytest.param(_listing_off_through_another_replica, True, id="stored-not-adopted"),
    ],
)
@pytest.mark.parametrize("allowlist", ["api.example.com", ""], ids=["an-entry", "no-entry"])
async def test_enforce_with_the_listing_off_in_force_waits_for_the_listing_migration(
    listing_off: Any,
    in_force_before: bool,
    allowlist: str,
    monkeypatch: pytest.MonkeyPatch,
    stored: dict[tuple[str, ...], Any],
) -> None:
    """The oldest live process runs the check and still lists the endpoint hosts: beside
    the listing off it would enforce with those hosts listed, or with an empty allowlist
    run the mode it started with. The save is refused and stores nothing. The listing a
    save through another replica stored off counts before this process's next refresh."""
    monkeypatch.setattr(settings, ALLOWLIST, allowlist)
    listing_off(monkeypatch, stored)
    assert settings.outbound_hosts_implicit is in_force_before
    fleet = _fleet(monkeypatch, oldest=BEFORE_LISTING)
    stored = _writes(monkeypatch)
    with pytest.raises(PreconditionFailedError) as refused:
        await settings_changes.change(
            OUTBOUND_HOSTS_MODE_SETTING, "enforce", actor="admin@example.com", ch=object()
        )
    body = refused.value.to_detail()
    assert body.get("reason") == "fleet_not_ready"
    assert body.get("setting") == OUTBOUND_HOSTS_MODE_SETTING
    assert stored == [] and fleet.reads == [hosts.EGRESS_IMPLICIT_MIGRATION]


@pytest.mark.asyncio
async def test_enforce_with_the_listing_on_waits_for_the_check_migration_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same fleet with the listing on: that process checks as this one does."""
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_IMPLICIT_SETTING, True)
    fleet = _fleet(monkeypatch, oldest=BEFORE_LISTING)
    await setting_gates.refuse_early(
        OUTBOUND_HOSTS_MODE_SETTING, "enforce", clear=False, ch=object()
    )
    assert fleet.reads == [hosts.EGRESS_MIGRATION]
    assert hosts.EGRESS_MIGRATION <= BEFORE_LISTING


@pytest.mark.asyncio
async def test_the_listing_saved_off_under_enforce_waits_for_its_own_migration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other order: `enforce` was saved while the listing was on, and the fleet has
    one process that still lists the endpoint hosts. The listing's gate reads its own
    migration whatever the listing in force is, so the save is refused."""
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_IMPLICIT_SETTING, True)
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_MODE_SETTING, "enforce")
    fleet = _fleet(monkeypatch, oldest=BEFORE_LISTING)
    stored = _writes(monkeypatch)
    with pytest.raises(PreconditionFailedError) as refused:
        await settings_changes.change(
            OUTBOUND_HOSTS_IMPLICIT_SETTING, "false", actor="admin@example.com", ch=object()
        )
    assert refused.value.to_detail().get("setting") == OUTBOUND_HOSTS_IMPLICIT_SETTING
    assert stored == [] and fleet.reads == [hosts.EGRESS_IMPLICIT_MIGRATION]


def _started(monkeypatch: pytest.MonkeyPatch, mode: str, allowlist: str) -> None:
    """This process started with the listing off, `mode` and `allowlist`."""
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_IMPLICIT_SETTING, False)
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_MODE_SETTING, mode)
    monkeypatch.setattr(settings, ALLOWLIST, allowlist)


def _overridden(stored: dict[tuple[str, ...], Any], **rows: Any) -> None:
    """`rows` stored and adopted here over what the process started with."""
    stored.update({(name,): value for name, value in rows.items()})
    settings_overrides.adopt({settings_overrides.KIND: dict(stored)})


def _an_entry_started_with(monkeypatch: pytest.MonkeyPatch, stored: dict[Any, Any]) -> None:
    _started(monkeypatch, "enforce", "api.example.com")


def _an_entry_stored(monkeypatch: pytest.MonkeyPatch, stored: dict[Any, Any]) -> None:
    _started(monkeypatch, "enforce", "")
    _overridden(stored, **{ALLOWLIST: "api.example.com"})


def _an_empty_allowlist(monkeypatch: pytest.MonkeyPatch, stored: dict[Any, Any]) -> None:
    _started(monkeypatch, "report", "")


def _report_stored(monkeypatch: pytest.MonkeyPatch, stored: dict[Any, Any]) -> None:
    _started(monkeypatch, "enforce", "")
    _overridden(stored, **{OUTBOUND_HOSTS_MODE_SETTING: "report"})


def _the_listing_stored_off(monkeypatch: pytest.MonkeyPatch, stored: dict[Any, Any]) -> None:
    _started(monkeypatch, "enforce", "")
    _overridden(stored, **{OUTBOUND_HOSTS_IMPLICIT_SETTING: False})


def _the_listing_on(monkeypatch: pytest.MonkeyPatch, stored: dict[Any, Any]) -> None:
    _started(monkeypatch, "enforce", "api.example.com")
    monkeypatch.setattr(settings, OUTBOUND_HOSTS_IMPLICIT_SETTING, True)


# A change that leaves `enforce` in force with the listing off and no allowlist entry.
LEFT_ALONE = [
    pytest.param(_an_entry_started_with, ALLOWLIST, "", False, id="allowlist-saved-empty"),
    pytest.param(_an_entry_started_with, ALLOWLIST, " , ", False, id="allowlist-of-separators"),
    pytest.param(_an_entry_stored, ALLOWLIST, None, True, id="allowlist-cleared"),
    pytest.param(_an_empty_allowlist, OUTBOUND_HOSTS_MODE_SETTING, "enforce", False, id="mode"),
    pytest.param(_report_stored, OUTBOUND_HOSTS_MODE_SETTING, None, True, id="mode-cleared"),
    pytest.param(
        _the_listing_stored_off, OUTBOUND_HOSTS_IMPLICIT_SETTING, None, True, id="listing-cleared"
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("before", "name", "value", "clear"), LEFT_ALONE)
async def test_enforce_left_with_no_allowlist_entry_waits_for_the_listing_migration(
    before: Any,
    name: str,
    value: Any,
    clear: bool,
    monkeypatch: pytest.MonkeyPatch,
    stored: dict[tuple[str, ...], Any],
) -> None:
    """The oldest live process holds a stored `enforce` beside an allowlist entry; beside
    an empty allowlist it leaves that `enforce` out and checks no host. So the pair is
    refused whichever setting comes last, the allowlist emptied by a save or by a clear
    as the mode saved beside an empty one, and nothing is stored. A reset of the listing
    that leaves it off, as this process started, leaves the pair too. The sentence says
    which change to repeat and names its setting: the pair's subject is the mode whichever
    of the three the change names."""
    before(monkeypatch, stored)
    fleet = _fleet(monkeypatch, oldest=BEFORE_LISTING)
    done = _writes(monkeypatch)
    with pytest.raises(PreconditionFailedError) as refused:
        await settings_changes.change(
            name, value, clear=clear, actor="admin@example.com", ch=object()
        )
    body = refused.value.to_detail()
    assert body.get("reason") == "fleet_not_ready" and body.get("setting") == name
    # A saved `enforce` is named as the gated value it is, any other change by the pair.
    what = "outbound_hosts_mode=enforce" + (
        "" if value == "enforce" else " with no allowlist entry"
    )
    assert refused.value.message == (
        f"{what} needs every live process on the release that applies it; an older one is "
        f"still serving. {'Reset' if clear else 'Set'} {name} once the rollout ends."
    )
    assert done == [] and fleet.reads == [hosts.EGRESS_IMPLICIT_MIGRATION]


@pytest.mark.asyncio
@pytest.mark.parametrize(("before", "name", "value", "clear"), LEFT_ALONE)
async def test_enforce_with_no_allowlist_entry_is_stored_once_every_process_reads_the_listing(
    before: Any,
    name: str,
    value: Any,
    clear: bool,
    monkeypatch: pytest.MonkeyPatch,
    stored: dict[tuple[str, ...], Any],
) -> None:
    before(monkeypatch, stored)
    fleet = _fleet(monkeypatch, oldest=hosts.EGRESS_IMPLICIT_MIGRATION)

    async def put(kind: str, key: tuple[str, ...], value: Any, **kwargs: Any) -> None:
        stored[key] = value

    async def clear_row(kind: str, key: tuple[str, ...], **kwargs: Any) -> None:
        del stored[key]

    async def emit(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(settings_overrides.ro, "put", put)
    monkeypatch.setattr(settings_overrides.ro, "clear", clear_row)
    monkeypatch.setattr(settings_changes.audit, "emit", emit)
    await settings_changes.change(name, value, clear=clear, actor="admin@example.com", ch=object())
    assert fleet.reads == [hosts.EGRESS_IMPLICIT_MIGRATION]
    assert stored.get((name,), "cleared") == ("cleared" if clear else value)
    assert settings.outbound_hosts_mode == "enforce"
    assert not settings.outbound_hosts_allowlist.strip(" ,")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before", "name", "value", "clear"),
    [
        pytest.param(_an_entry_started_with, ALLOWLIST, "other.example", False, id="entry-kept"),
        pytest.param(_an_entry_started_with, ALLOWLIST, None, True, id="clear-back-to-an-entry"),
        pytest.param(_an_empty_allowlist, ALLOWLIST, "", False, id="report"),
        pytest.param(_an_empty_allowlist, OUTBOUND_HOSTS_MODE_SETTING, None, True, id="mode-clear"),
        pytest.param(_the_listing_on, ALLOWLIST, "", False, id="listing-on"),
    ],
)
async def test_a_change_that_leaves_an_entry_or_another_mode_is_not_held(
    before: Any,
    name: str,
    value: Any,
    clear: bool,
    monkeypatch: pytest.MonkeyPatch,
    stored: dict[tuple[str, ...], Any],
) -> None:
    """Beside the same oldest process: an allowlist save that keeps an entry, a clear that
    puts back a started-with allowlist with one, and a change under another mode leave
    that process checking as before. The allowlist emptied with the listing on is no such
    pair either: the change's own check refuses `enforce` with nothing listed."""
    before(monkeypatch, stored)
    _overridden(stored, **({ALLOWLIST: "stored.example"} if clear and name == ALLOWLIST else {}))
    fleet = _fleet(monkeypatch, oldest=BEFORE_LISTING)
    await setting_gates.refuse_early(name, value, clear=clear, ch=object())
    assert fleet.reads == []


@pytest.mark.asyncio
async def test_a_reset_with_no_override_is_refused_by_the_change_not_held(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`enforce` with no allowlist entry is what this process started with, and nothing is
    stored: the reset changes nothing, so it is not a change that waits."""
    _started(monkeypatch, "enforce", "")
    fleet = _fleet(monkeypatch, oldest=BEFORE_LISTING)
    with pytest.raises(ValidationError, match="has no override to reset"):
        await settings_changes.change(ALLOWLIST, clear=True, actor="admin@example.com", ch=object())
    assert fleet.reads == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "value"),
    [
        (OUTBOUND_HOSTS_MODE_SETTING, "enforce"),
        (OUTBOUND_HOSTS_IMPLICIT_SETTING, "false"),
        (ALLOWLIST, ""),
    ],
)
async def test_a_gated_save_fails_while_the_stored_overrides_cannot_be_read(
    name: str, value: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The gate knows the listing and the mode in force only after the read. A save that
    went on without it would judge a listing stored off as on, or an `enforce` stored
    through another replica as not there, and here every process runs the newest release,
    so nothing else would stop it."""

    async def unreadable(*, ch: Any = None) -> Any:
        raise ConnectionError("the stored overrides were not read")

    monkeypatch.setattr(settings_overrides.ro, "load", unreadable)
    fleet = _fleet(monkeypatch, at=True)
    stored = _writes(monkeypatch)
    with pytest.raises(ConnectionError):
        await setting_gates.refuse_early(name, value, clear=False, ch=object())
    with pytest.raises(ConnectionError):
        await settings_changes.change(name, value, actor="admin@example.com", ch=object())
    assert stored == [] and fleet.reads == []


def test_every_gated_setting_is_a_live_setting_whose_migration_is_a_file() -> None:
    from server.settings import Settings
    from server.settings._live import is_live

    for name, gate in setting_gates.FLEET_GATED.items():
        field = Settings.model_fields[name]
        assert is_live(field), name
        assert list((ROOT / "schemas/migrations").glob(f"{gate.migration()}_*.sql")), name
