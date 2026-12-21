"""A live source runs ad hoc SQL only while the deployment's switch is on and its own
switch holds the approval role: the switch stores the role of the act that turned it on,
so raising the role turns it off without a write, a re-add that leaves it out keeps it,
a re-add or a rotate that moves the target keeps it only for a holder of the role, and
only a holder of the role may turn it on."""

from __future__ import annotations

from typing import Any

import pytest

from server.core.errors import AuthInsufficientError
from server.live.api.models_sources import LiveSourceListInput
from server.live.app import sources as handlers
from server.live.domain.model import SourceRow
from server.settings import settings
from tests.fixtures.live.clickhouse import clickhouse_registration, source_row
from tests.unit.test_live_sources import Store, _add, _first, _rotate
from tests.unit.test_live_sources import store as store  # the fixture

ADMIN, ORG_ADMIN = 30, 40


@pytest.fixture
def caller(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """Whether the caller is an org admin, which the test sets: a namespace admin."""
    org_admin = [False]
    monkeypatch.setattr(handlers, "_org_admin", lambda auth, org: org_admin[0])
    return org_admin


def _role(monkeypatch: pytest.MonkeyPatch, role: str, *, enabled: bool = True) -> None:
    monkeypatch.setattr(settings, "live_sql_approval_role", role)
    monkeypatch.setattr(settings, "live_sql_enabled", enabled)


@pytest.mark.parametrize(
    ("role", "org_admin", "wanted", "stored", "value"),
    [
        ("admin", False, None, ADMIN, ADMIN),
        ("admin", False, None, 0, 0),
        ("admin", False, False, ORG_ADMIN, 0),
        ("admin", False, True, 0, ADMIN),
        ("admin", True, True, 0, ORG_ADMIN),
        ("admin", False, True, ADMIN, ADMIN),
        ("admin", False, True, ORG_ADMIN, ORG_ADMIN),
        ("org_admin", False, None, ADMIN, ADMIN),
        ("org_admin", False, False, ORG_ADMIN, 0),
        ("org_admin", False, True, 0, None),
        ("org_admin", False, True, ADMIN, None),
        ("org_admin", True, True, ADMIN, ORG_ADMIN),
        ("org_admin", False, True, ORG_ADMIN, ORG_ADMIN),
    ],
)
def test_ad_hoc_value_for_each_role_setting_and_value(
    monkeypatch: pytest.MonkeyPatch,
    caller: list[bool],
    role: str,
    org_admin: bool,
    wanted: bool | None,
    stored: int,
    value: int | None,
) -> None:
    _role(monkeypatch, role)
    caller[0] = org_admin
    if value is None:
        with pytest.raises(AuthInsufficientError):
            handlers._ad_hoc_value(None, "acme", wanted, stored)
    else:
        assert handlers._ad_hoc_value(None, "acme", wanted, stored) == value


async def test_an_unsent_flag_survives_a_role_raise(
    store: Store, monkeypatch: pytest.MonkeyPatch, caller: list[bool]
) -> None:
    _role(monkeypatch, "org_admin")
    store.seed(ad_hoc_sql=ADMIN, ad_hoc_sql_by="user:alice@example.com")
    for org_admin in (False, True):
        caller[0] = org_admin
        await handlers.handle_add(_add(limits={"max_series": 5}))
        new = store.rows[-1]
        assert (new["ad_hoc_sql"], new["ad_hoc_sql_by"]) == (ADMIN, "user:alice@example.com")
    await handlers.handle_add(_first(name="other"))
    assert store.rows[-1]["ad_hoc_sql"] == 0


async def test_resending_true_keeps_the_flag(
    store: Store, monkeypatch: pytest.MonkeyPatch, caller: list[bool]
) -> None:
    store.seed(ad_hoc_sql=ORG_ADMIN, ad_hoc_sql_by="user:olive@example.com")
    for role in ("org_admin", "admin"):
        _role(monkeypatch, role)
        await handlers.handle_add(_add(ad_hoc_sql=True))
        new = store.rows[-1]
        assert (new["ad_hoc_sql"], new["ad_hoc_sql_by"]) == (ORG_ADMIN, "user:olive@example.com")


async def test_a_move_keeps_the_flag_only_for_a_holder_of_the_role(
    store: Store, monkeypatch: pytest.MonkeyPatch, caller: list[bool]
) -> None:
    """A moved target waits for its spec's approval again, and keeps the flag only when
    the admin who moved it may turn it on."""
    moved = {"host": "db2.example.com", "credential": "s3cret"}
    store.seed(ad_hoc_sql=ORG_ADMIN, ad_hoc_sql_by="user:olive@example.com")
    _role(monkeypatch, "org_admin")
    await handlers.handle_add(_add(**moved))
    assert (store.rows[-1]["ad_hoc_sql"], store.rows[-1]["ad_hoc_sql_by"]) == (0, "")
    store.seed(ad_hoc_sql=ORG_ADMIN, ad_hoc_sql_by="user:olive@example.com")
    with pytest.raises(AuthInsufficientError):
        await handlers.handle_add(_add(ad_hoc_sql=True, **moved))
    caller[0] = True
    await handlers.handle_add(_add(**moved))
    new = store.rows[-1]
    assert (new["ad_hoc_sql"], new["ad_hoc_sql_by"]) == (ORG_ADMIN, "user:olive@example.com")
    caller[0] = False
    _role(monkeypatch, "admin")
    store.seed(ad_hoc_sql=ADMIN, ad_hoc_sql_by="user:alice@example.com")
    await handlers.handle_add(_add(**moved))
    assert (store.rows[-1]["ad_hoc_sql"], store.rows[-1]["ad_hoc_sql_by"]) == (
        ADMIN,
        "user:alice@example.com",
    )


_MOVE = {"host": "db2.example.com", "credential": "s3cret"}


@pytest.mark.parametrize(
    ("role", "stored", "org_admin", "change", "recorded"),
    [
        ("org_admin", ORG_ADMIN, False, _MOVE, 0),
        ("org_admin", ORG_ADMIN, True, _MOVE, ORG_ADMIN),
        # Kept through a limits edit after the role was raised: stored, though not serving.
        ("org_admin", ADMIN, False, {"limits": {"max_series": 5}}, ADMIN),
        ("admin", 0, False, {"ad_hoc_sql": True}, ADMIN),
        ("admin", 0, True, {"ad_hoc_sql": True}, ORG_ADMIN),
    ],
)
async def test_the_audit_records_the_switch_a_change_stored(
    store: Store,
    monkeypatch: pytest.MonkeyPatch,
    caller: list[bool],
    role: str,
    stored: int,
    org_admin: bool,
    change: dict[str, Any],
    recorded: int,
) -> None:
    """The audit row records the role the stored switch holds after the change, whether the
    call sent the switch or not, where the answer shows only whether it serves."""
    store.seed(ad_hoc_sql=stored, ad_hoc_sql_by="user:olive@example.com" if stored else "")
    _role(monkeypatch, role)
    caller[0] = org_admin
    sent = _add(**change)
    answered = await handlers.handle_add(sent)
    subject = handlers.audit_subject(sent, answered.model_dump(mode="json"))
    assert subject["ad_hoc_sql"] == recorded == store.rows[-1]["ad_hoc_sql"]


@pytest.mark.parametrize(
    ("org_admin", "login", "kept"),
    [(False, "other", False), (True, "other", True), (False, None, True)],
)
async def test_a_rotate_to_another_login_keeps_the_flag_only_for_a_holder_of_the_role(
    store: Store,
    monkeypatch: pytest.MonkeyPatch,
    caller: list[bool],
    org_admin: bool,
    login: str | None,
    kept: bool,
) -> None:
    """A rotate that changes the login moves the target as a re-add does: a namespace admin
    never carries an org admin's flag to a database user no org admin enabled it for."""
    _role(monkeypatch, "org_admin")
    store.seed(ad_hoc_sql=ORG_ADMIN, ad_hoc_sql_by="user:olive@example.com")
    caller[0] = org_admin
    sent = _rotate(credential="fresh", login=login)
    answered = await handlers.handle_rotate(sent)
    new = store.rows[-1]
    assert new["login"] == (login or "reader")
    assert (new["ad_hoc_sql"], new["ad_hoc_sql_by"]) == (
        (ORG_ADMIN, "user:olive@example.com") if kept else (0, "")
    )
    subject = handlers.audit_subject(sent, answered.model_dump(mode="json"))
    assert subject["ad_hoc_sql"] == new["ad_hoc_sql"]


async def test_turning_the_flag_on_needs_the_role_before_any_connection(
    store: Store, monkeypatch: pytest.MonkeyPatch, caller: list[bool]
) -> None:
    _role(monkeypatch, "org_admin")
    store.seed()
    with pytest.raises(AuthInsufficientError):
        await handlers.handle_add(_add(ad_hoc_sql=True))
    assert store.connects == [] and len(store.rows) == 1
    caller[0] = True
    await handlers.handle_add(_add(ad_hoc_sql=True))
    assert (store.rows[-1]["ad_hoc_sql"], store.rows[-1]["ad_hoc_sql_by"]) == (
        ORG_ADMIN,
        "explicit",
    )
    await handlers.handle_add(_add(ad_hoc_sql=False))
    assert (store.rows[-1]["ad_hoc_sql"], store.rows[-1]["ad_hoc_sql_by"]) == (0, "")


async def test_a_flag_sent_as_null_takes_its_default_off(
    store: Store, monkeypatch: pytest.MonkeyPatch, caller: list[bool]
) -> None:
    _role(monkeypatch, "admin")
    store.seed(ad_hoc_sql=ADMIN, ad_hoc_sql_by="user:alice@example.com")
    await handlers.handle_add(_add(ad_hoc_sql=None))
    assert (store.rows[-1]["ad_hoc_sql"], store.rows[-1]["ad_hoc_sql_by"]) == (0, "")


async def test_list_tells_admins_why_the_switch_is_off(
    store: Store, monkeypatch: pytest.MonkeyPatch, caller: list[bool]
) -> None:
    store.seed(ad_hoc_sql=ADMIN)

    async def listed() -> dict[str, object]:
        out = await handlers.handle_list(LiveSourceListInput(org="acme", namespace="team"))
        return out.sources[0].model_dump()

    _role(monkeypatch, "admin", enabled=False)
    row = await listed()
    assert (row["ad_hoc_sql"], row["ad_hoc_sql_stored"], row["ad_hoc_sql_off"]) == (
        False,
        True,
        "deployment",
    )
    _role(monkeypatch, "admin")
    row = await listed()
    assert (row["ad_hoc_sql"], row["ad_hoc_sql_stored"], row["ad_hoc_sql_off"]) == (
        True,
        True,
        None,
    )
    _role(monkeypatch, "org_admin")
    row = await listed()
    assert (row["ad_hoc_sql"], row["ad_hoc_sql_stored"], row["ad_hoc_sql_off"]) == (
        False,
        False,
        "role",
    )
    caller[0] = True
    assert (await listed())["ad_hoc_sql_off"] is None

    async def viewer(org: str, ns: str, role: object = None) -> bool | None:
        return False

    monkeypatch.setattr(handlers.authz, "row_reach", viewer)
    row = await listed()
    assert row["ad_hoc_sql"] is False
    assert row["ad_hoc_sql_stored"] is None and row["ad_hoc_sql_off"] is None


def _row(ad_hoc_sql: int) -> SourceRow:
    return source_row(clickhouse_registration(), ad_hoc_sql=ad_hoc_sql)


def test_ad_hoc_allowed_needs_both_switches_at_the_required_role(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _role(monkeypatch, "admin")
    assert handlers.ad_hoc_allowed(_row(ADMIN))
    assert not handlers.ad_hoc_allowed(_row(0))
    _role(monkeypatch, "org_admin")
    assert not handlers.ad_hoc_allowed(_row(ADMIN))
    assert handlers.ad_hoc_allowed(_row(ORG_ADMIN))
    _role(monkeypatch, "org_admin", enabled=False)
    assert not handlers.ad_hoc_allowed(_row(ORG_ADMIN))
