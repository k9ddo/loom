"""The token revocations an absorb carries, leaves behind or refuses on
(`server/cli/absorb_revocations.py`)."""

from __future__ import annotations

import uuid
from datetime import datetime
from types import SimpleNamespace

import pytest

from server.auth import revocation
from server.cli import absorb_revocations as ar
from server.cli import consolidate_ch as cc

_AT = datetime(2026, 1, 1)
_LATER = datetime(2026, 6, 1)
_OA = revocation.CUTOFF_PREFIX + revocation.ORG_ADMIN_PREFIX
_TOKEN = "0123456789abcdef0123456789abcdef"
_UUID = "0123456789ab4def8123456789abcdef"  # an undashed UUID, version 4


def _row(key: str, cutoff: datetime | None = None, **kw: object) -> ar.Row:
    fields: dict[str, object] = {
        "expires_at": _LATER,
        "revoked_at": _AT,
        "reason": "",
        "revoked_by": "",
        "version": 1,
        **kw,
    }
    return ar.Row(key, cutoff, **fields)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("key", "cutoff", "want"),
    [
        # An end user of an absorbed org, under its own key, a cutoff's and SCIM's.
        ("acme/user:u-1", None, True),
        (revocation.CUTOFF_PREFIX + "acme/user:u-2", _AT, True),
        (revocation.SCIM_PREFIX + "acme/user:u-3", None, True),
        # Another org's, which this deployment may hold under the same name.
        ("globex/user:u-1", None, False),
        # An org admin removal and an org SCIM token's deactivation, by the org they name.
        (_OA + "acme/al@acme.example", _AT, True),
        (_OA + "globex/al@acme.example", _AT, False),
        (revocation.ORG_SCIM_PREFIX + "acme/bob@acme.example", None, True),
        # A carried bot's subject and its agents', in any letter case.
        ("sa:acme-ci", None, True),
        ("sa:acme-ci:agent-1", None, True),
        (revocation.CUTOFF_PREFIX + "sa:ACME-CI", _AT, True),
        # A bot the absorb does not carry, and a token the source minted for a person.
        ("sa:taken-here", None, False),
        ("sa:ann-1a2b3c", None, False),
        # A cutoff naming neither ends only tokens issued before it, and an issuer both
        # deployments trust signs tokens that verify here too.
        (revocation.CUTOFF_PREFIX + "bob@acme.example", _AT, True),
        ("bob@acme.example", _AT, True),
        # A token id of Loom's form revokes nothing else here.
        (_TOKEN, None, True),
        # A person revoked outright, by an operator or SCIM, and another issuer's token id.
        ("ann@acme.example", None, None),
        (revocation.SCIM_PREFIX + "cy@acme.example", None, None),
        ("jti-from-an-idp", None, None),
    ],
)
def test_the_absorb_copies_the_revocations_that_name_its_orgs_or_bots(
    key: str, cutoff: datetime | None, want: bool | None
) -> None:
    assert ar.verdict(_row(key, cutoff), ["acme"], ["acme-ci"]) is want


def test_a_token_id_revoked_for_good_that_reads_as_an_undashed_uuid_refuses() -> None:
    """Loom's token ids and an issuer's undashed-UUID subjects share a form, and the row
    records no kind. A key revoked for good that reads as an undashed UUID may be a person
    revoked for good, so it refuses as a person's outright revocation does; any other key
    of the form, and one that lapses, is copied as a token id."""
    forever = revocation.revocation_expiry(None)
    assert ar.verdict(_row(_UUID, expires_at=forever), ["acme"], []) is None
    assert ar.verdict(_row(_UUID), ["acme"], []) is True
    assert ar.verdict(_row(_TOKEN, expires_at=forever), ["acme"], []) is True
    assert ar.verdict(_row(_TOKEN), ["acme"], []) is True
    # A cutoff of such a subject ends only tokens issued before it, and is copied.
    assert ar.verdict(_row(_UUID, _AT, expires_at=forever), ["acme"], []) is True
    why = ar.refusal([_row(_UUID, expires_at=forever)], ["acme"], [], [])
    assert why is not None and "32 hex characters may be a person's subject" in why
    # A SCIM deactivation is a person's, whatever the subject's form.
    why = ar.refusal([_row(revocation.SCIM_PREFIX + _TOKEN, expires_at=forever)], ["acme"], [], [])
    assert why is not None and repr(_TOKEN) in why and "32 hex" not in why
    assert all(ar.UUID_FORM.fullmatch(uuid.uuid4().hex) for _ in range(100))


def test_an_org_admin_removal_is_carried_for_every_org_its_key_can_name() -> None:
    """An org name from before the DNS-label rule may hold `/`, so an org admin removal's
    key names every org it starts with."""
    removal = _row(_OA + "team/a/al@acme.example", _AT)
    assert ar.verdict(removal, ["team/a"], []) is True
    assert ar.verdict(removal, ["team"], []) is True
    assert ar.verdict(removal, ["team/b", "tea"], []) is False
    assert ar.verdict(_row(_OA + "/al@acme.example", _AT), ["acme"], []) is False


def test_a_person_the_source_revoked_outright_refuses_until_revoked_here() -> None:
    rows = [_row("Ann@acme.example"), _row(revocation.SCIM_PREFIX + "cy@acme.example")]
    why = ar.refusal(rows, ["acme"], [], [])
    assert why is not None
    assert "2 subject(s)" in why and "'Ann@acme.example'" in why and "'cy@acme.example'" in why
    assert "loom revoke-token --subject" in why
    # Revoked here outright as written, on its own key or SCIM's, each clears. In another
    # case it does not, as the token gates match a key exactly; nor does a cutoff here, as
    # a token minted after it stays valid.
    here = [_row("ann@acme.example"), _row(revocation.SCIM_PREFIX + "cy@acme.example", _AT)]
    why = ar.refusal(rows, ["acme"], [], here) or ""
    assert "'Ann@acme.example'" in why and "'cy@acme.example'" in why
    here = [_row("Ann@acme.example"), _row(revocation.SCIM_PREFIX + "cy@acme.example")]
    assert ar.refusal(rows, ["acme"], [], here) is None
    # What the absorb copies or leaves behind never refuses.
    assert ar.refusal([_row("acme/user:u-1"), _row("globex/user:u-1")], ["acme"], [], []) is None


def test_the_refusal_names_every_subject_and_offers_the_wait_only_when_each_lapses() -> None:
    lapsing = [_row(f"p{i}@acme.example") for i in range(8)]
    why = ar.refusal(lapsing, ["acme"], [], []) or ""
    assert "8 subject(s)" in why and all(f"'p{i}@acme.example'" in why for i in range(8))
    assert "wait until the source's revocations lapse" in why
    never = _row(revocation.SCIM_PREFIX + "q@acme.example", expires_at=datetime(2105, 12, 31))
    assert "wait" not in (ar.refusal([*lapsing, never], ["acme"], [], []) or "")


def test_a_carried_row_that_names_no_org_or_bot_leaves_its_reason_and_revoker() -> None:
    """This deployment's org admins list a row that names no org, and its revoker may be a
    person of an org the absorb leaves behind."""
    kept = dict(reason="left", revoked_by="human:ann@acme.example")
    rows = [
        _row(_TOKEN, **kept),
        _row(revocation.CUTOFF_PREFIX + "bob@acme.example", _AT, **kept),
        _row("acme/user:u-1", **kept),
        _row("sa:acme-ci", **kept),
        _row("globex/user:u-1", **kept),
    ]
    got = {r.key: (r.reason, r.revoked_by) for r in ar.carried(rows, ["acme"], ["ACME-CI"])}
    assert got == {
        _TOKEN: ("", ""),
        revocation.CUTOFF_PREFIX + "bob@acme.example": ("", ""),
        "acme/user:u-1": ("left", "human:ann@acme.example"),
        "sa:acme-ci": ("left", "human:ann@acme.example"),
    }


def test_a_carried_revocation_over_one_held_here_keeps_both() -> None:
    theirs = _row("sa:acme-ci", None, expires_at=_AT, version=9, reason="leaked")
    ours = _row("sa:acme-ci", _AT, expires_at=_LATER, version=3, reason="rotated")
    got = ar.union(theirs, ours)
    assert got.issued_before is None  # outright, as the source's is
    assert got.expires_at == _LATER
    assert got.version == 9
    assert got.reason == "rotated"  # this deployment's own record of the key
    assert ar.union(theirs, None) == theirs
    # One held here that covers the source's stays as it is, its version too.
    covering = _row("sa:acme-ci", None, expires_at=_LATER, version=3)
    assert ar.union(theirs, covering) is covering
    later = ar.union(_row("k", _LATER, version=1), _row("k", _AT, version=4))
    assert (later.issued_before, later.version) == (_LATER, 5)


class _Recorder:
    """A ClickHouse client that answers every read with no rows and records the settings
    each one sends."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, object]] = []

    def query(self, sql: str, parameters: object = None, settings: object = None) -> object:
        self.sent.append((sql, settings))
        return SimpleNamespace(result_rows=[])


def test_the_revocation_reads_send_the_condition_cache_off() -> None:
    """The reads that decide which revocations land here, and whether the absorb refuses,
    are decision statements (`ch.decision_settings`): a short answer from the query
    condition cache would leave a revocation behind."""
    src, dst = _Recorder(), _Recorder()
    assert ar.ch_rows(src, "loom") == []
    assert ar._newest(src, "loom", ["k1", "k2"]) == {}
    assert ar.ch_bots(src, "loom", ["acme"], []) == []
    assert len(src.sent) == 3
    assert [settings for _, settings in src.sent] == [{"use_query_condition_cache": 0}] * 3
    # The names other orgs' bots hold here, which `ch_bots` and `bot_filter` leave out.
    assert cc.held_bots(dst, "loom", ["acme"]) == []
    assert [settings for _, settings in dst.sent] == [{"use_query_condition_cache": 0}]
