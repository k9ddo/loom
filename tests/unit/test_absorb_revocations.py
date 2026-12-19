"""The token revocations an absorb carries, leaves behind or refuses on
(`server/cli/absorb_revocations.py`)."""

from __future__ import annotations

from datetime import datetime

import pytest

from server.auth import revocation
from server.cli import absorb_revocations as ar

_AT = datetime(2026, 1, 1)
_LATER = datetime(2026, 6, 1)
_OA = revocation.CUTOFF_PREFIX + revocation.ORG_ADMIN_PREFIX
_TOKEN = "0123456789abcdef0123456789abcdef"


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
        # A cutoff naming neither ends tokens the source minted, which do not verify here.
        (revocation.CUTOFF_PREFIX + "bob@acme.example", _AT, False),
        ("bob@acme.example", _AT, False),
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
    assert "2 subject(s)" in why and "'ann@acme.example'" in why and "'cy@acme.example'" in why
    assert "loom revoke-token --subject" in why
    # Revoked here outright, on its own key or SCIM's in any case, each clears; a cutoff
    # here does not, as a token minted after it stays valid.
    here = [_row("ann@acme.example"), _row(revocation.SCIM_PREFIX + "CY@acme.example", _AT)]
    assert "'cy@acme.example'" in (ar.refusal(rows, ["acme"], [], here) or "")
    here[1] = _row("cy@acme.example")
    assert ar.refusal(rows, ["acme"], [], here) is None
    # What the absorb copies or leaves behind never refuses.
    assert ar.refusal([_row("acme/user:u-1"), _row("globex/user:u-1")], ["acme"], [], []) is None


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
