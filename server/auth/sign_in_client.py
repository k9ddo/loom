"""Which sign-in minted a person's token: the dashboard's, or any other.

The dashboard mints its tokens in three places: the identity provider's sign-in
(`oauth._dashboard_signed_in`), the password sign-in (`POST /v1/auth/login`) and self
sign-up. Each writes the claim `cl` with the one value `dashboard`, and no other mint
writes it: a CLI login, a service token, an agent's token and every token minted from
another token carry none. A token without it is no dashboard session, so a token an
earlier server minted reads as none until the person signs in again.

The claim says how a token was minted, not which program holds it: a program given a
dashboard token, or a person's password to mint one, reads as that person's dashboard.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo

CLAIM: Final = "cl"
DASHBOARD: Final = "dashboard"


def is_dashboard_session(auth: AuthInfo | None) -> bool:
    """Whether `auth` is a token the dashboard's sign-in minted, used by its own person: a
    call that acts for someone else is not."""
    return auth is not None and auth.sign_in_client == DASHBOARD and not auth.impersonated_by
