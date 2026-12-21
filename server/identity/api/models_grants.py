"""Per-namespace RBAC grants — wire models.

The auth path consults `loom.namespace_grants` as a fallback when a
JWT's blanket role can't satisfy an op's `required_role`. This module
models the wire ops that manage the grants themselves and the invitations
that lead to one; `ops_grants.py` declares each op and the role it needs.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from server.operations.base import GrantRoleStr
from server.operations.read_projection import ProjectedRow
from server.operations.reply_shape import ReplyResume

GrantStatusStr = Literal["active", "pending"]


class GrantsCreateInput(BaseModel):
    org: str
    namespace: str
    # A login handle, an email (it admits an account once that email is verified: an SSO
    # account's or a linked one's), or a service-account `sub` claim.
    subject: str
    # `viewer`, `writer` or `admin`; a code namespace takes only `viewer` (reader) and
    # `admin` (maintainer).
    role: GrantRoleStr
    # Ignored under auth: the server stamps the authenticated caller. Honoured
    # only with auth off (dev), where no caller exists.
    granted_by: str = "admin"
    # The table replaces on (org, namespace, subject), so a
    # create below the subject's current active role would lower it silently.
    # Default refuses that with 409 GRANT_WOULD_DOWNGRADE; `replace=true` is
    # the explicit "yes, lower it". Same-role re-creates and upgrades never
    # need it.
    replace: bool = False


class GrantsCreateOutput(BaseModel):
    org: str
    namespace: str
    # The subject as the request spelled it (the row is stored under the login handle
    # of the account whose verified email it is, else as spelled).
    subject: str
    # The role now active for the subject.
    role: GrantRoleStr
    # When the grant row was written (UTC).
    granted_at: datetime


class GrantsListInput(ReplyResume):
    org: str
    namespace: str
    # Rows per page, one per person, newest grant first; 1 to 500.
    limit: int = Field(default=100, ge=1, le=500)
    # Resume after the previous page on the same namespace; unset for the first page.
    cursor: str | None = None
    # The output fields the caller reads (a whitelist
    # resolved against the row model; an unknown name is a 422); unset, every
    # field. Every list operation is projectable.
    fields: list[str] | None = Field(default=None, fail_fast=True)


class _GrantEntry(ProjectedRow):
    subject: str
    role: GrantRoleStr
    status: GrantStatusStr = "active"
    # When the user has requested elevation (writer/admin) on a gated
    # namespace, `pending_role` carries what they're queued for. Their
    # base `role` (typically viewer) is what they can do TODAY. UI
    # renders both: "alice (viewer · requesting writer)".
    pending_role: GrantRoleStr | None = None
    pending_since: datetime | None = None
    granted_at: datetime
    granted_by: str
    # The person's other spellings whose rows folded onto
    # this one (a login handle's verified email, or the reverse).
    also: list[str] = Field(default_factory=list)


class GrantsListOutput(BaseModel):
    # Live grants on the namespace, active and pending (revoked ones excluded), newest
    # first; one row per person, their other spellings in `also`.
    rows: list[_GrantEntry]
    # Pass as `cursor` for the next page; None when this page is the last.
    next_cursor: str | None = None
    # True when more people follow this page (`next_cursor` is set).
    truncated: bool = False


class GrantsPendingForMeInput(ReplyResume):
    org: str
    # At most this many requests, newest first; 1 to 2,000.
    limit: int = Field(default=500, ge=1, le=2000)


class _PendingForMeEntry(BaseModel):
    namespace: str
    kind: str = "memory"
    subject: str
    current_role: GrantRoleStr
    requested_role: GrantRoleStr
    pending_since: datetime | None = None
    # False when the namespace has no admin, so the request waits on the org's admins.
    has_admin: bool = True


class GrantsPendingForMeOutput(BaseModel):
    """The approvals a caller can act on, org-wide, in one call.

    The newest pending requests, up to `limit`, in the namespaces they administer and,
    for an org admin, in the namespaces nobody administers that the gate admits them to
    as an admin."""

    # Pending join or elevation requests the caller can decide, newest first; empty for an
    # anonymous caller.
    rows: list[_PendingForMeEntry]


class GrantsRevokeInput(BaseModel):
    org: str
    namespace: str
    # Whose grant to revoke: a login handle, an email or a service-account `sub`; the
    # person's row under each verified spelling goes, and a pending request is rejected.
    # An address no verified account holds that never held a row here takes the rows of
    # the unverified accounts naming it.
    subject: str


class GrantsRevokeOutput(BaseModel):
    # True when any of the subject's grant rows was found and revoked; false when it had none.
    revoked: bool
    # When the revoke was written (UTC); None when nothing was revoked.
    revoked_at: datetime | None = None


class GrantsApproveInput(BaseModel):
    """Approve (or reject) a pending grant request.

    A pending grant arrives from a self-join the namespace takes but does not grant at
    once (`server.identity.domain.join_policy`): a writer or admin join above the role
    the caller holds, and a viewer join where the rule resolves to approval (`approval`,
    or `inherit` on a private row or with `requires_approval=true`) or on a restricted
    row. An admin grants the role asked for with `decision="approve"`; `decision="reject"`
    drops the request, removing the row of a requester with no base access (as
    grants.revoke does) and keeping a member's role.
    """

    org: str
    namespace: str
    # Whose pending request to decide: an email or a service-account `sub` claim.
    subject: str
    # `approve` makes the requested (or overriding) role active; `reject` drops the request,
    # keeping any base role, or removes the row when the subject had no base access.
    decision: Literal["approve", "reject"] = "approve"
    # Approve with a different role than was asked for
    # (a maintainer request answered as reader). None = as asked.
    role: GrantRoleStr | None = None


class GrantsApproveOutput(BaseModel):
    # The subject as the request spelled it.
    subject: str
    namespace: str
    # The decision applied (echoes the request).
    decision: Literal["approve", "reject"]
    # The role approved (for `reject`, the role the request would have had); None when
    # no grant row existed for the subject.
    role: GrantRoleStr | None = None
    # When the decision was written (UTC).
    decided_at: datetime


class GrantsShareAgentInput(BaseModel):
    org: str
    # The calling agent's own namespace, the only one it may share.
    namespace: str
    # The agent of the same trust to share it with, as its control plane names it.
    # Not `agent`: clients fill that identity field from the caller.
    grantee: str
    # What that agent may do there: `viewer` reads, `writer` also writes.
    role: Literal["viewer", "writer"] = "viewer"


class GrantsShareAgentOutput(BaseModel):
    namespace: str
    # The subject the grant is stored under, `sa:<trust>:<agent>`.
    subject: str
    # The role now active for that agent.
    role: Literal["viewer", "writer"]
    # When the grant row was written (UTC).
    granted_at: datetime


class GrantsUnshareAgentInput(BaseModel):
    org: str
    # The calling agent's own namespace.
    namespace: str
    # The agent of the same trust whose grant there to revoke.
    grantee: str


class GrantsUnshareAgentOutput(BaseModel):
    # True when the agent held a grant and it was revoked.
    revoked: bool
    # When the revoke was written (UTC); None when nothing was revoked.
    revoked_at: datetime | None = None


class GrantsInviteInput(BaseModel):
    """Give a person a role on a namespace by login handle or email."""

    org: str
    namespace: str
    # The person to give `role`: a handle that owns an active namespace or holds a live grant,
    # or a verified email, is granted; any other email gets a link, or a grant under single
    # sign-on only; with no token, anyone else is granted as typed.
    to: str = Field(min_length=1, max_length=320)
    # `viewer`, `writer` or `admin`; a code namespace takes only `viewer` and `admin`.
    role: GrantRoleStr


class GrantsInviteOutput(BaseModel):
    # "granted": the grant is written under `subject`; "invited": no account holds the
    # email, and `link_path` opens the invitation.
    outcome: Literal["granted", "invited"]
    # The role given, as asked.
    role: GrantRoleStr
    # On "granted", the subject the grant is written under: the person's handle as stored
    # (a namespace's owner, or a grant's), or, when none holds it and sign-in is single sign-on
    # only or the request has no token, `to` as typed.
    subject: str = ""
    # On "invited": the invitation, for grants.cancel_invite.
    invite_id: str = ""
    # On "invited": the dashboard path that accepts it, its secret in the fragment. Returned
    # this once; Loom keeps only the secret's hash.
    link_path: str = Field(default="", repr=False)
    # On "invited": `link_path` on the server's public_base_url; "" when that is unset.
    url: str = Field(default="", repr=False)
    # On "invited": when the link stops working (UTC), `invite_ttl_seconds` after it was made.
    expires_at: datetime | None = None
    # True when the mail server took an email to `to`: the link, on "invited", or a notice
    # of the grant, on "granted" by a verified email. False when no one in the org holds the
    # address, the request has no token, the server sends no mail, a mail limit was reached
    # or the send failed.
    emailed: bool = False


class GrantsListInvitesInput(BaseModel):
    """List a namespace's open invitations."""

    org: str
    namespace: str
    # Links per page, newest first; 1 to 200.
    limit: int = Field(default=200, ge=1, le=200)
    # Resume after the previous page on the same namespace; unset for the first page.
    cursor: str | None = None


class _InviteEntry(BaseModel):
    invite_id: str
    # The address the invitation was made for.
    email: str
    role: GrantRoleStr
    created_by: str
    created_at: datetime
    expires_at: datetime
    # True when its maker does not stand behind the link now, so it admits nobody: their
    # grants no longer make them admin there, their account is disabled, or their subject
    # or tokens as old as the link are revoked. It stays listed until it is cancelled or
    # expires.
    stopped: bool = False


class GrantsListInvitesOutput(BaseModel):
    # The namespace's open links (not accepted, cancelled or expired), newest first.
    rows: list[_InviteEntry]
    # Pass as `cursor` for the next page; None when this page is the last.
    next_cursor: str | None = None
    # True when more open links follow this page (`next_cursor` is set).
    truncated: bool = False


class GrantsCancelInviteInput(BaseModel):
    """Cancel an open invitation, so its link admits nobody."""

    org: str
    namespace: str
    # The invitation, as grants.invite and grants.list_invites return it.
    invite_id: str = Field(min_length=1, max_length=64)


class GrantsCancelInviteOutput(BaseModel):
    # True when an open invitation was cancelled; false when none was open under the id.
    cancelled: bool


class GrantsAcceptInviteInput(BaseModel):
    """Accept an invitation link as the signed-in person."""

    org: str
    # The namespace the link names.
    namespace: str
    # The secret from the link's fragment.
    secret: str = Field(min_length=1, max_length=128, repr=False)


class GrantsAcceptInviteOutput(BaseModel):
    namespace: str
    # The caller's role on the namespace now: the invitation's or a higher one they held;
    # to its accepter opening the link again, the role they hold.
    role: GrantRoleStr
    # The namespace's kind (`memory`, `code`, `collection`, `tracker` or `qa` for a tracker
    # namespace, ...), so a client opens it where it is shown: a repository among
    # repositories, a tracker on its board.
    kind: str
