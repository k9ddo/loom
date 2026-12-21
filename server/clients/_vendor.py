"""What the knowledge-source clients share: their errors, the mapping from an HTTP
answer to one, a JSON request, a bearer GET, a token exchange and a size-capped body read.

Errors carry the HTTP status, never the vendor's response body, which can name
documents, people or the vendor's own hosts. A rate limit raises `RateLimited`, a
refused credential `CredentialRefused`, an id the credential cannot see `NotFound`,
a body over the caller's size bound or an export over the vendor's own `TooLarge`, a
request that got no answer `Unreachable`, a redirect `Redirected`, and any other
failure `VendorError`. An answer that is no success is never read as data. Nothing
here retries: the sync worker's next pass is the retry.

A 403 that says the upstream's admin turned its API off raises `CredentialRefused` as any
other 403 does, and is also noted for the scope a sync turn or a check opened
(`watching`): the turn then stops with no retry, and the check names the API, never the
credential (`disabled`).

Every request but a token exchange draws from the upstream budget of the scope its
entry point opened before it is sent, and reports its answer's rate-limit headers
(`server.clients.upstream_draw`); a refused draw is `RateLimited`.

Each helper takes the `httpx.AsyncClient` to send with, so a client module keeps
its own `get_client` name and a test replaces it there.
"""

from __future__ import annotations

import asyncio
import contextvars
import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

import httpx

from server.clients import upstream_draw
from server.clients._checked_access import CheckedAccess, Credential
from server.core.capped_body import read_capped
from server.core.upstream_budget import Declared
from server.settings import settings


class VendorError(RuntimeError):
    """`status` is the HTTP status the vendor answered, 0 when it gave none (a
    network error, a body that is not JSON, a bound passed here)."""

    def __init__(self, message: str, *, status: int = 0) -> None:
        super().__init__(message)
        self.status = status

    @property
    def refused(self) -> bool:
        """The vendor refused this request (a 4xx), as opposed to failing to answer."""
        return 400 <= self.status < 500

    @property
    def failure_dependency(self) -> str | None:
        """`upstream` when the vendor did not answer (no status, or a 5xx), so a background
        pass holds rather than charge the item; None for an answer about the request."""
        return "upstream" if self.status == 0 or self.status >= 500 else None


class RateLimited(VendorError):
    pass


class Unreachable(VendorError):
    """No answer came back (a network error): a later try may pass."""


class CredentialRefused(VendorError):
    pass


class NotFound(VendorError):
    pass


class TooLarge(VendorError):
    failure_dependency = None  # the item's own size, with or without a status


class Redirected(VendorError):
    """The vendor answered a redirect, and no request went to the address it names.
    `location` is that address in absolute form; the message never holds it."""

    def __init__(self, message: str, *, status: int, location: str) -> None:
        super().__init__(message, status=status)
        self.location = location


# The `reason` (or `status`) an error body gives a 403 that is a rate limit, not a
# refusal; compared lower-cased.
_RATE_LIMIT_REASONS = {
    "ratelimitexceeded",
    "userratelimitexceeded",
    "dailylimitexceeded",
    "quotaexceeded",
    "rate_limit_exceeded",
    "resource_exhausted",
}


# The reason a 403 gives an export past the store's own size limit: the file is too
# large, the credential is not refused.
_TOO_LARGE_REASONS = {"exportsizelimitexceeded"}

# The reasons (lower-cased `error.errors[].reason` or `error.status`) an upstream answers
# a 403 with when its admin turned the API off for the project or account. No rate-limit
# reason: `_rate_limited` reads a 403 first.
_DISABLED_REASONS = frozenset({"accessnotconfigured", "service_disabled"})
# What an admin does about a disabled API, when the upstream's mapping names nothing else.
# A sync request releases a source of every credential mode; a check releases only one
# whose probe reads the API the turns call.
DEFAULT_ACTION = (
    "Ask an admin of the upstream account to turn the API back on, then sync the source now."
)


@dataclass(frozen=True, slots=True)
class Disabled:
    """An upstream's answer that its API is turned off."""

    reason: str  # the matched reason, lower-cased, at most 64 characters
    action: str  # what an admin does, at most 200 characters


# The disabled answers noted in the scope `watching` opened; None outside one. A list, so
# the tasks a turn or a probe starts note into the scope they were started in.
_SIGNAL: contextvars.ContextVar[list[Disabled] | None] = contextvars.ContextVar(
    "loom_upstream_disabled", default=None
)


@contextmanager
def watching() -> Iterator[None]:
    """A scope whose upstream answers that an API is turned off are noted (`disabled`):
    one sync turn, one check or one probe of a request."""
    token = _SIGNAL.set([])
    try:
        yield
    finally:
        _SIGNAL.reset(token)


def note_disabled(found: Disabled) -> None:
    """Note a disabled answer in the current scope; nothing outside `watching`."""
    if (noted := _SIGNAL.get()) is not None:
        noted.append(found)


def disabled() -> Disabled | None:
    """The first disabled answer noted in the current scope; None when none was."""
    noted = _SIGNAL.get()
    return noted[0] if noted else None


def _error_reasons(resp: httpx.Response) -> set[str]:
    """The lower-cased `error.errors[].reason` and `error.status` of an error body, or
    an OAuth token endpoint's `error` string."""
    try:
        error = resp.json().get("error")
    except (ValueError, AttributeError):
        return set()
    if isinstance(error, str):
        return {error.lower()} if error else set()
    if not isinstance(error, dict):
        return set()
    reasons = {str(e.get("reason") or "") for e in error.get("errors") or [] if isinstance(e, dict)}
    reasons.add(str(error.get("status") or ""))
    return {r.lower() for r in reasons if r}


def _rate_limited(resp: httpx.Response) -> bool:
    """A 429, or a 403 whose error reason is a rate limit rather than a refusal."""
    return resp.status_code == 429 or (
        resp.status_code == 403 and bool(_error_reasons(resp) & _RATE_LIMIT_REASONS)
    )


async def draw(what: str, documented: Declared | None = None) -> None:
    """One call from the scope's upstream budget; RateLimited when it refuses."""
    try:
        await upstream_draw.draw(documented=documented)
    except upstream_draw.BudgetDenied as e:
        raise RateLimited(f"{what}: rate_limited", status=429) from e


async def observe(
    resp: httpx.Response, headers: httpx.Headers, documented: Declared | None = None
) -> None:
    """Report an answer to the budget; a 403 that is a rate limit counts as a 429."""
    status = 429 if _rate_limited(resp) else resp.status_code
    await upstream_draw.observed(status, headers, documented=documented)


def raise_for_status(resp: httpx.Response, what: str) -> None:
    """The error an answer of 400 or more stands for; nothing for a success."""
    status = resp.status_code
    if _rate_limited(resp):
        raise RateLimited(f"{what}: rate_limited", status=status)
    if status == 403:
        reasons = _error_reasons(resp)
        if reasons & _TOO_LARGE_REASONS:
            raise TooLarge(f"{what}: export_too_large", status=status)
        if hit := reasons & _DISABLED_REASONS:
            note_disabled(Disabled(min(hit)[:64], DEFAULT_ACTION))
    if status in (401, 403):
        raise CredentialRefused(f"{what}: http_{status}", status=status)
    if status == 404:
        raise NotFound(f"{what}: http_404", status=404)
    if status >= 400:
        raise VendorError(f"{what}: http_{status}", status=status)


def raise_unless_success(resp: httpx.Response, what: str) -> None:
    """The error any answer that is no success stands for: `raise_for_status`'s for 400
    or more, `Redirected` for a redirect, VendorError for any other."""
    raise_for_status(resp, what)
    if resp.is_success:
        return
    message = f"{what}: http_{resp.status_code}"
    if resp.has_redirect_location:
        location = str(resp.url.join(resp.headers["Location"]))
        raise Redirected(message, status=resp.status_code, location=location)
    raise VendorError(message, status=resp.status_code)


def json_object(body: bytes, what: str) -> dict[str, Any]:
    """A body, which must be a JSON object."""
    try:
        data = json.loads(body)
    except ValueError:
        raise VendorError(f"{what}: body is not JSON") from None
    if not isinstance(data, dict):
        raise VendorError(f"{what}: body is not an object")
    return data


async def request_json(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    what: str,
    *,
    checked: CheckedAccess | None = None,
    max_bytes: int | None = None,
    documented: Declared | None = None,
    **kw: Any,
) -> dict[str, Any]:
    """One request (`kw` goes to `client.request`) and its JSON object answer, drawn at
    the upstream's `documented` rate unless the source declares one."""
    await draw(what, documented)
    oversized = False
    try:
        if checked is None:
            resp = await client.request(method, url, **kw)
            headers = resp.headers
        else:
            async with asyncio.timeout_at(checked.deadline):
                request_headers = dict(kw.pop("headers", {}) or {})
                request_headers["Authorization"] = await checked.authorization(url)
                async with client.stream(
                    method, url, headers=request_headers, follow_redirects=False, **kw
                ) as resp:
                    body = await read_capped(
                        resp,
                        min(max_bytes, settings.knowledge_source_sync_max_file_bytes)
                        if max_bytes is not None
                        else settings.knowledge_source_sync_max_file_bytes,
                    )
                    headers = resp.headers
                await checked.check()
            oversized = body is None
            resp = httpx.Response(resp.status_code, content=body or b"")
    except httpx.RequestError as e:
        raise Unreachable(f"{what}: {type(e).__name__}") from e
    await observe(resp, headers, documented)
    if oversized:
        raise TooLarge(f"{what}: body exceeds the source size bound")
    raise_unless_success(resp, what)
    return json_object(resp.content, what)


async def bearer_get(
    client: httpx.AsyncClient,
    url: str,
    token: Credential,
    what: str,
    *,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """A GET with `token` as the bearer credential, and its JSON object answer."""
    checked = token if isinstance(token, CheckedAccess) else None
    headers = {} if checked is not None else {"Authorization": f"Bearer {token}"}
    return await request_json(
        client, "GET", url, what, headers=headers, params=params, checked=checked
    )


async def exchange_token(
    client: httpx.AsyncClient, url: str, what: str, **kw: Any
) -> dict[str, Any]:
    """A token endpoint's answer to a POST (`kw` goes to `client.post`), which holds
    an `access_token`. An identity provider's token endpoint is no source's upstream:
    it draws nothing."""
    try:
        resp = await client.post(url, **kw)
    except httpx.RequestError as e:
        raise Unreachable(f"{what}: {type(e).__name__}") from e
    # A token endpoint answers an unknown or revoked credential with a 400 too.
    if resp.status_code == 400:
        raise CredentialRefused(f"{what}: http_400", status=400)
    raise_unless_success(resp, what)
    answer = json_object(resp.content, what)
    token = answer.get("access_token")
    if not isinstance(token, str) or not token:
        raise VendorError(f"{what}: no access_token in the answer")
    return answer


async def get_capped(
    client: httpx.AsyncClient,
    url: str,
    token: Credential | None,
    what: str,
    *,
    max_bytes: int,
    params: dict[str, Any] | None = None,
) -> bytes:
    """The body of a GET with `token` as the bearer credential (None sends no
    `Authorization`), read up to `max_bytes`; TooLarge past it."""
    await draw(what)
    if isinstance(token, CheckedAccess):
        try:
            async with asyncio.timeout_at(token.deadline):
                headers = {"Authorization": await token.authorization(url)}
                async with client.stream(
                    "GET", url, headers=headers, params=params, follow_redirects=False
                ) as resp:
                    body = await read_capped(resp, max_bytes)
                    answered = resp.headers
                await token.check()
            checked = httpx.Response(resp.status_code, content=body or b"")
            await observe(checked, answered)
            if body is None:
                raise TooLarge(f"{what}: over {max_bytes} bytes")
            raise_unless_success(checked, what)
            return body
        except httpx.RequestError as e:
            raise Unreachable(f"{what}: {type(e).__name__}") from e
    headers = {} if token is None else {"Authorization": f"Bearer {token}"}
    try:
        async with client.stream("GET", url, headers=headers, params=params) as resp:
            if resp.status_code >= 400:
                await resp.aread()  # the error body tells a rate limit from a refusal
            await observe(resp, resp.headers)
            raise_unless_success(resp, what)
            body = await read_capped(resp, max_bytes)
    except httpx.RequestError as e:
        raise Unreachable(f"{what}: {type(e).__name__}") from e
    if body is None:
        raise TooLarge(f"{what}: over {max_bytes} bytes")
    return body
