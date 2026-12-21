"""Each row of the surface census (`tests/unit/new_op_roles.json`) refuses a caller below
its role and a caller outside its scope, against a server that requires a bearer.

The caller below the role holds the next role down on the row's scope; an op a viewer may
call has none. The caller outside the scope holds the op's own role where the scope does
not reach: another namespace of the org (`namespace`), another org (`org`), no bearer at
all (`deployment`), or a person's token where a worker subject's claim is asked for
(`worker`). Each answers `_REFUSAL[...]`, unless `_REFUSES_AS` names the op with the
answer it gives and why. A row addressed only by an org-wide id is asked, whatever its
scope, by a token of the org on namespace B at the row's own role, which the gate admits:
it answers that caller for a real row of namespace A as it answers a random id, below 500
and with the same status, code and answer, but for the fields the caller sent.

Bodies are built from each op's input model (`tests/integration/_payloads.py`), or taken
from `_PAYLOADS`; a body the server refuses as invalid fails the case, since validation
runs before the gate and would hide it. Every call is in a fresh org, purged after the
session, so a write a gate failed to refuse lands nowhere else.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest

from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport import gates
from tests.integration._payloads import _post, _synth_payload, phantom_seed, unsent
from tests.integration._resources import auth_on_sync, unique_org

ROOT = Path(__file__).resolve().parents[2]
ROWS: list[dict[str, Any]] = json.loads((ROOT / "tests/unit/new_op_roles.json").read_text())

# The answer each kind of caller gets, unless the op is in `_REFUSES_AS`.
_REFUSAL: dict[str, tuple[int, str]] = {
    "below": (403, gates.ROLE_REFUSAL_CODE),
    "namespace": (403, gates.ROLE_REFUSAL_CODE),
    "org": (403, gates.ROLE_REFUSAL_CODE),
    "deployment": (401, "AUTH_INVALID"),
    "worker": (409, "CLAIM_LOST"),
}
# Op → (status, code, fields of the answer, why), for an op whose outside caller is
# answered another way.
_REFUSES_AS: dict[str, tuple[int, str, dict[str, Any], str]] = {
    "knowledge.source.worker.claim": (
        200,
        "",
        {"status": "none"},
        "a claim names no source: anyone but its assigned worker is answered as for none",
    ),
}
# Op → the fields that make the body built from its input model one the op accepts: a list
# the model wants filled, a field with a pattern, or a field the builder leaves out.
_PAYLOADS: dict[str, dict[str, Any]] = {
    "code.repo.remove_all": {"namespaces": ["canary"]},
    "cost.summary": {"from_date": "2026-01-01", "to_date": "2026-01-02"},
    "knowledge.bulk_add": {"entries": [{"content": "canary", "source_uri": "doc://canary"}]},
    # A fresh id: the role gate refuses a writer before any job is read.
    "knowledge.ingest_retry": {"ingestion_id": str(uuid.uuid4())},
    "knowledge.query": {"datasets": [{"source_uri": "doc://canary.csv", "dataset_id": "canary"}]},
    "knowledge.query_history.add": {"databases": ["canary"]},
    "knowledge.reports.request_removal": {
        "target": {"source_uri": "doc://canary"},
        "remove_what": "item",
    },
    # A dry run the mode check accepts; the gate refuses it before the handler reads the id.
    "knowledge.source.import_archive": {
        "name": "chat",
        "dry_run": True,
        "upload_ids": [str(uuid.uuid4())],
    },
    "knowledge.source.worker.claim": {"readers": ["canary"], "profile_digests": ["a" * 64]},
    "knowledge.source.worker.put": {"text_sha256": "a" * 64, "mime_type": "text/plain"},
    "knowledge.source.worker_assign": {"selection": "listed", "items": [{"id": "canary"}]},
    "live.source.approve": {"digest": "a" * 64},
    "memory_schema.register": {"fields": [{"name": "canary"}]},
    "tracker.source.add": {"namespaces": [{"namespace": "qa-canary"}]},
}


@dataclass(frozen=True)
class Ctx:
    """The org the census calls in, its two namespaces and the token minter."""

    base: str
    org: str
    ns_a: str
    ns_b: str
    mint: Callable[..., str]

    def token(
        self, role: str, *, namespaces: list[str], org: str = "", person: bool = False
    ) -> str:
        return self.mint(
            org=org or self.org,
            namespaces=namespaces,
            roles=[role],
            subject=f"census-{role}-{uuid.uuid4().hex[:6]}",
            is_service_account=not person,
        )


def _erasure_of_a_session(ctx: Ctx) -> dict[str, Any]:
    """An erasure of one session of namespace A, asked by its admin."""
    admin = ctx.token("admin", namespaces=[ctx.ns_a], person=True)
    scope = json.dumps({"namespace": ctx.ns_a, "session_id": f"s-{uuid.uuid4().hex[:8]}"})
    body = {"org": ctx.org, "scope_type": "session", "scope_value": scope, "requester": "census"}
    r = _post(ctx.base, admin, "erasure.request", body)
    assert r.status_code == 200, r.text
    return {"erasure_id": r.json()["erasure_id"]}


# Op → a body naming a real row of namespace A, for a row addressed only by an org-wide id.
_SEEDS: dict[str, Callable[[Ctx], dict[str, Any]]] = {"erasure.status": _erasure_of_a_session}


@pytest.fixture(scope="module", autouse=True)
def _server_requires_a_bearer(control_plane_url: str) -> None:
    """The census checks refusals: a server that admits a call with no bearer refuses
    nothing, so the file skips there (the numbered integration parts run with auth off)."""
    if not auth_on_sync(control_plane_url):
        pytest.skip("the server admits a call without a bearer: run with LOOM_AUTH_REQUIRED=true")


@pytest.fixture(scope="module")
def census_org() -> tuple[str, str, str]:
    """One fresh org for the module's calls, and its two namespaces."""
    suffix = uuid.uuid4().hex[:6]
    return unique_org("op-roles"), f"roles-a-{suffix}", f"roles-b-{suffix}"


@pytest.fixture
def ctx(
    control_plane_url: str, census_org: tuple[str, str, str], mint_test_token: Callable[..., str]
) -> Ctx:
    """The module's org and namespaces, with the suite's minter of tokens the server trusts."""
    return Ctx(control_plane_url, *census_org, mint_test_token)


def _body(ctx: Ctx, op: str) -> dict[str, Any]:
    """The body built from the op's input model, pointing at namespace A, with `_PAYLOADS`."""
    model = OPERATIONS_BY_NAME[op].input_model
    built = _synth_payload(model, seed=phantom_seed(ctx.org, ctx.ns_a), namespace=ctx.ns_a)
    assert built is not None or op in _PAYLOADS, f"{op}: no body is built; add it to _PAYLOADS"
    return {**(built or {"org": ctx.org, "namespace": ctx.ns_a}), **_PAYLOADS.get(op, {})}


def _answer(r: httpx.Response) -> tuple[int, str]:
    try:
        detail = r.json().get("detail")
    except ValueError:
        detail = None
    return r.status_code, str(detail.get("code", "")) if isinstance(detail, dict) else ""


def _send(ctx: Ctx, token: str | None, op: str, body: dict[str, Any]) -> httpx.Response:
    if token is not None:
        return _post(ctx.base, token, op, body)
    with httpx.Client(base_url=ctx.base, timeout=30.0) as c:
        return c.post(f"/v1/{op}", json=body)


def _checked(op: str, caller: str, r: httpx.Response) -> tuple[int, str]:
    """The answer, failed at once when the body, not the gate, was refused."""
    assert r.status_code != 422, f"{op} ({caller}): the body was refused; fix it in _PAYLOADS"
    return _answer(r)


def _below(ctx: Ctx, row: dict[str, Any]) -> str | None:
    """A token one role below the row's, on its scope; None for an op a viewer calls."""
    role = Role[row["required_role"].upper()]
    if role == Role.VIEWER:
        return None
    lower = max(r for r in Role if r < role).name.lower()
    every = row["scope"] in ("org", "deployment")
    return ctx.token(lower, namespaces=["*"] if every else [ctx.ns_a])


def _answers_as_missing(ctx: Ctx, row: dict[str, Any], body: dict[str, Any]) -> None:
    """A token of the org on namespace B, at the row's role, passes the gate of an op an
    org-wide id alone addresses; the handler answers it for a real row of namespace A as for
    a random id, and with no error of its own."""
    op = row["op"]
    assert op in _SEEDS, f"{op}: add the body naming a real row to _SEEDS"
    token = ctx.token(row["required_role"], namespaces=[ctx.ns_b])
    seeded = _SEEDS[op](ctx)
    real = {**body, **seeded}
    random = {**real, **{k: str(uuid.uuid4()) for k in seeded}}
    seen, missing = _send(ctx, token, op, real), _send(ctx, token, op, random)
    answer = _checked(op, "namespace", missing)
    assert answer[0] < 500 and answer != _REFUSAL["namespace"], (op, missing.text[:300])
    assert _checked(op, "namespace", seen) == answer, op
    assert unsent(seen, seeded) == unsent(missing, seeded), op


def _outside(ctx: Ctx, row: dict[str, Any]) -> tuple[str, str | None]:
    """The scope's outside caller, at the row's own role: (its `_REFUSAL` key, its token)."""
    role, scope = row["required_role"], row["scope"]
    if scope == "namespace":
        return scope, ctx.token(role, namespaces=[ctx.ns_b])
    if scope == "org":
        return scope, ctx.token(role, namespaces=["*"], org=unique_org("op-roles-other"))
    if scope == "deployment":
        return scope, None
    if scope == "worker":
        return scope, ctx.token(role, namespaces=[ctx.ns_a], person=True)
    pytest.fail(f"{row['op']}: add the refusal a {scope} row's outside caller gets to _REFUSAL")


@pytest.mark.parametrize("row", ROWS, ids=[row["op"] for row in ROWS])
def test_a_caller_below_the_role_or_outside_the_scope_is_refused(
    ctx: Ctx, row: dict[str, Any]
) -> None:
    op = row["op"]
    body = _body(ctx, op)
    below = _below(ctx, row)
    if below is not None:
        assert _checked(op, "below", _send(ctx, below, op, body)) == _REFUSAL["below"], op
    if row["id_addressed"]:
        _answers_as_missing(ctx, row, body)
        return
    caller, token = _outside(ctx, row)
    r = _send(ctx, token, op, body)
    if op in _REFUSES_AS:
        status, code, fields, _why = _REFUSES_AS[op]
        assert _checked(op, caller, r) == (status, code), op
        assert fields.items() <= r.json().items(), (op, r.text[:300])
        return
    assert _checked(op, caller, r) == _REFUSAL[caller], op
