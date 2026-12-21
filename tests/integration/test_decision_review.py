"""Review records of decisions on the real schema: each person's memory.verify of a
decision is a record, `confirmation` is folded from the records on every read and
`verified_by` is their projection (the earliest person other than the writer, at the
newest confirmation's time); a repeat writes no record; a revoke clears what stands; a
steward's review is recorded the same way; `include_reviews` serves the records in order
with a correction's texts; decision.review confirms and withdraws, read back with the
review actions it offers; a service account's confirm is a process check it cannot
withdraw; a user erasure leaves each attestation the user made, on a decision or another
writer's memory, by `<erased>` at its time, and a service account's check as a process
check, in the Postgres authority's head and journal rows too; a person
corrects a meeting decision, marks it wrong and reopens it, and the extractor's re-mine
neither writes the meeting's wording back nor brings the marked quote back; a mark
withdrawn at once reopens the decision; and the record store's keyset pages and pair reads
name each decision once. A meeting decision no
person confirmed reads as a lead (`use_guidance`) by id and on the queue until a person
confirms it, and knowledge.inspect counts it unconfirmed; a reviewer's confirmed correction
passes `reviewed_only`, and a writer's correction of a decision they recorded under the
extractor's identity does not. A decision marked wrong is purged by a privacy removal of
its meeting, stays marked through a restorable delete, a restore and a re-mine, is
retired once its mark is withdrawn, and a kept one marked wrong is purged by a later
privacy removal. A legal hold's release keeps it marked when it carries out a held
retirement and purges it when it carries out a held privacy removal. An edge the
uploader's erasure stamped keeps its cause through a mark, a withdraw and the review leg,
and the next pass purges the decision.

The decisions are written and read over HTTP; the meeting, its mining and the store's
statements run in-process. Runs under both authorities (the `integration-postgres` job
names the file). Skips without LOOM_BASE_URL and LOOM_CH_HOST.
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.memory.domain.lineage import EXTRACTOR_AGENT, citation_prefix
from tests.integration import _lineage as lineage
from tests.integration._eventually import wait_until
from tests.integration._resources import unique_org

AGENT = "planner"
DECISION = {
    "agent": AGENT,
    "category": "deploy",
    "scenario": "which runner image the deploy job uses",
    "reasoning": "The runner image drifted twice this month.",
    "alternatives": ["float on the latest tag"],
}
ANA, BO, WRITER, VIC = "ana@loom.test", "bo@loom.test", "wren@loom.test", "vic@loom.test"
UPLOADER = "u-upload"


def _person(org: str, ns: str, subject: str, role: str = "writer") -> str:
    """A signed-in person's token: a service account's verify is a process check."""
    from server.auth.jwt import mint_token

    return mint_token(
        subject=subject,
        org=org,
        namespaces=[ns],
        roles=[role],
        ttl_seconds=600,
        is_service_account=False,
    )


class _Team:
    def __init__(self, url: str, label: str) -> None:
        self.url = url
        self.org, self.ns = unique_org(label), f"rev-{uuid.uuid4().hex[:8]}"
        self.base = {"org": self.org, "namespace": self.ns}
        self.lead = _person(self.org, self.ns, "lead@loom.test", "admin")
        self.tokens = {s: _person(self.org, self.ns, s) for s in (ANA, BO, WRITER)}

    def post(self, op: str, who: str | None = None, **body: Any) -> httpx.Response:
        token = self.tokens[who] if who else self.lead
        with httpx.Client(base_url=self.url, timeout=120.0) as c:
            return c.post(
                f"/v1/{op}",
                json={**self.base, **body},
                headers={"Authorization": f"Bearer {token}"},
            )

    def call(self, op: str, who: str | None = None, **body: Any) -> dict[str, Any]:
        r = self.post(op, who, **body)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return dict(r.json())

    def record(self, outcome: str) -> dict[str, Any]:
        """The writer's decision of DECISION's scenario, as memory.get serves it."""
        out = self.call("decision.record", WRITER, **DECISION, outcome=outcome)
        got = self.call("memory.get", WRITER, agent=AGENT, memory_key=out["memory_key"])
        return {**got, "memory_key": out["memory_key"]}

    def by_id(self, memory_id: str, **body: Any) -> dict[str, Any]:
        got = self.call("memory.get_by_id", ANA, memory_id=memory_id, **body)
        assert got["found"], got
        return got

    def review(self, who: str, row: dict[str, Any], action: str, **body: Any) -> dict[str, Any]:
        if action == "confirm":
            body.setdefault("if_match_sha256", row["content_sha256"])
        return self.call("decision.review", who, memory_id=row["memory_id"], action=action, **body)

    def verify(self, who: str, row: dict[str, Any], **body: Any) -> dict[str, Any]:
        return self.call(
            "memory.verify",
            who,
            memory_id=row["memory_id"],
            if_match_sha256=row["content_sha256"],
            **body,
        )


def _at(text: str) -> datetime:
    at = datetime.fromisoformat(text)
    return at if at.tzinfo else at.replace(tzinfo=UTC)


def test_two_people_confirm_and_the_first_is_projected(control_plane_url: str) -> None:
    """Fails when a second confirmation moves `verified_by`, when `confirmation.by` is not
    newest first, when `verified_at` is not the newest confirmation's second, when a
    repeat writes a record, or when a revoke leaves anything standing."""
    team = _Team(control_plane_url, "decision-review")
    row = team.record("pin the runner image by digest")
    assert row["confirmation"] == {
        "state": "unconfirmed",
        "by": [],
        "process_checked": False,
        "stale_review": False,
        "needs_evidence": False,
        "marked_wrong": None,
    }

    first = team.verify(ANA, row)
    assert (first["changed"], first["verified_by"]) == (True, f"human:{ANA}")
    second = team.verify(BO, row)
    assert second["verified_by"] == f"human:{ANA}"

    got = team.by_id(row["memory_id"], include_reviews=True)
    assert (got["verification"], got["verified_by"]) == ("human", f"human:{ANA}")
    confirmation = got["confirmation"]
    assert confirmation["state"] == "confirmed"
    assert [b["actor"] for b in confirmation["by"]] == [f"human:{BO}", f"human:{ANA}"]
    reviews = got["reviews"]
    assert [(r["action"], r["via"], r["actor"]) for r in reviews] == [
        ("confirm", "memory.verify", f"human:{ANA}"),
        ("confirm", "memory.verify", f"human:{BO}"),
    ]
    for r in reviews:
        assert (r["fields"], r["before"], r["after"], r["withdraws"]) == ([], None, None, "")
    assert [b["at"] for b in confirmation["by"]] == [reviews[1]["at"], reviews[0]["at"]]
    newest = _at(reviews[1]["at"]).replace(microsecond=0)
    assert _at(got["verified_at"]) == newest

    # The same person again: no record, and the attestation's time moves past every record.
    team.verify(ANA, row)
    again = team.by_id(row["memory_id"], include_reviews=True)
    assert len(again["reviews"]) == 2
    assert again["verified_by"] == f"human:{ANA}"
    assert _at(again["verified_at"]) > _at(reviews[1]["at"])

    def hit() -> dict[str, Any] | None:
        found = team.call("memory.search", ANA, query="runner image digest", agent=AGENT)
        hits = [h for h in found["results"] if h.get("memory_key") == row["memory_key"]]
        return hits[0] if hits else None

    assert wait_until(hit, description="the decision found")["use_guidance"]["review"] == "human"

    revoked = team.verify(BO, row, revoke=True)
    assert revoked["changed"] and revoked["verified_by"] == ""
    after = team.by_id(row["memory_id"], include_reviews=True)
    assert after["confirmation"]["state"] == "unconfirmed" and after["verified_by"] == ""
    assert [r["action"] for r in after["reviews"]] == ["confirm", "confirm", "cleared"]
    assert after["reviews"][2]["actor"] == f"human:{BO}"
    # Nothing stands now: a second revoke writes nothing.
    assert team.verify(BO, row, revoke=True)["changed"] is False
    assert len(team.by_id(row["memory_id"], include_reviews=True)["reviews"]) == 3


def test_two_people_confirming_at_once_both_stand(control_plane_url: str) -> None:
    """Fails when the confirmation that waited for the decision's review lease answers an
    error after its record is stored: it writes over the version the first wrote."""
    team = _Team(control_plane_url, "decision-review-race")
    row = team.record("pin the runner image by digest")
    with ThreadPoolExecutor(max_workers=2) as pool:
        answers = list(
            pool.map(
                lambda who: team.post(
                    "memory.verify",
                    who,
                    memory_id=row["memory_id"],
                    if_match_sha256=row["content_sha256"],
                ),
                (ANA, BO),
            )
        )
    assert [a.status_code for a in answers] == [200, 200], [a.text[:300] for a in answers]
    got = team.by_id(row["memory_id"], include_reviews=True)
    first = got["reviews"][0]["actor"]
    assert sorted(r["actor"] for r in got["reviews"]) == [f"human:{ANA}", f"human:{BO}"]
    assert got["verified_by"] == first
    assert _at(got["verified_at"]) == _at(got["reviews"][1]["at"]).replace(microsecond=0)


def test_a_stewards_review_of_a_decision_is_recorded(control_plane_url: str) -> None:
    """Fails when stewardship.review `confirmed` writes no `confirm` record or projects it
    at another time than its own second, when a repeat writes another, or when
    `needs_evidence` is not recorded and read."""
    team = _Team(control_plane_url, "decision-steward")
    row = team.record("pin the runner image by digest")
    team.call("namespace.register", owner_email="lead@loom.test")
    team.call("grants.create", subject=ANA, role="writer")
    target = {"target_kind": "memory", "target_key": row["memory_key"], "agent": AGENT}
    team.call("stewardship.assign", **target, steward=ANA, review_every_days=90)

    def review(result: str) -> None:
        team.call(
            "stewardship.review",
            ANA,
            **target,
            result=result,
            if_match_sha256=row["content_sha256"],
        )

    review("confirmed")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert _at(got["verified_at"]) == _at(got["reviews"][0]["at"]).replace(microsecond=0)
    review("confirmed")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert [(r["action"], r["via"], r["actor"]) for r in got["reviews"]] == [
        ("confirm", "stewardship.review", f"human:{ANA}")
    ]
    assert got["confirmation"]["state"] == "confirmed" and got["verified_by"] == f"human:{ANA}"

    review("needs_evidence")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert [r["action"] for r in got["reviews"]] == ["confirm", "cleared", "needs_evidence"]
    assert got["confirmation"]["state"] == "unconfirmed"
    assert got["confirmation"]["needs_evidence"] is True
    assert got["verified_by"] == ""


def test_people_confirm_and_withdraw_and_each_read_says_what_they_may_do(
    control_plane_url: str,
) -> None:
    """Fails when a withdraw does not hand `verified_by` to the next person who stands, when
    a read serves another set of review actions than the caller's, when a repeat writes a
    record, or when a viewer's `include_reviews` read serves a confirmer's note."""
    team = _Team(control_plane_url, "decision-review-op")
    row = team.record("pin the runner image by digest")
    offered = team.call("memory.get_by_id", ANA, memory_id=row["memory_id"])
    # The writer of the recorded decision stands behind it: marking it wrong needs an admin.
    assert (offered["review_actions"], offered["review_refusals"]) == (
        ["confirm", "correct"],
        {"reject": "admin_required"},
    )
    assert (offered["caller_participant"], offered["caller_review"]) == (False, "")

    a = team.review(ANA, row, "confirm", note="matches the runbook")
    assert (a["changed"], a["actor"], a["participant"]) == (True, f"human:{ANA}", False)
    assert a["confirmation"]["state"] == "confirmed"
    b = team.review(BO, row, "confirm")
    assert b["changed"] and team.by_id(row["memory_id"])["verified_by"] == f"human:{ANA}"
    again = team.review(BO, row, "confirm")
    assert (again["changed"], again["review_id"]) == (False, b["review_id"])

    mine = team.call("memory.get_by_id", BO, memory_id=row["memory_id"])
    assert (mine["review_actions"], mine["caller_review"]) == (["correct", "withdraw"], "confirm")

    team.review(ANA, row, "withdraw")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert got["verified_by"] == f"human:{BO}"
    assert [b["actor"] for b in got["confirmation"]["by"]] == [f"human:{BO}"]
    assert [(r["action"], r["via"]) for r in got["reviews"]] == [
        ("confirm", "decision.review"),
        ("confirm", "decision.review"),
        ("withdraw", "decision.review"),
    ]
    assert got["reviews"][2]["withdraws"] == a["review_id"]
    assert got["reviews"][0]["note"] == "matches the runbook"  # Ana writes the namespace
    # A viewer reads the records without the note, and the note nowhere in the answer.
    team.tokens[VIC] = _person(team.org, team.ns, VIC, "viewer")
    seen = team.post("memory.get_by_id", VIC, memory_id=row["memory_id"], include_reviews=True)
    assert seen.status_code == 200, seen.text
    first = seen.json()["reviews"][0]
    assert (first["actor"], first["note"]) == (f"human:{ANA}", ""), first
    assert "matches the runbook" not in seen.text
    assert team.review(ANA, row, "withdraw")["changed"] is False

    withdrawn = team.review(BO, row, "withdraw")
    assert withdrawn["confirmation"]["state"] == "unconfirmed"
    assert team.by_id(row["memory_id"])["verified_by"] == ""
    repeat = team.post("decision.review", BO, memory_id=row["memory_id"], action="withdraw")
    assert repeat.status_code == 200 and repeat.json()["changed"] is False


def test_a_service_accounts_confirm_is_a_process_check_it_cannot_withdraw(
    control_plane_url: str,
) -> None:
    """Fails when a service account's confirm is recorded as a person's, when its repeat
    writes another record, or when it may withdraw."""
    from server.auth.jwt import mint_token

    team = _Team(control_plane_url, "decision-review-bot")
    row = team.record("pin the runner image by digest")
    team.tokens["ci-bot"] = mint_token(
        "ci-bot", team.org, [team.ns], ["writer"], ttl_seconds=600, is_service_account=True
    )
    checked = team.review("ci-bot", row, "confirm")
    assert (checked["actor"], checked["confirmation"]["process_checked"]) == (
        "process:ci-bot",
        True,
    )
    assert checked["confirmation"]["state"] == "unconfirmed"
    assert team.review("ci-bot", row, "confirm")["changed"] is False
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert [(r["action"], r["actor"]) for r in got["reviews"]] == [
        ("process_checked", "process:ci-bot")
    ]
    seen = team.call("memory.get_by_id", "ci-bot", memory_id=row["memory_id"])
    assert seen["review_refusals"] == dict.fromkeys(
        ("correct", "reject", "withdraw"), "person_required"
    )
    refused = team.post("decision.review", "ci-bot", memory_id=row["memory_id"], action="withdraw")
    assert refused.status_code == 403, refused.text
    detail = refused.json()["detail"]
    assert detail["reason"] == "person_required" and "@" not in detail["message"]


def _erase_user(team: _Team, user_id: str) -> None:
    """The user's erasure across the org, requested by an org admin, run to completion."""
    from server.auth.jwt import mint_token

    admin = mint_token(
        subject="ops@loom.test",
        org=team.org,
        namespaces=["*"],
        roles=["org_admin", "admin", "writer"],
        ttl_seconds=600,
        is_service_account=False,
    )
    with httpx.Client(base_url=team.url, timeout=600.0) as c:
        r = c.post(
            "/v1/erasure.request",
            json={
                "org": team.org,
                "scope_type": "user_id",
                "scope_value": user_id,
                "requester": "ops",
            },
            headers={"Authorization": f"Bearer {admin}"},
        )
    assert r.status_code == 200, r.text[:400]
    assert r.json()["status"] == "completed", r.text[:2000]


def test_a_user_erasure_leaves_each_attestation_the_user_made_by_erased(
    control_plane_url: str,
) -> None:
    """Fails when a user erasure leaves the erased person as the verifier of a decision
    they confirmed or of another writer's memory they verified, on the row or in its
    history, or when it drops the attestation or moves its time."""
    team = _Team(control_plane_url, "decision-review-erased")
    decision = team.record("pin the runner image by digest")
    team.verify(BO, decision)
    # A repeat moves the attestation's time past the record.
    team.verify(BO, decision)
    team.call("memory.set", WRITER, agent=AGENT, memory_key="runner", value="Runners use ubuntu.")
    fact = team.call("memory.get", WRITER, agent=AGENT, memory_key="runner")
    assert team.verify(BO, fact)["verified_by"] == f"human:{BO}"
    before = {r["memory_id"]: team.by_id(r["memory_id"]) for r in (decision, fact)}
    assert {got["verified_by"] for got in before.values()} == {f"human:{BO}"}

    _erase_user(team, BO)
    for memory_id, was in before.items():
        got = team.by_id(memory_id, include_reviews=True)
        assert (got["verified_by"], got["verification"]) == ("human:<erased>", "human"), got
        assert _at(got["verified_at"]) == _at(was["verified_at"])
        assert BO not in str(got), got
        history = team.call("memory.history", ANA, agent=AGENT, memory_key=got["memory_key"])
        assert history["rows"] and BO not in str(history["rows"]), history
    # The record stays, by `<erased>`, and the attestation it projects is not a second one.
    confirmed = team.by_id(decision["memory_id"], include_reviews=True)["confirmation"]
    assert confirmed["state"] == "confirmed"
    assert [b["actor"] for b in confirmed["by"]] == ["<erased>"]


@pytest.mark.asyncio
async def test_a_user_erasure_rewrites_a_process_check_wherever_it_is_stored(
    control_plane_url: str,
) -> None:
    """Fails when a user erasure leaves a service account as the verifier of a memory it
    checked, on the row or in its history, records the check as a person's, or moves its
    time. Under the Postgres authority, also when the account is left in the head or in a
    journal row, or when a rewrite bounded to a time before the check takes it."""
    from uuid import UUID

    from server.auth.jwt import mint_token
    from server.core import pg
    from server.erasure.store import steps_pg

    team = _Team(control_plane_url, "decision-review-erased-bot")
    bot = "ci-bot"
    team.tokens[bot] = mint_token(
        bot, team.org, [team.ns], ["writer"], ttl_seconds=600, is_service_account=True
    )
    team.call("memory.set", WRITER, agent=AGENT, memory_key="runner", value="Runners use ubuntu.")
    fact = team.call("memory.get", WRITER, agent=AGENT, memory_key="runner")
    assert team.verify(bot, fact)["verified_by"] == f"process:{bot}"
    was = team.by_id(fact["memory_id"])
    assert (was["verified_by"], was["verification"]) == (f"process:{bot}", "process"), was
    memory_id = UUID(fact["memory_id"])

    # The stored rows' attestations: the head's and each journal row's.
    stored = (
        "SELECT row->>'verified_by' AS by, row->>'verified_at' AS at FROM loom.memory_current "
        "WHERE org = $1 AND memory_id = $2 UNION ALL "
        "SELECT payload->'row'->>'verified_by', payload->'row'->>'verified_at' "
        "FROM loom.memory_journal WHERE org = $1 AND memory_id = $2"
    )
    if pg.enabled():
        async with pg.connection() as conn:
            at = await conn.fetchval(
                "SELECT row->>'verified_at' FROM loom.memory_current "
                "WHERE org = $1 AND memory_id = $2",
                team.org,
                memory_id,
            )
            held = [(r["by"], r["at"]) for r in await conn.fetch(stored, team.org, memory_id)]
        assert held.count((f"process:{bot}", at)) >= 2, held
        # Bounded to a time before the check, the rewrite takes none of them.
        cut = _at(at) - timedelta(days=1)
        assert await steps_pg.scrub_pg_verifier(team.org, [bot], before=cut) == 0

    _erase_user(team, bot)
    got = team.by_id(fact["memory_id"])
    assert (got["verified_by"], got["verification"]) == ("process:<erased>", "process"), got
    assert _at(got["verified_at"]) == _at(was["verified_at"])
    history = team.call("memory.history", ANA, agent=AGENT, memory_key="runner")
    assert history["rows"] and bot not in str(history["rows"]), history
    if pg.enabled():
        async with pg.connection() as conn:
            rows = [(r["by"], r["at"]) for r in await conn.fetch(stored, team.org, memory_id)]
        attested = [r for r in rows if r[0]]
        assert attested.count(("process:<erased>", at)) == held.count((f"process:{bot}", at))
        assert all(by == "process:<erased>" for by, _ in attested), rows


@pytest.mark.asyncio
async def test_a_correction_serves_its_texts_in_order(control_plane_url: str, ch_client) -> None:
    """Fails when the records are not served in time order, or when a correction's texts
    are not the decision's own versions at its two hashes."""
    from server.core.ch import get_client
    from server.memory.store import decision_reviews as store

    await get_client().connect()
    team = _Team(control_plane_url, "decision-correct")
    v1 = team.record("float on the latest tag")
    v2 = team.record("pin the runner image by digest")
    assert v1["memory_id"] == v2["memory_id"] and v1["content_sha256"] != v2["content_sha256"]
    corrected_at = datetime.now(UTC) - timedelta(seconds=5)
    identity = {"namespace": team.ns, "agent": AGENT, "memory_key": v2["memory_key"]}
    await store.insert_records(
        [
            store.record_row(
                team.org,
                identity,
                v2["memory_id"],
                at=corrected_at,
                review_id=uuid.uuid4().hex,
                action="correct",
                via="decision.review",
                actor=f"human:{BO}",
                sha_before=v1["content_sha256"],
                sha_after=v2["content_sha256"],
                fields=["outcome"],
                note="the outcome was misheard",
            )
        ]
    )
    team.verify(ANA, v2)

    def corrected() -> dict[str, Any] | None:
        got = team.by_id(v2["memory_id"], include_reviews=True)
        fix = got["reviews"][0]
        return got if fix["before"] is not None and fix["after"] is not None else None

    got = wait_until(corrected, max_wait=30, description="the correction's texts")
    fix, confirm = got["reviews"]
    assert (fix["action"], fix["actor"], fix["fields"]) == ("correct", f"human:{BO}", ["outcome"])
    assert (fix["before"], fix["after"]) == (v1["value"], v2["value"])
    assert fix["note"] == "the outcome was misheard"  # Ana writes the namespace
    assert (confirm["action"], confirm["actor"]) == ("confirm", f"human:{ANA}")
    assert _at(fix["at"]) < _at(confirm["at"])


@pytest.mark.asyncio
async def test_pages_and_pair_reads_name_each_decision_once(ch_client) -> None:
    """Fails when the keyset pages of `reviewed_since` skip or repeat a decision, or when
    `records_of` answers a record of a decision it was not asked for."""
    from server.core.ch import get_client
    from server.memory.store import decision_reviews as store

    await get_client().connect()
    org = unique_org("review-pages")
    since = datetime.now(UTC) - timedelta(minutes=1)
    actors: dict[tuple[str, str], str] = {}
    rows = []
    for i in range(120):
        pair = ("east" if i % 2 else "west", str(uuid.uuid4()))
        actors[pair] = f"human:p{i}@loom.test"
        rows.append(
            store.record_row(
                org,
                {"namespace": pair[0], "agent": AGENT, "memory_key": f"k{i}"},
                pair[1],
                at=datetime.now(UTC),
                review_id=uuid.uuid4().hex,
                action="confirm",
                via="memory.verify",
                actor=actors[pair],
                sha_before="s" * 64,
                sha_after="s" * 64,
            )
        )
    await store.insert_records(rows)

    seen: list[tuple[str, str]] = []
    after: tuple[str, str] | None = None
    while True:
        page = await store.reviewed_since(org, since, after=after, limit=50)
        seen += page
        if len(page) < 50:
            break
        after = page[-1]
    assert len(seen) == len(set(seen)) == 120 and set(seen) == set(actors)

    asked = random.Random(7).sample(sorted(actors), 30)
    read = await store.records_of(org, asked)
    assert read.over_cap == frozenset()
    assert set(read.by_id) == {mid for _ns, mid in asked}
    for pair in asked:
        (record,) = read.get(pair[1])
        assert (record.memory_id, record.actor, record.action) == (
            pair[1],
            actors[pair],
            "confirm",
        )


class _Meeting(_Team):
    """A team whose namespace holds a decision the extractor mined from a meeting."""

    async def mine(self) -> dict[str, Any]:
        self.uri = await lineage.add_meeting(self.org, self.ns)
        (self.key,) = await lineage.mine(self.org, self.ns, self.uri)
        mid = (await lineage.rows(self.org, self.ns))[self.key]["memory_id"]
        return self.by_id(mid)

    async def status(self) -> str:
        """The status of the extractor's head row, as ClickHouse holds it."""
        return str((await lineage.rows(self.org, self.ns))[self.key]["status"])

    async def edge_states(self) -> set[str]:
        return {e["state"] for e in await lineage.edges(self.org, memory_key=self.key)}

    async def remine(self) -> dict[str, str]:
        """Mine the meeting again; each key's action in the run's report."""
        report = await lineage.extract(self.org, self.ns, self.uri)
        return {r.memory_key: r.action for r in report.records}


class _Upload(_Meeting):
    """A team whose namespace holds a decision the extractor mined from a document
    UPLOADER wrote."""

    async def mine(self) -> dict[str, Any]:
        self.uri = f"doc://upload-{uuid.uuid4().hex[:8]}.md"
        with lineage.as_person(self.org, [self.ns], f"{UPLOADER}@loom.test", UPLOADER):
            await lineage.add(self.org, self.ns, self.uri)
        self.key = (await lineage.mine(self.org, self.ns, self.uri))[0]
        mid = (await lineage.rows(self.org, self.ns))[self.key]["memory_id"]
        return self.by_id(mid)


@pytest.fixture
async def meeting_model(ch_client: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """This process's client connected and the fake model chosen on purpose (the
    extractor refuses one it fell back to)."""
    from server.core.ch import get_client
    from server.settings import Settings, settings

    await get_client().connect()
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(Settings, "llm_provider_inferred", lambda self: False)


@pytest.mark.asyncio
async def test_a_person_corrects_marks_wrong_and_reopens_a_meeting_decision(
    control_plane_url: str, meeting_model: None
) -> None:
    """Fails when a correction of the outcome is not served with its record, when a
    re-mine after it writes the meeting's wording back, when a mark leaves the decision
    active or its edge live, when a repeated mark writes a record, when a re-mine brings
    the marked quote back, when the mark's reason is stored as the row's rejection reason,
    when memory.reject rejects the extractor's decision, or when withdrawing the mark does
    not reopen the decision and its edge with the correction still standing."""
    team = _Meeting(control_plane_url, "decision-mark")
    row = await team.mine()
    offered = team.call("memory.get_by_id", ANA, memory_id=row["memory_id"])
    assert set(offered["review_actions"]) == {"confirm", "correct", "reject"}, offered

    fixed = team.review(
        ANA,
        row,
        "correct",
        if_match_sha256=row["content_sha256"],
        fields={"outcome": "We ship the export on Monday."},
        note="the date was misheard",
    )
    assert (fixed["changed"], fixed["confirmation"]["state"]) == (True, "corrected")
    got = team.by_id(row["memory_id"], include_reviews=True)
    assert got["content_sha256"] != row["content_sha256"]
    assert "Decided We ship the export on Monday" in got["value"], got["value"]
    ((action, fields),) = [(r["action"], r["fields"]) for r in got["reviews"]]
    assert (action, fields) == ("correct", ["outcome"])
    assert (await team.remine()).get(team.key) == "reviewer_corrected"
    assert team.by_id(row["memory_id"])["content_sha256"] == got["content_sha256"]

    marked = team.review(
        ANA, got, "reject", if_match_sha256=got["content_sha256"], reason="never decided"
    )
    assert (marked["changed"], marked["status"]) == (True, "rejected")
    again = team.review(ANA, got, "reject", if_match_sha256=got["content_sha256"])
    assert (again["changed"], again["review_id"]) == (False, marked["review_id"])
    seen = team.by_id(row["memory_id"])
    assert seen["confirmation"]["marked_wrong"], seen
    assert await team.status() == "rejected"
    assert await team.edge_states() == {"refused"}
    history = team.call("memory.history", ANA, agent=row["agent"], memory_key=team.key)
    reasons = [v.get("rejection_reason") or "" for v in history["rows"]]
    assert f"marked wrong in review {marked['review_id']}" in reasons
    assert not any("never decided" in r for r in reasons)
    assert (await team.remine()).get(team.key) != "written"
    assert await team.status() == "rejected"

    refused = team.post("memory.reject", ANA, agent=row["agent"], memory_key=team.key)
    assert refused.status_code == 422, refused.text
    assert refused.json()["detail"]["reason"] == "use_decision_review"

    reopened = team.review(ANA, seen, "withdraw")
    assert (reopened["changed"], reopened["reopened"], reopened["status"]) == (
        True,
        True,
        "active",
    )
    assert await team.status() == "active"
    assert await team.edge_states() == {"live"}
    back = team.by_id(row["memory_id"])
    assert (back["content_sha256"], back["confirmation"]["state"]) == (
        got["content_sha256"],
        "corrected",
    )


@pytest.mark.asyncio
async def test_a_mark_withdrawn_at_once_reopens_the_decision(
    control_plane_url: str, meeting_model: None
) -> None:
    """Fails when a withdraw in the second of the mark's own status write (`updated_at`
    keeps whole seconds) leaves the decision rejected: three marks, each withdrawn at
    once, the dashboard's Undo."""
    team = _Meeting(control_plane_url, "decision-undo-mark")
    row = await team.mine()
    for _ in range(3):
        team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
        undone = team.review(ANA, row, "withdraw")
        assert (undone["reopened"], undone["status"]) == (True, "active"), undone
    assert await team.status() == "active"
    assert await team.edge_states() == {"live"}


@pytest.mark.asyncio
async def test_a_reopen_commits_the_postgres_head_and_search_reads_it_active(
    control_plane_url: str, meeting_model: None
) -> None:
    """Under the Postgres authority: fails when a reopen leaves `memory_current` rejected,
    or when memory.search does not serve the reopened decision as active."""
    from uuid import UUID

    from server.core import pg

    if not pg.enabled():
        pytest.skip("the Postgres authority's heads")
    team = _Meeting(control_plane_url, "decision-reopen-pg")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    team.review(ANA, row, "withdraw")

    async with pg.connection() as conn:
        status = await conn.fetchval(
            "SELECT coalesce(row->>'status', 'active') FROM loom.memory_current"
            " WHERE org = $1 AND memory_id = $2",
            team.org,
            UUID(row["memory_id"]),
        )
    assert status == "active"

    def served() -> dict[str, Any] | None:
        hits = team.call(
            "memory.search", ANA, agent="*", query="We ship the export on Friday.", top_k=5
        )["results"]
        # A search hit names its row by key: it serves no memory_id.
        return next((h for h in hits if h["memory_key"] == team.key), None)

    hit = wait_until(served, max_wait=60, description="the reopened decision in search")
    assert hit is not None and hit.get("status", "active") == "active", hit


def _leads(team: _Team, memory_id: str) -> dict[str, Any]:
    """The decision's use guidance, as memory.get_by_id serves it."""
    guidance = team.by_id(memory_id).get("use_guidance")
    assert guidance is not None, "a decision read by id carries its use guidance"
    return dict(guidance)


def _decided(team: _Team) -> dict[str, Any]:
    """The namespace's decided decisions citing its documents, as knowledge.inspect
    counts them."""
    out = team.call("knowledge.inspect", sample_limit=0)
    return dict(out["decisions"]["all_documents"]["decided"])


def _queued(team: _Meeting, memory_id: str) -> dict[str, Any] | None:
    rows = team.call("decision.review_queue", ANA, memory_key=team.key, window_days=0)["rows"]
    return next((r for r in rows if r["memory_id"] == memory_id), None)


@pytest.mark.asyncio
async def test_an_unconfirmed_meeting_decision_reads_as_a_lead_until_a_person_confirms_it(
    control_plane_url: str, meeting_model: None
) -> None:
    """AC-T9 and AC-T18: fails when memory.get_by_id or the queue serves a meeting decision
    no person confirmed as one to follow, when a confirmation does not make its review
    `human`, when both withdrawals leave it `human`, or when knowledge.inspect counts it in
    the wrong bucket."""
    team = _Meeting(control_plane_url, "decision-leads")
    row = await team.mine()
    mid = row["memory_id"]
    g = _leads(team, mid)
    assert (g["next_step"], g["review"]) == ("validate_lead", "none"), g
    named = [r for r in g["reasons"] if r in ("no_attestation", "discussion_unconfirmed")]
    assert named == ["no_attestation", "discussion_unconfirmed"], g
    queued = _queued(team, mid)
    assert queued is not None and queued["use_guidance"]["next_step"] == "validate_lead"
    assert "discussion_unconfirmed" in queued["use_guidance"]["reasons"]

    decided = _decided(team)
    assert (decided["total"], decided["confirmed"], decided["unconfirmed"]) == (1, 0, 1), decided

    team.review(ANA, row, "confirm")
    team.review(BO, row, "confirm")
    g = _leads(team, mid)
    assert g["review"] == "human" and "discussion_unconfirmed" not in g["reasons"], g
    decided = _decided(team)
    assert (decided["confirmed"], decided["pinned"], decided["unconfirmed"]) == (1, 0, 0)

    team.review(ANA, row, "withdraw")
    assert _leads(team, mid)["review"] == "human"  # B still stands
    team.review(BO, row, "withdraw")
    g = _leads(team, mid)
    assert g["review"] == "none" and "discussion_unconfirmed" in g["reasons"], g


@pytest.mark.asyncio
async def test_a_reviewers_confirmed_correction_passes_a_reviewed_only_search(
    control_plane_url: str, meeting_model: None
) -> None:
    """AC-T11: fails when a decision whose head is the reviewer's own correction, which
    nobody else confirmed, is dropped by `reviewed_only`, or when an unreviewed one is
    served."""
    team = _Meeting(control_plane_url, "decision-reviewed-only")
    row = await team.mine()
    outcome = "We ship the export on Monday."

    def served() -> list[str]:
        return _searched(team, outcome, reviewed_only=True)

    assert team.key not in served()
    team.review(
        ANA, row, "correct", if_match_sha256=row["content_sha256"], fields={"outcome": outcome}
    )
    keys = wait_until(lambda: served() or None, max_wait=60, description="the corrected decision")
    assert team.key in (keys or []), keys


@pytest.mark.asyncio
async def test_a_decision_its_writer_records_as_the_extractor_and_corrects_is_not_served(
    control_plane_url: str, meeting_model: None
) -> None:
    """T16-4's recorded case: fails when a writer passes `reviewed_only` alone by recording
    a decision under the extractor's identity (`agent` is a request field) and correcting
    it. Citing a meeting of the namespace earns the row a backfilled lineage edge, so an
    edge proves nothing; the writer wrote its first version, so their correction is no
    reviewer's."""
    team = _Team(control_plane_url, "decision-recorded-as-extractor")
    uri = await lineage.add_meeting(team.org, team.ns)
    outcome = "Pin the runner image by its digest."
    out = team.call(
        "decision.record",
        WRITER,
        **(DECISION | {"agent": EXTRACTOR_AGENT}),
        outcome="Pin it.",
        source_resource_id=f"{citation_prefix(team.ns, uri)}Weekly",
    )
    key = out["memory_key"]
    row = team.call("memory.get", WRITER, agent=EXTRACTOR_AGENT, memory_key=key)
    assert await lineage.backfill(team.org, team.ns) == 1
    (edge,) = await lineage.edges(team.org, memory_key=key)
    assert edge["memory_id"] == row["memory_id"]
    team.review(
        WRITER, row, "correct", if_match_sha256=row["content_sha256"], fields={"outcome": outcome}
    )
    head = team.by_id(row["memory_id"])
    assert (head["agent"], head["user_id"], head["session_id"]) == (EXTRACTOR_AGENT, "-", "-")
    assert head["verified_by"] == f"human:{WRITER}", head
    wait_until(
        lambda: key in _searched(team, outcome, reviewed_only=False) or None,
        max_wait=60,
        description="the corrected decision in a search",
    )
    assert key not in _searched(team, outcome, reviewed_only=True)


def _searched(team: _Team, query: str, *, reviewed_only: bool) -> list[str]:
    """The keys ANA's search of every agent serves for `query`."""
    hits = team.call(
        "memory.search",
        ANA,
        agent="*",
        query=query,
        top_k=10,
        reviewed_only=reviewed_only,
        bodies="full",
    )["results"]
    return [h["memory_key"] for h in hits]


# ------------------------------------------------------------------ check flags

RUSSIA_SAID = "Let's roll out payments in Russia at 18%."


async def _glossary_and_types(team: _Meeting) -> None:
    """The namespace defines `Rusk` and its entity graph types `russia` as a location,
    each read back as the extractor reads it."""
    from server.core.ch import get_client
    from server.identity.api.models_namespace_catalog import NamespaceRegisterOntologyInput
    from server.identity.app.namespace_ontology import handle_namespace_register_ontology
    from server.memory.api.models_bulk import MemoryBulkSetInput, _BulkSetEntry
    from server.memory.app.bulk_set import handle_memory_bulk_set
    from server.memory.app.check_flag_inputs import glossary_terms
    from server.memory.store import entity_type_rows

    team.call(
        "memory.set",
        agent="-",
        memory_key="definition/rusk",
        memory_type="definition",
        value={"term": "Rusk", "body": "The payments partner we launch with."},
    )
    await handle_namespace_register_ontology(
        NamespaceRegisterOntologyInput(
            org=team.org, namespace=team.ns, kind="entity_type", name="location", status="accepted"
        )
    )
    entry = _BulkSetEntry(
        memory_key="markets", value="Payments launch in Russia first.", entities=["russia"]
    )
    await handle_memory_bulk_set(
        MemoryBulkSetInput(org=team.org, namespace=team.ns, agent="markets", entries=[entry]),
        entity_types={"markets": {"russia": "location"}},
    )

    async def ready() -> bool:
        types = await entity_type_rows.entity_types(
            get_client(), org=team.org, namespace=team.ns, entities=["russia"]
        )
        return types == {"russia": "location"} and "Rusk" in await glossary_terms(team.org, team.ns)

    for _ in range(50):
        if await ready():
            return
        await asyncio.sleep(0.2)
    raise AssertionError("the definition and the entity type were not readable in 10 s")


def _checks(team: _Meeting) -> list[str] | None:
    """The check lines of ANA's context.pack once it prints the meeting's decision; None
    before."""
    pack = team.call(
        "context.pack", ANA, agent="*", query="roll out payments in Russia", token_budget=4000
    )
    rendered = str(pack["rendered"])
    if team.key not in rendered:
        return None
    return [ln for ln in rendered.splitlines() if ln.lstrip().startswith("Check the ")]


@pytest.mark.asyncio
async def test_a_meeting_decision_carries_check_flags_a_confirm_reviews(
    control_plane_url: str, meeting_model: None
) -> None:
    """I18-1 (AC-T8): fails when a meeting decision's number, typed name and near-term
    spelling of a glossary term are not flagged with their field and offsets, when a
    confirm leaves a flag open or context.pack still prints its check line, or when a
    Slack decision carries flags."""
    team = _Meeting(control_plane_url, "check-flags")
    await _glossary_and_types(team)
    team.uri = await lineage.add_meeting(
        team.org, team.ns, said=(("Ben", RUSSIA_SAID), ("Ana Ruiz", "The demo is on Monday."))
    )
    (team.key,) = await lineage.mine(team.org, team.ns, team.uri)
    mid = (await lineage.rows(team.org, team.ns))[team.key]["memory_id"]
    row = team.by_id(mid)
    flags = row["check_flags"]
    got = {(f["category"], f["text"], f["suggestion"]) for f in flags}
    assert {("number", "18%", ""), ("name", "Russia", ""), ("term_near", "Russia", "Rusk")} <= got
    texts = {"quote": row["quote"]["text"]}
    for f in flags:
        assert f["reviewed"] is False, f
        if f["field"] in texts:
            assert texts[f["field"]][f["char_start"] : f["char_end"]] == f["text"], f
        assert f["char_end"] > f["char_start"], f
        assert f["offset_text"] == "12:34 into the recording", f
        assert f["recording_file"] == 1, f
    assert "check_flags_open" in _leads(team, mid)["reasons"]

    checks = wait_until(
        lambda: _checks(team) or None, max_wait=60, description="the decision's check lines"
    )
    assert checks is not None
    assert "Check the number 18% at 12:34 into the recording" in checks, checks
    assert "Check the name Russia at 12:34 into the recording, it may be Rusk" in checks, checks

    reviewed = team.review(ANA, row, "confirm")
    assert reviewed["check_flags_reviewed"] == len(flags)
    after = team.by_id(mid)
    assert after["check_flags"] and all(f["reviewed"] for f in after["check_flags"])
    assert "check_flags_open" not in _leads(team, mid)["reasons"]
    # The decision still prints, with no check line.
    assert _checks(team) == []

    thread = await lineage.add_thread(team.org, team.ns)
    chat = team.by_id(await lineage.thread_decision(team.org, team.ns, thread))
    assert chat["origin"] == "chat" and chat["check_flags"] == []


# ------------------------------------------------------------------ refused edges


@pytest.fixture
async def cascading(meeting_model: None, monkeypatch: pytest.MonkeyPatch) -> None:
    from server.settings import settings

    monkeypatch.setattr(settings, "decision_cascade_enabled", True)


async def _cascade(team: _Meeting) -> None:
    """One sweep of the namespace, as the lineage worker runs it."""
    from collections import Counter

    from server.memory.app import decision_cascade

    await lineage.projected(team.org, team.ns)
    await decision_cascade.cascade_namespace(team.org, team.ns, [team.ns], Counter())


async def _edge(team: _Meeting) -> dict[str, Any]:
    (edge,) = await lineage.edges(team.org, memory_key=team.key)
    return edge


async def _until_purged(team: _Meeting) -> list[dict[str, Any]]:
    """Cascade passes until every edge left of the decision is `deleted`, at most 30; the
    edges left. A purge under the cause `erasure` leaves none."""
    for _ in range(30):
        await _cascade(team)
        edges = await lineage.edges(team.org, memory_key=team.key)
        if all(e["state"] == "deleted" for e in edges):
            break
    return edges


async def _standing(team: _Meeting) -> tuple[str, str, str]:
    """The head row's status, and its edge's state and cause."""
    edge = await _edge(team)
    return await team.status(), str(edge["state"]), str(edge["cause"])


async def _erase_uploads(org: str, user_id: str) -> None:
    """The user erasure's steps for the documents `user_id` wrote, in the saga's order:
    the Postgres authority's heads, the edges quoting them (stamped `erasure`, with no
    removal record), then the documents."""
    from server.core import pg
    from server.erasure.store import steps_lineage, steps_memory, steps_pg

    if pg.enabled():
        await steps_pg.delete_pg_knowledge_by_user(org, user_id)
    assert await steps_lineage.scrub_user_edges(org, user_id) >= 1
    await steps_memory.delete_documents_by_user(org, user_id)


async def _records_of(team: _Meeting, memory_id: str) -> int:
    from server.core.ch import get_client

    row = await get_client().query_one(
        "SELECT count() AS n FROM loom.decision_reviews"
        " WHERE org = {org:String} AND memory_id = {id:UUID}",
        {"org": team.org, "id": memory_id},
    )
    return int((row or {}).get("n") or 0)


@pytest.mark.asyncio
async def test_a_decision_marked_wrong_whose_meeting_a_privacy_removal_takes_is_purged(
    control_plane_url: str, cascading: None
) -> None:
    """I16-1: fails when a refused decision outlives a privacy removal of its meeting: a
    row of its key, a review record of its id, or an edge that keeps its quotes."""
    team = _Meeting(control_plane_url, "refused-privacy")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    assert (await _edge(team))["state"] == "refused"
    await lineage.privacy_remove(team.org, team.ns, team.uri)
    (edge,) = await _until_purged(team)
    assert (edge["state"], edge["quotes"]) == ("deleted", "[]"), edge
    assert team.key not in await lineage.rows(team.org, team.ns)
    assert await _records_of(team, row["memory_id"]) == 0


@pytest.mark.asyncio
async def test_a_decision_marked_wrong_whose_meeting_is_deleted_stays_marked(
    control_plane_url: str, cascading: None
) -> None:
    """I16-2: fails when a restorable delete of the meeting retires a decision a person
    marked wrong, or moves its refused edge."""
    team = _Meeting(control_plane_url, "refused-delete")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    await lineage.delete(team.org, team.ns, team.uri)
    await _cascade(team)
    await _cascade(team)
    assert await team.status() == "rejected"
    assert (await lineage.rows(team.org, team.ns))[team.key]["tombstoned_at"] is None
    assert (await _edge(team))["state"] == "refused"


@pytest.mark.asyncio
async def test_a_mark_withdrawn_after_the_meeting_left_lets_the_cascade_retire_it(
    control_plane_url: str, cascading: None
) -> None:
    """I16-4: fails when the withdraw leaves the edge refused, or when the next pass does
    not retire the reopened decision as deleted."""
    team = _Meeting(control_plane_url, "refused-withdraw")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    await lineage.delete(team.org, team.ns, team.uri)
    team.review(ANA, row, "withdraw")
    assert (await _edge(team))["state"] == "live"
    for _ in range(30):
        await _cascade(team)
        if (await _edge(team))["state"] == "retired":
            break
    edge = await _edge(team)
    assert (edge["state"], edge["cause"]) == ("retired", "deleted"), edge
    assert (await lineage.rows(team.org, team.ns))[team.key]["tombstoned_at"] is not None


@pytest.mark.asyncio
async def test_a_restored_meeting_mined_again_writes_nothing_over_a_mark(
    control_plane_url: str, cascading: None
) -> None:
    """I16-3: fails when a restore and a re-mine bring a decision marked wrong back."""
    from server.knowledge.api.models_knowledge import KnowledgeRestoreInput
    from server.knowledge.app.restore import handle_knowledge_restore

    team = _Meeting(control_plane_url, "refused-restore")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    await lineage.delete(team.org, team.ns, team.uri)
    await _cascade(team)
    await handle_knowledge_restore(
        KnowledgeRestoreInput(org=team.org, namespace=team.ns, source_uri=team.uri)
    )
    await _cascade(team)
    assert (await team.remine()).get(team.key) != "written"
    assert await team.status() == "rejected"
    assert (await _edge(team))["state"] == "refused"


@pytest.mark.asyncio
async def test_a_decision_kept_after_its_meeting_left_then_marked_wrong_is_purged_later(
    control_plane_url: str, cascading: None
) -> None:
    """I16-5: fails when a mark leaves a kept edge kept, or when a later privacy removal
    does not purge the decision, or a restore brings it back."""
    from server.knowledge.api.models_knowledge import KnowledgeRestoreInput
    from server.knowledge.app.restore import handle_knowledge_restore

    team = _Meeting(control_plane_url, "refused-kept")
    await team.mine()
    await lineage.delete(team.org, team.ns, team.uri)
    await lineage.pin(team.org, team.ns, team.key)
    for _ in range(30):
        await _cascade(team)
        if (await _edge(team))["state"] == "kept":
            break
    assert (await _edge(team))["state"] == "kept"
    pinned = team.by_id(str((await lineage.rows(team.org, team.ns))[team.key]["memory_id"]))
    assert pinned["source_gone"] is True
    # marking wrong a pinned decision needs a namespace admin
    team.call(
        "decision.review",
        memory_id=pinned["memory_id"],
        action="reject",
        if_match_sha256=pinned["content_sha256"],
    )
    assert (await _edge(team))["state"] == "refused"
    await lineage.privacy_remove(team.org, team.ns, team.uri)
    await _until_purged(team)
    assert team.key not in await lineage.rows(team.org, team.ns)
    out = await handle_knowledge_restore(
        KnowledgeRestoreInput(org=team.org, namespace=team.ns, source_uri=team.uri)
    )
    assert out.restored is False
    assert team.key not in await lineage.rows(team.org, team.ns)


@pytest.mark.asyncio
async def test_a_released_hold_retiring_the_meeting_leaves_a_decision_marked_wrong(
    control_plane_url: str, cascading: None
) -> None:
    """I16-6 (a): fails when a held retirement that a release carries out (the documents
    deleted, the record `removed`) retires a decision a person marked wrong, moves its
    refused edge, or gives it the release's audit reason as a cause."""
    from server.knowledge.api.models_knowledge import KnowledgeBulkDeleteInput
    from server.knowledge.app import document_removals
    from server.knowledge.app.writes import handle_knowledge_bulk_delete
    from server.knowledge.domain.removals import Decided
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.memory.domain.provenance import pipeline_actor

    team = _Meeting(control_plane_url, "refused-release")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    deferred = await document_removals.defer_restorable(
        team.org,
        team.ns,
        {team.uri: (1,)},
        cause="store_retired",
        source_name="calls",
        pass_id="p_hold",
        actor=SYNC_WORKER_ACTOR,
        decided=Decided("lookup"),
    )
    assert deferred == 1
    (record,) = await document_removals.removals_where(
        team.org, team.ns, state="deferred", kind="restorable", limit=2
    )
    assert record.source_uri == team.uri, record
    with pipeline_actor(SYNC_WORKER_ACTOR):
        await handle_knowledge_bulk_delete(
            KnowledgeBulkDeleteInput(org=team.org, namespace=team.ns, source_uris=[team.uri])
        )
    assert await document_removals.set_state(
        team.org, team.ns, [record], "removed", pass_id="p_release"
    )
    await _cascade(team)
    await _cascade(team)
    assert await _standing(team) == ("rejected", "refused", "")
    assert (await lineage.rows(team.org, team.ns))[team.key]["tombstoned_at"] is None


@pytest.mark.asyncio
async def test_a_released_hold_removing_the_meeting_for_privacy_purges_a_decision_marked_wrong(
    control_plane_url: str, cascading: None
) -> None:
    """I16-6 (b): fails when a privacy removal a legal hold deferred, carried out over its
    own `deferred` record, leaves a decision a person marked wrong, a review record of it
    or a quote on its edge, or gives the edge the release's audit reason as a cause."""
    from server.knowledge.app import document_removals

    team = _Meeting(control_plane_url, "refused-held")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    await lineage.privacy_remove(team.org, team.ns, team.uri, held=True)
    held = await document_removals.removal_of(team.org, team.ns, team.uri)
    assert held is not None and (held.state, held.cause) == ("deferred", "retention"), held
    await lineage.privacy_remove(team.org, team.ns, team.uri)
    done = await document_removals.removal_of(team.org, team.ns, team.uri)
    assert done is not None and (done.removal_id, done.state) == (held.removal_id, "removed")
    (edge,) = await _until_purged(team)
    assert (edge["state"], edge["quotes"], edge["cause"]) == ("deleted", "[]", "retention")
    assert team.key not in await lineage.rows(team.org, team.ns)
    assert await _records_of(team, row["memory_id"]) == 0


@pytest.mark.asyncio
async def test_a_decision_marked_wrong_after_its_uploaders_erasure_is_purged(
    control_plane_url: str, cascading: None
) -> None:
    """I16-8: fails when a mark rewrites the live edge the uploader's erasure stamped
    (`erasure`, no removal record), or when the next pass leaves the decision, a review
    record of it or its edge (a purge under `erasure` deletes every edge of the key)."""
    team = _Upload(control_plane_url, "refused-erased")
    row = await team.mine()
    await _erase_uploads(team.org, UPLOADER)
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    assert await _standing(team) == ("rejected", "live", "erasure")
    assert await _until_purged(team) == []
    assert team.key not in await lineage.rows(team.org, team.ns)
    assert await _records_of(team, row["memory_id"]) == 0


@pytest.mark.asyncio
async def test_a_mark_withdrawn_after_the_uploaders_erasure_leaves_the_decision_to_the_purge(
    control_plane_url: str, cascading: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I16-9: fails when a withdraw or the review leg moves the refused edge the uploader's
    erasure stamped back to live or clears its cause, or when the next cascade pass leaves
    the reopened decision, a review record of it or its edge."""
    from server.memory.app import decision_review
    from server.settings import settings

    team = _Upload(control_plane_url, "refused-erased-withdraw")
    row = await team.mine()
    team.review(ANA, row, "reject", if_match_sha256=row["content_sha256"])
    assert (await _edge(team))["state"] == "refused"
    await _erase_uploads(team.org, UPLOADER)
    team.review(ANA, row, "withdraw")
    assert await _standing(team) == ("active", "refused", "erasure")
    monkeypatch.setattr(settings, "decision_cascade_enabled", False)
    assert await decision_review.review_fleet_ready()
    await decision_review.review_records_leg(team.org, (), stop_at=time.monotonic() + 60)
    assert await _standing(team) == ("active", "refused", "erasure")
    monkeypatch.setattr(settings, "decision_cascade_enabled", True)
    assert await _until_purged(team) == []
    assert team.key not in await lineage.rows(team.org, team.ns)
    assert await _records_of(team, row["memory_id"]) == 0
