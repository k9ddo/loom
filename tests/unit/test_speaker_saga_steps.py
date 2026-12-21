"""The speaker saga's steps over a world in memory (`speaker_world`): each step records
what it is about to change before the write, a legal hold wins, decisions go before the
rewrite that loses the text they are matched on, a purge left unconfirmed keeps its step
open, and the census finds what a step left.

A defect these fail on: a rewrite of a held document, a decision outside the erasure's
reach purged, an unconfirmed decision purge taken as done, a name-only document found
after the preview rewritten, a deferred removal given an invented hold, a wait row
missing for a silent attendee, versions purged under a hold placed since, and a census
that reports 0 while a turn, a decision or a row below a head remains.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.core.datetimes import naive_utc_now
from server.core.errors import PreconditionFailedError
from server.core.listed_names import quoted_name
from server.erasure.app import saga_steps, speaker_entries, speaker_saga
from server.erasure.domain import speaker_match as sm
from server.erasure.domain.person_hash import person_hash
from server.erasure.store import census, speaker_items
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.domain.speaker_text import PLACEHOLDER
from tests.unit import speaker_world as sw
from tests.unit.speaker_world import BEN, DEMO, NS, SHIP, World

PLANNING = "zoom://acme/meetings/planning"
INTERVIEW = "zoom://acme/meetings/interview"
STANDUP = "zoom://acme/meetings/standup"


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    return World().install(monkeypatch)


def _planning(**kw: Any) -> Any:
    return sw.meeting(PLANNING, [("Ana Ruiz", SHIP), ("Ben Ode", DEMO)], **kw)


def _selected(*uris: str, labels: tuple[str, ...] = ("Ana Ruiz",)) -> dict[str, Any]:
    return {NS: {u: list(labels) for u in uris}}


def _run(world: World, **req: Any) -> speaker_saga.SpeakerRun:
    reach = req.pop("reach", "scope")
    return sw.run_of(sw.stored(sw.request(**req), reach=reach))


async def _all_steps(run: speaker_saga.SpeakerRun) -> None:
    for _name, step in speaker_saga.SPEAKER_STEPS:
        await step(run)


def test_the_steps_run_suppress_decisions_rewrite_code_rows_receipts_then_purge() -> None:
    assert [n for n, _ in speaker_saga.SPEAKER_STEPS] == [
        "speaker.suppress",
        "speaker.decisions",
        "speaker.rewrite",
        "speaker.code_rows",
        "speaker.receipts",
        "speaker.purge_versions",
    ]
    assert speaker_saga.SPEAKER_STEP_NAMES == tuple(n for n, _ in speaker_saga.SPEAKER_STEPS)


# ---- speaker.receipts ----

SLACK_ID = "U0ACME42"


async def test_receipts_bind_the_scope_and_every_mirror_it_had(world: World) -> None:
    world.mirrors = {"m-7f3a": "eng", "m-01bc": "eng"}
    world.receipt_values = [f"unmapped:{SLACK_ID}", "unmapped:U0OTHER"]
    world.receipt_rows = {"loom.read_receipts_private": 2, "loom.agent_events": 1}
    run = _run(world, slack_ids=[SLACK_ID], namespaces=[NS, "sales"])
    assert await speaker_saga.step_receipts(run) == 3
    # Deleted mirrors too: the registry is read with live_only False.
    assert world.calls[0] == f"mirrors:{NS},sales:False"
    assert world.receipt_scopes == [
        ([NS, "sales", "m-7f3a", "m-01bc"], [f"unmapped:{SLACK_ID}".lower()])
    ]
    assert world.calls[-2:] == ["receipts", "events"]


async def test_an_address_of_a_loom_principal_is_dropped_and_another_kept(world: World) -> None:
    world.receipt_values = [sw.EMAIL, "user:Ana@Acme.com", "ben@acme.com", "user:dee@example.com"]
    run = _run(world, emails=[sw.EMAIL, "dee@example.com"])
    world.principals = {"dee@example.com"}
    await speaker_saga.step_receipts(run)
    # One check per distinct address the rows hold, every one before any statement.
    held = [c for c in world.calls if c.startswith("held:")]
    assert sorted(held) == ["held:ana@acme.com", "held:dee@example.com"]
    assert world.calls.index("receipts") > max(world.calls.index(c) for c in held)
    assert world.receipt_scopes[-1][1] == ["ana@acme.com"]


async def test_the_census_reuses_the_steps_principal_checks(world: World) -> None:
    """Each check may read the org's whole ledger: a run checks an address once, and the
    census checks only an address the rows have named since the step."""
    world.receipt_values = [sw.EMAIL]
    run = _run(world, emails=[sw.EMAIL, "dee@example.com"])
    await speaker_saga.step_receipts(run)
    world.receipt_values = [sw.EMAIL, "user:dee@example.com"]
    await speaker_saga.speaker_residue(run)
    held = [c for c in world.calls if c.startswith("held:")]
    assert held == ["held:ana@acme.com", "held:dee@example.com"]


async def test_an_unreadable_principal_check_sends_no_statement(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unreadable(org: str, email: str, **kw: Any) -> bool:
        raise RuntimeError("directory unreadable")

    monkeypatch.setattr(speaker_saga.aliases, "held_by_loom_principal", unreadable)
    world.receipt_values = [sw.EMAIL]
    world.receipt_rows = {"loom.read_receipts": 1}
    run = _run(world)
    with pytest.raises(RuntimeError):
        await speaker_saga.step_receipts(run)
    assert "receipts" not in world.calls and "events" not in world.calls
    assert world.receipt_rows == {"loom.read_receipts": 1}


@pytest.mark.parametrize(
    ("values", "principals"),
    [
        ([], set()),  # the rows name nobody of the person's
        (["ben@acme.com", "unmapped:U0OTHER"], set()),  # only other people
        ([sw.EMAIL], {sw.EMAIL}),  # only a Loom principal's address
    ],
)
async def test_no_spelling_sends_no_statement(
    world: World, values: list[str], principals: set[str]
) -> None:
    world.receipt_values = values
    world.principals = principals
    world.receipt_rows = {"loom.read_receipts": 1}
    run = _run(world, names=["Ana Ruiz"])
    assert await speaker_saga.step_receipts(run) == 0
    assert "receipts" not in world.calls and "events" not in world.calls


async def test_the_census_counts_receipts_and_ledger_rows_and_reopens_their_step(
    world: World,
) -> None:
    world.receipt_values = [f"unmapped:{SLACK_ID}"]
    world.receipt_rows = {
        "loom.read_receipts": 1,
        "loom.read_receipts_private": 2,
        "loom.agent_events_private": 3,
        "loom.agent_spend_hourly": 1,
    }
    run = _run(world, slack_ids=[SLACK_ID])
    residue = await speaker_saga.speaker_residue(run)
    assert residue == {
        "loom.read_receipts": 1,
        "loom.read_receipts_private": 2,
        "events:loom.agent_events_private": 3,
        "events:loom.agent_spend_hourly": 1,
    }
    assert census.steps_to_reopen(residue, "speaker") == {"speaker.receipts"}
    await speaker_saga.step_receipts(run)
    assert await speaker_saga.speaker_residue(run) == {}


# ---- speaker.suppress ----


async def test_suppress_writes_one_entry_per_namespace_once_then_waits_for_turns(
    world: World,
) -> None:
    req = sw.request(
        namespaces=[NS, "sales"],
        selection=_selected(PLANNING),
        titles={NS: {INTERVIEW: "keep", PLANNING: "retitle"}},
    )
    run = sw.run_of(sw.stored(req, narrowed={NS: {PLANNING: ["Ana Ruiz"]}}, reach="org"))
    assert await speaker_saga.step_suppress(run) == 2
    entry = world.entries[(NS, speaker_entries.entry_id_of(sw.ERASURE_ID, NS))]
    assert entry["kept_titles"] == {address_sha256(INTERVIEW)}
    assert entry["retitled"] == {address_sha256(PLANNING)}
    assert entry["selected"] == {
        address_sha256(PLANNING): (person_hash(sw.ORG, "name", "Ana Ruiz"),)
    }
    assert entry["decision_reach"] == ("*",)
    assert entry["counts"] == {"emails": 1, "slack_user_ids": 0, "speaker_names": 0}
    assert sw.EMAIL not in json.dumps(entry, default=str)
    assert "suppressed_at" in run.detail
    assert world.calls[-1] == "wait_turns"
    # A resume writes nothing again and keeps the first time.
    first = run.detail["suppressed_at"]
    assert await speaker_saga.step_suppress(run) == 0
    assert run.detail["suppressed_at"] == first


async def test_a_namespace_at_its_cap_refuses_the_entry(world: World) -> None:
    world.active_counts[NS] = speaker_saga.settings.erasure_keep_out_max_entries
    with pytest.raises(speaker_saga.SuppressionsFull, match="10,000") as e:
        await speaker_saga.step_suppress(_run(world))
    assert str(e.value).startswith(quoted_name(NS) + " already keeps")
    assert world.entries == {}


# ---- speaker.decisions ----


async def test_quoting_decisions_in_reach_are_recorded_before_they_are_purged(
    world: World,
) -> None:
    world.add(_planning())
    here, there = sw.decision("k1", PLANNING), sw.decision("k2", PLANNING, ns="repo")
    world.quoting[PLANNING] = [here, there]
    world.stored_keys |= {here.key, there.key}
    run = _run(world, selection=_selected(PLANNING))
    assert await speaker_saga.step_decisions(run) == 1
    assert world.purged_keys == [[here.key]]
    assert world.calls.index("record") < world.calls.index("purge_decisions")
    assert world.decisions() == {here.key}
    assert run.counts["decisions_purged"] == 1
    # A copy in a namespace the erasure does not reach stays, and is counted.
    assert run.counts["decisions_outside_scope"] == 1
    assert there.key in world.stored_keys


async def test_an_org_admins_erasure_reaches_every_namespace(world: World) -> None:
    world.add(_planning())
    there = sw.decision("k2", PLANNING, ns="repo")
    world.quoting[PLANNING] = [there]
    run = _run(world, selection=_selected(PLANNING), reach="org")
    await speaker_saga.step_decisions(run)
    assert world.purged_keys == [[there.key]]
    assert run.counts["decisions_outside_scope"] == 0


@pytest.mark.parametrize(("include", "purged"), [(False, []), (True, ["k3"])])
async def test_a_decision_that_only_names_the_person_goes_only_when_asked(
    world: World, include: bool, purged: list[str]
) -> None:
    world.add(_planning())
    world.quoting[PLANNING] = [sw.decision("k3", PLANNING, naming=True)]
    await speaker_saga.step_decisions(
        _run(world, selection=_selected(PLANNING), include_naming=include)
    )
    assert [k[4] for keys in world.purged_keys for k in keys] == purged


async def test_an_unconfirmed_purge_leaves_the_step_open_with_its_keys_recorded(
    world: World,
) -> None:
    world.add(_planning())
    d = sw.decision("k1", PLANNING)
    world.quoting[PLANNING] = [d]
    world.unconfirmed.add(d.key)
    run = _run(world, selection=_selected(PLANNING))
    with pytest.raises(speaker_saga.SpeakerPurgeIncomplete, match="1 decisions"):
        await speaker_saga.step_decisions(run)
    assert world.decisions() == {d.key}
    assert run.counts["decisions_purged"] == 0
    # The next run purges the recorded key, found again or not.
    world.unconfirmed.clear()
    world.quoting.clear()
    assert await speaker_saga.step_decisions(run) == 1
    assert world.purged_keys[-1] == [d.key]


async def test_a_replay_purges_exactly_the_recorded_keys(world: World) -> None:
    key = (NS, "extractor", "-", "-", "k9")
    run = sw.run_of(sw.stored(sw.request()), replay=True)
    await run.record([speaker_items.decision_item(key)])
    world.add(_planning())
    world.quoting[PLANNING] = [sw.decision("k1", PLANNING)]
    assert await speaker_saga.step_decisions(run) == 1
    assert world.purged_keys == [[key]]
    assert "find_decisions" not in world.calls


async def _recorded_planning(run: speaker_saga.SpeakerRun) -> None:
    """The item `speaker.rewrite` records for PLANNING before its write."""
    await run.record([("document", NS, PLANNING, speaker_items.dumps({"rev": 2}))])


async def test_a_late_edge_from_a_recorded_document_is_purged(world: World) -> None:
    late = (NS, "extractor", "-", "-", "late")
    world.late[NS] = [late]
    run = _run(world)
    await _recorded_planning(run)
    await speaker_saga.step_decisions(run)
    assert world.purged_keys == [[late]]


async def test_the_late_edge_cut_is_the_edge_clock_to_its_millisecond(world: World) -> None:
    """An edge written in the same second as the step starts, but before it, is not
    a late extraction, whose key would go whatever it quotes. The cut is the store's
    clock, which stamps `changed_at`, kept to the millisecond."""
    world.edge_now = datetime(2026, 10, 2, 15, 0, 31, 897000)
    run = _run(world)
    await _recorded_planning(run)
    await speaker_saga.step_decisions(run)
    assert run.detail["decisions_started_at"] == "2026-10-02T15:00:31.897"
    assert world.late_since == [world.edge_now]
    world.edge_now = datetime(2026, 10, 2, 15, 5)
    await speaker_saga.step_decisions(run)  # a resumed step keeps its first cut
    assert world.late_since[-1] == datetime(2026, 10, 2, 15, 0, 31, 897000)


# ---- speaker.rewrite ----


async def test_a_selected_document_is_recorded_then_rewritten_without_the_persons_turns(
    world: World,
) -> None:
    world.add(_planning())
    run = _run(world, selection=_selected(PLANNING))
    assert await speaker_saga.step_rewrite(run) == 1
    head = world.head(PLANNING)
    assert SHIP not in head.text and DEMO in head.text and PLACEHOLDER in head.text
    assert [p.email for p in head.turn_map.participants] == [BEN.email]
    item = world.recorded("document", NS)[PLANNING]
    assert (item["rev"], item["turns"], item["participants"], item["new"]) == (2, 1, 1, False)
    assert len(item["removed"]) == 1 and len(item["removed"][0]) == sm.REMOVED_KEY_CHARS
    assert world.calls.index("record") < world.calls.index(f"rewrite:{PLANNING}")


async def test_a_held_document_is_listed_and_left_with_a_wait_row(world: World) -> None:
    world.add(_planning())
    world.holds[(NS, PLANNING)] = (7,)
    run = _run(world, selection=_selected(PLANNING))
    assert await speaker_saga.step_rewrite(run) == 0
    assert world.rewritten == []
    assert set(world.recorded("held", NS)) == {PLANNING}
    [wait] = world.waits
    assert wait["docs"] == {PLANNING: (7,)}
    assert wait["turns"] == {PLANNING: 1}
    assert wait["source_names"] == {PLANNING: "zoom"}
    assert wait["reopen_done"] is True
    assert wait["suppression_entry"] == speaker_entries.entry_id_of(sw.ERASURE_ID, NS)


async def test_an_email_match_found_after_the_preview_is_rewritten_and_counted(
    world: World,
) -> None:
    world.add(_planning())
    run = _run(world)
    await speaker_saga.step_rewrite(run)
    assert world.rewritten == [PLANNING]
    assert world.recorded("document", NS)[PLANNING]["new"] is True
    await speaker_saga.step_purge_versions(run)
    assert run.counts["found_after_preview"] == 1


async def test_a_name_only_match_outside_the_selection_is_counted_never_rewritten(
    world: World,
) -> None:
    named = sw.meeting(STANDUP, [("Ana Ruiz", SHIP)], participants=())
    world.add(named)
    run = _run(world, emails=[], names=["Ana Ruiz"])
    assert await speaker_saga.step_rewrite(run) == 0
    assert world.rewritten == []
    assert run.counts["name_only_not_erased"] == 1


async def test_a_silent_attendee_is_taken_off_the_participants(world: World) -> None:
    silent = sw.meeting(STANDUP, [("Ben Ode", DEMO)])
    world.add(silent)
    run = _run(world, selection=_selected(STANDUP))
    assert await speaker_saga.step_rewrite(run) == 1
    head = world.head(STANDUP)
    assert head.text == silent.text
    assert [p.name for p in head.turn_map.participants] == ["Ben Ode"]
    assert world.recorded("document", NS)[STANDUP]["participants"] == 1


async def test_a_moved_head_is_read_again_planned_and_rewritten_once_more(
    world: World,
) -> None:
    world.add(_planning())
    world.conflicts[PLANNING] = 1
    run = _run(world, selection=_selected(PLANNING))
    assert await speaker_saga.step_rewrite(run) == 1
    assert world.calls.count(f"rewrite:{PLANNING}") == 2
    assert SHIP not in world.head(PLANNING).text


async def test_two_conflicts_store_nothing_and_leave_the_document_to_the_census(
    world: World,
) -> None:
    world.add(_planning())
    world.conflicts[PLANNING] = 2
    run = _run(world, selection=_selected(PLANNING))
    assert await speaker_saga.step_rewrite(run) == 0
    assert world.rewritten == []
    residue = await speaker_saga.speaker_residue(run)
    assert residue["loom.discussion_turns"] == 2  # the turn and the participant


async def test_a_title_naming_the_person_is_retitled_or_kept_as_chosen(world: World) -> None:
    interview = sw.meeting(
        INTERVIEW, [("Ben Ode", DEMO), ("Ana Ruiz", SHIP)], title="Interview: Ana Ruiz"
    )
    kept = sw.meeting(STANDUP, [("Ana Ruiz", SHIP)], title="1:1 Ana Ruiz")
    world.add(interview, kept)
    run = _run(
        world,
        names=["Ana Ruiz"],
        selection=_selected(INTERVIEW, STANDUP),
        titles={NS: {INTERVIEW: "retitle", STANDUP: "keep"}},
    )
    await speaker_saga.step_rewrite(run)
    assert world.head(INTERVIEW).row.title == "Meeting · 2026-10-02 15:00 UTC"
    assert world.head(STANDUP).row.title == "1:1 Ana Ruiz"
    assert set(world.recorded("title_kept", NS)) == {STANDUP}
    await speaker_saga.step_purge_versions(run)
    assert (run.counts["titles_rewritten"], run.counts["titles_kept"]) == (1, 1)


async def test_a_rule_note_naming_the_person_is_retitled_after_the_rewrites(
    world: World,
) -> None:
    world.add(sw.meeting(INTERVIEW, [("Ana Ruiz", SHIP)], title="Interview: Ana Ruiz"))
    world.notes[(NS, INTERVIEW)] = "Interview: Ana Ruiz"
    world.notes[(NS, "zoom://acme/meetings/old")] = "1:1 Ana Ruiz 2026-11-04 11:15 UTC"
    world.notes[(NS, "zoom://acme/meetings/other")] = "Budget review"
    run = _run(world, names=["Ana Ruiz"], selection=_selected(INTERVIEW), retitle_later=True)
    await speaker_saga.step_rewrite(run)
    assert world.notes == {
        (NS, INTERVIEW): "Meeting · 2026-10-02 15:00 UTC",
        (NS, "zoom://acme/meetings/old"): "Meeting · 2026-11-04 11:15 UTC",
        (NS, "zoom://acme/meetings/other"): "Budget review",
    }
    assert await speaker_saga.note_residue(run, NS) == 0


async def test_a_deleted_document_is_recorded_removed_for_good_then_purged(
    world: World,
) -> None:
    world.add(_planning(), deleted=True)
    run = _run(world, selection=_selected(PLANNING))
    await speaker_saga.step_rewrite(run)
    assert world.rewritten == []  # a new live revision would undelete it
    assert world.recorded("deleted", NS)[PLANNING]["doc_id"] == f"d-2-{PLANNING}"
    assert world.calls.index("record") < world.calls.index(f"remove_deleted:{PLANNING}")
    await speaker_saga.step_purge_versions(run)
    assert (NS, PLANNING) not in world.gone
    assert run.counts["deleted_documents_purged"] == 1


async def test_a_removal_a_hold_defers_waits_on_the_hold_the_holds_read_now_name(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.add(_planning(), deleted=True)
    world.deferred.add(PLANNING)

    async def hold_placed_since(org: str, ns: str, uris: Any, *, held: Any = None) -> Any:
        return {u: (9,) for u in uris} if held is None else {}

    monkeypatch.setattr(speaker_saga.legal_holds, "held_documents", hold_placed_since)
    run = _run(world, selection=_selected(PLANNING))
    await speaker_saga.step_rewrite(run)
    [wait] = world.waits
    assert wait["docs"] == {PLANNING: (9,)}
    assert set(world.recorded("held", NS)) == {PLANNING}


async def test_a_deferred_removal_no_hold_names_runs_the_step_again(world: World) -> None:
    world.add(_planning(), deleted=True)
    world.deferred.add(PLANNING)
    run = _run(world, selection=_selected(PLANNING))
    with pytest.raises(speaker_saga.SpeakerPurgeIncomplete, match="legal holds"):
        await speaker_saga.step_rewrite(run)
    assert world.waits == []  # never a wait row on a hold that does not exist


# ---- speaker.purge_versions ----


async def test_versions_below_each_rewritten_head_are_purged_and_counted(world: World) -> None:
    world.add(_planning())
    run = _run(world, selection=_selected(PLANNING))
    await speaker_saga.step_rewrite(run)
    assert world.below[(NS, PLANNING)] == 1
    await speaker_saga.step_purge_versions(run)
    assert world.below[(NS, PLANNING)] == 0
    assert (run.counts["documents_rewritten"], run.counts["turns_removed"]) == (1, 1)


async def test_a_hold_placed_since_the_rewrite_wins_over_the_purge(world: World) -> None:
    world.add(_planning())
    run = _run(world, selection=_selected(PLANNING))
    await speaker_saga.step_rewrite(run)
    world.holds[(NS, PLANNING)] = (3,)
    await speaker_saga.step_purge_versions(run)
    assert world.below[(NS, PLANNING)] == 1
    assert set(world.recorded("held", NS)) == {PLANNING}
    assert [w["docs"] for w in world.waits] == [{PLANNING: (3,)}]
    assert run.counts["documents_rewritten"] == 0
    assert await speaker_saga.speaker_residue(run) == {}


# ---- verify.residue ----


async def test_a_completed_run_leaves_no_residue(world: World) -> None:
    world.add(_planning(), sw.meeting(STANDUP, [("Ben Ode", DEMO)]))
    world.add(sw.meeting(INTERVIEW, [("Ana Ruiz", SHIP)]), deleted=True)
    d = sw.decision("k1", PLANNING)
    world.quoting[PLANNING] = [d]
    world.stored_keys.add(d.key)
    run = _run(world, selection=_selected(PLANNING, STANDUP, INTERVIEW))
    await _all_steps(run)
    holder: dict[str, Any] = {}
    run.detail["suppressed_at"] = (naive_utc_now() - timedelta(seconds=600)).isoformat()
    assert await speaker_saga.step_verify(run, holder) == 0
    assert holder["count"] == 0
    assert holder["verified_at"] is not None


async def test_the_census_counts_a_turn_a_decision_and_a_row_below_a_head(
    world: World,
) -> None:
    world.add(_planning())
    d = sw.decision("k1", PLANNING)
    world.quoting[PLANNING] = [d]
    world.stored_keys.add(d.key)
    world.unconfirmed.add(d.key)
    run = _run(world, selection=_selected(PLANNING))
    with pytest.raises(speaker_saga.SpeakerPurgeIncomplete):
        await speaker_saga.step_decisions(run)
    await speaker_saga.step_rewrite(run)
    residue = await speaker_saga.speaker_residue(run)
    assert residue == {"versions:loom.chunks": 1, "decisions:loom.memory": 1}
    holder: dict[str, Any] = {}
    with pytest.raises(saga_steps.ErasureResidueError):
        await speaker_saga.step_verify(run, holder)
    assert holder["count"] == 2


async def test_a_removed_turn_back_under_another_label_is_residue(world: World) -> None:
    world.add(_planning())
    run = _run(world, selection=_selected(PLANNING))
    await speaker_saga.step_rewrite(run)
    await speaker_saga.step_purge_versions(run)
    # A re-sync stores Ana's turn again under a participant whose email it lost: no
    # identifier of the erasure matches it, its hash does.
    nameless = sw.Participant("Ana Ruiz", "", "")
    world.add(
        sw.meeting(
            PLANNING,
            [("Ana Ruiz", SHIP), ("Ben Ode", DEMO)],
            participants=(nameless, BEN),
            revision=4,
        )
    )
    assert await speaker_saga.speaker_residue(run) == {"loom.discussion_turns": 1}


@pytest.mark.parametrize(("ago", "slept"), [(30, 90), (200, None)])
async def test_verify_waits_out_the_settle_window_since_the_entries(
    world: World, monkeypatch: pytest.MonkeyPatch, ago: int, slept: int | None
) -> None:
    sleeps: list[float] = []

    async def sleep(s: float) -> None:
        sleeps.append(s)

    monkeypatch.setattr(speaker_saga.asyncio, "sleep", sleep)
    run = _run(world)
    run.detail["suppressed_at"] = (naive_utc_now() - timedelta(seconds=ago)).isoformat()
    await speaker_saga.step_verify(run, {})
    if slept is None:
        assert sleeps == []
    else:
        [s] = sleeps
        assert slept - 2 <= s <= slept


# ---- replay ----


async def test_a_replay_after_a_restore_rewrites_the_recorded_head_again_and_purges_below(
    world: World,
) -> None:
    """A restore brings back the text the saga rewrote, the person's turn in it, as a new
    live revision with versions below it. The replay rewrites the recorded head again,
    purges what is below it, and counts nothing twice."""
    world.add(_planning())
    scope = sw.stored(sw.request(selection=_selected(PLANNING)))
    first = sw.run_of(scope)
    await speaker_saga.step_rewrite(first)
    await speaker_saga.step_purge_versions(first)
    counted = dict(first.counts)
    assert counted["documents_rewritten"] == 1

    world.add(_planning(revision=7))
    world.below[(NS, PLANNING)] = 4
    world.calls.clear()
    replay = sw.run_of(scope, detail=json.loads(json.dumps(first.detail)), replay=True)
    await speaker_saga.step_rewrite(replay)
    await speaker_saga.step_purge_versions(replay)
    head = world.head(PLANNING)
    assert SHIP not in head.text and DEMO in head.text and PLACEHOLDER in head.text
    assert f"rewrite:{PLANNING}" in world.calls and f"purge_below:{PLANNING}" in world.calls
    assert world.below[(NS, PLANNING)] == 0
    assert replay.counts["documents_rewritten"] == counted["documents_rewritten"]
    assert replay.counts["turns_removed"] == counted["turns_removed"]


async def test_a_replay_runs_the_steps_under_the_claim_and_names_a_failed_one(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    claimed: list[str] = []

    class Claim:
        async def __aenter__(self) -> None:
            claimed.append("in")

        async def __aexit__(self, *a: Any) -> None:
            claimed.append("out")

    async def start_run(*a: Any, **kw: Any) -> speaker_saga.SpeakerRun:
        assert kw["replay"] is True
        return _run(world)

    async def failing(run: speaker_saga.SpeakerRun) -> int:
        raise RuntimeError("store down")

    monkeypatch.setattr(speaker_saga, "saga_claim", lambda org, eid: Claim())
    monkeypatch.setattr(speaker_saga, "start_run", start_run)
    row: dict[str, Any] = {}
    await speaker_saga.replay_steps(
        sw.ORG, sw.ERASURE_ID, "{}", row, [("speaker.suppress", speaker_saga.step_suppress)]
    )  # type: ignore[arg-type]
    assert claimed == ["in", "out"]
    assert "suppressed_at" in json.loads(row["detail"])
    with pytest.raises(saga_steps.ErasureStepError) as e:
        await speaker_saga.replay_steps(
            sw.ORG, sw.ERASURE_ID, "{}", row, [("speaker.rewrite", failing)]
        )  # type: ignore[arg-type]
    assert "speaker.rewrite" in str(e.value)


# ---- the preview record and paging ----


def _from_preview(world: World, **req: Any) -> speaker_saga.SpeakerRun:
    """The run of a request that names the preview record PREVIEW_ID, with only edits."""
    return sw.run_of(sw.stored(sw.request(preview_id=sw.PREVIEW_ID, **req)))


async def test_suppress_copies_the_preview_record_under_the_erasure_id(world: World) -> None:
    world.add(_planning())
    world.preview(_planning())
    run = _from_preview(world)
    await speaker_saga.step_suppress(run)
    [label] = world.recorded(speaker_items.PREVIEW_DOC, NS)[PLANNING]["matched"]
    assert label == sm.label_hash(sw.ORG, "Ana Ruiz")
    assert set(world.recorded(speaker_items.PREVIEW_NAMESPACE)) == {""}
    # Copied before the entry, so a step never reads a selection without it.
    assert world.calls.index("record") < world.calls.index(f"entry:{NS}")
    # Again on a resume: the same rows, keyed.
    rows = dict(world.item_store)
    await speaker_saga.step_suppress(run)
    assert world.item_store == rows


# Fails when a saga whose preview record is gone erases the edits alone and succeeds.
async def test_suppress_fails_closed_without_the_record_and_a_resume_reads_its_copy(
    world: World,
) -> None:
    world.add(_planning())
    run = _from_preview(world)
    with pytest.raises(PreconditionFailedError) as e:
        await speaker_saga.step_suppress(run)
    assert (e.value.extra.get("reason"), e.value.extra.get("namespace")) == ("preview_stale", NS)
    assert "preview again" in e.value.message
    assert f"entry:{NS}" not in world.calls
    world.preview(_planning())
    await speaker_saga.step_suppress(run)
    # The marker is copied last: a saga that holds it holds the namespace's record.
    copied = [kind for (eid, kind, _n, _k) in world.item_store if eid == sw.ERASURE_ID]
    assert copied[-1] == speaker_items.PREVIEW_NAMESPACE
    # A resume once the TTL ended the record goes on from the copy.
    for key in [k for k in world.item_store if k[0] == sw.PREVIEW_ID]:
        del world.item_store[key]
    await speaker_saga.step_suppress(run)
    assert PLANNING in world.recorded(speaker_items.PREVIEW_DOC, NS)


# Fails when a saga copies a record merges may have begun to remove at its TTL: the
# documents gone from it would be neither erased nor counted.
async def test_suppress_copies_no_record_within_an_hour_of_its_ttl(world: World) -> None:
    world.add(_planning())
    world.preview(_planning(), age=speaker_items.PREVIEW_COPYABLE)
    run = _from_preview(world)
    with pytest.raises(PreconditionFailedError) as e:
        await speaker_saga.step_suppress(run)
    assert (e.value.extra.get("reason"), e.value.extra.get("namespace")) == ("preview_stale", NS)
    assert world.recorded(speaker_items.PREVIEW_DOC) == {}
    assert f"entry:{NS}" not in world.calls
    # A minute younger, the record is copied whole.
    world.preview(_planning(), age=speaker_items.PREVIEW_COPYABLE - timedelta(minutes=1))
    await speaker_saga.step_suppress(run)
    assert PLANNING in world.recorded(speaker_items.PREVIEW_DOC, NS)


# Fails when the copy reads run hashes, a few hundred KB a row, ITEM_PAGE rows at a time,
# or hands one insert more than WRITE_BYTES of them.
async def test_the_record_copy_reads_and_inserts_in_bounded_batches_its_marker_last(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    uris = [f"zoom://acme/meetings/m{i}" for i in range(5)]
    docs = [sw.meeting(u, [("Ana Ruiz", SHIP)]) for u in uris]
    world.add(*docs)
    world.preview(*docs)
    runs = speaker_items.dumps({"runs": ["0" * 64] * 4})
    for u in uris:
        world.item_store[(sw.PREVIEW_ID, speaker_items.PREVIEW_RUNS, NS, u)] = runs
    record = {k: v for k, v in world.item_store.items() if k[0] == sw.PREVIEW_ID}
    bound = 2 * max(len(v) for v in record.values())
    monkeypatch.setattr(speaker_items, "WRITE_BYTES", bound)
    monkeypatch.setattr(speaker_items, "RUNS_PAGE", 2)
    inserts: list[list[Any]] = []
    insert = speaker_items.insert_items

    async def counted(org: str, erasure_id: str, at: Any, rows: Any, **kw: Any) -> None:
        inserts.append(list(rows))
        await insert(org, erasure_id, at, rows, **kw)

    monkeypatch.setattr(speaker_items, "insert_items", counted)
    await speaker_saga.step_suppress(_from_preview(world))
    assert len(inserts) >= 3
    assert all(sum(len(r[3]) for r in rows) <= bound for rows in inserts)
    assert inserts[-1][-1][0] == speaker_items.PREVIEW_NAMESPACE
    copied = {(kind, ns, key): v for rows in inserts for kind, ns, key, v in rows}
    assert copied == {(kind, ns, key): v for (_id, kind, ns, key), v in record.items()}
    reads = [n for kind, _ns, n in world.item_reads if kind == speaker_items.PREVIEW_RUNS]
    assert reads == [2, 2, 2]


# Fails when an org-wide erasure makes one insert a namespace to copy its record.
async def test_the_record_copy_of_many_small_namespaces_shares_one_insert(world: World) -> None:
    spread = [f"team{i}" for i in range(5)]
    for ns in spread:
        world.preview(ns=ns)  # each answered with nothing listed: a marker alone
    await speaker_saga.step_suppress(_from_preview(world, namespaces=spread))
    assert world.calls.count("record") == 1
    assert all(world.recorded(speaker_items.PREVIEW_NAMESPACE, ns) for ns in spread)


async def test_a_recorded_document_the_request_does_not_name_is_erased_with_every_name(
    world: World,
) -> None:
    standup = sw.meeting(STANDUP, [("Ana Ruiz", SHIP), ("Ben Ode", DEMO)])
    world.add(_planning(), standup)
    world.preview(_planning(), standup)
    # The request carries one edit: the standup left out. The planning meeting is erased
    # with the names the preview matched, though the request never names it.
    run = _from_preview(world, selection={NS: {STANDUP: []}})
    await speaker_saga.step_suppress(run)
    await speaker_saga.step_rewrite(run)
    assert world.rewritten == [PLANNING]
    assert world.recorded("document", NS)[PLANNING]["new"] is False
    assert SHIP in world.head(STANDUP).text


# Fails when the rewrite reads a namespace's copied record again for its name-only count.
async def test_the_rewrite_reads_each_namespaces_record_once(world: World) -> None:
    for ns in (NS, "sales"):
        world.preview(ns=ns)
    run = _from_preview(world, namespaces=[NS, "sales"])
    await speaker_saga.step_suppress(run)
    world.item_reads.clear()
    await speaker_saga.step_rewrite(run)
    reads = [ns for kind, ns, _n in world.item_reads if kind == speaker_items.PREVIEW_DOC]
    assert reads == [NS, "sales"]


async def test_a_scope_an_earlier_build_stored_copies_nothing_and_erases_its_selection(
    world: World,
) -> None:
    world.add(_planning())
    run = _run(world, selection=_selected(PLANNING))
    await speaker_saga.step_suppress(run)
    assert world.recorded(speaker_items.PREVIEW_DOC) == {}
    await speaker_saga.step_rewrite(run)
    assert world.recorded("document", NS)[PLANNING]["new"] is False


async def test_strong_matches_past_the_selection_are_paged_and_each_recorded_first(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """More matches than one read lists, and more than a page of documents, all erased
    by one run with no bound on their number; each recorded before its rewrite."""
    monkeypatch.setattr(speaker_saga, "MATCH_PAGE", 3)
    monkeypatch.setattr(speaker_saga, "PAGE", 2)
    uris = [f"zoom://acme/meetings/m{i:02}" for i in range(7)]
    world.add(*(sw.meeting(u, [("Ana Ruiz", SHIP), ("Ben Ode", DEMO)]) for u in uris))
    world.preview()
    rewrite = speaker_saga.speaker_documents.rewrite_document
    unrecorded: list[str] = []

    async def recorded_first(org: str, ns: str, d: Any, *a: Any, **kw: Any) -> Any:
        if d.source_uri not in world.recorded("document", ns):
            unrecorded.append(d.source_uri)
        return await rewrite(org, ns, d, *a, **kw)

    monkeypatch.setattr(speaker_saga.speaker_documents, "rewrite_document", recorded_first)
    run = _from_preview(world)
    await speaker_saga.step_suppress(run)
    assert await speaker_saga.step_rewrite(run) == 7
    assert sorted(world.rewritten) == uris
    assert unrecorded == []
    await speaker_saga.step_purge_versions(run)
    assert run.counts["found_after_preview"] == 7
    assert await speaker_saga.speaker_residue(run) == {}


async def test_more_owed_documents_than_one_read_lists_name_the_namespace_as_a_quoted_name(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the text of `SpeakerDeliveriesOwed` holds the namespace's name outside
    `quoted_name`."""
    name = "team' corp"

    async def too_many(org: str, ns: str) -> list[Any]:
        raise speaker_saga.OwedHeadsTooMany(ns)

    monkeypatch.setattr(speaker_saga.speaker_documents, "owed_heads", too_many)
    with pytest.raises(speaker_saga.SpeakerDeliveriesOwed) as e:
        await speaker_saga._owed(_run(world), name)
    assert f"documents of {quoted_name(name)} wait" in str(e.value)


async def test_recorded_decisions_are_purged_a_batch_at_a_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(speaker_saga, "DECISION_BATCH", 2)
    world.add(_planning())
    found = [sw.decision(f"k{i}", PLANNING) for i in range(5)]
    world.quoting[PLANNING] = found
    world.stored_keys |= {d.key for d in found}
    run = _run(world, selection=_selected(PLANNING))
    assert await speaker_saga.step_decisions(run) == 5
    assert [len(keys) for keys in world.purged_keys] == [2, 2, 1]
    assert run.counts["decisions_purged"] == 5
    assert ("decision", None, 2) in world.item_reads
    assert "decisions:loom.memory" not in await speaker_saga.speaker_residue(run)


# Fails when the census counts a decision mined late from two pages of documents twice.
async def test_the_census_counts_a_late_decision_of_two_pages_once(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(speaker_saga, "ITEM_PAGE", 1)
    world.late[NS] = [(NS, "extractor", "-", "-", "late")]
    run = _run(world)
    rev = speaker_items.dumps({"rev": 2})
    await run.record([("document", NS, uri, rev) for uri in (PLANNING, STANDUP)])
    assert await speaker_saga.speaker_residue(run) == {"loom.decision_sources": 1}
    assert len(world.late_since) == 2  # one read a page


async def test_the_census_reads_the_recorded_items_a_page_at_a_time(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(speaker_saga, "ITEM_PAGE", 2)
    uris = [f"zoom://acme/meetings/m{i:02}" for i in range(5)]
    world.add(*(sw.meeting(u, [("Ana Ruiz", SHIP)]) for u in uris))
    run = _run(world, selection=_selected(*uris))
    await _all_steps(run)
    # A re-sync brings one person's turn back: the census finds it on the last page.
    world.add(sw.meeting(uris[-1], [("Ana Ruiz", SHIP)], revision=9))
    world.item_reads.clear()
    assert await speaker_saga.speaker_residue(run) == {"loom.discussion_turns": 2}
    reads = [limit for kind, _ns, limit in world.item_reads if kind == "document"]
    assert len(reads) >= 3 and set(reads) == {2}


# ---- what the source removed, the code rows and the mirrors ----

LOGIN = "github:octo-ana"
MIRROR = "acl-0123456789abcdef0123abcd"


def _removed_since(world: World, *, held: bool) -> Any:
    """PLANNING previewed with Ana's passage, then a revision without her; `held`: a
    revision below the head still holds her words."""
    d = sw.timed(PLANNING, [("Ana Ruiz", SHIP, 1_000), ("Ben Ode", DEMO, 9_000)])
    world.add(d)
    world.preview(d)
    world.add(sw.timed(PLANNING, [("Ben Ode", DEMO, 9_000)], (BEN,), revision=3))
    if held:
        world.copies[(NS, PLANNING)] = [d.text]
        world.below[(NS, PLANNING)] = 2
    return d


# Fails when a passage a copy still holds is reported already removed, or one no copy holds
# has its versions purged and counted as erased.
@pytest.mark.parametrize("held", [False, True], ids=["no-copy", "a-copy-holds-it"])
async def test_a_passage_the_source_removed_is_erased_from_its_copies_or_already_removed(
    world: World, held: bool
) -> None:
    _removed_since(world, held=held)
    run = _from_preview(world)
    await speaker_saga.step_suppress(run)
    await speaker_saga.step_rewrite(run)
    assert world.rewritten == []
    erased, removed = world.recorded("erased", NS), world.recorded("already_removed", NS)
    assert (set(erased), set(removed)) == (({PLANNING}, set()) if held else (set(), {PLANNING}))
    if held:
        assert await speaker_saga.speaker_residue(run) == {"versions:loom.chunks": 2}
    await speaker_saga.step_purge_versions(run)
    assert (run.counts["copies_purged"], run.counts["already_removed"]) == (
        (1, 0) if held else (0, 1)
    )
    assert world.copies.get((NS, PLANNING)) is None
    assert (f"purge_below:{PLANNING}" in world.calls) is held
    assert await speaker_saga.speaker_residue(run) == {}
    # A resume records nothing again.
    await speaker_saga.step_rewrite(run)
    assert world.recorded("erased", NS) == erased
    assert world.recorded("already_removed", NS) == removed


async def test_a_listed_document_with_no_head_left_is_purged_whole(world: World) -> None:
    d = _removed_since(world, held=True)
    del world.live[(NS, PLANNING)]
    run = _from_preview(world)
    await speaker_saga.step_suppress(run)
    await speaker_saga.step_rewrite(run)
    assert world.recorded("erased", NS)[PLANNING] == {"rev": 0, "deleted": False}
    await speaker_saga.step_purge_versions(run)
    assert f"purge_headless:{PLANNING}" in world.calls
    assert world.copies.get((NS, PLANNING)) is None and SHIP in d.text
    assert run.counts["copies_purged"] == 1


async def test_code_rows_lose_the_text_of_each_login_the_person_matched(world: World) -> None:
    world.logins = ("octo-ana",)
    run = _run(world, upstream_ids=[LOGIN], namespaces=[NS, "sales"])
    assert await speaker_saga.step_code_rows(run) == 2
    assert world.stripped == [(NS, ("octo-ana",)), ("sales", ("octo-ana",))]
    assert run.counts["code_rows_stripped"] == 2
    assert sm.CODE_HOST_KIND in run.detail["upstream_holders"]
    # Run again, the step strips the rows it finds and counts them.
    world.stripped.clear()
    await speaker_saga.step_code_rows(run)
    assert world.stripped == [(NS, ("octo-ana",)), ("sales", ("octo-ana",))]


async def test_a_person_with_no_login_strips_no_code_row(world: World) -> None:
    world.logins = ("octo-ana",)
    run = _run(world)
    assert await speaker_saga.step_code_rows(run) == 0
    assert world.stripped == [] and run.counts.get("code_rows_stripped", 0) == 0
    assert sm.CODE_HOST_KIND not in run.detail.get("upstream_holders", [])


@pytest.mark.parametrize("choice", ["include", "leave"])
async def test_an_included_mirror_line_is_erased_and_a_left_one_untouched(
    world: World, choice: str
) -> None:
    copy = sw.meeting(PLANNING, [("Ana Ruiz", SHIP), ("Ben Ode", DEMO)], ns=MIRROR)
    world.add(_planning(), copy)
    world.preview(_planning())
    world.live_mirrors = {NS: MIRROR}
    run = _from_preview(world, mirrors={MIRROR: choice})
    await _all_steps(run)
    # The entry is the scope's: the mirror's writes are kept out by their home's.
    assert {ns for ns, _id in world.entries} == {NS}
    assert SHIP not in world.head(PLANNING).text
    assert (SHIP in world.head(PLANNING, ns=MIRROR).text) is (choice == "leave")
    assert run.counts["documents_rewritten"] == 1
    assert run.detail.get("mirror_lines") == ({MIRROR: 1} if choice == "include" else None)
    assert await speaker_saga.speaker_residue(run) == {}
