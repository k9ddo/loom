"""What a confirmation finds of a passage the preview listed: still there, changed, moved
into another author's turn, erased from the copies that still hold it, or already removed
when no copy does. Decided by the passage's identity and its recorded runs, never by who
changed the item."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta

import pytest

from server.erasure.domain import speaker_match as sm
from server.knowledge.domain.discussion import Kind, Participant, Turn, TurnMap

ORG = "acme"
ANA = sm.ClearPerson.of(["ana@acme.com"], [], [])
PEOPLE = (Participant("Ana Ruiz", "ana@acme.com", ""), Participant("Bo Lee", "bo@acme.com", ""))
WORDS = "the release moves to friday because the payments review found two open issues"
OTHER = "thanks for the update and I will tell the support team about the new date"
EDITED = "the release stays on thursday as planned and nothing else changes this week"
T0 = datetime(2026, 3, 2, 9, 0, tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class Said:
    """One turn: who said it and its words, with the fields an identity form reads."""

    ref: int  # index into PEOPLE
    words: str
    link: str = ""
    at: datetime | None = None
    offset_ms: int | None = None
    file: int = 0


def _map(kind: Kind, item_type: str, said: list[Said]) -> tuple[TurnMap, str]:
    text, turns = "", []
    for n, s in enumerate(said, 1):
        if text:
            text += "\n\n"
        start = len(text)
        speaker = PEOPLE[s.ref].name
        text += f"{speaker}: {s.words}"
        turns.append(
            Turn(n, speaker, s.ref, s.offset_ms, None, s.at, start, len(text), s.link, None, s.file)
        )
    turn_map = TurnMap(
        kind=kind,
        item_type=item_type,
        item_time=None,
        time_precision="turn",
        recording_start=None,
        recording_link="",
        topic="",
        participants=PEOPLE,
        turns=tuple(turns),
        low_confidence=(),
        confidence_available=False,
    )
    return turn_map, text


def _passages(turn_map: TurnMap, text: str) -> list[sm.Passage]:
    """The person's passages as a preview records them and a confirmation reads them."""
    m = sm.match_turn_map(ANA, turn_map, text, selected=None)
    turns, bodies = [], {}
    for t in turn_map.turns:
        if t.turn_id in m.turn_ids:
            body = sm.turn_body(text, t)
            h = sm.turn_sha256(t.speaker, body)
            turns.append({"hash": h, "id": sm.passage_identity(turn_map, t)})
            bodies[h] = body
    return sm.passages_of({"turns": turns}, sm.runs_record(ORG, bodies))


def _now(turn_map: TurnMap, text: str) -> sm.ItemNow:
    m = sm.match_turn_map(ANA, turn_map, text, selected=None)
    return sm.item_now(ORG, turn_map, text, m)


def _found(
    before: tuple[TurnMap, str], after: tuple[TurnMap, str] | None, copies: sm.Copies
) -> list[sm.Gone]:
    now = _now(*after) if after is not None else None
    return [sm.gone(p, now, copies) for p in _passages(*before)]


# Each identity form: the item before, given the person's turn; how a later revision
# names the same turn (`edit` with other words) and drops it (`drop`).
FORMS: dict[str, tuple[Kind, str, dict[str, object]]] = {
    "chat_permalink": ("chat", "slack_thread", {"link": "https://acme.example.com/m/1"}),
    "chat_time": ("chat", "slack_thread", {"at": T0}),
    "meeting_file_offset": ("meeting", "meeting_transcript", {"offset_ms": 61_000, "file": 2}),
    "upstream_comment_link": (
        "chat",
        "issue_thread",
        {"link": "https://code.example.com/acme/app/issues/7#comment-42", "at": T0},
    ),
}


def _form(form: str, words: str) -> Said:
    _kind, _type, fields = FORMS[form]
    return Said(0, words, **fields)  # type: ignore[arg-type]


def _opener(form: str) -> Said:
    """Another author's turn before the person's, with an identity of its own."""
    _kind, item_type, _ = FORMS[form]
    if FORMS[form][0] == "meeting":
        return Said(1, OTHER, offset_ms=1_000, file=1)
    if item_type == "issue_thread":
        return Said(1, OTHER, link="https://code.example.com/acme/app/issues/7", at=T0)
    return Said(1, OTHER, link="https://acme.example.com/m/0", at=T0 - timedelta(minutes=5))


@pytest.mark.parametrize("form", sorted(FORMS))
def test_each_identity_form_tells_kept_changed_and_removed_apart(form: str) -> None:
    kind, item_type, _ = FORMS[form]
    before = _map(kind, item_type, [_opener(form), _form(form, WORDS)])
    # The same identity in a later revision, a reply appended after it.
    reply = Said(1, OTHER + " again", link="https://acme.example.com/m/9", at=T0 + timedelta(1))
    kept = _map(kind, item_type, [_opener(form), _form(form, WORDS), reply])
    assert _found(before, kept, sm.Copies()) == ["kept"]
    # The person's turn of that identity now holds other words.
    edited = _map(kind, item_type, [_opener(form), _form(form, EDITED)])
    assert _found(before, edited, sm.Copies()) == ["changed"]
    # The turn is gone: removed when no copy holds its words, erased when one does.
    dropped = _map(kind, item_type, [_opener(form)])
    assert _found(before, dropped, sm.Copies()) == ["already_removed"]
    held = sm.Copies.of(ORG, [before[1]])
    assert _found(before, dropped, held) == ["erased"]


def test_a_written_items_body_is_named_by_its_position() -> None:
    before = _map("chat", "email_thread", [Said(0, WORDS), Said(1, OTHER)])
    assert [p.identity for p in _passages(*before)] != [""]
    edited = _map("chat", "email_thread", [Said(0, EDITED), Said(1, OTHER)])
    assert _found(before, edited, sm.Copies()) == ["changed"]
    # An issue whose first turn is another author's holds no body of the person's.
    issue = _map("chat", "issue_thread", [Said(1, OTHER), Said(0, WORDS)])
    assert [p.identity for p in _passages(*issue)] == [""]


def test_a_passage_whose_words_moved_into_another_authors_turn_is_moved() -> None:
    before = _map(
        "chat", "slack_thread", [Said(1, OTHER, at=T0), Said(0, WORDS, at=T0 + timedelta(1))]
    )
    quoted = _map("chat", "slack_thread", [Said(1, f"{OTHER} and {WORDS}", at=T0)])
    assert _found(before, quoted, sm.Copies()) == ["moved"]
    # A run shorter than QUOTE_RUN words in another turn is no move.
    short = " ".join(WORDS.split()[: sm.QUOTE_RUN - 1])
    mention = _map("chat", "slack_thread", [Said(1, f"{OTHER} {short}", at=T0)])
    assert _found(before, mention, sm.Copies()) == ["already_removed"]


def test_a_copy_the_read_did_not_reach_reports_erased() -> None:
    before = _map("chat", "slack_thread", [Said(0, WORDS, at=T0)])
    dropped = _map("chat", "slack_thread", [Said(1, OTHER, at=T0 + timedelta(1))])
    assert _found(before, dropped, sm.Copies(partial=True)) == ["erased"]
    # A copy that holds other words only does not hold the passage.
    assert _found(before, dropped, sm.Copies.of(ORG, [OTHER])) == ["already_removed"]


def test_an_item_with_no_head_is_decided_by_its_copies() -> None:
    before = _map("chat", "slack_thread", [Said(0, WORDS, at=T0)])
    assert _found(before, None, sm.Copies()) == ["already_removed"]
    assert _found(before, None, sm.Copies.of(ORG, [before[1]])) == ["erased"]


def test_a_passage_too_short_for_a_run_is_held_by_any_copy_with_text() -> None:
    before = _map("chat", "slack_thread", [Said(0, "ship it", at=T0)])
    [passage] = _passages(*before)
    assert passage.runs == frozenset()
    dropped = _map("chat", "slack_thread", [Said(1, OTHER, at=T0 + timedelta(1))])
    assert _found(before, dropped, sm.Copies()) == ["already_removed"]
    assert _found(before, dropped, sm.Copies.of(ORG, ["  "])) == ["already_removed"]
    assert _found(before, dropped, sm.Copies.of(ORG, [OTHER])) == ["erased"]


def test_a_record_with_no_identity_reads_an_absent_passage_as_changed() -> None:
    before = _map("chat", "slack_thread", [Said(0, WORDS, at=T0)])
    [passage] = _passages(*before)
    old = replace(passage, identity="", runs=frozenset())
    dropped = _now(*_map("chat", "slack_thread", [Said(1, OTHER, at=T0 + timedelta(1))]))
    assert sm.gone(old, dropped, sm.Copies()) == "changed"
    # An earlier build's record row holds no `id` and no `by_turn`.
    [read] = sm.passages_of({"turns": [{"hash": passage.turn_sha256}]}, {})
    assert (read.identity, read.runs) == ("", frozenset())


def test_the_identity_is_a_short_hash_and_holds_no_address() -> None:
    link = "https://acme.example.com/m/1"
    turn_map, text = _map("chat", "slack_thread", [Said(0, WORDS, link=link)])
    ident = sm.passage_identity(turn_map, turn_map.turns[0])
    assert len(ident) == sm.IDENTITY_CHARS and link not in ident
    # A meeting turn without an offset and a time names nothing.
    meeting, _ = _map("meeting", "meeting_transcript", [Said(0, WORDS)])
    assert sm.passage_identity(meeting, meeting.turns[0]) == ""
