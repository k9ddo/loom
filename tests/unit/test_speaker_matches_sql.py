"""The speaker preview's statements on clickhouse-local against the production table
definitions: S7's map keys per bound (address, revision), S0 and S1 over the heads and
maps they join, S1's count past its cap, S4's sample, S4t's top labels and the uploads'
labels, S5's titles by whole words as names are compared, and S6's match on the latest
map of a head, unmerged versions included, and S8's ids stored beside an email. Skips
without the `clickhouse` binary."""

from __future__ import annotations

import hashlib
import json
from typing import Any

import pytest

from server.core.naming import not_reserved_sql
from server.erasure.domain.person_hash import key_prefix, title_token_sequences
from server.knowledge.store import speaker_matches as sm
from tests.unit import clickhouse_local
from tests.unit.clickhouse_local import CLICKHOUSE, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")

RESERVED = "acl-0123456789abcdef01234567"
_DOC_ID = "00000000-0000-0000-0000-000000000001"
_META = '{"ingested_format":"transcript"}'


def _map(
    ns: str,
    uri: str,
    revision: int,
    version: int,
    keys: list[str],
    speakers: list[str] = (),
    kind: str = "meeting",
) -> str:
    """A `kind` map whose turns are spoken by `speakers`, one turn each."""
    n = len(speakers)
    return (
        "INSERT INTO loom.discussion_turns (org, namespace, source_uri, revision, doc_id, kind, "
        "item_type, time_precision, speaker_keys, turn_speaker, turn_speaker_ref, turn_start_ms, "
        "turn_end_ms, turn_file, turn_said_at, turn_char_start, turn_char_end, turn_permalink, "
        f"turn_confidence, low_confidence, version) VALUES ('acme', '{ns}', '{uri}', {revision}, "
        f"'{_DOC_ID}', '{kind}', 'meeting_transcript', 'turn', {keys!r}, {list(speakers)!r}, "
        f"{[-1] * n}, {[0] * n}, {[0] * n}, {[1] * n}, {['2026-11-03 14:00:00'] * n}, {[0] * n}, "
        f"{[1] * n}, {[''] * n}, {[0.0] * n}, [], {version})"
    )


def _doc(
    ns: str,
    uri: str,
    revision: int,
    *,
    deleted: bool = False,
    tags: list[str] = (),
    title: str = "",
) -> str:
    gone = "now64(3)" if deleted else "NULL"
    return (
        "INSERT INTO loom.documents (org, namespace, source_uri, doc_id, title, content, "
        "metadata, tags, version, superseded_at, ingested_at, revision) VALUES ('acme', "
        f"'{ns}', '{uri}', '{_DOC_ID}', {title!r}, 'text', '{_META}', {list(tags)!r}, "
        f"{revision}, {gone}, now64(3), {revision})"
    )


def _rows(setup: list[str], sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    return clickhouse_local.run([ddl("discussion_turns"), ddl("documents"), *setup], sql, params)


def test_s7_answers_the_later_version_of_one_revisions_map() -> None:
    rows = _rows(
        [
            _map("eng", "zoom://a", 3, 1, ["name:ana"]),
            _map("eng", "zoom://a", 3, 2, ["email:ana@acme.com"]),
        ],
        sm.OWED_MAP_KEYS,
        {"org": "acme", "ns": "eng", "pairs": [("zoom://a", 3)], "limit": 1},
    )
    assert [(r["source_uri"], int(r["revision"]), r["keys"]) for r in rows] == [
        ("zoom://a", 3, ["email:ana@acme.com"])
    ]


def test_s7_answers_no_row_for_a_revision_with_no_map() -> None:
    rows = _rows(
        [_map("eng", "zoom://a", 2, 1, ["email:ana@acme.com"])],
        sm.OWED_MAP_KEYS,
        {"org": "acme", "ns": "eng", "pairs": [("zoom://a", 3)], "limit": 1},
    )
    assert rows == []


def test_s7_answers_no_row_for_another_addresss_map_at_the_revision() -> None:
    rows = _rows(
        [_map("eng", "zoom://b", 3, 1, ["email:ana@acme.com"])],
        sm.OWED_MAP_KEYS,
        {"org": "acme", "ns": "eng", "pairs": [("zoom://a", 3)], "limit": 1},
    )
    assert rows == []


def test_s0_leaves_reserved_names_out_on_both_legs() -> None:
    assert sm.discussion_namespaces_sql().count(not_reserved_sql()) == 2
    rows = _rows(
        [
            _map("eng", "zoom://a", 1, 1, ["name:ana"]),
            _map(RESERVED, "zoom://a", 1, 1, ["name:ana"]),
            _doc("ops", "zoom://b", 1),
            _doc(RESERVED, "zoom://b", 1),
        ],
        sm.discussion_namespaces_sql(),
        {"org": "acme", "limit": 10},
    )
    assert [r["namespace"] for r in rows] == ["eng", "ops"]


def test_s1_keeps_a_match_at_an_older_revision_out() -> None:
    setup = [
        _map("eng", "zoom://a", 1, 1, ["email:ana@acme.com"]),
        _map("eng", "zoom://a", 2, 1, ["email:ben@acme.com"]),
        _doc("eng", "zoom://a", 2),
        _map("eng", "zoom://c", 1, 1, ["email:ana@acme.com"]),
        _doc("eng", "zoom://c", 1, deleted=True),
    ]
    params = {"org": "acme", "ns": "eng", "keys": ["email:ana@acme.com"], "limit": 10}
    assert _rows(setup, sm.CANDIDATE_URIS, params) == []
    deleted = _rows(setup, sm.DELETED_CANDIDATE_URIS, params)
    assert [r["source_uri"] for r in deleted] == ["zoom://c"]


@pytest.mark.parametrize("spoken_first", [True, False])
def test_s4_samples_a_document_where_the_label_speaks(spoken_first: bool) -> None:
    """A participant's name is a `name:` key too: a meeting the person only attended
    holds the label with no turn of it, and is no sample while one where it speaks is."""
    label = "name:ana ruiz"
    attended = [
        _map("eng", f"zoom://quiet-{n}", 1, 1, [label, "name:ben"], ["Ben"]) for n in range(3)
    ]
    spoke = [_map("eng", "zoom://spoke", 1, 1, [label, "name:ben"], ["Ben", "Ana  Ruiz "])]
    heads = [
        _doc("eng", uri, 1, tags=["source:Weekly"])
        for uri in ("zoom://quiet-0", "zoom://quiet-1", "zoom://quiet-2", "zoom://spoke")
    ]
    setup = (spoke + attended if spoken_first else attended + spoke) + heads
    params = {"org": "acme", "ns": "eng", "labels": [label], "per_source": 1}
    [row] = _rows(setup, sm.LABEL_COUNTS, params)
    assert (row["source_tag"], row["label"], int(row["items"])) == ("source:Weekly", label, 4)
    assert row["sample_uri"] == "zoom://spoke"


@pytest.mark.parametrize("order", [(0, 1, 2), (2, 1, 0), (1, 2, 0)])
def test_s4_samples_the_same_document_whatever_order_the_maps_are_read_in(
    order: tuple[int, ...],
) -> None:
    """The label speaks in three meetings of each of two sources, which tie on count: the
    sample is the last address where it speaks, of the first source, however the maps
    were written."""
    label = "name:ana ruiz"
    pairs = [(source, n) for source in ("a", "b") for n in order]
    maps = [_map("eng", f"zoom://{s}-{n}", 1, 1, [label], ["Ana Ruiz"]) for s, n in pairs]
    heads = [_doc("eng", f"zoom://{s}-{n}", 1, tags=[f"source:{s}"]) for s, n in pairs]
    params = {"org": "acme", "ns": "eng", "labels": [label], "per_source": 1}
    rows = _rows(maps + heads, sm.LABEL_COUNTS, params)
    assert [(r["source_tag"], int(r["items"]), r["sample_uri"]) for r in rows] == [
        ("source:a", 3, "zoom://a-2"),
        ("source:b", 3, "zoom://b-2"),
    ]


def test_s1_counts_every_head_past_its_cap() -> None:
    """1,005 transcripts name her: S1 reads one past a cap of 1,000, and its count leg
    answers all 1,005, so the preview says 5 more and not 1."""
    setup = [
        "INSERT INTO loom.discussion_turns (org, namespace, source_uri, revision, doc_id, kind, "
        "item_type, time_precision, speaker_keys, version) SELECT 'acme', 'eng', "
        f"concat('zoom://', toString(number)), 1, '{_DOC_ID}', 'meeting', 'meeting_transcript', "
        "'turn', ['email:ana@acme.com'], 1 FROM numbers(1005)",
        "INSERT INTO loom.documents (org, namespace, source_uri, doc_id, content, metadata, "
        "version, ingested_at, revision) SELECT 'acme', 'eng', concat('zoom://', "
        f"toString(number)), '{_DOC_ID}', 'text', '{_META}', 1, now64(3), 1 FROM numbers(1005)",
    ]
    params = {"org": "acme", "ns": "eng", "keys": ["email:ana@acme.com"]}
    assert len(_rows(setup, sm.CANDIDATE_URIS, params | {"limit": 1001})) == 1001
    assert _rows(setup, sm.CANDIDATE_COUNT, params) == [{"n": 1005}]
    assert _rows(setup, sm.DELETED_CANDIDATE_COUNT, params) == [{"n": 0}]


def test_s5_counts_only_titles_that_name_the_person_against_its_limit() -> None:
    """200 titles hold "ana" inside a longer word and sort first: the LIMIT of 200 still
    reaches the one title that names her, and the channel name spelled with dashes."""
    setup = [
        "INSERT INTO loom.documents (org, namespace, source_uri, doc_id, title, content, "
        "metadata, version, ingested_at, revision) SELECT 'acme', 'eng', "
        "concat('zoom://a', leftPad(toString(number), 3, '0')), "
        f"'{_DOC_ID}', concat(['Management sync ', 'Analytics ', 'Canada call '][number % 3 + 1], "
        f"toString(number)), 'text', '{_META}', 1, now64(3), 1 FROM numbers(200)",
        _doc("eng", "zoom://y", 1, title="ANA-RUIZ-onboarding"),
        _doc("eng", "zoom://z", 1, title="Interview: Ana Ruiz"),
    ]
    needles = title_token_sequences(["Ana Ruiz", "Ana"], [])
    params = {"org": "acme", "ns": "eng", "pattern": sm.title_pattern(needles), "limit": 200}
    rows = _rows(setup, sm.TITLES_NAMING, params)
    assert [r["source_uri"] for r in rows] == ["zoom://y", "zoom://z"]
    org = {"org": "acme", "nss": ["eng"], "pattern": params["pattern"], "limit_by": 200}
    assert [r["source_uri"] for r in _rows(setup, sm.TITLES_NAMING_ORG, org)] == [
        "zoom://y",
        "zoom://z",
    ]


def test_s4t_reads_the_uploads_by_their_empty_source_tag() -> None:
    """An upload carries no `source:` tag; S4t reads its tag as '', which is how the
    suggestions of an unchecked upload are asked for."""
    setup = [
        _map("eng", "zoom://u", 1, 1, ["name:ana r.", "email:ana@acme.com"], ["Ana R."]),
        _doc("eng", "zoom://u", 1),
        _map("eng", "zoom://w", 1, 1, ["name:ana r."], ["Ana R."]),
        _doc("eng", "zoom://w", 1, tags=["source:Weekly"]),
    ]
    params = {"org": "acme", "ns": "eng", "tags": [""], "per_source": 5}
    [row] = _rows(setup, sm.TOP_LABELS, params)
    assert (row["source_tag"], row["label"], int(row["items"])) == ("", "name:ana r.", 1)


def test_s4t_keeps_each_sources_most_common_labels() -> None:
    """Per listed source, the `per_source` most common `name:` keys of its live heads; a
    deleted head and a source not listed count for nothing."""
    setup = [
        _map("eng", "zoom://a", 1, 1, ["name:ana", "name:ben"]),
        _doc("eng", "zoom://a", 1, tags=["source:Weekly"]),
        _map("eng", "zoom://b", 1, 1, ["name:ana", "name:cy"]),
        _doc("eng", "zoom://b", 1, tags=["source:Weekly"]),
        _map("eng", "zoom://c", 1, 1, ["name:cy", "name:dee"]),
        _doc("eng", "zoom://c", 1, tags=["source:Weekly"], deleted=True),
        _map("eng", "zoom://d", 1, 1, ["name:ben"]),
        _doc("eng", "zoom://d", 1, tags=["source:Board"]),
    ]
    params = {"org": "acme", "ns": "eng", "tags": ["source:Weekly"], "per_source": 2}
    rows = _rows(setup, sm.TOP_LABELS, params)
    assert [(r["label"], int(r["items"])) for r in rows] == [("name:ana", 2), ("name:ben", 1)]


def test_s5_matches_titles_as_names_are_compared() -> None:
    """The needles are NFKC and casefolded words: "Weiß" is "weiss", full-width letters
    are their ASCII forms, and an accented name stays a whole word."""
    setup = [
        _doc("eng", "zoom://a", 1, title="1:1 Anna Weiß"),
        _doc("eng", "zoom://b", 1, title="ANNA WEISS sync"),
        _doc("eng", "zoom://c", 1, title="Ｊｏｓé Ruíz intro"),
        _doc("eng", "zoom://d", 1, title="Josério planning"),
        _doc("eng", "zoom://e", 1, title="Weißwurst lunch"),
    ]
    needles = title_token_sequences(["Anna Weiß", "José Ruíz"], [])
    assert needles == {("anna", "weiss"), ("josé", "ruíz")}
    params = {"org": "acme", "ns": "eng", "pattern": sm.title_pattern(needles), "limit": 10}
    rows = _rows(setup, sm.TITLES_NAMING, params)
    assert [r["source_uri"] for r in rows] == ["zoom://a", "zoom://b", "zoom://c"]


_ANA = "email:ana@acme.com"
_BEN = "email:ben@acme.com"


def _s6(setup: list[str], kind: str = "", *, uids: list[str] = ()) -> list[tuple[str, int]]:
    """S6's strong hits for Ana over `setup` (her email, and the upstream-id keys `uids`),
    live heads only, maps of `kind`."""
    p = key_prefix("acme")
    params = {
        "org": "acme",
        "ns": "eng",
        "p": p,
        "emails": [hashlib.sha256(f"{p}{_ANA}".encode()).hexdigest()],
        "slack": [],
        "uids": [hashlib.sha256(f"{p}{k}".encode()).hexdigest() for k in uids],
        "names": [],
        "name_only": False,
        "deleted": False,
        "limit": 10,
        "after": "",
        "kind": kind,
    }
    return [
        (r["source_uri"], int(r["revision"])) for r in _rows(setup, sm.MATCHING_BY_HASH, params)
    ]


@pytest.mark.parametrize(
    ("first", "second", "matched"), [([_ANA], [_BEN], False), ([_BEN], [_ANA], True)]
)
def test_s6_reads_the_later_of_two_unmerged_versions_of_one_revision(
    first: list[str], second: list[str], matched: bool
) -> None:
    setup = [
        _map("eng", "zoom://a", 2, 1, first),
        _map("eng", "zoom://a", 2, 2, second),
        _doc("eng", "zoom://a", 2),
    ]
    assert _s6(setup) == ([("zoom://a", 2)] if matched else [])


@pytest.mark.parametrize(
    ("older", "head", "matched"), [([_ANA], [_BEN], False), ([_BEN], [_ANA], True)]
)
def test_s6_reads_the_head_revision_over_a_higher_version_of_an_older_one(
    older: list[str], head: list[str], matched: bool
) -> None:
    setup = [
        _map("eng", "zoom://a", 1, 9, older),
        _map("eng", "zoom://a", 2, 1, head),
        _doc("eng", "zoom://a", 2),
    ]
    assert _s6(setup) == ([("zoom://a", 2)] if matched else [])


@pytest.mark.parametrize(
    ("kind", "matched"), [("", ["zoom://a", "zoom://b"]), ("meeting", ["zoom://a"])]
)
def test_s6_with_a_kind_keeps_the_maps_of_that_kind(kind: str, matched: list[str]) -> None:
    setup = [
        _map("eng", "zoom://a", 1, 1, [_ANA]),
        _map("eng", "zoom://b", 1, 1, [_ANA], kind="chat"),
        _doc("eng", "zoom://a", 1),
        _doc("eng", "zoom://b", 1),
    ]
    assert _s6(setup, kind) == [(u, 1) for u in matched]


def test_s6_matches_a_head_by_an_upstream_id_alone() -> None:
    """A code-host item's map names its author by login only: the login's hash finds it,
    and another login's does not."""
    setup = [
        _map("eng", "gh://a", 1, 1, ["uid:github:Ana-R"], kind="chat"),
        _map("eng", "gh://b", 1, 1, ["uid:github:ben"], kind="chat"),
        _doc("eng", "gh://a", 1),
        _doc("eng", "gh://b", 1),
    ]
    assert _s6(setup, uids=["uid:github:Ana-R"]) == [("gh://a", 1)]
    assert _s6(setup) == []


_ANA_NAME = "name:ana ruiz"


def _s6v(setup: list[str], after: str = "") -> list[tuple[str, int]]:
    """S6v's hits for Ana, by email and by name, over `setup`."""
    p = key_prefix("acme")
    params = {
        "org": "acme",
        "ns": "eng",
        "p": p,
        "emails": [hashlib.sha256(f"{p}{_ANA}".encode()).hexdigest()],
        "names": [hashlib.sha256(f"{p}{_ANA_NAME}".encode()).hexdigest()],
        "limit": 10,
        "after": after,
    }
    return [(r["source_uri"], int(r["revision"])) for r in _rows(setup, sm.VERSIONS_NAMING, params)]


def test_s6v_finds_a_head_that_left_the_person_while_a_version_below_names_them() -> None:
    setup = [
        # relabelled: an older version names her by email, the head does not
        _map("eng", "zoom://a", 1, 1, [_ANA, _BEN]),
        _map("eng", "zoom://a", 2, 2, [_BEN]),
        _doc("eng", "zoom://a", 2),
        # by name alone below the head
        _map("eng", "zoom://b", 1, 1, [_ANA_NAME]),
        _map("eng", "zoom://b", 3, 2, [_BEN]),
        _doc("eng", "zoom://b", 3),
        # the head still names her: the rewrite's, not the purge's
        _map("eng", "zoom://c", 1, 1, [_ANA]),
        _map("eng", "zoom://c", 2, 2, [_ANA]),
        _doc("eng", "zoom://c", 2),
        # one version only, naming nobody listed
        _map("eng", "zoom://d", 1, 1, [_BEN]),
        _doc("eng", "zoom://d", 1),
        # a chat below the head is not a meeting map
        _map("eng", "zoom://e", 1, 1, [_ANA], kind="chat"),
        _map("eng", "zoom://e", 2, 2, [_BEN]),
        _doc("eng", "zoom://e", 2),
        # deleted, and another namespace's
        _map("eng", "zoom://f", 1, 1, [_ANA]),
        _map("eng", "zoom://f", 2, 2, [_BEN]),
        _doc("eng", "zoom://f", 2, deleted=True),
        _map("ops", "zoom://g", 1, 1, [_ANA]),
        _map("ops", "zoom://g", 2, 2, [_BEN]),
        _doc("ops", "zoom://g", 2),
    ]
    assert _s6v(setup) == [("zoom://a", 2), ("zoom://b", 3)]
    assert _s6v(setup, after="zoom://a") == [("zoom://b", 3)]


@pytest.mark.parametrize(
    ("first", "second", "found"), [([_ANA], [_BEN], False), ([_BEN], [_ANA], True)]
)
def test_s6v_reads_the_later_of_two_unmerged_versions_of_a_revision(
    first: list[str], second: list[str], found: bool
) -> None:
    """A map rewritten at the same revision: the later version is the map."""
    setup = [
        _map("eng", "zoom://a", 1, 1, first),
        _map("eng", "zoom://a", 1, 2, second),
        _map("eng", "zoom://a", 2, 3, [_BEN]),
        _doc("eng", "zoom://a", 2),
    ]
    assert _s6v(setup) == ([("zoom://a", 2)] if found else [])


def test_s6v_finds_nothing_while_the_naming_version_is_the_head() -> None:
    """A rewrite whose publication is still owed: ClickHouse's head names her."""
    setup = [_map("eng", "zoom://a", 1, 1, [_ANA]), _doc("eng", "zoom://a", 1)]
    assert _s6v(setup) == []


def _people_map(
    ns: str,
    uri: str,
    item_type: str,
    keys: list[str],
    people: list[dict[str, Any]],
    *,
    revision: int = 1,
) -> str:
    """A map with no turns whose participants are `people`, keyed by `keys`."""
    return (
        "INSERT INTO loom.discussion_turns (org, namespace, source_uri, revision, doc_id, kind, "
        "item_type, time_precision, speaker_keys, participants, version) VALUES ('acme', "
        f"'{ns}', '{uri}', {revision}, '{_DOC_ID}', 'chat', '{item_type}', 'turn', {keys!r}, "
        f"{json.dumps(people)!r}, 1)"
    )


def test_s8_answers_the_member_ids_chat_maps_store_beside_an_email_per_namespace() -> None:
    ana = {"name": "Ana", "email": "Ana@Acme.com", "store_id": "U07"}
    keyed = {"name": "Ana", "email": "ana@acme.com", "store_id": "W09", "store_kind": "slack"}
    other = {"name": "Ben", "email": "ben@acme.com", "store_id": "U99"}
    rows = _rows(
        [
            # A chat thread written before its builder named the kind.
            _people_map("eng", "slack://1", "slack_thread", ["email:ana@acme.com"], [ana, other]),
            _people_map("ops", "slack://1", "slack_channel_day", ["email:ana@acme.com"], [keyed]),
            # A map that does not name the email is not read.
            _people_map("eng", "slack://2", "slack_thread", ["email:ben@acme.com"], [other]),
            # A map of another item type is not expanded, whatever its participants store.
            _people_map("eng", "issue://1", "issue_thread", ["email:ana@acme.com"], [ana]),
            # A participant with no id answers nothing.
            _people_map(
                "eng",
                "slack://3",
                "slack_thread",
                ["email:ana@acme.com"],
                [{"name": "Ana", "email": "ana@acme.com", "store_id": ""}],
            ),
        ],
        sm.STORED_IDS,
        _s8_params(["eng", "ops"], limit_by=10),
    )
    assert [(r["namespace"], r["id"], r["email"]) for r in rows] == [
        ("eng", "U07", "ana@acme.com"),
        ("ops", "W09", "ana@acme.com"),
    ]


def _s8_params(namespaces: list[str], *, limit_by: int) -> dict[str, Any]:
    return {
        "org": "acme",
        "nss": namespaces,
        "chat_items": ["slack_channel_day", "slack_thread"],
        "keys": ["email:ana@acme.com"],
        "emails": ["ana@acme.com"],
        "limit_by": limit_by,
    }


def test_s8_bounds_each_namespace_on_its_own() -> None:
    """Fails when a namespace with many ids takes the rows of the namespaces after it."""
    busy = [
        _people_map(
            "a",
            f"slack://{i}",
            "slack_thread",
            ["email:ana@acme.com"],
            [{"name": "Ana", "email": "ana@acme.com", "store_id": f"U{i:02d}"}],
        )
        for i in range(5)
    ]
    quiet = _people_map(
        "b",
        "slack://1",
        "slack_thread",
        ["email:ana@acme.com"],
        [{"name": "Ana", "email": "ana@acme.com", "store_id": "U07"}],
    )
    rows = _rows([*busy, quiet], sm.STORED_IDS, _s8_params(["a", "b"], limit_by=3))
    assert [(r["namespace"], r["id"]) for r in rows] == [
        ("a", "U00"),
        ("a", "U01"),
        ("a", "U02"),
        ("b", "U07"),
    ]


def test_s8_reads_each_map_at_its_latest_revision_naming_the_email() -> None:
    """Fails when every revision of a channel day the sync rewrote is parsed, or when a
    revision after the last one naming the email hides the ids stored beside it."""
    keys = ["email:ana@acme.com"]
    rows = _rows(
        [
            _people_map(
                "eng",
                "slack://1",
                "slack_channel_day",
                keys,
                [{"name": "Ana", "email": "ana@acme.com", "store_id": "U01"}],
            ),
            _people_map(
                "eng",
                "slack://1",
                "slack_channel_day",
                keys,
                [{"name": "Ana", "email": "ana@acme.com", "store_id": "U02"}],
                revision=2,
            ),
            # Revision 3 no longer names the email: revision 2 is the one read.
            _people_map(
                "eng",
                "slack://1",
                "slack_channel_day",
                ["email:ben@acme.com"],
                [{"name": "Ben", "email": "ben@acme.com", "store_id": "U99"}],
                revision=3,
            ),
        ],
        sm.STORED_IDS,
        _s8_params(["eng"], limit_by=10),
    )
    assert [(r["namespace"], r["id"]) for r in rows] == [("eng", "U02")]
