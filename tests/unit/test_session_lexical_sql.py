"""The words ranking of session search run on clickhouse-local against the schema's table."""

from __future__ import annotations

import hashlib
import re
from datetime import datetime
from typing import Any

import pytest

from server.core import bm25
from server.knowledge.app import bm25 as bm25_app
from server.knowledge.store import session_lexical as S
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run
from tests.unit.session_reach_fakes import everyone

pytestmark = pytest.mark.skipif(not CLICKHOUSE, reason="clickhouse binary not installed")

COLUMNS = "(org,namespace,agent,thread_id,msg_id,role,content,user_id,is_saved)"


class _SqlClient:
    def __init__(self, insert: str) -> None:
        self.setup = [ddl("conversations"), f"INSERT INTO loom.conversations {COLUMNS} {insert}"]

    async def query_all(
        self, sql: str, params: dict[str, Any] | None = None, settings: Any = None
    ) -> list[dict[str, Any]]:
        extra = "".join(f", {k}={v}" for k, v in (settings or {}).items())
        return run(
            self.setup, sql + f" SETTINGS max_memory_usage=134217728, max_threads=2{extra}", params
        )


async def _rank(ch: Any, query: str, *, df: dict[str, int], n: int, avgdl: float, window=20):
    tokens = bm25.query_tokens(query, min_len=bm25.MIN_TERM_LEN)
    f = S.TurnFilter(
        org="o",
        namespaces=["n"],
        reach=everyone("n"),
        narrow="any",
        narrow_tokens=tokens,
        saved_only=True,
    )
    scoring = S.Scoring(tokens=tokens, idfs=[bm25.idf(df[t], n) for t in tokens], avgdl=avgdl)
    return await S.rank_conversations(f, scoring, window=window, order="relevance", ch=ch)


@pytest.mark.parametrize("term", ["INC-48213", "events_raw123", "S3Bucket", "İSTANBUL", "ΣΟΣ.A"])
async def test_query_and_turn_tokenization_agree(term: str) -> None:
    ch = _SqlClient(
        f"VALUES ('o','n','a','c','m','assistant',concat(repeat('filler ',400),'{term}'),'u',true)"
    )
    tokens = bm25.query_tokens(term, min_len=bm25.MIN_TERM_LEN)
    rows = await _rank(ch, term, df=dict.fromkeys(tokens, 1), n=1, avgdl=400)
    assert [r["msg_id"] for r in rows] == ["m"] and rows[0]["lexical"] > 0


async def test_the_score_is_okapi_bm25_over_the_whole_turn() -> None:
    ch = _SqlClient(
        "VALUES ('o','n','a','c','one','assistant','needle needle spare','u',true),"
        "('o','n','a','c','two','user','needle spare spare','u',true),"
        "('o','n','a','c','none','assistant','spare spare spare','u',true),"
        "('o','n','a','c','tool','tool','needle needle needle','u',true)"
    )
    rows = await _rank(ch, "needle", df={"needle": 2}, n=3, avgdl=3)
    assert [r["msg_id"] for r in rows] == ["one", "two"]  # a tool turn is never searched
    expected = [bm25.term(tf, bm25.idf(2, 3), dl=3, avgdl=3) for tf in (2, 1)]
    assert [r["lexical"] for r in rows] == pytest.approx(expected)
    assert [r["said"] for r in rows] == ["assistant", "user"]


async def test_a_turn_two_agents_logged_is_one_row() -> None:
    ch = _SqlClient(
        "VALUES ('o','n','a','c','m','user','deploy now','u',true),"
        "('o','n','b','c','m','user','deploy now','u',true),"
        "('o','n','b','c','m','user','deploy later','u',true)"
    )
    rows = await _rank(ch, "deploy", df={"deploy": 2}, n=2, avgdl=2)
    assert len(rows) == 2 and len({r["h"] for r in rows}) == 2


async def test_long_turns_and_many_query_terms_fit_the_statement_memory_limit() -> None:
    ch = _SqlClient(
        "SELECT 'o','n','a','c',toString(number),'assistant',"
        "concat(repeat('some saved answer about deployments and events. ',2499),'needle'),"
        "'u',true FROM numbers(8)"
    )
    query = "needle " + " ".join(f"word{i}" for i in range(15))
    tokens = bm25.query_tokens(query, min_len=bm25.MIN_TERM_LEN)
    rows = await _rank(ch, query, df=dict.fromkeys(tokens, 1), n=8, avgdl=17_500, window=1)
    assert len(rows) == 1 and rows[0]["lexical"] > 0


async def test_a_phrase_matches_its_words_in_order_at_word_bounds() -> None:
    ch = _SqlClient(
        "VALUES ('o','n','a','c','in','user','the Connection\\n reset again','u',true),"
        "('o','n','a','c','apart','user','reset the connection','u',true),"
        "('o','n','a','c','inside','user','connection preset','u',true)"
    )
    f = S.TurnFilter(
        org="o",
        namespaces=["n"],
        reach=everyone("n"),
        phrase_tokens=["connection", "reset"],
        phrase_re=r"\bconnection\s+reset\b",
    )
    rows = await S.rank_conversations(f, None, window=10, order="recent", ch=ch)
    assert [r["msg_id"] for r in rows] == ["in"]


async def test_turn_numbers_count_deleted_turns_and_serve_live_ones() -> None:
    ch = _SqlClient(
        "VALUES ('o','n','a','c','m1','user','first','u',false),"
        "('o','n','b','c','m1','user','first','u',false),"
        "('o','n','a','c','m2','tool','tool output','u',false),"
        "('o','n','a','c','m3','assistant','gone','u',false),"
        "('o','n','a','c','m4','assistant','last','u',false)"
    )
    ch.setup.append(
        "ALTER TABLE loom.conversations UPDATE tombstoned_at = now() WHERE msg_id = 'm3' "
        "SETTINGS mutations_sync = 2"
    )
    keys = [("n", "c", m) for m in ("m1", "m3", "m4")]
    rows = await S.conversation_turn_numbers("o", keys, ch=ch)
    # one row per turn however many agents logged it; m3 keeps its number but is not served
    assert sorted((r["msg_id"], r["n"], r["turn_text"]) for r in rows) == [
        ("m1", 1, "first"),
        ("m4", 3, "last"),
    ]


async def test_turn_numbers_name_the_writers_of_each_turn() -> None:
    ch = _SqlClient("VALUES ('o','n','a','c','m0','user','first','u',false)")
    ch.setup.append(
        "INSERT INTO loom.conversations (org,namespace,agent,thread_id,msg_id,role,content,"
        "user_id,writer) VALUES ('o','n','a','c','m1','user','text a','u','wa'),"
        "('o','n','b','c','m1','user','text b','u','wb'),"
        "('o','n','c','c','m1','user','text b','u','wc')"
    )
    rows = await S.conversation_turn_numbers("o", [("n", "c", "m1")], ch=ch)
    # a msg_id two writers gave different turns returns each turn with its own writers
    assert sorted((r["n"], r["turn_text"], sorted(r["writers"])) for r in rows) == [
        (2, "text a", ["wa"]),
        (3, "text b", ["wb", "wc"]),
    ]


def _long_session(turns: int) -> _SqlClient:
    """Session `c` of namespace `n` with `turns` user and assistant turns a second apart,
    turn k saying `turn k`, beside another session and a tool turn neither counts."""
    ch = _SqlClient("VALUES ('o','n','a','other','m1','user','another session','u',false)")
    ch.setup.append(
        "INSERT INTO loom.conversations (org,namespace,agent,thread_id,msg_id,role,content,"
        "user_id,writer,ts) SELECT 'o','n','a','c',concat('m',toString(number+1)),"
        "if(number % 2 = 0,'user','assistant'),concat('turn ',toString(number+1)),'u','w',"
        f"toDateTime64('2026-11-02 10:00:00',3,'UTC') + number FROM numbers({turns})"
    )
    ch.setup.append(
        "INSERT INTO loom.conversations (org,namespace,agent,thread_id,msg_id,role,content,"
        "user_id,ts) VALUES ('o','n','a','c','tool','tool','tool output','u',"
        "toDateTime64('2026-11-02 10:00:30.500',3,'UTC'))"
    )
    return ch


async def test_the_window_reads_the_turns_around_a_ref_as_search_numbers_them() -> None:
    ch = _long_session(50)
    rows = await S.conversation_window("o", "n", "c", range(38, 45), ch=ch)
    assert [(r["n"], r["said"], r["turn_text"]) for r in rows] == [
        (n, "user" if n % 2 else "assistant", f"turn {n}") for n in range(38, 45)
    ]
    assert {r["total"] for r in rows} == {50} and rows[0]["writers"] == ["w"]
    assert str(rows[0]["ts"]).startswith("2026-11-02 10:00:37")
    # the numbers a search hit's ref carries
    [hit] = await S.conversation_turn_numbers("o", [("n", "c", "m41")], ch=ch)
    assert (hit["n"], hit["turn_text"]) == (41, "turn 41")


async def test_the_window_sends_only_the_turns_it_names() -> None:
    """Refs far apart in a long session read their own turns: those between are numbered
    and not sent."""
    ch = _long_session(50)
    rows = await S.conversation_window("o", "n", "c", [3, 4, 47], ch=ch)
    assert [(r["n"], r["turn_text"], r["total"]) for r in rows] == [
        (3, "turn 3", 50),
        (4, "turn 4", 50),
        (47, "turn 47", 50),
    ]


async def test_the_window_serves_live_turns_and_keeps_deleted_ones_numbered() -> None:
    ch = _SqlClient(
        "VALUES ('o','n','a','c','m1','user','first','u',false),"
        "('o','n','b','c','m1','user','first','u',false),"
        "('o','n','a','c','m2','tool','tool output','u',false),"
        "('o','n','a','c','m3','assistant','gone','u',false),"
        "('o','n','a','c','m4','assistant','last','u',false)"
    )
    ch.setup.append(
        "ALTER TABLE loom.conversations UPDATE tombstoned_at = now() WHERE msg_id = 'm3' "
        "SETTINGS mutations_sync = 2"
    )
    rows = await S.conversation_window("o", "n", "c", [1, 2, 3], ch=ch)
    # one row per turn however many agents logged it; m3 keeps its number but is not served
    assert [(r["n"], r["turn_text"], r["total"]) for r in rows] == [
        (1, "first", 3),
        (3, "last", 3),
    ]


async def test_the_window_with_a_writer_list_keeps_the_turns_one_of_them_logged() -> None:
    ch = _SqlClient("VALUES ('o','n','a','other','m0','user','another session','u',false)")
    ch.setup.append(
        "INSERT INTO loom.conversations (org,namespace,agent,thread_id,msg_id,role,content,"
        "user_id,writer,ts) SELECT 'o','n',agent,'c',msg,'user',text,'u',writer,"
        "toDateTime64('2026-11-02 10:00:00',3,'UTC') + at FROM values("
        "'agent String, msg String, text String, writer String, at UInt8', "
        "('a','m0','nobody','',0), ('a','m1','by ana','wa',1), ('a','m2','by both','wb',2), "
        "('b','m2','by both','wa',2), ('a','m3','by ben','wb',3))"
    )

    async def served(writers: list[str] | None) -> list[tuple[int, str]]:
        rows = await S.conversation_window("o", "n", "c", range(1, 10), writers=writers, ch=ch)
        return [(r["n"], r["turn_text"]) for r in rows]

    assert await served(None) == [(1, "nobody"), (2, "by ana"), (3, "by both"), (4, "by ben")]
    assert await served(["wa"]) == [(2, "by ana"), (3, "by both")]
    # a turn with no writer is nobody's, even for a list that names ''
    assert await served([""]) == [] and await served([]) == []


async def test_the_source_of_a_session_is_read_in_each_namespace() -> None:
    ch = _EvidenceClient(
        [
            *_evidence(
                ("message", "user", "kept", "2026-11-01 10:00:00", "2026-11-01 10:05:00", 0)
            ),
            ddl("conversations"),
            f"INSERT INTO loom.conversations {COLUMNS} VALUES "
            "('o','n','a','c','m1','tool','tool output','u',false),"
            "('o','rec','a','c','m1','user','said','u',false),"
            "('o','rec','a','d','m1','user','other session','u',false)",
        ]
    )
    got = await S.session_source("o", ["n", "rec", "none"], "c", ch=ch)
    # any recorded row makes a session recorded, as search's source rule reads it
    assert got == {("n", "evidence"), ("n", "conversation"), ("rec", "conversation")}
    assert await S.session_source("o", ["rec"], "d", ch=ch) == {("rec", "conversation")}
    assert await S.session_source("p", ["n", "rec"], "c", ch=ch) == set()


class _Recording:
    """A client that keeps each statement, its parameters and settings, and returns no
    rows."""

    def __init__(self) -> None:
        self.reads: list[tuple[str, dict[str, Any], dict[str, Any]]] = []

    async def query_all(
        self, sql: str, params: dict[str, Any] | None = None, settings: Any = None
    ) -> list[Any]:
        self.reads.append((sql, dict(params or {}), dict(settings or {})))
        return []


def _plan(setup: list[str], sql: str, params: dict[str, Any], settings: dict[str, Any]) -> str:
    """`EXPLAIN indexes = 1` of `sql` over the `setup` rows (an empty table reads nothing,
    so its plan names no index)."""
    tail = "".join(f", {k}={v}" for k, v in settings.items())
    rows = run(setup, f"EXPLAIN indexes = 1 {sql} SETTINGS max_threads=2{tail}", params)
    return "\n".join(r["explain"] for r in rows)


async def test_the_words_ranking_reads_the_text_index() -> None:
    ch = _Recording()
    f = S.TurnFilter(
        org="o",
        namespaces=["n"],
        reach=everyone("n"),
        narrow="any",
        narrow_tokens=["econnreset"],
        phrase_tokens=["connection", "reset"],
        phrase_re=r"\bconnection\s+reset\b",
    )
    scoring = S.Scoring(tokens=["econnreset"], idfs=[1.0], avgdl=10.0)
    await S.rank_conversations(f, scoring, window=10, order="relevance", ch=ch)
    [(sql, params, settings)] = ch.reads
    turn = _SqlClient("VALUES ('o','n','a','c','m','user','connection reset: econnreset','u',true)")
    plan = _plan(turn.setup, sql, params, settings)
    # the predicates spell the index's expression, so the skip index takes part
    assert "Name: content_text" in plan, plan


async def test_the_statistics_read_narrows_by_the_sort_key_to_the_term() -> None:
    bm25_app.reset_cache()
    ch = _Recording()
    await bm25_app.session_stats(
        ch,
        org="o",
        namespaces=["n"],
        corpora=("conversation",),
        floor_months={"n": 202601},
        tokens=["econnreset"],
    )
    [(sql, params, settings)] = ch.reads
    row = (
        "INSERT INTO loom.session_term_freq SELECT 'o', 'n', 'conversation', "
        "cityHash64('econnreset'), 202611, uniqCombined64State(12)(('n', 'c', 'm')), 1, 10"
    )
    plan = _plan([ddl("session_term_freq"), row], sql, params, settings)
    primary = plan.split("PrimaryKey", 1)[1].split("Condition:", 1)[0]
    keys = re.findall(r"^[\s│]+(\w+)$", primary.split("Keys:", 1)[1], re.M)
    assert keys[:4] == ["org", "namespace", "corpus", "term_hash"], plan


def _evidence(*rows: tuple[str, str, str, str, str, int]) -> list[str]:
    """The evidence table with `rows` (source_type, role, content, observed_at, created_at,
    the message's index in its window), all of session `c`. Each statement runs the setup
    again, so a row's id is derived from it: a cursor from one read names the same row in
    the next."""
    values = ",".join(
        f"('{t}','{r}','{c}','{o}','{w}','{{\"index\":{i}}}')" for t, r, c, o, w, i in rows
    )
    return [
        ddl("memory_evidence"),
        "INSERT INTO loom.memory_evidence (evidence_id, org, namespace, agent, session_id, "
        "source_type, role, content, content_sha256, observed_at, created_at, metadata) "
        "SELECT reinterpretAsUUID(sipHash128(c, w)), 'o', 'n', 'a', 'c', t, r, c, lower(hex(SHA256(c))), "
        "toDateTime(o), toDateTime(w), m "
        f"FROM values('t String, r String, c String, o String, w String, m String', {values})",
    ]


class _EvidenceClient(_SqlClient):
    def __init__(self, setup: list[str]) -> None:
        self.setup = setup


# Two extraction windows: the second repeats the first's user turn and adds one.
KEPT = _evidence(
    (
        "message",
        "user",
        "where is the retry budget",
        "2026-11-01 10:00:00",
        "2026-11-01 10:05:00",
        0,
    ),
    (
        "message",
        "assistant",
        "the budget is in settings",
        "2026-11-01 10:01:00",
        "2026-11-01 10:05:00",
        1,
    ),
    (
        "message",
        "user",
        "where is the retry budget",
        "2026-11-01 10:15:00",
        "2026-11-01 10:20:00",
        0,
    ),
    ("message", "user", "raise it to five", "2026-11-01 10:16:00", "2026-11-01 10:20:00", 1),
    (
        "document",
        "user",
        "the retry budget runbook",
        "2026-11-01 09:00:00",
        "2026-11-01 09:00:00",
        0,
    ),
)


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


async def test_kept_turns_are_numbered_by_their_first_copy() -> None:
    keys = [
        ("n", "c", "user", _sha("where is the retry budget")),
        ("n", "c", "user", _sha("raise it to five")),
    ]
    rows = await S.evidence_turn_numbers("o", keys, ch=_EvidenceClient(KEPT))
    assert sorted((r["n"], r["turn_text"]) for r in rows) == [
        (1, "where is the retry budget"),
        (3, "raise it to five"),
    ]


async def test_the_kept_window_numbers_turns_as_search_does() -> None:
    ch = _EvidenceClient(KEPT)
    rows = await S.evidence_window("o", "n", "c", range(1, 10), ch=ch)
    # the repeated turn at its first copy; the document is not a turn
    assert [(r["n"], r["said"], r["turn_text"], r["total"]) for r in rows] == [
        (1, "user", "where is the retry budget", 3),
        (2, "assistant", "the budget is in settings", 3),
        (3, "user", "raise it to five", 3),
    ]
    assert str(rows[0]["ts"]).startswith("2026-11-01 10:00:00") and rows[0]["writers"] == [""]
    narrow = await S.evidence_window("o", "n", "c", [2, 3], writers=["w"], ch=ch)
    assert narrow == []


async def test_a_long_kept_session_reads_three_turns_each_side_of_the_ref() -> None:
    turns = [
        (
            "message",
            "user" if k % 2 else "assistant",
            f"turn {k}",
            f"2026-11-01 10:{k:02d}:00",
            f"2026-11-01 11:{(k - 1) // 10:02d}:00",
            (k - 1) % 10,
        )
        for k in range(1, 51)
    ]
    rows = await S.evidence_window(
        "o", "n", "c", range(38, 45), ch=_EvidenceClient(_evidence(*turns))
    )
    assert [(r["n"], r["turn_text"]) for r in rows] == [(n, f"turn {n}") for n in range(38, 45)]
    assert {r["total"] for r in rows} == {50}


async def test_kept_turns_rank_page_and_count_once_each() -> None:
    ch = _EvidenceClient(KEPT)
    f = S.TurnFilter(
        org="o", namespaces=["n"], reach=everyone("n"), narrow="any", narrow_tokens=["budget"]
    )
    scoring = S.Scoring(tokens=["budget"], idfs=[1.0], avgdl=5.0)
    ranked = await S.rank_evidence(
        f, scoring, window=10, order="relevance", counted=["budget"], ch=ch
    )
    # the repeated turn is one row; the document is not a turn
    assert sorted((r["said"], r["sha"], r["matched"]) for r in ranked) == sorted(
        [
            ("user", _sha("where is the retry budget"), 1),
            ("assistant", _sha("the budget is in settings"), 1),
        ]
    )
    assert await S.evidence_count(f, ch=ch) == 2
    everything = S.TurnFilter(org="o", namespaces=["n"], reach=everyone("n"))
    page = await S.evidence_page(everything, None, counted=[], order="recent", limit=10, ch=ch)
    # newest first, the repeated turn at its first copy's time
    assert [(r["content"], r["observed"]) for r in page] == [
        ("raise it to five", "2026-11-01 10:16:00"),
        ("the budget is in settings", "2026-11-01 10:01:00"),
        ("where is the retry budget", "2026-11-01 10:00:00"),
    ]
    last = page[1]
    after = await S.evidence_page(
        everything,
        None,
        counted=[],
        order="recent",
        limit=10,
        cursor=(datetime.fromisoformat(last["observed"]), last["eid"]),
        ch=ch,
    )
    assert [r["content"] for r in after] == ["where is the retry budget"]
