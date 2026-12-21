"""breadth_within: a policy leaf over the exposure ledger —
how many distinct memory keys the pinned principal has been shown."""

from __future__ import annotations

import asyncio
import contextvars
import re
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from server.core.event_source import ALL_EVENTS
from server.identity.app import history_policy as pol
from server.identity.domain import policy_rules as rules


def _ctx(**kw) -> rules.CallContext:
    base = dict(
        org="acme",
        namespace="shop",
        agent="webshop",
        user_id="-",
        session_id="-",
        operation="memory.search",
        actor="sa:shop-bot",
        now=datetime(2026, 9, 12, 12, 0, tzinfo=UTC),
    )
    base.update(kw)
    return rules.CallContext(**base)


class _CH:
    def __init__(self, rows):
        self.rows, self.calls = rows, []

    async def query_all(self, sql, params):
        self.calls.append((sql, params))
        return self.rows


class _Counted(_CH):
    """`_CH`, and the namespace's live-row count, recorded apart from the leaf's read."""

    def __init__(self, rows, total):
        super().__init__(rows)
        self.total, self.counts = total, []

    async def query_one(self, sql, params=None):
        self.counts.append((sql, params))
        await asyncio.sleep(0)
        return {"n": self.total}


@pytest.fixture
def clock(monkeypatch):
    """An empty live-row count cache with a 30 s TTL, on a clock the test moves."""
    from server.settings import settings
    from tests.unit.clock_fake import ManualClock

    pol._row_counts.clear()
    pol._count_tasks.clear()
    monkeypatch.setattr(settings, "policy_namespace_rows_ttl_seconds", 30)
    c = ManualClock(t=1000.0)
    monkeypatch.setattr(pol.time, "monotonic", c.monotonic)
    yield c
    pol._row_counts.clear()
    pol._count_tasks.clear()


def test_rule_parses_and_counts_as_one_leaf():
    rule = rules.parse_rule(
        {
            "policy_id": "breadth-5pct",
            "effect": "forbid",
            "actions": ["memory.*"],
            "condition": {"op": "breadth_within", "within": "1h", "cmp": "gt", "fraction": 0.05},
        }
    )
    assert rule.leaf_count() == 1
    assert rule.condition.key == "actor" and rule.condition.operation == []


def test_exactly_one_of_value_or_fraction():
    with pytest.raises(ValueError):
        rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt")
    with pytest.raises(ValueError):
        rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=5, fraction=0.1)


def test_compiles_to_uniqexact_over_the_ledger_pinned_on_the_actor():
    leaf = rules.BreadthWithin(
        op="breadth_within",
        within="1h",
        cmp="gt",
        value=200,
        operation=["memory.search", "memory.list"],
    )
    c = rules.compile_breadth(leaf, _ctx())
    assert c is not None and c.kind == "breadth_within"
    assert "uniqExact(k)" in c.sql and "ARRAY JOIN returned_keys AS k" in c.sql
    assert rules.EXPOSURES_TABLE in c.sql
    assert "actor = {p_actor:String}" in c.sql and c.params["p_actor"] == "sa:shop-bot"
    assert "operation IN {p_ops:Array(String)}" in c.sql
    assert c.params["p_ops"] == ["memory.search", "memory.list"]
    assert c.params["p_secs"] == 3600


def test_other_pins_use_the_ledger_identity_columns():
    for key, col in (
        ("agent", "agent = {p_agent:String}"),
        ("session", "session_id = {p_session:String}"),
        ("user", "user_id = {p_user:String}"),
    ):
        leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key=key)
        c = rules.compile_breadth(leaf, _ctx())
        assert c is not None and col in c.sql and "actor =" not in c.sql


def test_a_pin_by_agent_user_or_session_takes_the_labels_the_exposure_rows_carry():
    """Fails when a breadth leaf keyed by agent, user or session is bound to another label
    than the context's `exposed_as` where that is set (a read's exposure row is filed
    under its validated input's labels, a user and a session without the white space
    around them, its ledger row under the ones the call sent), or
    to another than the context's own three where it is not; or when a leaf keyed by
    actor is bound to another than the token's subject either way."""
    exposed = ("*", "u-read", "s-read")
    contexts = {
        "exposed_as": _ctx(agent="-", user_id="u1", session_id="s1", exposed_as=exposed),
        "its own": _ctx(agent="webshop", user_id="u1", session_id="s1"),
    }
    bound = {"exposed_as": exposed, "its own": ("webshop", "u1", "s1")}
    for name, ctx in contexts.items():
        pins = zip(("agent", "user", "session"), ("p_agent", "p_user", "p_session"), strict=True)
        for (key, param), label in zip(pins, bound[name], strict=True):
            leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key=key)
            c = rules.compile_breadth(leaf, ctx)
            assert c is not None and c.params[param] == label, (name, key)
            assert {"p_agent", "p_user", "p_session", "p_actor"} & set(c.params) == {param}
        by_actor = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1)
        c = rules.compile_breadth(by_actor, ctx)
        assert c is not None and c.params["p_actor"] == "sa:shop-bot", name
        assert {"p_agent", "p_user", "p_session"} & set(c.params) == set(), name
        # A leaf over the event trace reads the context's own three, whatever is exposed.
        _, pin = ctx.key_clause("user")
        assert (pin["p_agent"], pin["p_user"]) == (ctx.agent, ctx.user_id), name


_KEYED = (
    ("agent", "agent", "p_agent"),
    ("user", "user_id", "p_user"),
    ("session", "session_id", "p_session"),
)

# User and session labels, with and without white space around them.
_SENT = {
    "plain": "ada",
    "space on both sides": " ada ",
    "tab after": "ada\t",
    "space before": " ada",
    "white space alone": "  ",
    "empty": "",
}


@pytest.mark.parametrize("label", _SENT.values(), ids=_SENT.keys())
@pytest.mark.parametrize("exposed", [True, False], ids=["exposed_as", "its own"])
def test_a_pin_by_user_or_session_is_the_label_an_exposure_row_is_filed_under(exposed, label):
    """Fails when a breadth leaf keyed by user or session counts the exposure rows under
    another label than the one the row builder files a read under: the user and the
    session without the white space around them, `-` when nothing is left. The label
    comes from the context's `exposed_as`, as the transports' gate builds it, or from the
    context's own three where none is set. Fails also when a leaf keyed by agent is
    bound to another agent than the one the row carries."""
    from server.memory.app import exposure_ledger

    row = exposure_ledger.build_row(
        operation="memory.search",
        org="acme",
        namespace="docs",
        agent="bot",
        user_id=label,
        session_id=label,
        keys=["k"],
    )
    ctx = _ctx(
        agent="bot",
        user_id=label,
        session_id=label,
        exposed_as=("bot", label or "-", label or "-") if exposed else None,
    )
    for key, column, parameter in _KEYED:
        leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key=key)
        c = rules.compile_breadth(leaf, ctx)
        assert c is not None and c.params[parameter] == row[column], key


# The contexts a call that names no agent is judged in, and the labels a leaf keyed by
# agent reads the marked calls under. The transports' gate hands `-` as exposed and the
# agent the call's ledger row is filed under: `-` for a call that sent none, the empty
# one for a call that sent it. A call judged in its handler carries no `exposed_as`.
_NO_AGENT = {
    "at the gate, none sent": ({"agent": "-", "exposed_as": ("-", "-", "-")}, ["-"]),
    "at the gate, an empty one sent": ({"agent": "", "exposed_as": ("-", "-", "-")}, ["", "-"]),
    "in its handler, none sent": ({"agent": "-"}, ["-"]),
    "in its handler, an empty one sent": ({"agent": ""}, ["", "-"]),
}
# What a filer hands the row builder for a read whose input holds no agent: none
# (`memory.inspect`, `skill.check`) or an empty one (`_record_read_exposure`).
_HANDED = {"no agent handed": {}, "an empty agent handed": {"agent": ""}}


@pytest.mark.parametrize(("context", "recorded"), _NO_AGENT.values(), ids=_NO_AGENT.keys())
@pytest.mark.parametrize("handed", _HANDED.values(), ids=_HANDED.keys())
def test_a_pin_by_agent_is_the_label_the_row_of_a_read_that_names_no_agent_is_filed_under(
    handed, context, recorded
):
    """Fails when a breadth leaf keyed by agent counts the exposure rows of a read that
    names no agent under another label than the one the row builder files it under, `-`,
    in any context a call that names none is judged in; or when it reads the marked calls
    under another set than that label and the agent the call's ledger row is filed under."""
    from server.memory.app import exposure_ledger

    row = exposure_ledger.build_row(
        operation="memory.keys", org="acme", namespace="shop", keys=["k"], **handed
    )
    leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key="agent")
    c = rules.compile_breadth(leaf, _ctx(**context))
    assert c is not None and c.params["p_agent"] == row["agent"]
    assert c.params["p_recorded"] == recorded


def test_the_gate_binds_a_read_that_names_no_agent_to_the_agent_its_exposure_row_carries(
    monkeypatch,
):
    """Fails when `gates.policy` hands the gate, for a `memory.keys` call, whose input
    declares no agent, another agent for a `breadth_within` leaf (`exposed_as`) than the
    exposure row of that read carries; or when the leaf compiled from the gate's context
    counts under another."""
    from server.auth.context import set_current_auth
    from server.core import request_work
    from server.identity.app import policy_gate
    from server.memory.api.models_crud import MemoryKeysInput
    from server.memory.app import exposure_ledger, query
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.settings import settings
    from server.transport import gates

    monkeypatch.setattr(settings, "policy_mode", "shadow")
    monkeypatch.setattr(settings, "memory_exposure_ledger_enabled", True)
    asked: list[dict] = []

    async def gate(_op, identity, _raw, *, request_id):
        asked.append(dict(identity))

    monkeypatch.setattr(policy_gate, "gate", gate)
    build_row = exposure_ledger.build_row
    built: list[dict] = []

    def kept(**kw):
        built.append(build_row(**kw))
        return built[-1]

    monkeypatch.setattr(exposure_ledger, "build_row", kept)
    op = OPERATIONS_BY_NAME["memory.keys"]
    sent = {"org": "acme", "namespace": "shop"}
    payload = MemoryKeysInput(**sent)
    target = gates.Target(
        org="acme", namespace="shop", named_namespace="shop", register_namespace="shop"
    )

    async def judged() -> None:
        set_current_auth(None)
        request_work.begin()
        await gates.policy(op, target, payload, dict(sent), request_id="r")

    asyncio.run(judged())
    # No running loop: the row is built and not written.
    query._record_read_exposure(op.name, payload, ["k"])
    (identity,), (row,) = asked, built
    assert identity["exposed_as"][0] == row["agent"]
    leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key="agent")
    c = rules.compile_breadth(leaf, policy_gate.context_for(op, identity, dict(sent)))
    assert c is not None and c.params["p_agent"] == row["agent"]


class _Judged:
    """Calls judged as a transport judges them under `shadow`, each followed by the
    exposure row of the search its handler makes, filed by the search's own filer
    (`telemetry._schedule_exposure`). `rows` keeps every row filed.

    The search is the one the handler hands the search handler: the pack handler's own
    for `context.pack`, the fan-out's memory search for `search.query`, the call's input
    for `memory.search`; settled as the search handler settles it (an empty agent reads
    every agent, then the token's read filters)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch):
        from server.identity.app import policy_gate
        from server.memory.app import exposure_ledger
        from server.settings import settings
        from tests.unit.test_context_pack_session_reads import _install

        monkeypatch.setattr(settings, "policy_mode", "shadow")
        monkeypatch.setattr(settings, "memory_exposure_ledger_enabled", True)
        self.asked: list[dict] = []
        self.rows: list[dict] = []

        async def gate(_op, identity, _raw, *, request_id):
            self.asked.append(dict(identity))

        monkeypatch.setattr(policy_gate, "gate", gate)
        build_row = exposure_ledger.build_row

        def kept(**kw):
            self.rows.append(build_row(**kw))
            return self.rows[-1]

        monkeypatch.setattr(exposure_ledger, "build_row", kept)
        self._searched = _install(monkeypatch)

    def _search(self, op_name: str, auth, sent: dict, payload):
        from server.memory.app.loom_search import fanout
        from server.memory.app.loom_search.sections import Seen
        from tests.unit.test_context_pack_session_reads import _pack

        if op_name == "context.pack":
            del self._searched[:]
            _pack(auth, **sent)
            (search,) = self._searched
            return search
        if op_name == "search.query":
            plan = SimpleNamespace(
                org=payload.org,
                namespace=payload.namespace,
                query=payload.query,
                top_k=payload.top_k,
                namespace_scope="this",
                input=payload,
                parked=None,
                exclude=Seen(),
            )
            return fanout._memory_input(plan)
        return payload

    def __call__(self, op_name: str, sent: dict, *, auth=None, keys=("k1", "k2", "k3")):
        """What `gates.policy` handed the gate for one call of `op_name`, the context the
        gate builds from it, and the exposure row the call's search filed."""
        from server.auth.context import set_current_auth
        from server.core import request_work
        from server.identity.app import policy_gate
        from server.identity.domain.read_scope import pin_read_filters
        from server.memory.app.search import telemetry
        from server.observability import genai
        from server.operations.registry import OPERATIONS_BY_NAME
        from server.transport import gates

        op = OPERATIONS_BY_NAME[op_name]
        target = gates.Target(
            org=sent["org"],
            namespace=sent["namespace"],
            named_namespace=sent["namespace"],
            register_namespace=sent["namespace"],
        )
        hits = [SimpleNamespace(memory_key=k, source="fact", score_components=None) for k in keys]

        def call():
            # The request's bag, token and operation, bound for the gate and the filer.
            set_current_auth(auth)
            request_work.begin()
            genai.set_identity(org=sent["org"], namespace=sent["namespace"], operation=op_name)
            payload = gates.read_scope(op, auth, op.input_model(**sent))
            search = self._search(op_name, auth, sent, payload)
            if not search.agent:
                search = search.model_copy(update={"agent": "*"})
            search, _ = pin_read_filters(search, auth)
            asked, filed = len(self.asked), len(self.rows)
            asyncio.run(gates.policy(op, target, payload, dict(sent), request_id="r"))
            # No running loop: the row is built and not written.
            telemetry._schedule_exposure(search, hits)
            (identity,), (row,) = self.asked[asked:], self.rows[filed:]
            return identity, policy_gate.context_for(op, identity, dict(sent)), row

        # A context of its own: the bag, the token and the operation end with the call.
        return contextvars.copy_context().run(call)


@pytest.fixture
def judged(monkeypatch):
    return _Judged(monkeypatch)


def _forbid_past_five_keys(key: str) -> rules.PolicyRule:
    return rules.parse_rule(
        {
            "policy_id": f"breadth-by-{key}",
            "effect": "forbid",
            "actions": ["context.pack", "search.query", "memory.search"],
            "condition": {
                "op": "breadth_within",
                "within": "1h",
                "cmp": "gt",
                "value": 5,
                "key": key,
            },
        }
    )


class _Filed:
    """A ledger of kept exposure rows: it answers a breadth leaf's statement with the
    distinct keys of the rows whose org, namespace and pinned column equal the
    statement's parameters, and with no marked call."""

    def __init__(self, rows: list[dict], column: str, parameter: str):
        self.rows, self.column, self.parameter = rows, column, parameter

    async def query_all(self, sql, params):
        assert f"{self.column} = {{{self.parameter}:String}}" in sql
        bound = (params["p_org"], params["p_ns"], params[self.parameter])
        keys = {
            key
            for row in self.rows
            if (row["org"], row["namespace"], row[self.column]) == bound
            for key in row["returned_keys"]
        }
        return [{"protected_history": 0, "n": len(keys)}]


_BODY = {"org": "o", "namespace": "ns", "query": "two-digit years"}
# A call, the agent it sends, and the agent its exposure row and its leaf carry.
_CALLS = {
    "a pack that names an agent": ("context.pack", {"agent": "webshop"}, "webshop"),
    "a pack sent an empty agent": ("context.pack", {"agent": ""}, "-"),
    "a pack that names every agent": ("context.pack", {"agent": "*"}, "*"),
    "search.query that names no agent": ("search.query", {}, "-"),
    "search.query that names an agent": ("search.query", {"agent": "webshop"}, "webshop"),
    "memory.search sent an empty agent": ("memory.search", {"agent": ""}, "-"),
    "memory.search that names no agent": ("memory.search", {}, "*"),
    "memory.search that names an agent": ("memory.search", {"agent": "webshop"}, "webshop"),
}


@pytest.mark.parametrize(("op_name", "named", "label"), _CALLS.values(), ids=_CALLS.keys())
def test_the_exposure_rows_of_a_call_carry_the_agent_the_gate_binds_its_leaf_to(
    judged, op_name, named, label
):
    """Fails when the exposure row a call files carries another agent than the one
    `gates.policy` hands the gate for a `breadth_within` leaf (`exposed_as`), or than the
    leaf compiled from the gate's context counts under: the agent of the call's validated
    input, whatever agent its handler hands the search it makes. That is the agent the
    call names, `-` for a call sent an empty one, and the op's own default for a call
    that names none."""
    identity, ctx, row = judged(op_name, {**_BODY, **named})
    leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key="agent")
    c = rules.compile_breadth(leaf, ctx)
    assert c is not None and row["operation"] == op_name
    assert (row["agent"], identity["exposed_as"][0], c.params["p_agent"]) == (label,) * 3


_SHOWN = {
    "a pack that names an agent": ("context.pack", {"agent": "webshop"}),
    "search.query that names an agent": ("search.query", {"agent": "webshop"}),
    "search.query that names no agent": ("search.query", {}),
}


@pytest.mark.parametrize(("op_name", "named"), _SHOWN.values(), ids=_SHOWN.keys())
def test_a_rule_keyed_by_agent_counts_what_a_pack_and_a_search_query_were_shown(
    judged, op_name, named
):
    """Fails when a `forbid` rule whose `breadth_within` leaf is keyed by agent, `gt 5`,
    does not deny a `context.pack` or a `search.query` once three calls of it were shown
    nine distinct keys: the leaf counts the keys of the exposure rows filed under the
    agent it is bound to for the call."""
    for call in range(3):
        _identity, ctx, _row = judged(
            op_name, {**_BODY, **named}, keys=[f"k{call}{n}" for n in range(3)]
        )
    ledger = _Filed(judged.rows, "agent", "p_agent")
    verdict = asyncio.run(pol.evaluate_rule(_forbid_past_five_keys("agent"), ctx, ledger))
    assert verdict.leaves[0].value == {"distinct_keys": 9}
    assert (verdict.holds, verdict.denies, verdict.errors) == (True, True, [])


@pytest.mark.parametrize("pin", ["u1", " u1 "], ids=["plain", "white space around it"])
def test_a_rule_keyed_by_user_counts_a_search_query_of_a_pinned_token_under_its_user(judged, pin):
    """Fails when, for a `search.query` of a token pinned to a user, `gates.policy` hands
    the gate another user for a `breadth_within` leaf (`exposed_as`) than the pin without
    the white space around it, the user that call's exposure rows carry; when the leaf
    keyed by user counts under another, or reads the marked calls under another list than
    that user and the pin as the call's ledger row carries it, which for a pin with no
    white space around it is the pin alone; or when a `forbid` rule keyed by user, `gt 5`,
    does not deny the call once three of them were shown nine distinct keys. Fails also
    when a `memory.search` of the same token, whose input declares a user, is bound to
    another on either side."""
    from tests.unit.test_context_pack_session_reads import _token

    pinned = _token(read_scope="own_user", read_user_id=pin)
    recorded = sorted({pin, "u1"})
    by_user = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key="user")
    for call in range(3):
        identity, ctx, row = judged(
            "search.query", _BODY, auth=pinned, keys=[f"k{call}{n}" for n in range(3)]
        )
        assert (identity["exposed_as"][1], row["user_id"]) == ("u1", "u1")
    c = rules.compile_breadth(by_user, ctx)
    assert c is not None and (c.params["p_user"], c.params["p_recorded"]) == ("u1", recorded)
    ledger = _Filed(judged.rows, "user_id", "p_user")
    verdict = asyncio.run(pol.evaluate_rule(_forbid_past_five_keys("user"), ctx, ledger))
    assert verdict.leaves[0].value == {"distinct_keys": 9}
    assert (verdict.holds, verdict.denies, verdict.errors) == (True, True, [])

    identity, ctx, row = judged("memory.search", _BODY, auth=pinned)
    assert (identity["exposed_as"][1], row["user_id"]) == ("u1", "u1")
    c = rules.compile_breadth(by_user, ctx)
    assert c is not None and (c.params["p_user"], c.params["p_recorded"]) == ("u1", recorded)


def test_a_pin_by_agent_user_or_session_reads_the_marked_calls_under_both_labels_of_the_call():
    """Fails when the marker of a breadth leaf keyed by agent, user or session is pinned
    to another set of labels than the one the exposure rows carry (`exposed_as`) and the
    one the call's ledger row is filed under (the context's own three): a marked read
    files no exposure row, and its ledger row carries the label the call sent. Fails also
    when the exposure read is pinned to another label than the exposed one, when a
    context with no `exposed_as` reads the marked calls under more than its own label, or
    when a leaf keyed by actor reads them by another pin than the token's subject. Fails
    also when either read of a leaf that names an operation lacks the org pin, the
    namespace pin or the operation filter, or when a leaf keyed by user or session reads
    the marked calls of a label with white space around it under another pair than the
    label without it and the label as sent."""
    exposed, filed = ("*", "u-read", "s-read"), ("-", "u1", "s1")
    own = dict(zip(("agent", "user_id", "session_id"), filed, strict=True))
    scope = (
        "org = {p_org:String}",
        "namespace = {p_ns:String}",
        "operation IN {p_ops:Array(String)}",
    )
    for at, (key, column, parameter) in enumerate(_KEYED):
        leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key=key)
        c = rules.compile_breadth(leaf, _ctx(**own, exposed_as=exposed))
        assert c is not None
        marker, _, exposures = c.sql.partition(") AS protected_history")
        assert f"{column} IN {{p_recorded:Array(String)}}" in marker, key
        assert f"{column} = {{{parameter}:String}}" in exposures, key
        assert parameter not in marker and "p_recorded" not in exposures, key
        assert c.params[parameter] == exposed[at], key
        assert c.params["p_recorded"] == sorted({exposed[at], filed[at]}), key
        # Each read is held to the org, the namespace and the operation the leaf names.
        named = leaf.model_copy(update={"operation": ["memory.search"]})
        c = rules.compile_breadth(named, _ctx(**own, exposed_as=exposed))
        assert c is not None
        marker, _, exposures = c.sql.partition(") AS protected_history")
        for read, part in (("marker", marker), ("exposures", exposures)):
            for pin in scope:
                assert part.count(pin) == 1, (key, read, pin)
        assert (c.params["p_org"], c.params["p_ns"]) == ("acme", "shop"), key
        assert c.params["p_ops"] == ["memory.search"], key
        # A call judged in its handler has one label for both reads where the label has no
        # white space around it and is not empty.
        c = rules.compile_breadth(leaf, _ctx(**own))
        assert c is not None and c.params["p_recorded"] == [filed[at]] == [c.params[parameter]], key
        # A label sent empty: the count is bound to `-`, which an exposure row holds for an
        # empty agent, user or session, and the ledger row carries the empty one.
        sent_empty = _ctx(agent="", user_id="", session_id="", exposed_as=("-", "-", "-"))
        c = rules.compile_breadth(leaf, sent_empty)
        assert c is not None and (c.params[parameter], c.params["p_recorded"]) == (
            "-",
            ["", "-"],
        ), key
        # White space around a label: an exposure row carries the user and the session
        # without it and the agent as sent, and the ledger row carries each as sent.
        sent = " ada "
        padded = _ctx(agent=sent, user_id=sent, session_id=sent, exposed_as=(sent, sent, sent))
        c = rules.compile_breadth(leaf, padded)
        counted = sent if key == "agent" else "ada"
        assert c is not None and (c.params[parameter], c.params["p_recorded"]) == (
            counted,
            sorted({counted, sent}),
        ), key
    by_actor = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1)
    c = rules.compile_breadth(by_actor, _ctx(**own, exposed_as=exposed))
    assert c is not None and "p_recorded" not in c.params
    marker, _, exposures = c.sql.partition(") AS protected_history")
    assert "subject = {p_actor:String}" in marker and "actor = {p_actor:String}" in exposures


@pytest.mark.parametrize(
    ("recorded", "counted", "both", "by_agent"),
    [
        (" ada ", "ada", [" ada ", "ada"], (" ada ", [" ada "])),
        ("", "-", ["", "-"], ("-", ["", "-"])),
    ],
    ids=["space on both sides", "empty"],
)
def test_a_call_judged_in_its_handler_reads_the_marked_calls_under_both_labels(
    recorded, counted, both, by_agent
):
    """Fails when a breadth leaf keyed by user or session, in a context with no
    `exposed_as` (a call judged in its handler) whose ledger row is filed under a label
    with white space around it or under an empty one, reads the marked calls under
    another pair than the label the row is filed under and the label the leaf counts
    under: the one without the white space, `-` when nothing is left. Fails also when a
    leaf keyed by agent counts under another label than the agent the row is filed
    under, `-` for an empty one, or reads the marked calls under another set than that
    label and the agent the row is filed under."""
    ctx = _ctx(agent=recorded, user_id=recorded, session_id=recorded)
    for key, _column, parameter in _KEYED:
        leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1, key=key)
        c = rules.compile_breadth(leaf, ctx)
        expected = by_agent if key == "agent" else (counted, both)
        assert c is not None and (c.params[parameter], c.params["p_recorded"]) == expected, key


class _Marked(_CH):
    """A trace that holds one marked call, recorded under `label`: a leaf's marker answers
    1 where the statement's bound list of recorded labels names it."""

    def __init__(self, label: str, n: int):
        super().__init__([])
        self.label, self.n = label, n

    async def query_all(self, sql, params):
        self.calls.append((sql, params))
        return [{"protected_history": int(self.label in params["p_recorded"]), "n": self.n}]


def test_a_marked_call_under_either_label_of_the_call_makes_the_leaf_unknown():
    """Fails when a breadth leaf keyed by agent compares its count, in place of being
    unknown, for a call whose trace holds a marked call recorded under the label the
    call's exposure rows carry or under the one its ledger row is filed under; or when a
    marked call recorded under a third label keeps the leaf from comparing its count."""
    rule = rules.parse_rule(
        {
            "policy_id": "breadth-by-agent",
            "effect": "forbid",
            "actions": ["memory.*"],
            "condition": {
                "op": "breadth_within",
                "within": "1h",
                "cmp": "gt",
                "value": 100,
                "key": "agent",
            },
        }
    )
    ctx = _ctx(agent="-", exposed_as=("*", "-", "-"))
    for label in ("-", "*"):
        verdict = asyncio.run(pol.evaluate_rule(rule, ctx, _Marked(label, 120)))
        assert verdict.holds is None and verdict.denies is False, label
        assert verdict.errors == ["protected history unavailable"], label
        assert verdict.protected_history is True, label
        (leaf,) = verdict.leaves
        assert (leaf.error, leaf.value) == ("protected history unavailable", None), label
    verdict = asyncio.run(pol.evaluate_rule(rule, ctx, _Marked("webshop", 120)))
    assert (verdict.holds, verdict.denies, verdict.errors) == (True, True, [])
    assert verdict.leaves[0].value == {"distinct_keys": 120}


def test_actor_pin_without_a_token_cannot_hold():
    leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=1)
    assert rules.compile_breadth(leaf, _ctx(actor="")) is None
    out: list = []
    holds = asyncio.run(pol._eval_leaf(leaf, _ctx(actor=""), _CH([]), out))
    assert holds is False and out[0].skipped == "no actor on this call"


def test_evaluates_count_and_fraction_forms(clock):
    ch = _Counted([{"protected_history": 0, "n": 120}], total=1500)
    out: list = []
    leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=100)
    assert asyncio.run(pol._eval_leaf(leaf, _ctx(), ch, out)) is True
    assert out[-1].value == {"distinct_keys": 120}
    leaf_f = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", fraction=0.05)
    assert asyncio.run(pol._eval_leaf(leaf_f, _ctx(), ch, out)) is True
    assert out[-1].value["fraction"] == 0.08
    leaf_f2 = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", fraction=0.10)
    assert asyncio.run(pol._eval_leaf(leaf_f2, _ctx(), ch, out)) is False


def test_forbid_rule_denies_when_breadth_exceeds_the_budget(clock):
    rule = rules.parse_rule(
        {
            "policy_id": "breadth-5pct",
            "effect": "forbid",
            "actions": ["memory.*"],
            "condition": {"op": "breadth_within", "within": "1h", "cmp": "gt", "fraction": 0.05},
        }
    )
    verdict = asyncio.run(
        pol.evaluate_rule(rule, _ctx(), _Counted([{"protected_history": 0, "n": 90}], 1000))
    )
    assert verdict.denies is True
    verdict2 = asyncio.run(
        pol.evaluate_rule(rule, _ctx(), _Counted([{"protected_history": 0, "n": 40}], 1000))
    )
    assert verdict2.denies is False


def test_gate_context_carries_the_verified_actor():
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.identity.app.policy_gate import context_for
    from server.memory.api.ops_memory import OPERATIONS

    op = next(o for o in OPERATIONS if o.name == "memory.search")
    ident = {"org": "acme", "namespace": "shop", "agent": "webshop"}
    assert context_for(op, ident, {}).actor == ""
    set_current_auth(
        AuthInfo(
            subject="sa:shop-bot",
            org="acme",
            namespaces=("shop",),
            roles=(),
            is_service_account=True,
        )
    )
    try:
        assert context_for(op, ident, {}).actor == "sa:shop-bot"
    finally:
        set_current_auth(None)


_FRACTION = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", fraction=0.05)


def test_the_leaf_reads_only_the_exposures_and_the_events():
    c = rules.compile_breadth(_FRACTION, _ctx())
    assert c is not None
    tables = re.compile(r"\bFROM (loom\.\w+)")
    assert set(tables.findall(c.sql)) == {*tables.findall(ALL_EVENTS), rules.EXPOSURES_TABLE}
    assert "count()" not in c.sql and "FINAL" not in c.sql


def test_the_denominator_is_read_once_per_ttl_and_the_verdict_holds(clock):
    ch = _Counted([{"protected_history": 0, "n": 120}], total=1500)
    out: list = []

    async def three_calls():
        return await asyncio.gather(*(pol._eval_leaf(_FRACTION, _ctx(), ch, out) for _ in range(3)))

    assert asyncio.run(three_calls()) == [True, True, True]
    assert len(ch.counts) == 1 and len(ch.calls) == 3
    assert out[-1].value == {"distinct_keys": 120, "namespace_rows": 1500, "fraction": 0.08}
    sql, params = ch.counts[0]
    assert "FINAL" in sql and "tombstoned_at IS NULL" in sql
    assert params == {"org": "acme", "ns": "shop"}
    clock.advance(29)
    asyncio.run(pol._eval_leaf(_FRACTION, _ctx(), ch, out))
    assert len(ch.counts) == 1
    clock.advance(31)  # two TTLs old: the call waits for the recount
    ch.total = 3000  # 120 / 3000 = 0.04, under the budget
    assert asyncio.run(pol._eval_leaf(_FRACTION, _ctx(), ch, out)) is False
    assert len(ch.counts) == 2


def test_each_org_and_namespace_has_its_own_count(clock):
    totals = {("acme", "shop"): 1500, ("acme", "other"): 10, ("globex", "shop"): 20}

    class _PerScope(_Counted):
        async def query_one(self, sql, params=None):
            self.counts.append((sql, params))
            return {"n": totals[(params["org"], params["ns"])]}

    ch = _PerScope([{"protected_history": 0, "n": 1}], total=0)
    out: list = []
    for org, ns in totals:
        asyncio.run(pol._eval_leaf(_FRACTION, _ctx(org=org, namespace=ns), ch, out))
    assert [leaf.value["namespace_rows"] for leaf in out] == [1500, 10, 20]
    assert [params for _, params in ch.counts] == [{"org": org, "ns": ns} for org, ns in totals]


def test_a_count_leaf_reads_no_denominator(clock):
    ch = _Counted([{"protected_history": 0, "n": 120}], total=1500)
    out: list = []
    leaf = rules.BreadthWithin(op="breadth_within", within="1h", cmp="gt", value=100)
    assert asyncio.run(pol._eval_leaf(leaf, _ctx(), ch, out)) is True
    assert ch.counts == [] and out[-1].value == {"distinct_keys": 120}


def test_a_fraction_with_no_keys_shown_reads_no_count(clock):
    ch = _Counted([{"protected_history": 0, "n": 0}], total=1500)
    out: list = []
    assert asyncio.run(pol._eval_leaf(_FRACTION, _ctx(), ch, out)) is False
    assert ch.counts == [] and out[-1].value == {"distinct_keys": 0, "fraction": 0.0}


def test_a_count_of_0_cannot_turn_the_rule_off_as_the_namespace_fills(clock):
    ch = _Counted([{"protected_history": 0, "n": 1}], total=0)
    out: list = []

    async def calls():
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, out) is True  # a count of 0
        ch.rows, ch.total = [{"protected_history": 0, "n": 120}], 10_000
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, out) is True  # the cached 0

    asyncio.run(calls())
    assert len(ch.counts) == 1
    assert out[-1].value == {"distinct_keys": 120, "namespace_rows": 0, "fraction": 1.0}


class _CountUnavailable(OSError):
    pass


class _Fails(_Counted):
    """Counts fail while `down` is set."""

    down = True

    async def query_one(self, sql, params=None):
        self.counts.append((sql, params))
        await asyncio.sleep(0)
        if self.down:
            raise _CountUnavailable("count unavailable")
        return {"n": self.total}


def test_a_failed_count_is_the_leaf_error_and_the_next_call_counts_again(clock):
    rule = rules.parse_rule(
        {
            "policy_id": "p",
            "effect": "forbid",
            "actions": ["memory.*"],
            "condition": {"op": "breadth_within", "within": "1h", "cmp": "gt", "fraction": 0.05},
        }
    )
    ch = _Fails([{"protected_history": 0, "n": 120}], total=1500)

    async def calls():
        verdict = await pol.evaluate_rule(rule, _ctx(), ch)
        assert verdict.holds is None and verdict.errors
        # The caller sees the error's kind only; the text stays in the log.
        assert verdict.leaves[0].error == "breadth_within: _CountUnavailable"
        ch.down = False
        assert (await pol.evaluate_rule(rule, _ctx(), ch)).denies is True

    asyncio.run(calls())
    assert len(ch.counts) == 2


def test_a_failed_recount_is_logged_and_the_next_call_counts_again(clock, caplog):
    ch = _Fails([{"protected_history": 0, "n": 120}], total=1500)
    ch.down = False

    async def calls():
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, []) is True
        clock.advance(30)
        ch.down, ch.total = True, 3000
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, []) is True  # 120 / 1500
        await asyncio.wait(list(pol._count_tasks.values()))
        assert "count of acme/shop failed: count unavailable" in caplog.text
        ch.down = False
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, []) is True  # served, recounting
        await asyncio.wait(list(pol._count_tasks.values()))
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, []) is False  # 120 / 3000

    asyncio.run(calls())
    assert len(ch.counts) == 3


def test_the_count_runs_outside_the_callers_context(clock):
    from server.core import ch as ch_mod

    seen: dict = {}

    class _Seen(_Counted):
        async def query_one(self, sql, params=None):
            seen.update(
                quota=ch_mod.quota_key_var.get(),
                tag=ch_mod.current_query_tag(),
                timeout=ch_mod.statement_timeout_var.get(),
            )
            return await super().query_one(sql, params)

    async def call():
        ch_mod.set_quota_key("acme:alice")
        ch_mod.set_query_tag("memory.search req-1")
        with ch_mod.statement_timeout(0.5):
            await pol._eval_leaf(
                _FRACTION, _ctx(), _Seen([{"protected_history": 0, "n": 1}], 10), []
            )
        return ch_mod.current_query_tag()

    assert asyncio.run(call()) == "memory.search req-1"
    # The caller's deadline stays behind: the count sees the default.
    assert seen == {"quota": "acme:", "tag": "policy.namespace_rows", "timeout": 0.0}


def test_a_cancelled_caller_leaves_the_shared_count_to_the_others(clock):
    counting, released = asyncio.Event(), asyncio.Event()

    class _Blocked(_Counted):
        async def query_one(self, sql, params=None):
            self.counts.append((sql, params))
            counting.set()
            await released.wait()
            return {"n": self.total}

    ch = _Blocked([{"protected_history": 0, "n": 120}], total=1500)

    async def two_calls():
        first = asyncio.create_task(pol._eval_leaf(_FRACTION, _ctx(), ch, []))
        second = asyncio.create_task(pol._eval_leaf(_FRACTION, _ctx(), ch, []))
        await counting.wait()
        assert len(ch.calls) == 2  # both wait on the one count
        first.cancel()
        await asyncio.sleep(0)
        released.set()
        assert await second is True
        assert first.cancelled()

    asyncio.run(two_calls())
    assert len(ch.counts) == 1


def test_a_recount_serves_the_count_in_hand_under_two_ttls(clock):
    counting, released = asyncio.Event(), asyncio.Event()

    class _Slow(_Counted):
        async def query_one(self, sql, params=None):
            self.counts.append((sql, params))
            if len(self.counts) == 2:
                counting.set()
                clock.advance(20)  # the recount takes 20 s
                await released.wait()
            return {"n": self.total}

    ch = _Slow([{"protected_history": 0, "n": 120}], total=1500)

    async def calls():
        out: list = []
        await pol._eval_leaf(_FRACTION, _ctx(), ch, out)
        clock.advance(30)
        ch.total = 3000
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, out) is True  # 120 / 1500
        await counting.wait()
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, out) is True  # no second recount
        released.set()
        await asyncio.wait(list(pol._count_tasks.values()))
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, out) is False  # 120 / 3000
        clock.advance(15)  # 35 s after the recount started, 15 s after it ended
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, out) is False
        await asyncio.wait(list(pol._count_tasks.values()))
        assert len(ch.counts) == 3  # the count is aged from its start
        clock.advance(60)  # two TTLs: the next call waits for its recount
        ch.total = 1500
        assert await pol._eval_leaf(_FRACTION, _ctx(), ch, out) is True

    asyncio.run(calls())
    assert len(ch.counts) == 4
