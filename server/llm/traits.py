"""Known request restrictions and what provider responses teach Loom.

Known sampling restrictions apply before the first request. Other traits
are learned from provider responses, once per model:

* **Refused fields.** A 400 that names a field the request carried (OpenAI's
  `error.param`, or the field's name in the error message) means the model does
  not take it: the call is re-sent without it, and later calls leave it out.
  That covers `temperature` on models that only sample at their default, the
  reasoning effort (`reasoning_effort`, the Responses API's `reasoning`) on
  models without reasoning, an output-cap field the endpoint calls by its
  other name, and a prompt-cache lifetime (`cache_control.ttl`) a model or
  gateway does not take.
* **Lowest effort.** A 400 that refuses a reasoning effort and lists the
  supported values sets the model's effort to the lowest of them.
* **Hidden reasoning.** Reasoning and thinking tokens come out of the same
  output cap as the reply, so a cap sized for the reply can be spent before a
  word of it. Usage reports how many the model spent; the model's reserve is
  twice the most it has spent (at most `llm_hidden_reasoning_reserve_max`) and
  is added to every caller's cap (`output_cap`). A reply that hit the cap with no
  visible text is re-sent once at the caller's cap plus the ceiling, within the
  model's learned output limit, whatever reserve the cut request carried, unless
  that request already had as much (`starved_cap`), so a re-send or a retry of
  one, cut again, is not sent again; the ceiling bounds the re-send, and a reply
  bills only the tokens it used. A re-send is negotiated as a first send is: a
  400 to it that refuses a field or effort, or names the output limit, rebuilds
  the request at a first send's cap, and a cut reply to the rebuilt request is
  re-sent by the same rule.
  Every reply sets the reserve by its reasoning count. A cut reply that reports
  no count but showed reasoning (a block it opened with `<think>`, a reasoning
  field or item, thinking blocks) teaches the reserve a count of `STARVED_FLOOR`
  would and no more, whatever cap it was cut at (`note_reply`): that cap holds
  the reserve earlier cuts taught, so a reserve taken from it would double at
  every cut. One that showed none, such as a run of whitespace, teaches nothing.
  Vertex AI differs: it re-sends only a cut reply that reports its count and
  learns nothing from one that reports none.
* **Starved by an error.** Some endpoints answer a cap spent on reasoning with a
  400 ("could not finish the message because max_tokens …") instead of a
  `length` stop. It reports no count either, so it is read as a cut reply that
  showed reasoning: it teaches the floor's reserve, and the request is re-sent
  at the caller's cap plus the ceiling, unless it already had that much: then
  the 400 is raised. The Messages API stops at the cap and sends no starved 400.
* **Output limit.** A 400 that says the cap is over the model's maximum names
  the maximum; caps are clamped to it from then on.

Learned traits live for the process; known restrictions survive a restart.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

# Reasoning efforts from least to most; the lowest a model accepts is used
# unless a deployment pins one.
EFFORT_ORDER = ("none", "minimal", "low", "medium", "high", "xhigh")
# Refusals one request of the bench agent loop may spend learning what its model takes.
MAX_NEGOTIATION = 4
# Re-sends one attempt of the OpenAI, local and Anthropic clients and of the bench judge
# may spend, of any kind and in any mix: a refusal, a starved 400, a cut reply, or a
# second cut reply after a 400 rebuilt the request.
MAX_RESENDS = MAX_NEGOTIATION + 1  # not a setting: four refusals and a cut reply's re-send

_PARTIAL_STOPS = frozenset(
    {
        "content_filter",
        "refusal",
        "length",
        "max_tokens",
        "content_filtered",
        "guardrail_intervened",
        "model_context_window_exceeded",
        "malformed_model_output",
        "malformed_tool_use",
    }
)
# The reasoning a starved reply that reports no count is taken to have spent,
# whatever cap it was cut at: the cut says the cap ran out, not by how much.
STARVED_FLOOR = 1024

# "'reasoning_effort' does not support 'none' with this model" (chat completions,
# whose field the Responses API calls `reasoning.effort`), and "Unsupported value:
# 'none' is not supported with the '<model>' model" under an effort `param`.
_EFFORT_REFUSED_RE = re.compile(r"reasoning[._]effort.{0,40}does not support '([a-z]+)'")
_VALUE_REFUSED_RE = re.compile(r"Unsupported value: '([a-z]+)' is not supported")
_EFFORT_PARAMS = ("reasoning_effort", "reasoning.effort")
_SUPPORTED_RE = re.compile(r"Supported values are:([^.]*)")
_REASONING_MANDATORY_RE = re.compile(
    r"\breasoning\s+(?:is\s+(?:mandatory|required)|(?:cannot|can't|can\s+not)\s+be\s+(?:disabled|turned\s+off)"
    r"|must\s+be\s+enabled)\b",
    re.IGNORECASE,
)
# "max_tokens: 20000 > 8192, which is the maximum allowed ..." (Anthropic) and
# "... supports at most 16384 completion tokens" (OpenAI).
_OUTPUT_LIMIT_RE = re.compile(
    r"(?:>\s*(\d+),\s*which is the maximum|supports at most (\d+) (?:completion|output) tokens)"
)
# These model revisions reject sampling parameters even on the first request.
# https://platform.claude.com/docs/en/about-claude/model-deprecations
# Leave sampling at the provider default for the default extraction model.
_DEFAULT_SAMPLING_MODELS = frozenset({"gpt-6-luna"})
_DEFAULT_SAMPLING_RE = re.compile(
    r"(?:(?:us|eu|apac|global|au|jp)\.)?(?:anthropic\.)?"
    r"claude-(?:opus-(?:4-[78]|5(?:-5)?)|sonnet-5(?:-5)?|haiku-5-5)"
    r"(?:-\d{8}|-v\d+)?(?::\d+)?"
)


@dataclass
class Traits:
    refused: set[str] = field(default_factory=set)
    effort: str = ""
    reserve: int = 0
    # The most output tokens the model takes in one call (0 = not yet refused).
    max_output: int = 0


_TRAITS: dict[str, Traits] = {}
_LOCAL: ContextVar[dict[str, Traits] | None] = ContextVar("local_model_traits", default=None)


@contextmanager
def local_traits(learned: dict[str, Traits]) -> Iterator[None]:
    """A model name on a local server has that server's limits, even during a probe."""
    token = _LOCAL.set(learned)
    try:
        yield
    finally:
        _LOCAL.reset(token)


def is_complete_stop(stop_reason: str) -> bool:
    """False when the provider reports a cut or refused reply; empty is unreported."""
    return stop_reason not in _PARTIAL_STOPS


def traits(model: str) -> Traits:
    learned = _LOCAL.get()
    if learned is None:
        learned = _TRAITS
    if model not in learned:
        t = Traits()
        # Bedrock accepts regional IDs and profile ARNs as well as model IDs.
        name = model.rsplit("/", 1)[-1].removeprefix("bedrock:")
        if name in _DEFAULT_SAMPLING_MODELS or _DEFAULT_SAMPLING_RE.fullmatch(name):
            t.refused.add("temperature")
        learned[model] = t
    return learned[model]


def reset_for_tests() -> None:
    _TRAITS.clear()


def _reserve_max() -> int:
    from server.settings import settings

    return int(settings.llm_hidden_reasoning_reserve_max)


def output_cap(model: str, cap: int) -> int:
    """The caller's cap plus the room this model is known to spend on reasoning,
    within the model's output limit once a refusal has named it."""
    t = traits(model)
    want = cap + t.reserve
    return min(want, t.max_output) if t.max_output else want


def note_hidden(model: str, hidden: int) -> None:
    """Record the reasoning tokens one reply spent."""
    if hidden > 0:
        t = traits(model)
        t.reserve = min(_reserve_max(), max(t.reserve, 2 * hidden))


def note_reply(model: str, hidden: int, *, starved: bool, reasoned: bool) -> None:
    """Record what one reply teaches the model's reserve: its reasoning count, through
    `note_hidden`; with no count, a reply that hit its cap with no visible text
    (`starved`) and showed reasoning (`reasoned`) teaches `STARVED_FLOOR`, and any other
    teaches nothing (the module docstring says why)."""
    if hidden:
        note_hidden(model, hidden)
    elif starved and reasoned:
        note_hidden(model, STARVED_FLOOR)


def starved_cap(model: str, cap: int, sent: int) -> int | None:
    """The cap to re-send a reply that hit `sent`, the cap its request carried, with
    no visible text: `cap`, the caller's own, plus the full reserve ceiling, whatever
    reserve `sent` carried, within the model's learned output limit; None when `sent`
    already had that much, as a re-send's request does (`note_hidden` keeps the reserve
    within the ceiling), so a cut reply is re-sent once."""
    t = traits(model)
    want = cap + max(_reserve_max(), t.reserve)
    room = min(want, t.max_output) if t.max_output else want
    return room if room > sent else None


def resend_payload(
    model: str, cap: int, payload: dict[str, Any], field: str
) -> dict[str, Any] | None:
    """The request to re-send in place of `payload`, which was cut at `payload[field]`:
    a copy with that cap set to `starved_cap`'s room from `cap`, the caller's own; None
    when `payload` already had that room."""
    room = starved_cap(model, cap, int(payload[field]))
    return None if room is None else {**payload, field: room}


def _error_text(body: Any) -> tuple[str, str]:
    """(message, param) of a provider error body, either shape."""
    err = body.get("error") if isinstance(body, dict) else None
    if isinstance(err, dict):
        return str(err.get("message") or ""), str(err.get("param") or "")
    return (str(body) if body else ""), ""


def refused_field(body: Any, payload: dict[str, Any], optional: tuple[str, ...]) -> str | None:
    """The optional request field a 400 body says the model does not take. A
    `param` names a top-level field or a path into one (`reasoning.effort`);
    one naming a field the request carried but cannot go without is no
    refusal to learn, whatever the message mentions."""
    message, param = _error_text(body)
    named = re.split(r"[.\[]", param, maxsplit=1)[0]
    if named in payload:
        return named if named in optional else None
    for name in optional:
        if name in payload and re.search(rf"[`'\"]?\b{re.escape(name)}\b[`'\"]?", message):
            return name
    return None


def refused_key(body: Any, payload: dict[str, Any], name: str) -> str | None:
    """`name.key` when a 400 refuses one key of the object field `name` the request
    sent, by its `param` path or by naming `name.key` or the quoted key in its
    message; None when it names no single key, which leaves the whole field to
    `refused_field`."""
    sent = payload.get(name)
    if not isinstance(sent, dict):
        return None
    message, param = _error_text(body)
    for key in sent:
        path = f"{name}.{key}"
        if param == path or param.startswith((f"{path}.", f"{path}[")):
            return path
        if re.search(rf"\b{re.escape(path)}\b|[`'\"]{re.escape(key)}[`'\"]", message):
            return path
    return None


def names(body: Any, word: str) -> bool:
    """Whether a 400's `param` or message names `word`, in either case: prose
    writes a field name in capitals ("cache TTL")."""
    message, param = _error_text(body)
    return re.search(rf"\b{re.escape(word)}\b", f"{param} {message}", re.IGNORECASE) is not None


def names_inside(body: Any, path: str) -> bool:
    """Whether a 400 points below `path` (`path.x`, `path[0]`), at something the
    request put inside that field rather than at the field itself."""
    message, param = _error_text(body)
    if param.startswith((f"{path}.", f"{path}[")):
        return True
    return re.search(rf"\b{re.escape(path)}[.\[]\w", message) is not None


def learn_output_limit(model: str, body: Any) -> bool:
    """Whether a 400 named the model's output limit (then remembered; the call is
    re-sent within it)."""
    message, _ = _error_text(body)
    m = _OUTPUT_LIMIT_RE.search(message)
    if not m:
        return False
    limit = int(m.group(1) or m.group(2))
    t = traits(model)
    if t.max_output == limit:
        return False
    t.max_output = limit
    return True


_STARVED_ERROR_RE = re.compile(r"could not finish the message because max_tokens", re.IGNORECASE)


def starved_error(body: Any) -> bool:
    """Whether a 400 says the output cap ran out before the reply finished —
    what a reasoning model returns instead of a `length` stop when its hidden
    reasoning spent the cap."""
    message, _ = _error_text(body)
    return bool(_STARVED_ERROR_RE.search(message))


def lower_effort(body: Any, sent: str) -> str | None:
    """The lowest effort a 400 says the model supports, or None when the 400 is
    not a refused effort."""
    message, param = _error_text(body)
    refused = _EFFORT_REFUSED_RE.search(message)
    if not refused and param in _EFFORT_PARAMS:
        refused = _VALUE_REFUSED_RE.search(message)
    if not refused:
        if (
            sent == "none"
            and (not param or param in _EFFORT_PARAMS)
            and _REASONING_MANDATORY_RE.search(message)
        ):
            return EFFORT_ORDER[1]
        return None
    value = refused.group(1)
    supported = _SUPPORTED_RE.search(message)
    if supported:
        allowed = set(re.findall(r"'([a-z]+)'", supported.group(1)))
        candidates = [e for e in EFFORT_ORDER if e in allowed]
    elif value in EFFORT_ORDER:
        candidates = list(EFFORT_ORDER[EFFORT_ORDER.index(value) + 1 :])
    else:
        candidates = []
    return next((e for e in candidates if e not in (value, sent)), None)
