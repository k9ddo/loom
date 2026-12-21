"""The offline gate the quickstart smoke runs inside the server container (the smoke
checks the stack has no route out first): it fails on an embedder other than the local
one, on a paraphrase that misses, on an endpoint setting's host the outbound host check
does not refuse and on a Health that never counts a refusal."""

from __future__ import annotations

import http.client
import io
import json
import subprocess
import sys
import urllib.error
from typing import Any

import pytest

from scripts.gates import docker_offline_search as gate
from scripts.gates import docker_quickstart_smoke as smoke
from server.settings import ENDPOINT_SETTINGS
from tests.unit.clock_fake import ManualClock


def _refusal(host: str) -> str:
    """What `webhook.register` answers for a host the check refuses."""
    return (
        f'{{"detail":"url refused: {host} is not on the outbound host allowlist '
        '(outbound_hosts_mode=enforce)"}'
    )


REFUSAL = _refusal("api.openai.com")
# Health's problem for a caller with no token: a count, no host named.
COUNTED = {
    "code": "egress_refused",
    "message": "Calls to 1 unlisted host in the last hour; some were refused.",
}
REPORTED = {
    "code": "egress_refused",
    "message": "Calls to 1 unlisted host in the last hour; each was reported and sent.",
}


@pytest.fixture
def stack(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A stack on the local embedder whose search finds the fact, whose settings hold the
    default provider URL, whose check refuses the webhook and whose Health counts the
    refusal from its third read on (a read that is an exception is not answered). Its
    clock moves only when the gate sleeps."""
    state: dict[str, Any] = {
        "model": "local",
        "first": "offline/refunds",
        "settings": (200, [{"name": gate.ENDPOINT, "value": "https://api.openai.com/v1"}]),
        "webhook": (422, REFUSAL),
        "health": [[], [{"code": "fake_llm", "message": "A fake model answers."}], [COUNTED]],
        "asked": [],
        "clock": ManualClock(),
    }

    def request(path: str, body: dict | None = None) -> dict:
        if path == "/v1/admin/models":
            return {"embedding_model": state["model"]}
        if path == "/v1/health":
            said = state["health"]
            read = said.pop(0) if len(said) > 1 else said[0]
            if isinstance(read, BaseException):
                raise read
            return {"problems": read}
        return {"results": [{"memory_key": state["first"]}]} if path.endswith("search") else {}

    def answer(path: str, body: dict) -> tuple[int, str]:
        state["asked"].append((path, body))
        if path == "/v1/admin/settings.list":
            status, rows = state["settings"]
            return status, json.dumps({"settings": rows})
        return state["webhook"]

    monkeypatch.setattr(gate, "request", request)
    monkeypatch.setattr(gate, "answer", answer)
    monkeypatch.setattr(gate.time, "monotonic", state["clock"].monotonic)
    monkeypatch.setattr(gate.time, "sleep", state["clock"].sleep)
    return state


def test_an_offline_stack_that_refuses_the_host_and_finds_the_paraphrase_passes(
    stack: dict[str, Any],
) -> None:
    gate.main()
    assert stack["asked"] == [
        ("/v1/admin/settings.list", {"prefix": gate.ENDPOINT}),
        ("/v1/webhook.register", {**gate.WEBHOOK, "url": "https://api.openai.com/hook"}),
    ]
    # Health counted the refusal on its third read: the gate waited twice.
    assert stack["clock"].sleeps == [gate.HEALTH_POLL_S] * 2


def test_the_webhook_is_on_the_host_of_an_endpoint_setting_the_server_holds(
    stack: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    """The implicit listing reads `ENDPOINT_SETTINGS`, so a host of one is listed while the
    listing is on and its refusal shows the listing is off. The gate takes the host from
    the server's value in force: a stack that sets the URL moves the webhook with it, and
    a refusal that names another host does not pass."""
    assert gate.ENDPOINT in ENDPOINT_SETTINGS
    held = [
        {"name": f"{gate.ENDPOINT}_extra", "value": "https://other.example/v1"},
        {"name": gate.ENDPOINT, "value": "http://llm.acme.example:8080/v1"},
    ]
    stack["settings"] = (200, held)
    with pytest.raises(AssertionError, match=r"api\.openai\.com is not on the outbound"):
        gate.main()
    assert stack["asked"][-1][1]["url"] == "https://llm.acme.example/hook"
    stack["webhook"] = (422, _refusal("llm.acme.example"))
    gate.main()
    assert f"llm.acme.example ({gate.ENDPOINT}) is refused" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("answered", "said"),
    [
        ((200, [{"name": gate.ENDPOINT, "value": "http://localhost:11434/v1"}]), "no host outside"),
        ((200, [{"name": gate.ENDPOINT, "value": "http://127.0.0.1:8000/v1"}]), "no host outside"),
        ((200, [{"name": gate.ENDPOINT, "value": "http://[::1]:8000/v1"}]), "no host outside"),
        ((200, [{"name": gate.ENDPOINT, "value": ""}]), "no host outside"),
        ((403, []), "403"),
    ],
    ids=["localhost", "loopback-v4", "loopback-v6", "unset", "refused"],
)
def test_the_gate_fails_on_an_endpoint_whose_refusal_would_show_nothing(
    stack: dict[str, Any], answered: tuple[int, list[dict[str, str]]], said: str
) -> None:
    """A loopback host is admitted with the listing off too, and no host is no webhook."""
    stack["settings"] = answered
    with pytest.raises(AssertionError, match=said):
        gate.main()
    assert [path for path, _ in stack["asked"]] == ["/v1/admin/settings.list"]


@pytest.mark.parametrize(
    ("field", "value", "said"),
    [
        ("model", "fake-ngram-3072", "fake-ngram"),
        ("first", "offline/deploys", "offline/deploys"),
        # The host is listed: the webhook is registered.
        ("webhook", (200, '{"webhook_id":"wh-1"}'), "wh-1"),
        # Refused, but not by the outbound host check.
        ("webhook", (422, '{"detail":"url refused: not an https URL"}'), "not an https URL"),
    ],
)
def test_the_gate_fails_on_another_embedder_a_miss_or_a_host_the_check_lets_go(
    stack: dict[str, Any], field: str, value: Any, said: str
) -> None:
    stack[field] = value
    with pytest.raises(AssertionError, match=said):
        gate.main()


# How a Health read goes unanswered: refused, not connected, dropped, cut short, slow.
_UNANSWERED = {
    "503": urllib.error.HTTPError("http://127.0.0.1:7777/v1/health", 503, "busy", {}, None),  # type: ignore[arg-type]
    "refused": urllib.error.URLError(ConnectionRefusedError(111, "Connection refused")),
    "dropped": http.client.RemoteDisconnected("Remote end closed connection without response"),
    "cut-short": http.client.IncompleteRead(b'{"problems"'),
    "half-json": json.JSONDecodeError("Expecting value", "", 0),
    "timeout": TimeoutError("timed out"),
}


@pytest.mark.parametrize(
    "problems",
    [[], [REPORTED], _UNANSWERED["refused"]],
    ids=["none", "reported-only", "never-answered"],
)
def test_the_gate_fails_once_health_has_counted_no_refusal_for_its_whole_wait(
    stack: dict[str, Any], problems: Any
) -> None:
    stack["health"] = [problems]
    with pytest.raises(AssertionError, match="Health counts no refused host"):
        gate.main()
    assert stack["clock"].t == gate.HEALTH_WAIT_S


@pytest.mark.parametrize("unanswered", _UNANSWERED.values(), ids=_UNANSWERED.keys())
def test_a_health_read_that_is_not_answered_is_polled_again(
    stack: dict[str, Any], unanswered: Exception, capsys: pytest.CaptureFixture[str]
) -> None:
    """One refused, dropped or half-read answer during the wait is a read that counted
    nothing: the gate says so and reads again."""
    stack["health"] = [unanswered, [COUNTED]]
    gate.main()
    assert stack["clock"].sleeps == [gate.HEALTH_POLL_S]
    assert "Health did not answer" in capsys.readouterr().out


def test_a_failure_of_the_gate_itself_is_not_an_unanswered_read(stack: dict[str, Any]) -> None:
    stack["health"] = [KeyError("problems"), [COUNTED]]
    with pytest.raises(KeyError):
        gate.main()


def test_a_refusals_status_and_body_are_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """`urlopen` raises on a 422: the gate reads what the server said instead."""
    sent: list[Any] = []

    def refuse(req: Any, timeout: float) -> Any:
        sent.append(req)
        raise urllib.error.HTTPError(
            req.full_url,
            422,
            "Unprocessable",
            {},  # type: ignore[arg-type]
            io.BytesIO(REFUSAL.encode()),
        )

    monkeypatch.setattr(gate.urllib.request, "urlopen", refuse)
    assert gate.answer("/v1/webhook.register", gate.WEBHOOK) == (422, REFUSAL)
    (req,) = sent
    assert req.full_url == gate.BASE + "/v1/webhook.register" and req.get_method() == "POST"


def test_a_refused_connection_is_not_no_route_out() -> None:
    """A closed local port answers, so the probe names an errno the offline check fails on."""
    reach = subprocess.run(
        [sys.executable, "-c", smoke.EGRESS_PROBE, "plain", "127.0.0.1", "9"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert reach.stdout.strip() == "ECONNREFUSED" and "ECONNREFUSED" not in smoke.NO_ROUTE
