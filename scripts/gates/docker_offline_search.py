"""Run inside the server container of a stack whose network has no route out (the smoke
checks that first) and whose outbound host check enforces with the implicit listing off:
the server embeds with the local model its image carries, a question that shares no
content word with a stored fact finds it, a webhook to the host an endpoint setting of
the server names is refused by the check, and Health counts a refused host."""

import http.client
import ipaddress
import json
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = "http://127.0.0.1:7777"
IDENTITY = {"org": "dev", "namespace": "local", "agent": "docker-offline"}
FACTS = {
    "offline/refunds": "Customers who got a damaged item have their money back within five days.",
    "offline/deploys": "The staging cluster is redeployed every Tuesday night.",
    "offline/espresso": "The office espresso machine is descaled once a month.",
}
QUESTION = "how quickly is a broken purchase reimbursed"
# An endpoint setting: its host is listed while the implicit listing is on, so the refusal
# of a webhook on that host shows the listing is off.
ENDPOINT = "openai_base_url"
# The webhook, less its URL. The secret is never read: the check refuses the host first.
WEBHOOK = {"org": "dev", "namespace": "local", "secret_ref": "LOOM_WEBHOOK_SECRET_DEV__HOOK"}
REFUSED = "is not on the outbound host allowlist"
# Each server process reads the refusal rows for Health at most once a minute.
HEALTH_WAIT_S = 180
HEALTH_POLL_S = 3


def request(path: str, body: dict | None = None) -> dict:
    data = json.dumps({**IDENTITY, **body}).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=60) as response:
        return json.load(response)


def answer(path: str, body: dict) -> tuple[int, str]:
    """The status and the body text a POST of `body` is answered with, a refusal's too."""
    req = urllib.request.Request(
        BASE + path, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as refused:
        return refused.code, refused.read().decode()


def endpoint_host() -> str:
    """The host of the server's `ENDPOINT` value in force, read from the server: a stack
    that sets the URL, in any file, moves the webhook with it. A loopback host is admitted
    whatever the listing says, so it would show nothing."""
    status, said = answer("/v1/admin/settings.list", {"prefix": ENDPOINT})
    assert status == 200, (status, said)
    (row,) = [s for s in json.loads(said)["settings"] if s["name"] == ENDPOINT]
    host = urllib.parse.urlsplit(str(row["value"])).hostname or ""
    try:
        loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = host == "localhost"
    assert host and not loopback, f"{ENDPOINT} names no host outside this machine: {row}"
    return host


def refusal_counted() -> bool:
    """Whether Health, asked with no token, counts a refused host. Such an answer names no
    host, so the match is on its sentence: a refusal reached the ledger and Health, of this
    webhook's host or of another the stack called. A read refused, dropped or cut short
    counted none: the server may be busy, and the wait ends on its deadline."""
    try:
        problems = request("/v1/health").get("problems") or []
    except (OSError, http.client.HTTPException, ValueError) as unanswered:
        print(f"  Health did not answer: {unanswered!r}")
        return False
    return any(
        p["code"] == "egress_refused" and "some were refused" in p["message"] for p in problems
    )


def main() -> None:
    served = request("/v1/admin/models")
    assert served["embedding_model"] == "local", served
    host = endpoint_host()
    status, said = answer("/v1/webhook.register", {**WEBHOOK, "url": f"https://{host}/hook"})
    assert status == 422 and f"{host} {REFUSED}" in said, (status, said)
    for key, value in FACTS.items():
        request("/v1/memory.set", {"memory_key": key, "value": value})
    hits = request("/v1/memory.search", {"query": QUESTION, "limit": 3})
    keys = [hit["memory_key"] for hit in hits["results"]]
    assert keys and keys[0] == "offline/refunds", keys
    deadline = time.monotonic() + HEALTH_WAIT_S
    while not refusal_counted():
        assert time.monotonic() < deadline, "Health counts no refused host"
        time.sleep(HEALTH_POLL_S)
    print(
        f"PASS offline: local embedder, a paraphrase finds its fact, {host} ({ENDPOINT}) is "
        "refused and Health counts a refused host"
    )


if __name__ == "__main__":
    main()
