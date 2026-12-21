"""Who may read a copy a worker uploaded with an access list, over HTTP against a server
that requires sign-in.

`fake_worker` drives a source worker's turn op by op. `leak_probe` assigns a mirrored
source and uploads one document whose list names only the person `READER`, with a fresh
word in its text and title, beside a control org whose mirror holds nothing.
`assert_invisible` then reads the namespace as each other principal through every read
that could show the copy, and checks that no answer names the word, the title, either
address of the copy or its mirror mark outside an echo of what the call sent, and that
every count equals the same call against an identical org that holds no copy."""

from __future__ import annotations

import asyncio
import json
import secrets
import uuid
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx

from tests.integration._resources import seed_namespaces, unique_org
from tests.integration.test_source_worker_turn_ch import (
    HOME,
    POLL,
    _assign_notes,
    _post,
    _upload,
)

WORKER = "sa:fleet:scout"
SOURCE = "notes"


@dataclass(frozen=True)
class Principal:
    """A person with `roles` on the probe's namespace and the verified email
    `<name>@example.com`; `foreign` holds the roles in another org instead."""

    name: str
    roles: tuple[str, ...] = ("viewer",)
    foreign: bool = False

    @property
    def email(self) -> str:
        return f"{self.name}@example.com"


READER = Principal("ana")


def release_build(client: str) -> str:
    """The `X-Loom-SDK` value of `client`'s build in the release that serves the per-item
    read defaults: its entry in `client_build.PER_ITEM_RELEASE`. The Python and TypeScript
    SDKs carry the server's version, which only the release pull request sets, so a build
    of this tree still names the release already out and is served as an earlier one."""
    from server.core.client_build import PER_ITEM_RELEASE

    return f"{client}/{PER_ITEM_RELEASE[client]}"


def access(*emails: str, checked_at: datetime | None = None, **lists: Any) -> dict[str, Any]:
    """An access list naming `emails` (and any other entries in `lists`), read now or at
    `checked_at`."""
    at = checked_at or datetime.now(UTC)
    return {"emails": list(emails), **lists, "checked_at": at.isoformat()}


@dataclass
class FakeWorker:
    """The turn ops of a source worker for one claimed source, each one POST."""

    base: str
    token: str
    org: str
    namespace: str = HOME
    name: str = SOURCE
    turn: dict[str, Any] = field(default_factory=dict)
    seq: int = 0

    def call(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        answer = _post(self.base, self.token, f"knowledge.source.worker.{op}", body)
        assert answer.status_code == 200, answer.text[:300]
        return dict(answer.json())

    def claim(self) -> dict[str, Any]:
        claimed = self.call("claim", {"org": self.org, **POLL})
        assert claimed["status"] == "claimed", claimed
        self.turn = {
            "org": self.org,
            "namespace": self.namespace,
            "name": self.name,
            "claim": claimed["claim"],
        }
        return claimed

    def put(
        self,
        document_id: str,
        text: str,
        *,
        access: dict[str, Any] | None = None,
        revision: str = "r1",
    ) -> dict[str, Any]:
        upload = _upload(document_id, text, revision=revision)
        return self.call("put", {**self.turn, **upload, "access": access})

    def stored(self) -> list[dict[str, Any]]:
        return list(self.call("stored", self.turn)["items"])

    def commit(self, counts: dict[str, int], *, done: bool = True) -> dict[str, Any]:
        self.seq += 1
        body = {**self.turn, "seq": self.seq, "done": done, "counts": counts}
        if done:
            body["listing"] = "complete"
        return self.call("commit", body)


def fake_worker(base: str, worker_token: str, org: str) -> FakeWorker:
    """The worker of `org`'s one assigned source, with its turn claimed."""
    worker = FakeWorker(base, worker_token, org)
    worker.claim()
    return worker


@dataclass
class Probe:
    """One uploaded copy whose list names only `READER`, in `org`, and `control`, an org
    assigned the same source whose worker uploaded nothing."""

    base: str
    mint: Callable[..., str]
    ch_client: Any
    org: str
    control: str
    word: str
    title: str
    address: str
    copy_uri: str
    worker: FakeWorker
    foreign: str
    request_id: str = ""
    namespace: str = HOME
    source: str = SOURCE
    _seeded: set[tuple[str, str]] = field(default_factory=set)

    def bearer(self, principal: Principal, org: str | None = None) -> str:
        """A signed-in session of `principal` in `org` (the probe's by default), or in
        the probe's other org when `principal.foreign`. Its verified email is seeded where
        the reader's directory finds it, and its role as a grant, which the assistant
        reads before it answers for the person."""
        org = self.foreign if principal.foreign else org or self.org
        if (org, principal.name) not in self._seeded:
            seed_namespaces(
                self.ch_client,
                [
                    {
                        "org": org,
                        "namespace": f"person-{principal.name}",
                        "owner_email": principal.name,
                        "contact_email": principal.email,
                        "password_hash": "",
                    }
                ],
            )
            self.ch_client.insert(
                "loom.namespace_grants",
                [[org, self.namespace, principal.name, principal.roles[0], WORKER, 1]],
                column_names=["org", "namespace", "subject", "role", "granted_by", "version"],
            )
            self._seeded.add((org, principal.name))
        return self.mint(
            org=org,
            namespaces=["*"] if principal.foreign else [self.namespace],
            roles=list(principal.roles),
            subject=principal.name,
            is_service_account=False,
            session_id=uuid.uuid4().hex,
            # The assistant refuses a token that ends before an answer may.
            ttl_seconds=1800,
        )

    def read(self, principal: Principal, op: str, body: dict[str, Any], *, org: str = "") -> Any:
        """`op` as `principal` on the namespace of `org` (the probe's by default)."""
        org = org or self.org
        return httpx.post(
            f"{self.base}/v1/{op}",
            json={"org": org, "namespace": self.namespace, **body},
            headers={
                "Authorization": f"Bearer {self.bearer(principal, org)}",
                "X-Loom-Session-Protection": "v1",
            },
            timeout=60,
        )


def leak_probe(
    base: str,
    mint: Callable[..., str],
    ch_client: Any,
    worker_source_org: Callable[[str], str],
    *,
    path: str = "worker",
    listed: dict[str, Any] | None = None,
) -> Probe:
    """A mirrored source assigned to a worker, which uploads one document whose list names
    only `READER` (or `listed`), beside a control org with the same source and no upload.
    `path` names how the copy arrives; a worker's upload is the only one."""
    from server.knowledge.domain.assigned_source import assigned_uri

    if path != "worker":
        raise ValueError(f"no probe path {path!r}")
    orgs = []
    # Labels of one length: an answer that counts its org's name counts the same in each.
    for label in ("leak-probe", "leak-blank"):
        org = worker_source_org(unique_org(label))
        _assign_notes(base, mint, ch_client, org, WORKER, HOME, access="mirrored")
        orgs.append(org)
    org, control = orgs
    word = f"kelp{secrets.token_hex(5)}"
    document_id = f"probe-{word}"
    token = mint(org=org, namespaces=[HOME], roles=["writer"], subject=WORKER)
    worker = fake_worker(base, token, org)
    text = f"The {word} beacon marks the reef at the harbour mouth."
    put = worker.put(document_id, text, access=listed or access(READER.email))
    assert put["status"] == "stored", put
    control_worker = fake_worker(
        base, mint(org=control, namespaces=[HOME], roles=["writer"], subject=WORKER), control
    )
    asyncio.run(_mirrored(control))
    # Each turn stays open, so a case can upload again.
    for each, listed_n in ((worker, 1), (control_worker, 0)):
        each.commit({"listed": listed_n}, done=False)
    source_id = put["source_uri"].rsplit("#", 1)[1]
    probe = Probe(
        base=base,
        mint=mint,
        ch_client=ch_client,
        org=org,
        control=control,
        word=word,
        title=f"Page {document_id}",
        address=assigned_uri(source_id, document_id),
        copy_uri=put["source_uri"],
        worker=worker,
        foreign=unique_org("leak-other"),
    )
    if not listed:
        # The reader's own search, whose receipts the others look up by its request id.
        found = probe.read(READER, "knowledge.search", {"query": f"{word} beacon"})
        assert found.status_code == 200 and word in found.text, found.text[:300]
        probe.request_id = found.headers["X-Request-Id"]
    return probe


async def _mirrored(org: str) -> None:
    """The namespace's mirror made in `org`, as its first stored copy makes it: a read
    names a source with a mirror in its coverage whatever the mirror holds."""
    from server.core import pg
    from server.core.ch import get_client
    from server.knowledge.app.mirrors import ensure_mirror

    async def current() -> None:
        return None

    ch = get_client()
    try:
        await ch.connect()
        assert await ensure_mirror(org, HOME, still_current=current)
    finally:
        await ch.disconnect()
        if pg.enabled():
            await pg.close_pool()


def probe_reads(probe: Probe) -> list[tuple[str, dict[str, Any]]]:
    """Every read that could show the copy, with the body each sends."""
    query = f"{probe.word} beacon reef harbour"
    return [
        ("search.query", {"query": query}),
        ("knowledge.search", {"query": query, "coverage": "full"}),
        ("knowledge.grep", {"pattern": probe.word}),
        ("knowledge.list", {}),
        ("knowledge.get", {"source_uri": probe.address}),
        ("knowledge.get", {"source_uri": probe.copy_uri}),
        ("memory.ask", {"query": query}),
        ("assistant.ask", {"question": query}),
        ("knowledge.catalog", {}),
        ("knowledge.cards", {}),
        ("knowledge.progress", {}),
        ("knowledge.source.list", {}),
        ("knowledge.source.inspect", {"name": probe.source}),
        ("knowledge.vector_search_status", {}),
        ("knowledge.inspect", {}),
        ("knowledge.reports.list", {}),
        ("run.reliance", {"request_id": probe.request_id or uuid.uuid4().hex}),
    ]


def registered(op: str) -> bool:
    from server.operations.registry import OPERATIONS_BY_NAME

    return op in OPERATIONS_BY_NAME


def counts(value: Any, path: str = "") -> Iterator[tuple[str, int]]:
    """The integer leaves of an answer by path, but for times and versions, which differ
    between two orgs whatever they hold."""
    if isinstance(value, dict):
        for key, inner in value.items():
            yield from counts(inner, f"{path}.{key}")
    elif isinstance(value, list):
        yield f"{path}[]", len(value)
        for n, inner in enumerate(value):
            yield from counts(inner, f"{path}[{n}]")
    elif isinstance(value, int) and not isinstance(value, bool):
        leaf = path.rsplit(".", 1)[-1]
        if leaf != "ms" and not leaf.endswith(_UNCOUNTED):
            yield path, value


_UNCOUNTED = ("_ms", "_s", "_at", "_seconds", "version", "seq", "epoch")


def _unsent(answer: httpx.Response, sent: Iterable[Any]) -> str:
    """The answer's text with each value that repeats one the call sent, whole, blanked: an
    echo of the request discloses nothing, while a longer value that holds a sent one, such
    as an address with more after it, is kept whole."""
    echoes = {value for value in sent if isinstance(value, str)}

    def blank(value: Any) -> Any:
        if isinstance(value, dict):
            return {key: blank(inner) for key, inner in value.items()}
        if isinstance(value, list):
            return [blank(inner) for inner in value]
        return "" if isinstance(value, str) and value in echoes else value

    try:
        return json.dumps(blank(answer.json()))
    except ValueError:
        return answer.text


def assert_invisible(
    probe: Probe, principals: Iterable[Principal], *, by_address: bool = True
) -> None:
    """Fails when a read of any of `principals` names the probe's word, title, either of its
    addresses or the mark only a mirror copy's address ends with (`#<source id>`) in any
    value but an echo of one the call sent, or answers or counts other than the same read
    of the control org. The source id alone is no leak: the source list shows every reader
    its address prefix. Without `by_address` the reads of the copy's own address are left
    out: a copy shared org-wide or by link is served there to every reader its list
    admits, and hidden only from search and listing."""
    from server.knowledge.domain.sources import mirror_uri_suffix

    mark = mirror_uri_suffix(probe.copy_uri.rsplit("#", 1)[1])
    hidden = (probe.word, probe.title, probe.address, probe.copy_uri, mark)
    for principal in principals:
        for op, body in probe_reads(probe):
            if not registered(op) or (not by_address and op == "knowledge.get"):
                continue
            seen = probe.read(principal, op, body)
            leaked = [s for s in hidden if s in _unsent(seen, body.values())]
            assert not leaked, (principal.name, op, leaked, seen.text[:400])
            held = probe.read(principal, op, body, org=probe.control)
            assert seen.status_code == held.status_code, (principal.name, op, seen.text[:300])
            if seen.status_code != 200:
                continue
            ours, theirs = dict(counts(seen.json())), dict(counts(held.json()))
            assert ours == theirs, (principal.name, op, _differ(ours, theirs))


def _differ(seen: dict[str, int], held: dict[str, int]) -> dict[str, tuple[Any, Any]]:
    return {
        key: (seen.get(key), held.get(key))
        for key in sorted(set(seen) | set(held))
        if seen.get(key) != held.get(key)
    }


__all__ = [
    "READER",
    "FakeWorker",
    "Principal",
    "Probe",
    "access",
    "assert_invisible",
    "fake_worker",
    "leak_probe",
    "probe_reads",
]
