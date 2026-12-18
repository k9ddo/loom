#!/usr/bin/env python3
"""Seed a Loom deployment with one of each kind of state, then check it is all still there.

The same scenario runs before and after a change of the deployment: an upgrade, a move
to other stores, a switch of memory authority or a merge of installations. `seed` writes
through the HTTP API of whatever build serves and records what it wrote in an
expectations file; `verify` reads every item back through the build that serves now,
then writes once more, so a deployment that reads but cannot write fails.

    deployment_scenario.py seed   --url URL --token-file F --org ORG --tag a --out exp.json
    deployment_scenario.py verify --url URL --token-file F --expect exp.json [--expect ...]

`--tag` makes each installation's values its own, so the expectations of several seeded
installations can all be verified on the deployment they were merged into. `verify`
takes `--rename OLD=NEW` for an org or namespace the merge renamed.

`--users U --memories M --documents D` add volume to each namespace: M memories spread
over U end users (each a `user_id` of its own) through `memory.bulk_set`, a grant to each
of U members, and D documents with their original files. Their values derive from the
tag, the namespace and the index, so `verify` counts them all and reads a sample back.

Each check looks for the seeded value in the answer rather than for one response
shape, so the script reads the answers of an older build and of this one. Standard
library only: it runs beside a released build without this checkout's packages.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Any

DEFAULT_NAMESPACES = ("team", "notes")
_SYLLABLES = (
    "ka",
    "lo",
    "mi",
    "ra",
    "tu",
    "ve",
    "zo",
    "pi",
    "ne",
    "sha",
    "dru",
    "fen",
    "gor",
    "hul",
)


def _words(*parts: object, n: int = 6) -> str:
    """Words of their own for each value, so no two values read as duplicates."""
    digest = hashlib.sha256(":".join(map(str, parts)).encode()).digest()
    return " ".join(
        "".join(_SYLLABLES[b % len(_SYLLABLES)] for b in digest[i * 3 : i * 3 + 3])
        for i in range(n)
    )


class ApiError(RuntimeError):
    def __init__(self, op: str, status: int, body: str) -> None:
        super().__init__(f"{op}: HTTP {status}: {body[:400]}")
        self.status = status
        self.body = body


@dataclass
class Api:
    url: str
    token: str

    def call(self, op: str, body: dict[str, Any], *, timeout: float = 60) -> Any:
        req = urllib.request.Request(
            f"{self.url.rstrip('/')}/v1/{op}",
            data=json.dumps(body).encode(),
            # The promise every SDK sends: a server that mirrors session content
            # admits a session-content op only from a client that protects it.
            headers={"Content-Type": "application/json", "x-loom-session-protection": "v1"}
            | ({"Authorization": f"Bearer {self.token}"} if self.token else {}),
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
        except urllib.error.HTTPError as e:
            raise ApiError(op, e.code, e.read().decode(errors="replace")) from None
        return json.loads(raw) if raw else {}

    def download(self, base: dict[str, str], source_uri: str) -> bytes | None:
        """A document's original file, None when the answer is its text or an error."""
        query = urllib.parse.urlencode({**base, "source_uri": source_uri})
        req = urllib.request.Request(
            f"{self.url.rstrip('/')}/v1/knowledge.download?{query}",
            headers={"Authorization": f"Bearer {self.token}"} if self.token else {},
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                if r.headers.get("X-Loom-Download-Source") != "blob":
                    return None
                return bytes(r.read())
        except urllib.error.HTTPError:
            return None

    def retry(self, op: str, body: dict[str, Any], *, tries: int = 30, wait: float = 2) -> Any:
        """A call a fresh server can refuse while it warms up (503) is asked again."""
        for attempt in range(tries):
            try:
                return self.call(op, body)
            except ApiError as e:
                if e.status not in (429, 502, 503, 504) or attempt == tries - 1:
                    raise
            except (urllib.error.URLError, ConnectionError, TimeoutError):
                if attempt == tries - 1:
                    raise
            time.sleep(wait)
        raise AssertionError("unreachable")


@dataclass
class Report:
    failures: list[str] = field(default_factory=list)
    passed: int = 0

    def check(self, ok: bool, what: str) -> None:
        if ok:
            self.passed += 1
        else:
            self.failures.append(what)
            print(f"  ✗ {what}", file=sys.stderr)


def _text(answer: Any) -> str:
    return json.dumps(answer, ensure_ascii=False, default=str)


def _wait_ready(api: Api, seconds: float = 180) -> None:
    deadline = time.monotonic() + seconds
    while True:
        try:
            with urllib.request.urlopen(f"{api.url.rstrip('/')}/v1/health", timeout=5) as r:
                if json.loads(r.read()).get("status") == "ok":
                    return
        except (urllib.error.URLError, ConnectionError, TimeoutError, ValueError):
            pass
        if time.monotonic() > deadline:
            raise SystemExit(f"{api.url} did not report status ok within {seconds:.0f}s")
        time.sleep(2)


@dataclass(frozen=True)
class Volume:
    users: int = 0
    memories: int = 0
    documents: int = 0


NO_VOLUME = Volume()


def _vol_user(tag: str, u: int) -> str:
    return f"user-{tag}-{u}"


def _vol_member(tag: str, u: int) -> str:
    return f"member-{tag}-{u}@example.com"


def _vol_key(tag: str, u: int, j: int) -> str:
    return f"vol-{tag}-{u}-{j}"


def _vol_value(tag: str, ns: str, u: int, j: int) -> str:
    return f"{_words(tag, ns, 'vol', u, j)}: volume fact vq{tag}{u}x{j}."


def _vol_doc(tag: str, ns: str, d: int) -> tuple[str, str]:
    uri = f"scenario://{tag}/{ns}/volume/{d:04d}.md"
    return uri, f"# Volume {tag} {d}\n\n{_words(tag, ns, 'voldoc', d, n=12)}. Marker vd{tag}{d}x."


def _seed_volume(
    api: Api, base: dict[str, str], agent: str, tag: str, ns: str, vol: Volume
) -> dict[str, int]:
    per_user = vol.memories // vol.users if vol.users else 0
    for u in range(vol.users):
        entries = [
            {"memory_key": _vol_key(tag, u, j), "value": _vol_value(tag, ns, u, j)}
            for j in range(per_user)
        ]
        for start in range(0, len(entries), 500):
            api.retry(
                "memory.bulk_set",
                {
                    **base,
                    "agent": agent,
                    "user_id": _vol_user(tag, u),
                    "entries": entries[start : start + 500],
                },
            )
        api.call("grants.create", {**base, "subject": _vol_member(tag, u), "role": "viewer"})
    for d in range(vol.documents):
        uri, text = _vol_doc(tag, ns, d)
        api.retry(
            "knowledge.add",
            {
                **base,
                "source_uri": uri,
                "content": text,
                "title": f"Volume {tag} {d}",
                "original_bytes_b64": base64.b64encode(text.encode()).decode(),
                "original_filename": f"{d:04d}.md",
                "blob_content_type": "text/markdown",
            },
        )
    print(
        f"  volume: {per_user * vol.users} memories of {vol.users} users, "
        f"{vol.users} grants, {vol.documents} documents"
    )
    return {"users": vol.users, "per_user": per_user, "documents": vol.documents}


def seed(
    api: Api, *, org: str, tag: str, namespaces: list[str], owner: str, volume: Volume = NO_VOLUME
) -> dict[str, Any]:
    """Write one of each kind of state into every namespace, and `volume` more; return
    what to expect."""
    exp: dict[str, Any] = {"org": org, "tag": tag, "namespaces": {}}
    for ns in namespaces:
        print(f"seeding {org}/{ns}")
        base = {"org": org, "namespace": ns}
        agent = f"agent-{tag}"
        api.retry(
            "namespace.register",
            {
                **base,
                "owner_email": owner,
                "description": f"scenario {tag} {ns}",
                "conversation_logging_enabled": True,
            },
        )
        memories: dict[str, str] = {}
        for i in range(5):
            key = f"fact-{tag}-{i}"
            value = f"{_words(tag, ns, i)}: the tide token is zq{tag}{i}x."
            api.retry("memory.set", {**base, "agent": agent, "memory_key": key, "value": value})
            memories[key] = value
        # A revised memory: three versions in its history.
        revised = f"fact-{tag}-0"
        got = api.call("memory.get", {**base, "agent": agent, "memory_key": revised})
        memory_id = _find(got, "memory_id")
        for n in (1, 2):
            value = f"{_words(tag, ns, 'rev', n)}, revision {n}: tide token zq{tag}0x."
            api.call("memory.update_by_id", {"org": org, "memory_id": memory_id, "value": value})
            memories[revised] = value
        # A deleted memory stays deleted.
        deleted = f"fact-{tag}-4"
        api.call("memory.delete", {**base, "agent": agent, "memory_key": deleted})
        memories.pop(deleted)
        pinned = f"pinned-{tag}"
        pinned_value = f"{_words(tag, ns, 'pin')}: always answer with zp{tag}x."
        pin = {**base, "agent": agent, "memory_key": pinned, "value": pinned_value}
        api.call("memory.pin", pin)
        refusal = f"forbidden-{tag}-{ns}-phrase"
        api.call("blacklist.add", {**base, "pattern": refusal, "reason": "scenario refusal"})
        doc_uri = f"scenario://{tag}/{ns}/handbook.md"
        words = _words(tag, ns, "doc", n=20)
        doc_text = f"# Handbook {tag}\n\n{words}. The harbour word is hb{tag}x."
        api.retry(
            "knowledge.add",
            {
                **base,
                "source_uri": doc_uri,
                "content": doc_text,
                "title": f"Handbook {tag}",
                "original_bytes_b64": base64.b64encode(doc_text.encode()).decode(),
                "original_filename": "handbook.md",
                "blob_content_type": "text/markdown",
            },
        )
        viewer = f"viewer-{tag}"
        api.call("grants.create", {**base, "subject": viewer, "role": "viewer"})
        run = api.call("run.begin", {**base, "agent": agent, "goal": f"scenario run {tag} in {ns}"})
        run_id = _find(run, "run_id")
        api.call(
            "run.complete",
            {**base, "run_id": run_id, "status": "completed", "final_response": f"done {tag}"},
        )
        api.call("inbox.register", {**base, "inbox": f"inbox-{tag}-{ns}", "owner_agent": agent})
        task = api.call(
            "task.create",
            {**base, "inbox": f"inbox-{tag}-{ns}", "kind": "todo", "title": f"scenario task {tag}"},
        )
        task_id = _find(task, "task_id") or _find(task, "id")
        thread = f"thread-{tag}"
        api.call("conversation.create", {**base, "agent": agent, "thread_id": thread})
        for role, content in (("user", f"hello {tag}"), ("assistant", f"reply cv{tag}x")):
            api.call(
                "conversation.append",
                {**base, "agent": agent, "thread_id": thread, "role": role, "content": content},
            )
        procedure = f"procedure-{tag}"
        api.call(
            "procedure.add",
            {
                **base,
                "name": procedure,
                "situation": f"scenario situation {tag}",
                "steps": [f"step one {tag}", f"step two {tag}"],
            },
        )
        exp["namespaces"][ns] = {
            "agent": agent,
            "memories": memories,
            "revised": revised,
            "deleted": deleted,
            "pinned": [pinned, pinned_value],
            "refusal": refusal,
            "document": [doc_uri, doc_text],
            "viewer": viewer,
            "run_id": run_id,
            "task_id": task_id,
            "thread": [thread, f"reply cv{tag}x"],
            "procedure": procedure,
            "volume": _seed_volume(api, base, agent, tag, ns, volume),
        }
    return exp


def _find(answer: Any, key: str) -> Any:
    """The first value of `key` anywhere in the answer."""
    if isinstance(answer, dict):
        if key in answer and answer[key] not in (None, ""):
            return answer[key]
        for v in answer.values():
            found = _find(v, key)
            if found not in (None, ""):
                return found
    elif isinstance(answer, list):
        for v in answer:
            found = _find(v, key)
            if found not in (None, ""):
                return found
    return None


def _try(api: Api, op: str, body: dict[str, Any]) -> Any:
    try:
        return api.call(op, body)
    except ApiError as e:
        return {"__error__": e.status, "body": e.body[:300]}


def verify(
    api: Api, exp: dict[str, Any], renames: dict[str, str], rep: Report, *, merged: bool = False
) -> None:
    """Every seeded item reads back. With `merged`, what a merge carries alone: a memory's
    history, runs, tasks, conversations and procedures stay behind, and so does the grant
    of a subject that holds no account (docs/operations/consolidation.md, "What moves")."""
    org = renames.get(exp["org"], exp["org"])
    tag = exp["tag"]
    for seeded_ns, n in exp["namespaces"].items():
        ns = renames.get(f"{exp['org']}/{seeded_ns}", renames.get(seeded_ns, seeded_ns))
        where = f"{org}/{ns} ({tag})"
        print(f"verifying {where}")
        base = {"org": org, "namespace": ns}
        agent = n["agent"]
        for key, value in n["memories"].items():
            got = _try(api, "memory.get", {**base, "agent": agent, "memory_key": key})
            rep.check(value in _text(got), f"{where}: memory {key} reads its last value")
        got = _try(api, "memory.get", {**base, "agent": agent, "memory_key": n["deleted"]})
        rep.check(
            "__error__" in got or _find(got, "found") is False or "zq" not in _text(got),
            f"{where}: deleted memory {n['deleted']} stays deleted",
        )
        hist = _try(api, "memory.history", {**base, "agent": agent, "memory_key": n["revised"]})
        text = _text(hist)
        rep.check(
            "revision 2" in text and (merged or "revision 1" in text),
            f"{where}: memory history of {n['revised']} keeps its revisions",
        )
        key, value = n["pinned"]
        got = _try(api, "memory.get", {**base, "agent": agent, "memory_key": key})
        rep.check(value in _text(got), f"{where}: pinned memory {key} reads")
        found = _search(
            api, "memory.search", {**base, "query": f"tide token zq{tag}1x"}, f"zq{tag}1x"
        )
        rep.check(f"zq{tag}1x" in _text(found), f"{where}: memory search finds a seeded fact")
        refusals = _try(api, "blacklist.list", base)
        rep.check(n["refusal"] in _text(refusals), f"{where}: refusal is listed")
        uri, doc_text = n["document"]
        found = _search(
            api, "knowledge.search", {**base, "query": f"harbour word hb{tag}x"}, f"hb{tag}x"
        )
        rep.check(f"hb{tag}x" in _text(found), f"{where}: document search finds the handbook")
        docs = _try(api, "knowledge.list", base)
        rep.check(uri in _text(docs), f"{where}: document {uri} is listed")
        rep.check(
            api.download(base, uri) == doc_text.encode(),
            f"{where}: the handbook's original file downloads whole",
        )
        _verify_volume(api, base, n, tag, ns, where, rep, merged=merged)
        if not merged:
            # A merge brings a grant only for a subject mapped to an account of the target.
            grants = _try(api, "grants.list", base)
            rep.check(n["viewer"] in _text(grants), f"{where}: grant to {n['viewer']} is listed")
            _history_kinds(api, base, n, tag, where, rep)
        # The deployment still writes and reads where it was moved.
        stamp = time.time_ns()
        key = f"after-{tag}-{stamp}"
        value = f"{_words(tag, ns, 'after', stamp)}: written after the change by {tag}."
        _try(api, "memory.set", {**base, "agent": n["agent"], "memory_key": key, "value": value})
        got = _try(api, "memory.get", {**base, "agent": n["agent"], "memory_key": key})
        rep.check(value in _text(got), f"{where}: a new memory writes and reads")


def _verify_volume(
    api: Api,
    base: dict[str, str],
    n: dict[str, Any],
    tag: str,
    ns: str,
    where: str,
    rep: Report,
    *,
    merged: bool,
) -> None:
    """Every volume memory counted per user and a sample read back, each member's grant
    (which a merge brings only for an account of the target), every document listed and a
    sample of their original files downloaded whole."""
    vol = n.get("volume") or {}
    if not vol.get("users") and not vol.get("documents"):
        return
    agent, per_user = n["agent"], int(vol["per_user"])
    short = []
    for u in range(int(vol["users"])):
        ident = {**base, "agent": agent, "user_id": _vol_user(tag, u)}
        got = _try(api, "memory.list", {**ident, "prefix": f"vol-{tag}-{u}-", "count_only": True})
        if _find(got, "total") != per_user:
            short.append(f"{_vol_user(tag, u)}: {_find(got, 'total')}")
        for j in {0, per_user - 1}:
            one = _try(api, "memory.get", {**ident, "memory_key": _vol_key(tag, u, j)})
            if _vol_value(tag, ns, u, j) not in _text(one):
                short.append(f"{_vol_key(tag, u, j)} does not read back")
    rep.check(
        not short,
        f"{where}: {per_user * int(vol['users'])} volume memories of {vol['users']} users "
        f"read back{' (' + ', '.join(short[:5]) + ')' if short else ''}",
    )
    if not merged:
        grants = _text(_pages(api, "grants.list", base))
        missing = [m for u in range(int(vol["users"])) if (m := _vol_member(tag, u)) not in grants]
        rep.check(not missing, f"{where}: {vol['users']} member grants are listed {missing[:3]}")
    prefix = [f"scenario://{tag}/{ns}/volume/"]
    listed = _pages(api, "knowledge.list", {**base, "uri_prefix": prefix})
    uris = {r.get("source_uri") for page in listed for r in (page.get("rows") or [])}
    refused = [page for page in listed if "__error__" in page]
    rep.check(
        len(uris) == int(vol["documents"]),
        f"{where}: {vol['documents']} volume documents are listed ({len(uris)} found"
        f"{', ' + str(refused[0])[:300] if refused else ''})",
    )
    docs = int(vol["documents"])
    for d in sorted({0, docs // 2, docs - 1}) if docs else []:
        uri, text = _vol_doc(tag, ns, d)
        rep.check(
            api.download(base, uri) == text.encode(), f"{where}: {uri}'s original downloads whole"
        )


def _pages(api: Api, op: str, body: dict[str, Any]) -> list[Any]:
    """Every page of a listing, read by its cursor."""
    out, cursor = [], ""
    for _ in range(200):
        page = _try(api, op, {**body, "limit": 500, **({"cursor": cursor} if cursor else {})})
        out.append(page)
        cursor = page.get("next_cursor") or "" if isinstance(page, dict) else ""
        if not cursor:
            break
    return out


def _history_kinds(
    api: Api, base: dict[str, str], n: dict[str, Any], tag: str, where: str, rep: Report
) -> None:
    """The run, task, conversation and procedure: what a move and an absorb carry and a
    merge leaves behind."""
    agent = n["agent"]
    run = _try(api, "run.get", {**base, "run_id": n["run_id"]})
    rep.check(n["run_id"] in _text(run) and "__error__" not in run, f"{where}: run reads back")
    if n.get("task_id"):
        task = _try(api, "task.get", {**base, "task_id": n["task_id"]})
        rep.check(f"scenario task {tag}" in _text(task), f"{where}: task reads back")
    thread, reply = n["thread"]
    conv = _try(
        api,
        "conversation.get",
        {**base, "agent": agent, "thread_id": thread, "include_messages": True},
    )
    rep.check(reply in _text(conv), f"{where}: conversation keeps its messages")
    procs = _try(api, "procedure.list", base)
    rep.check(n["procedure"] in _text(procs), f"{where}: procedure is listed")


def _search(api: Api, op: str, body: dict[str, Any], expect: str, *, seconds: float = 120) -> Any:
    """A search, asked again until its answer holds `expect`: indexing can trail the write,
    and a namespace of many memories always answers with some hit before then (an import
    queues its memories for the embedding worker)."""
    deadline = time.monotonic() + seconds
    while True:
        answer = _try(api, op, body)
        if expect in _text(answer) or time.monotonic() > deadline:
            return answer
        time.sleep(2)


def _api(args: argparse.Namespace) -> Api:
    # No token: a server with sign-in off (Loom Lite) acts as its one user.
    token = args.token or (open(args.token_file).read().strip() if args.token_file else "")
    return Api(args.url, token)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("seed", "verify"):
        s = sub.add_parser(name)
        s.add_argument("--url", required=True)
        s.add_argument("--token", default="")
        s.add_argument("--token-file", default="")
        if name == "seed":
            s.add_argument("--org", required=True)
            s.add_argument("--tag", required=True)
            s.add_argument("--namespace", dest="namespaces", action="append", default=None)
            s.add_argument("--owner-email", default="owner@example.com")
            s.add_argument("--out", required=True)
            s.add_argument("--users", type=int, default=0, help="end users per namespace")
            s.add_argument("--memories", type=int, default=0, help="their memories, in all")
            s.add_argument("--documents", type=int, default=0, help="documents per namespace")
        else:
            s.add_argument("--expect", action="append", required=True)
            s.add_argument("--rename", action="append", default=[], help="OLD=NEW")
            s.add_argument(
                "--merged",
                action="store_true",
                help="check what a merge carries alone (no history, runs, tasks or threads)",
            )
    args = p.parse_args(argv)
    api = _api(args)
    _wait_ready(api)
    if args.cmd == "seed":
        exp = seed(
            api,
            org=args.org,
            tag=args.tag,
            namespaces=args.namespaces or list(DEFAULT_NAMESPACES),
            owner=args.owner_email,
            volume=Volume(args.users, args.memories, args.documents),
        )
        with open(args.out, "w") as f:
            json.dump(exp, f, indent=2)
        print(f"wrote {args.out}")
        return 0
    renames = dict(r.split("=", 1) for r in args.rename)
    rep = Report()
    for path in args.expect:
        with open(path) as f:
            verify(api, json.load(f), renames, rep, merged=args.merged)
    print(f"{rep.passed} checks passed, {len(rep.failures)} failed")
    return 1 if rep.failures else 0


if __name__ == "__main__":
    sys.exit(main())
