"""`loom doctor --client` — the doctor examines the machine a coding agent
runs on.

`loom doctor` reads the server's settings and says what is wrong with a
deployment. This says what is wrong on the *other* side: the laptop or CI
box where Claude Code or Codex runs the Loom plugin. There, every failure is
silent by design — the hooks fail open, a 401 looks like "no memories", a
missing writer role looks like a quiet session. These checks run from the
client's point of view, with the client's own resolution order for the
server URL and the token, and each line says what to do.

Pure functions take their I/O as arguments (`get_json`, `post_json`, `home`,
`tmp`, `now`) so the unit tests run them offline. `node_checks` and
`code_hook_checks` are the exceptions: the first runs the `node` on Claude
Code's PATH, and the installed Codex plugin's own launcher, the Node each
client's hooks get; the second runs the code hook's own check of the current
checkout (`bin/loom-code-check.mjs`) with the Node and one copy of the hook,
which its `checkout` line names (`code_hook_checks` says which).
"""

from __future__ import annotations

import argparse
import itertools
import json
import math
import os
import plistlib
import re
import shlex
import shutil
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from server.cli._client import (
    AGENT_SOURCE,
    DEFAULT_BASE_URL,
    REASON_NOT_SHOWN,
    REDIRECT_NOT_FOLLOWED,
    TOKEN_PLACEHOLDER,
    agent_mode,
    config_source,
    found_token,
    jwt_claims,
    loom_config,
    option,
    printed_command,
    resolve_server_url,
    server_shown,
    server_stored,
    token_refusal,
)
from server.cli.install import printed_server, printed_token
from server.cli.install_hooks import (
    HOOK_PLATFORM_NOTE,
    HookInstallError,
    HookState,
    bundle_version,
    checked_clause,
    hook_state,
    install_line,
    node_version,
    supported_node,
    tilde,
    written_entries,
)
from server.code.domain.clients import HOOK_CLIENTS, HOOK_INSTALL_CLIENTS
from server.code.domain.index.remote import identity_parts
from server.code.domain.units import LARGE_REPLY_TOOLS
from server.identity.app.token_clients import CODEX_OUTPUT_TOKEN_LIMIT

PASS, WARN, FAIL = "PASS", "WARN", "FAIL"
Check = tuple[str, str, str]
GetJson = Callable[[str, str, float], tuple[int, dict[str, Any]]]
PostJson = Callable[[str, str, dict[str, Any], str, float], tuple[int, dict[str, Any]]]

STALE_FLUSH_S = 600
EXPIRING_SOON_S = 7 * 86400
_FLUSH_RE = re.compile(r"^loom-(?:flush|record-[A-Za-z]+)-(\d{13})-\d+\.json$")


# ---- the commands a line names -----------------------------------------------------
# A `loom` command a line names for the person to run goes through the printer of
# `server.cli._client`, and the address the doctor checked is shown as that printer shows
# it: no line holds a `user:password@`, a query or a fragment of it.


@dataclass(frozen=True)
class Carried:
    """What a `loom install` a fix names carries so that, run as printed, it wires the
    server and the token the doctor checked: `install.printed_server` and
    `install.printed_token` for them. Neither for a check called on its own."""

    server: tuple[str, ...] = ()
    token: tuple[str, ...] = ()

    def install(self, client: str, name: str = "loom", *, new_token: bool = False) -> str:
        """The `loom install` that wires `client`, for the entry `name`; with
        `new_token`, it ends in the token placeholder whatever a later run resolves:
        the fix replaces a token the server refused."""
        named = [] if name == "loom" else option("--name", name)
        token = option("--token", TOKEN_PLACEHOLDER) if new_token else self.token
        return install_line(["--client", client], [*self.server, *named, *token])


# What a check called on its own carries: its fixes name no option.
_NOTHING = Carried()


def _exchange_call(base_url: str) -> str:
    """The call that exchanges an agent's workload token at the server the doctor checked."""
    server = option("--server", server_shown(base_url))
    return printed_command(["loom", "call"], server, ["namespace.list_mine"])


def _init_agent(server: Sequence[str]) -> str:
    """The `loom init` that signs an agent up at the server the doctor checked."""
    return printed_command(["loom", "init", "--agent", "NAME"], server)


# ---- what the hooks would resolve ------------------------------------------------


def intended_namespace(home: Path, env: dict[str, str], claims: dict[str, Any]) -> str:
    """The namespace the hooks will write to: LOOM_NAMESPACE, the config
    file (never for an agent), the token's `saves_to` claim, its first
    non-wildcard namespace, else `coding` (resolveScope)."""
    if env.get("LOOM_NAMESPACE", "").strip():
        return env["LOOM_NAMESPACE"].strip()
    cfg = "" if agent_mode(env) else str(loom_config(home, env).get("namespace") or "").strip()
    if cfg:
        return cfg
    saves_to = claims.get("saves_to")
    if isinstance(saves_to, str) and saves_to.strip():
        return saves_to.strip()
    ns = claims.get("namespaces") or []
    if isinstance(ns, list):
        for n in ns:
            if n and n != "*":
                return str(n)
    return "coding"


# ---- the checks --------------------------------------------------------------------


def probe_body(claims: dict[str, Any]) -> dict[str, Any]:
    """The body the auth probe sends. A token whose authority is per-namespace
    (`ns_roles`, or a namespace list without the wildcard) is refused with 400
    unless the request names a namespace — the server cannot apply a scoped
    authority to an unscoped call — so the
    probe names the token's first concrete namespace when it has one."""
    body: dict[str, Any] = {"org": str(claims.get("org") or "dev")}
    ns = claims.get("namespaces") or []
    first = next((str(n) for n in ns if n and n != "*"), "") if isinstance(ns, list) else ""
    if first:
        body["namespace"] = first
    return body


def server_check(base_url: str, source: str, get_json: GetJson) -> tuple[Check, dict[str, Any]]:
    shown = server_shown(base_url)
    try:
        status, body = get_json(f"{base_url}/v1/health", "", 5.0)
    except ValueError:
        status, body = 0, {"detail": "no request can be sent to this address"}
    name = "client:server"
    if status == 0:
        detail = body.get("detail") if isinstance(body, dict) else ""
        if shown != base_url:
            detail = REASON_NOT_SHOWN
        return (
            (
                name,
                FAIL,
                f"cannot reach {shown} (from {source}): {detail}. Fix: start it (`loom up`) or "
                "point the client at it (LOOM_BASE_URL, or `url` in ~/.loom/config.json).",
            ),
            {},
        )
    if 300 <= status < 400:
        # The doctor's own requests that carry a token are skipped: the auth check and
        # each probe.
        return (
            (
                name,
                FAIL,
                f"{shown} (from {source}) answers HTTP {status}. Fix: {REDIRECT_NOT_FOLLOWED} "
                "(LOOM_BASE_URL, or `url` in ~/.loom/config.json).",
            ),
            {},
        )
    problems = body.get("problems") if isinstance(body, dict) else None
    errors = [
        p.get("code")
        for p in problems or []
        if isinstance(p, dict)
        and p.get("severity") == "error"
        and p.get("code") != "code_tier_failing"
    ]
    build = str(body.get("build_commit") or "?")[:9] if isinstance(body, dict) else "?"
    health = (
        str(body.get("status") or ("ok" if status == 200 else status))
        if isinstance(body, dict)
        else str(status)
    )
    # the server's own `status` says whether it is degraded: an error about the data it
    # holds (a repository's failing code-index tier) does not degrade it
    degraded = isinstance(body, dict) and body.get("status") == "degraded"
    if status >= 500 or degraded:
        return (
            (
                name,
                WARN,
                f"{shown} answers (build {build}) but reports {health}: "
                f"{', '.join(map(str, errors)) or status}. "
                "Fix: `loom doctor` on the server, or the dashboard's Health page.",
            ),
            body if isinstance(body, dict) else {},
        )
    return (name, PASS, f"{shown} (from {source}) — build {build}, status {health}"), body


def session_gap_checks(health: dict[str, Any]) -> list[Check]:
    """The gaps in past-session search the server's `/v1/health` body shows, one WARN line
    each, the fix the operator's: the extraction worker off (`extraction_queue_enabled`
    false; a server that does not answer the field shows none) and no search by meaning
    (`fake_embedding`), whose cause and fix the server's own `loom doctor` names."""
    # Read when the doctor runs: the module is heavier than the rest of this one needs.
    from server.knowledge.domain.session_refs import GAP_EXTRACTION_OFF, GAP_NO_EMBEDDER

    gaps = []
    if health.get("extraction_queue_enabled") is False:
        gaps.append(GAP_EXTRACTION_OFF)
    if health.get("fake_embedding") is True:
        gaps.append(GAP_NO_EMBEDDER)
    return [("client:session_search", WARN, gap) for gap in gaps]


def server_warning_checks(health: dict[str, Any]) -> list[Check]:
    """The problems of the server's `/v1/health` body that the `client:server` line does
    not name, one `client:server:<code>` WARN line each, in the body's order, with the
    server's own fix: every `warn`, and an `error` that does not degrade `status`
    (`NOT_DEPLOYMENT_FAULTS`), which the host doctor grades WARN too. An entry without a
    `code` and a `message`, both text, gives no line."""
    from server.observability.problems import NOT_DEPLOYMENT_FAULTS

    problems = health.get("problems")
    checks: list[Check] = []
    for p in problems if isinstance(problems, list) else []:
        if not isinstance(p, dict):
            continue
        code, message, fix = p.get("code"), p.get("message"), p.get("fix")
        if not (isinstance(code, str) and code and isinstance(message, str) and message):
            continue
        severity = p.get("severity")
        if severity == "warn" or (severity == "error" and code in NOT_DEPLOYMENT_FAULTS):
            detail = f"{message} Fix: {fix}" if isinstance(fix, str) and fix else message
            checks.append((f"client:server:{code}", WARN, detail))
    return checks


_ON_WORDS = frozenset({"on", "true", "1", "yes"})
_OFF_WORDS = frozenset({"off", "false", "0", "no"})


def capture_review_switch(home: Path, env: Mapping[str, str]) -> bool | None:
    """Capture review's switch as the plugin's hooks read it, None when nothing sets it:
    LOOM_CAPTURE_REVIEW, then `capture_review` in ~/.loom/config.json. The plugin option
    reaches the plugin's hooks alone."""
    word = env.get("LOOM_CAPTURE_REVIEW", "").strip().lower()
    if word in _ON_WORDS:
        return True
    if word in _OFF_WORDS:
        return False
    value = loom_config(home, dict(env)).get("capture_review")
    return value if isinstance(value, bool) else None


def capture_review_checks(
    switch: bool | None,
    own: bool | None,
    counts: dict[str, Any] | None,
    namespace: str,
    *,
    shaped: bool = False,
) -> list[Check]:
    """The capture review gap a client with the switch on meets, one WARN line, else none:
    the namespace is not the token's own (`own` false from `namespace.get`; `shaped`, its
    `own_with_personal_token`, names the token as the cause), or the server's count lacks
    `expiring_3d`, so the server does not serve capture review yet."""
    name = "client:capture_review"
    gap = "unavailable: capture review — "
    if not switch:
        return []
    if own is False and shaped:
        cause = f'this token does not act as {namespace}\'s owner; use a "My coding agent" token'
        return [(name, WARN, gap + cause)]
    if own is False:
        used = "memories from your sessions there are saved and used as before"
        return [(name, WARN, f"{gap}{namespace} is shared; {used}")]
    if counts is not None and "expiring_3d" not in counts:
        return [(name, WARN, gap + "the server does not support it yet; upgrade the server")]
    return []


def capture_review_probe(
    base_url: str,
    token: str,
    org: str,
    namespace: str,
    post_json: PostJson,
    switch: bool | None,
) -> list[Check]:
    """Ask the server what `capture_review_checks` needs, only with the switch on: one
    `namespace.get` and, unless that answer says the namespace is not own, one
    `memory.proposals` count of the caller's waiting memories."""
    if not switch:
        return []
    where = {"org": org, "namespace": namespace}
    status, ns = post_json(base_url, "namespace.get", where, token, 10.0)
    found = status == 200 and isinstance(ns, dict) and ns.get("found") is True
    own = ns.get("own") if found and isinstance(ns.get("own"), bool) else None
    shaped = found and ns.get("own_with_personal_token") is True
    if own is False:
        return capture_review_checks(switch, own, None, namespace, shaped=shaped)
    count_body = {**where, "count_only": True, "mine": True}
    status, counts = post_json(base_url, "memory.proposals", count_body, token, 10.0)
    answered = counts if status == 200 and isinstance(counts, dict) else None
    return capture_review_checks(switch, own, answered, namespace, shaped=shaped)


def _agent_token_fix(base_url: str) -> str:
    # An agent's token came from --token or LOOM_API_KEY, and `loom init` refuses in agent mode.
    return (
        "drop --token and LOOM_API_KEY; the hooks and "
        f"`{_exchange_call(base_url)}` exchange the workload token"
    )


def token_check(
    token: str,
    source: str,
    claims: dict[str, Any],
    now: float,
    base_url: str,
    *,
    agent: bool,
    server: Sequence[str] = (),
    refused: str = "",
) -> Check:
    """The line of the token the doctor resolved. `server` is how a `loom init` a line
    names carries the server the doctor checked (`install.printed_server`). `refused` is
    the line of `token_refusal` for a token a header cannot carry, which the checks
    present to no request."""
    name = "client:token"
    if refused:
        return (
            name,
            FAIL,
            f"{refused}. Fix: {_agent_token_fix(base_url) if agent else 're-copy it'}.",
        )
    if not token and source == AGENT_SOURCE:
        return (
            name,
            WARN,
            "agent mode (LOOM_CLIENT_ID with a workload token): these checks act for no one. "
            "The hooks exchange the workload token themselves; "
            f"`{_exchange_call(base_url)}` runs that exchange against "
            "this server and lists what the agent reaches, or says why it was refused.",
        )
    if not token:
        return (
            name,
            WARN,
            "no token: LOOM_API_KEY unset, no ~/.loom/config.json `token`, no ~/.loom/token. "
            "Fine for a single-user stack; otherwise `loom mint-token --save`, "
            f"`{_init_agent(server)}`, or mint one in the dashboard (Settings → Tokens).",
        )
    if not claims:
        return (
            name,
            FAIL,
            f"the token from {source} is not a JWT (three dot-separated parts). "
            f"Fix: {_agent_token_fix(base_url) if agent else 're-copy it'}.",
        )
    exp = claims.get("exp")
    if isinstance(exp, (int, float)):
        if exp <= now:
            return (
                name,
                FAIL,
                f"the token from {source} expired {int((now - exp) // 3600)} h ago. "
                f"Fix: {_agent_token_fix(base_url) if agent else 'mint a new one'}.",
            )
        if exp - now < EXPIRING_SOON_S:
            return (
                name,
                WARN,
                f"the token from {source} expires in {int((exp - now) // 3600)} h. "
                f"Fix: {_agent_token_fix(base_url) if agent else 'mint a new one soon'}.",
            )
    who = f"{claims.get('sub', '?')} @ {claims.get('org', '?')}"
    kind = "service account" if claims.get("sa") else "user"
    return (
        name,
        PASS,
        f"{kind} {who} from {source}; namespaces {claims.get('namespaces') or ['*']}",
    )


def token_shadow_check(token: str, source: str, home: Path, env: dict[str, str]) -> list[Check]:
    """A second token that differs from the one the doctor
    resolved. `LOOM_API_KEY` in the environment wins over `~/.loom/config.json`
    for the hooks and for the plugin's MCP headers helper alike, so a stale
    export (a shell profile, or `env` in Claude Code's settings.json, which Claude
    Code applies to its hooks and MCP servers) keeps a dead token in play
    after the config file was refreshed — and the doctor, run from a shell
    without that export, would report the fresh one and pass."""
    if agent_mode(env):
        return []  # an agent uses none of the tokens saved here
    others: list[tuple[str, str]] = []
    cfg = str(loom_config(home, env).get("token") or "").strip()
    if cfg and source != config_source(env):
        others.append((f"{config_source(env)} `token`", cfg))
    env_tok = env.get("LOOM_API_KEY", "").strip()
    if env_tok and source != "LOOM_API_KEY":
        others.append(("LOOM_API_KEY", env_tok))
    settings, settings_label = _claude_config_file(home, env, "settings.json")
    claude_tok = str(_settings_object(settings, "env").get("LOOM_API_KEY") or "").strip()
    if claude_tok:
        others.append((f"{settings_label} env.LOOM_API_KEY", claude_tok))
    differing = [where for where, t in others if t != token]
    if not differing:
        return []
    differ = f"{', '.join(differing)} hold(s) a different token from the one {source} gave this run"
    if token_refusal(token, source):
        # No request carries this run's token, and it is not one to copy anywhere.
        return [
            (
                "client:token-shadow",
                WARN,
                f"{differ}, which the `client:token` line refuses: that line has the fix.",
            )
        ]
    return [
        (
            "client:token-shadow",
            WARN,
            f"{differ}. LOOM_API_KEY beats ~/.loom/config.json for the hooks and the plugin's "
            "MCP headers, and Claude Code applies settings.json `env` to both — so a "
            "process started with the stale one is rejected while this run passes. Fix: "
            "remove the stale copy (`grep -l LOOM_API_KEY ~/.zshenv ~/.zshrc ~/.bashrc "
            f"{shlex.quote(settings_label) if env.get('CLAUDE_CONFIG_DIR') else settings_label}`), "
            "or paste the current token there too.",
        )
    ]


def auth_check(
    base_url: str,
    token: str,
    claims: dict[str, Any],
    post_json: PostJson,
    *,
    agent: bool,
    server: Sequence[str] = (),
) -> tuple[Check, list[dict[str, Any]]]:
    """Whether the server accepts the token. `server` is how a `loom init` a fix names
    carries the server the doctor checked (`install.printed_server`)."""
    name = "client:auth"
    if not token:
        return (name, WARN, "skipped: no token to present"), []
    org = str(claims.get("org") or "dev")
    status, body = post_json(base_url, "namespace.list_mine", probe_body(claims), token, 10.0)
    if status == 0:
        return (name, WARN, "skipped: the server was not reachable"), []
    if status == 401:
        msg = _detail(body)
        if agent:
            fix = _agent_token_fix(base_url)
            why = (
                "the hooks send LOOM_API_KEY, when set, before the workload token, "
                "so a rejected one makes captures vanish"
            )
        else:
            fix = (
                "mint a new token (`loom mint-token --save`, Settings → Tokens in the "
                f"dashboard, or `{_init_agent(server)}`)"
            )
            why = "the hooks fail open, so this is why captures vanish"
        return (
            (
                name,
                FAIL,
                f"the server rejected the token: {msg}. Fix: {fix} — {why}.",
            ),
            [],
        )
    if status != 200:
        return (name, WARN, f"namespace.list_mine answered HTTP {status}: {_detail(body)}"), []
    rows = body.get("rows") if isinstance(body, dict) else None
    rows = [r for r in rows or [] if isinstance(r, dict)]
    roles = sorted({str(r.get("role")) for r in rows})
    return (
        name,
        PASS,
        f"token accepted; {len(rows)} namespace(s) in {org}, roles {roles or ['-']}",
    ), rows


def reads_check(
    base_url: str,
    token: str,
    claims: dict[str, Any],
    rows: list[dict[str, Any]],
    post_json: PostJson,
    auth_ok: bool,
) -> Check:
    """What the token reads, in the words the dashboard's token form uses: every namespace
    the token's creator belongs to, the repositories among them grouped by repository, and the
    restricted repositories it does not name, which the restricted-namespace gate refuses.
    `code.repos` is asked only when the membership list holds a repository row."""
    name = "client:reads"
    if not token or not auth_ok:
        return (name, WARN, "skipped: check auth first")
    memory = sorted(str(r.get("namespace")) for r in rows if r.get("kind") not in {"code"})
    code_rows = [r for r in rows if r.get("kind") == "code"]
    parts = [f"{len(memory)} namespace(s): {', '.join(memory) or '-'}"]
    if code_rows:
        org = str(claims.get("org") or "dev")
        status, body = post_json(
            base_url, "code.repos", {"org": org, "consumer": "loom-doctor"}, token, 10.0
        )
        repos = body.get("repos") if status == 200 and isinstance(body, dict) else None
        facts = {str(r.get("namespace")): r for r in repos or [] if isinstance(r, dict)}
        # A restricted repository the token NAMES in its own
        # claim carries a direct grant of its own and is
        # readable; only an unnamed restricted repository is excluded.
        named = {str(n) for n in (claims.get("namespaces") or [])}
        readable: dict[str, int] = {}
        named_restricted: dict[str, int] = {}
        excluded: dict[str, int] = {}
        for r in code_rows:
            ns = str(r.get("namespace"))
            f = facts.get(ns) or {}
            repo = str(f.get("repo") or ns)
            if f.get("classification") == "restricted":
                bucket = named_restricted if ns in named else excluded
            else:
                bucket = readable
            bucket[repo] = bucket.get(repo, 0) + 1

        def _fmt(d: dict[str, int]) -> str:
            return ", ".join(f"{k} ({v} branches)" if v > 1 else k for k, v in sorted(d.items()))

        if readable:
            parts.append(f"repositories: {_fmt(readable)}")
        if named_restricted:
            parts.append(f"restricted, added to this token: {_fmt(named_restricted)}")
        if excluded:
            parts.append(
                f"not included: {_fmt(excluded)} — restricted; a client token's own "
                "subject holds no direct grant there. Fix: add the "
                "repository when minting in the dashboard (Settings → Tokens), or "
                "`loom mint-token --subject <you> --namespaces <ns>` for your own subject."
            )
    return (name, PASS, "reads " + " · ".join(parts))


def namespace_check(namespace: str, rows: list[dict[str, Any]], token: str, auth_ok: bool) -> Check:
    name = "client:namespace"
    if not token or not auth_ok:
        return (name, WARN, f"skipped: hooks would write to {namespace!r}; check auth first")
    mine = {str(r.get("namespace")): str(r.get("role")) for r in rows}
    role = mine.get(namespace)
    if role in {"writer", "admin", "jwt", "org_admin", "platform_admin"}:
        return (name, PASS, f"hooks write to {namespace!r} as {role}")
    if role == "viewer":
        return (
            name,
            FAIL,
            f"hooks write to {namespace!r} but the token is a viewer there; "
            "observe.record needs writer. "
            "Fix: mint a writer token, or set LOOM_NAMESPACE to one you can write.",
        )
    return (
        name,
        FAIL,
        f"hooks write to {namespace!r} but the token has no grant there "
        f"(it has {sorted(mine) or 'none'}). Fix: set LOOM_NAMESPACE / `namespace` in "
        "~/.loom/config.json to one of those, or join it in the dashboard.",
    )


def recording_check(
    base_url: str,
    token: str,
    claims: dict[str, Any],
    namespace: str,
    post_json: PostJson,
    auth_ok: bool,
) -> Check:
    """Whether the namespace the hooks write to keeps the conversation turns
    they send. The owner's Record conversations switch on the dashboard's
    Conversations page (`conversation_logging_enabled`) decides; with it off
    the hooks soon stop sending turns, and every append is accepted and
    dropped."""
    name = "client:recording"
    if not token or not auth_ok:
        return (name, WARN, "skipped: check auth first")
    org = str(claims.get("org") or "dev")
    status, body = post_json(
        base_url, "namespace.get", {"org": org, "namespace": namespace}, token, 10.0
    )
    if status != 200 or not isinstance(body, dict) or not body.get("found"):
        return (
            name,
            WARN,
            f"could not read the Record conversations switch for {namespace!r} (HTTP {status})",
        )
    if body.get("conversation_logging_enabled") is False:
        return (
            name,
            WARN,
            f"conversation recording is off for {namespace!r} (the owner's Record conversations "
            "switch on the dashboard's Conversations page): the hooks send no full transcripts; "
            "turns kept for memories are still searched. Turn it on there if you want full "
            "transcripts.",
        )
    return (name, PASS, f"conversation recording is on for {namespace!r}")


def claude_code_checks(
    home: Path,
    base_url: str,
    *,
    post_json: PostJson | None = None,
    now: float | None = None,
    project: Path | None = None,
    env: Mapping[str, str] | None = None,
    carried: Carried = _NOTHING,
) -> list[Check]:
    if not claude_dir(home, env).is_dir():
        return []
    shown, endpoint = server_shown(base_url), plugin_endpoint(server_stored(base_url))
    out: list[Check] = []
    servers: dict[str, Any] = {}
    claude_json, claude_json_label = _claude_config_file(home, env, ".claude.json")
    try:
        servers = json.loads(claude_json.read_text()).get("mcpServers") or {}
    except (OSError, ValueError, AttributeError):
        servers = {}
    hit = [
        n
        for n, s in servers.items()
        if isinstance(s, dict) and _same_server(str(s.get("url") or ""), base_url)
    ]
    plugin = claude_plugin_installed(home, project, env)
    recorded = _claude_plugin_ids(home, env)
    if hit:
        out.append(
            (
                "client:claude-code:mcp",
                PASS,
                f"user-scope MCP server {hit[0]!r} points at {shown}",
            )
        )
        # The token Claude Code itself sends: a static
        # `Authorization: Bearer …` in the entry. A rejected one is the
        # "failed to connect" the hooks' token never explains.
        entry = servers[hit[0]]
        out.append(
            registration_token_check(
                "client:claude-code:mcp-token",
                _bearer_from_headers(entry.get("headers")),
                f"{claude_json_label} mcpServers.{hit[0]}",
                base_url,
                post_json,
                now,
                absent_note=(
                    "no static bearer in the entry (OAuth or a headersHelper supplies it)"
                    if entry.get("headersHelper") or not entry.get("headers")
                    else "no Authorization header in the entry"
                ),
                fix=f"`claude mcp remove {shlex.quote(hit[0])} -s user` then "
                f"`{carried.install('claude-code', hit[0], new_token=True)}`, "
                "or Settings → Claude Code in the dashboard",
            )
        )
        if plugin:
            out.append(duplicate_registration_check(hit[0], servers[hit[0]]))
    elif plugin:
        # The plugin mounts the server from its own `.mcp.json`
        # (`${user_config.server_url}`, token via the headers helper, same
        # resolution order as `client:token`). A user-scope entry on top would
        # register the same server twice, so this is the wired state, not a gap.
        out.append(
            (
                "client:claude-code:mcp",
                PASS,
                "mounted by the loom plugin (its .mcp.json; the token is the one "
                f"`client:token` resolved). No user-scope entry in {claude_json_label} — "
                f"do not add one with `{_NOTHING.install('claude-code')}`, it would "
                "register the server twice.",
            )
        )
    elif "clickhouse-loom@loom" in recorded:
        # Recorded but every id disabled (`plugin` is False): its mount is off too.
        out.append(
            (
                "client:claude-code:mcp",
                WARN,
                f"no user-scope MCP server in {claude_json_label} points at {shown} "
                "and the loom plugin, which would mount it, is disabled "
                "(see `client:claude-code:plugin`).",
            )
        )
    else:
        out.append(
            (
                "client:claude-code:mcp",
                WARN,
                f"no user-scope MCP server in {claude_json_label} points at {shown} "
                "and the plugin is not installed. Fix: "
                f"{_claude_install(endpoint)},"
                f" or `{carried.install('claude-code')}`.",
            )
        )
    name = "client:claude-code:plugin"
    enabled = _claude_enabled(home, project, env)
    if "loom@loom" in recorded and enabled.get("loom@loom") is not False:
        move = _claude_move(home, project, env, "loom@loom", endpoint)
        out.append(
            (
                name,
                WARN,
                "`loom@loom` is installed: the marketplace lists the plugin as "
                "clickhouse-loom, so this install gets no updates and fails to load "
                f"once the marketplace is refreshed. {move}",
            )
        )
    elif not plugin and "clickhouse-loom@loom" in recorded:
        # Recorded, and every enabledPlugins entry for it is false.
        managed_off = _claude_managed_off(home, project, env, "clickhouse-loom@loom")
        fix = (
            f"It is turned off in the managed settings in {managed_off}, which override "
            "every other settings file. Fix: ask whoever sets them to turn it on."
            if managed_off
            else "Fix: `claude plugin enable clickhouse-loom@loom`; "
            "`claude plugin install clickhouse-loom@loom --config "
            f'"server_url={endpoint}"` points it here.'
        )
        out.append(
            (
                name,
                WARN,
                "the loom plugin is installed but disabled: no hooks, no primer, no "
                f"capture. {fix}",
            )
        )
    elif plugin:
        out.append((name, PASS, "the loom plugin (hooks + skills) is present"))
    else:
        out.append(
            (
                name,
                WARN,
                "the loom plugin is not installed: no hooks, no primer, no capture. Fix: "
                f"{_claude_install(endpoint)}.",
            )
        )
    return out


# Claude Code records the plugin as <name>@<marketplace>, in the `loom`
# marketplace. The marketplace lists the plugin as clickhouse-loom; a
# `loom@loom` install gets no updates and is told to reinstall.
_CLAUDE_PLUGIN_IDS = ("clickhouse-loom@loom", "loom@loom")


def claude_plugin_installed(
    home: Path, project: Path | None = None, env: Mapping[str, str] | None = None
) -> bool:
    """Whether Claude Code has the loom plugin loaded (hooks, skills and its
    own MCP mount from `.mcp.json`). An id whose `enabledPlugins` value is
    false does not load, so that record is not this signal."""
    enabled = _claude_enabled(home, project, env)
    recorded = _claude_plugin_ids(home, env)
    if any(enabled.get(plugin_id) is not False for plugin_id in recorded):
        return True
    # Every recorded id is disabled. The marketplace entry and the
    # "loom@loom" text of that setting do not mean the plugin loads.
    if recorded:
        return False
    claude = claude_dir(home, env)
    return (
        (claude / "plugins" / "data" / "loom").is_dir()
        or _mentions(claude / "plugins" / "known_marketplaces.json", "ClickHouse/loom", "loom")
        # A substring match: "loom@loom" is also in "clickhouse-loom@loom".
        or _mentions(claude / "settings.json", "loom@loom")
    )


def duplicate_registration_check(name: str, entry: dict[str, Any]) -> Check:
    """The plugin mounts the server AND a user-scope entry
    points at it. Every session lists both rosters; the model calls whichever
    copy it finds first, and the user-scope copy has no headers helper, so
    it carries neither the checkout's code scope nor the token the hooks
    resolve. This check reports the pair on a machine where it happened."""
    from urllib.parse import parse_qs, urlsplit

    url = str(entry.get("url") or "")
    toolset = (parse_qs(urlsplit(url).query).get("toolset") or ["core"])[0]
    return (
        "client:claude-code:mcp-duplicate",
        WARN,
        f"Loom is registered twice: the plugin's own mount and the user-scope entry "
        f"{name!r} (toolset={toolset}: a second roster on every turn). The model calls "
        f"either copy; the user-scope one carries no code scope for this checkout and its own "
        f"static bearer. Fix: `claude mcp remove {name} -s user` (the plugin keeps the tools).",
    )


# What `client:code-access` says of a checkout whose origin names no repository: no
# part of the origin.
_ORIGIN_NOT_NAMED = (
    "the origin of this checkout names no repository, so the code index was not checked for it"
)


def _checkout_slug(cwd: Path) -> str | None:
    """owner/name of the checkout's origin remote: the last two parts of the reduction
    every repository reference is read by (`identity_parts`), so no login, query or
    fragment is a part of it, and an origin whose path has one part is named by its
    host and name. "" outside a git repo and without an origin; None for an origin with
    no repository identity (a path on the machine, written with `/` or with `\\`,
    included), or whose reduction is one part (a host alone), which names no
    repository."""
    try:
        url = subprocess.run(
            ["git", "-C", str(cwd), "config", "--get", "remote.origin.url"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""
    if not url:
        return ""
    parts = identity_parts(url)
    return "/".join(parts[-2:]) if len(parts) >= 2 else None


def code_access_check(
    slug: str | None,
    base_url: str,
    credentials: list[tuple[str, str]],
    post_json: PostJson | None,
) -> list[Check]:
    """Can each credential this machine's MCP connections use
    read the checkout's code index? code.repos (named repo)
    omits an entry the caller cannot read, so "no row" for every credential
    is the state in which every loom_code_* call refuses and the model retries
    them on each connection. For a checkout whose origin names no repository (`slug`
    None) nothing is asked, and the one line holds no part of the origin."""

    if slug is None:
        return [("client:code-access", WARN, _ORIGIN_NOT_NAMED)]
    if not slug or post_json is None or not credentials:
        return []
    seen: dict[str, list[str]] = {}
    for label, token in credentials:
        if not token or token_refusal(token, label):
            continue  # nothing to send, or a bearer a header cannot carry
        claims = jwt_claims(token)
        status, body = post_json(
            base_url, "code.repos", {"org": claims.get("org") or "", "repo": slug}, token, 10.0
        )
        if status != 200:
            continue
        rows = [r for r in (body.get("repos") or []) if r.get("readable", True)]
        who = f"{label} ({claims.get('sub', '?')})"
        seen[who] = sorted({str(r.get("namespace")) for r in rows})
    if not seen:
        return []
    readers = [k for k, v in seen.items() if v]
    blind = [k for k, v in seen.items() if not v]
    if not blind:
        ns = sorted({n for v in seen.values() for n in v})
        return [
            ("client:code-access", PASS, f"{slug}: readable as {', '.join(ns)} by every credential")
        ]
    fix = (
        "claim this machine's self-signup namespace in the dashboard (the code is in "
        "~/.loom/claim-*.txt) so its token acts as you, or save a token for your own "
        "user (`loom mint-token --save`), or request access from the dashboard's "
        "Repositories page"
    )
    if readers:
        return [
            (
                "client:code-access",
                WARN,
                f"{slug}: readable by {', '.join(readers)} but NOT by {', '.join(blind)} — "
                f"code calls on that connection refuse. Fix: {fix}.",
            )
        ]
    return [
        (
            "client:code-access",
            WARN,
            f"{slug}: no credential on this machine reads an index for it "
            f"({', '.join(blind)}). If the server indexes it (restricted repositories are "
            f"hidden from callers without a grant), every loom_code_* call refuses. Fix: {fix}.",
        )
    ]


def _codex_plugin_cache(home: Path) -> Path:
    """The loom marketplace's copies of the Codex plugin (`loom@loom`), the ones the skills
    and the header helper read; another marketplace's copy is not this plugin."""
    return home / ".codex" / "plugins" / "cache" / "loom" / "loom"


def codex_checks(
    home: Path,
    base_url: str,
    *,
    env: dict[str, str] | None = None,
    post_json: PostJson | None = None,
    now: float | None = None,
    carried: Carried = _NOTHING,
) -> list[Check]:
    cfg = home / ".codex" / "config.toml"
    if not (home / ".codex").is_dir():
        return []
    shown = server_shown(base_url)
    out: list[Check] = []
    try:
        config = tomllib.loads(_read(cfg))
    except tomllib.TOMLDecodeError as e:
        # tomllib reads TOML 1.0 and Codex reads 1.1 too, so a file only this parser
        # refuses can still work: the checks are skipped, not failed.
        return [
            (
                "client:codex:config",
                WARN,
                f"~/.codex/config.toml does not parse as TOML 1.0 ({e}), so the Codex "
                "checks are skipped. Fix: if `codex mcp list` fails on it too, correct "
                "that line.",
            )
        ]
    # With the `loom` marketplace added (a deployment's own included), the
    # plugin add alone installs or turns on the plugin; a cached copy outlives
    # `codex plugin marketplace remove`, so it is no sign of one.
    marketplace = _codex_has_loom(config, "marketplaces")
    marketplace_step = "" if marketplace else "codex plugin marketplace add ClickHouse/loom && "
    plugin = codex_plugin_enabled(config) and any(
        p.is_dir() for p in _codex_plugin_cache(home).glob("*")
    )
    env = dict(os.environ if env is None else env)
    plugin_url = codex_plugin_mcp_url(home, config)
    # Codex starts each [mcp_servers.*] entry not marked `enabled = false` on its own,
    # so any of them that reaches this server serves it, with its own bearer variable.
    here = [
        (name, e)
        for name, e in _object(config, "mcp_servers").items()
        if isinstance(e, dict) and _same_server(str(e.get("url") or ""), base_url)
    ]
    started = [(n, e) for n, e in here if e.get("enabled") is not False]
    name, entry = next(iter(started), ("", None))
    # A disabled `loom` first: it is the one that replaces the plugin's entry.
    offs = [n for n, e in here if e.get("enabled") is False]
    off = "loom" if "loom" in offs else next(iter(offs), "")
    if entry is not None:
        out.append(
            (
                "client:codex:mcp",
                PASS,
                f"[mcp_servers.{name}] in ~/.codex/config.toml points at {shown}",
            )
        )
        # Codex reads the bearer from the variable the entry NAMES, in the
        # shell Codex starts from.
        var = entry.get("bearer_token_env_var")
        if isinstance(var, str) and var:
            value = env.get(var, "").strip()
            if not value:
                out.append(
                    (
                        "client:codex:mcp-token",
                        FAIL,
                        f"~/.codex/config.toml reads the bearer from ${var}, which is not set in "
                        f"this shell — a Codex started here connects without a token. Fix: "
                        f"`export {var}=…` in the shell profile "
                        f"(`{carried.install('codex', name)}` prints the line).",
                    )
                )
            else:
                out.append(
                    registration_token_check(
                        "client:codex:mcp-token",
                        value,
                        f"${var} (named by ~/.codex/config.toml)",
                        base_url,
                        post_json,
                        now,
                        absent_note="",
                        fix=f"re-export {var} with a fresh token "
                        "(`loom mint-token --save` prints one)",
                    )
                )
        out.extend(codex_limits_check(started, carried))
    elif plugin_url and _same_server(plugin_url, base_url):
        out.append(
            (
                "client:codex:mcp",
                PASS,
                "mounted by the enabled loom plugin (its .mcp.json; the bearer is "
                "resolved by its header helper from `client:token`).",
            )
        )
    elif off and (off == "loom" or not plugin):
        # Checked after the plugin: beside a plugin that serves this server, an entry
        # turned off is harmless. Beside an enabled plugin, only `loom` replaces the
        # plugin's entry, so turning on another name would list every tool twice: that
        # case takes the override fix below.
        out.append(
            (
                "client:codex:mcp",
                WARN,
                f"[mcp_servers.{off}] in ~/.codex/config.toml points at {shown} but is "
                "marked `enabled = false`, so Codex does not start it. Fix: set "
                "`enabled = true` or delete the `enabled` key.",
            )
        )
    else:
        # The plugin add helps only where the plugin it turns on reaches base_url: an
        # enabled one's URL is the one found wrong, an [mcp_servers.loom] entry
        # replaces the plugin's, and the plugin from ClickHouse/loom (the one the add
        # brings when no other `loom` marketplace is added) uses DEFAULT_BASE_URL.
        # Another marketplace's URL is unknown, so the add is offered there.
        ours = not marketplace or _codex_marketplace_is_ours(config)
        reaches = not ours or _same_server(DEFAULT_BASE_URL, base_url)
        offer = not plugin and not _codex_has_loom(config, "mcp_servers") and reaches
        add = f"`{marketplace_step}codex plugin add loom@loom`, or " if offer else ""
        out.append(
            (
                "client:codex:mcp",
                WARN,
                f"neither an enabled loom plugin MCP entry nor a [mcp_servers.*] entry "
                f"points at {shown}. Fix: {add}configure [mcp_servers.loom] for {shown}.",
            )
        )
    out.append(
        ("client:codex:plugin", PASS, "the loom plugin (hooks + skills) is present")
        if plugin
        else (
            "client:codex:plugin",
            WARN,
            "the loom plugin is not installed or enabled: no hooks, no primer, no capture. "
            f"Fix: `{marketplace_step}codex plugin add loom@loom`.",
        )
    )
    return out


def codex_limits_check(
    entries: list[tuple[str, dict[str, Any]]], carried: Carried = _NOTHING
) -> list[Check]:
    """Codex cuts an MCP tool's reply to the model's default budget unless the tool's
    table under its server sets `output_token_limit`: one WARN for each of `entries`, the
    [mcp_servers.*] entries Codex starts for this Loom, that lacks the table of a tool
    whose replies run long, as `loom install --client codex` adds them (a table already
    there is the user's). The fix names the entry, as install's `--name` writes it."""
    out: list[Check] = []
    for name, server in entries:
        missing = [t for t in LARGE_REPLY_TOOLS if t not in _object(server, "tools")]
        if missing:
            cmd = carried.install("codex", name)
            out.append(
                (
                    "client:codex:mcp-limits",
                    WARN,
                    f"[mcp_servers.{name}] in ~/.codex/config.toml sets no output_token_limit "
                    f"for {', '.join(missing)}, so Codex cuts their long replies. Fix: "
                    f"`{cmd}` again, or add a [mcp_servers.{name}.tools.<tool>] table with "
                    f"output_token_limit = {CODEX_OUTPUT_TOKEN_LIMIT} for each.",
                )
            )
    return out


def _codex_has_loom(config: dict[str, Any], table: str) -> bool:
    """Whether `table` (`marketplaces`, `mcp_servers`) has a `loom` entry."""
    return "loom" in _object(config, table)


def _codex_marketplace_is_ours(config: dict[str, Any]) -> bool:
    """Whether the added `loom` marketplace comes from ClickHouse/loom: the
    `owner/name` given, or the git URL Codex records for it."""
    source = _object(_object(config, "marketplaces"), "loom").get("source")
    if not isinstance(source, str):
        return False
    name = source.strip().lower().removesuffix("/").removesuffix(".git")
    return name.removeprefix("https://github.com/") == "clickhouse/loom"


def codex_plugin_enabled(config: dict[str, Any]) -> bool:
    return _object(_object(config, "plugins"), "loom@loom").get("enabled") is True


def codex_plugin_mcp_url(home: Path, config: dict[str, Any]) -> str:
    """Codex mounts a plugin's .mcp.json only while that plugin is enabled."""
    if not codex_plugin_enabled(config):
        return ""
    # An explicit entry replaces the bundled entry, including when it points
    # at another server. The caller checks that entry separately.
    if _codex_has_loom(config, "mcp_servers"):
        return ""
    cache = _codex_plugin_cache(home)
    versions = sorted(
        cache.glob("*/.mcp.json"),
        key=lambda p: _plugin_version(p.parent.name),
        reverse=True,
    )
    for path in versions:
        try:
            entry = json.loads(path.read_text())["mcpServers"]["loom"]
            url = entry.get("url", "")
            if isinstance(url, str):
                return url
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return ""


def registration_token_check(
    name: str,
    token: str,
    source: str,
    base_url: str,
    post_json: PostJson | None,
    now: float | None,
    *,
    absent_note: str,
    fix: str,
) -> Check:
    """One line for the token a client's MCP registration carries: absent
    (a note, never a failure — OAuth and header helpers exist), not printable
    ASCII (FAIL with the line of `token_refusal`, and no request), expired or
    not a JWT (FAIL), rejected by the server (FAIL, with the fix), accepted
    (PASS naming the subject). No `post_json` = shape checks only."""

    if not token:
        return (name, PASS, absent_note or "no static bearer")
    refused = token_refusal(token, source)
    if refused:
        return (name, FAIL, f"{refused}. Fix: {fix}.")
    claims = jwt_claims(token)
    if not claims:
        return (name, FAIL, f"the bearer in {source} is not a JWT. Fix: {fix}.")
    exp = claims.get("exp")
    t = time.time() if now is None else now
    if isinstance(exp, (int, float)) and exp <= t:
        return (
            name,
            FAIL,
            f"the bearer in {source} expired {int((t - exp) // 3600)} h ago. Fix: {fix}.",
        )
    if post_json is None:
        return (name, PASS, f"bearer in {source} for {claims.get('sub', '?')} (not probed)")
    status, body = post_json(base_url, "namespace.list_mine", probe_body(claims), token, 10.0)
    if status == 401:
        return (
            name,
            FAIL,
            f"the server rejects the bearer in {source}: {_detail(body)}. This is the "
            f"client's 'failed to connect' / 'needs authentication'. Fix: {fix}.",
        )
    if status == 0:
        return (name, WARN, "skipped: the server was not reachable")
    if status != 200:
        return (name, WARN, f"probe answered HTTP {status}: {_detail(body)}")
    return (name, PASS, f"the bearer in {source} is accepted ({claims.get('sub', '?')})")


def _user_scope_bearers(
    home: Path, base_url: str, env: Mapping[str, str] | None = None
) -> list[tuple[str, str]]:
    """The static bearers of ~/.claude.json entries pointing at this server."""
    try:
        claude_json, _ = _claude_config_file(home, env, ".claude.json")
        servers = json.loads(claude_json.read_text()).get("mcpServers") or {}
    except (OSError, ValueError, AttributeError):
        return []
    return [
        (f"user-scope {n!r}", _bearer_from_headers(s.get("headers")))
        for n, s in servers.items()
        if isinstance(s, dict) and _same_server(str(s.get("url") or ""), base_url)
    ]


def _bearer_from_headers(headers: Any) -> str:
    if not isinstance(headers, dict):
        return ""
    for k, v in headers.items():
        if str(k).lower() == "authorization" and isinstance(v, str):
            m = re.match(r"^\s*Bearer\s+(\S+)\s*$", v, re.I)
            return m.group(1) if m else ""
    return ""


# The hook bounds derive from a measured round trip; these env values
# override them.
_HOOK_BOUND_DEFAULT_MS = 3000
# not a setting: mirrors MAX_BOUND_MS in the plugin's lib/hook-bounds.mjs
_HOOK_BOUND_MAX_MS = 8000
_HOOK_TIMERS = ("LOOM_HOOK_TIMEOUT_MS", "LOOM_HOOK_EXIT_MS")
_HOOK_OVERRIDES = (*_HOOK_TIMERS, "LOOM_SHUNT_READ_CAP")


_JS_RADIX_NUMBER = re.compile(r"0[xX][0-9a-fA-F]+|0[oO][0-7]+|0[bB][01]+")
_JS_DECIMAL_NUMBER = re.compile(
    r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|[+-]?Infinity"
)
# JavaScript's whitespace differs from Python's both ways: it has U+FEFF, and lacks the
# U+001C..U+001F and U+0085 that `str.strip` removes.
_JS_SPACE = " \t\n\v\f\r\u00a0\u1680\u2028\u2029\u202f\u205f\u3000\ufeff" + "".join(
    map(chr, range(0x2000, 0x200B))
)


def _js_number(raw: str) -> float:
    """The number JavaScript's `Number()` reads from `raw`, NaN when it reads none; the
    hooks parse these bounds that way."""
    text = raw.strip(_JS_SPACE)
    if not text:
        return 0.0
    if _JS_RADIX_NUMBER.fullmatch(text):
        try:
            return float(int(text, 0))
        except OverflowError:
            return math.inf
    if not _JS_DECIMAL_NUMBER.fullmatch(text):
        return math.nan
    return float(text.replace("Infinity", "inf"))


def _ms(value: float) -> str:
    return f"{value:.15g} ms"


def _shown(raw: str) -> str:
    """`raw` as the doctor prints it: trimmed, and quoted when it would print blank or
    carry a character that hides or rewrites text."""
    trimmed = raw.strip(_JS_SPACE)
    return trimmed if trimmed.isprintable() and trimmed else repr(raw)


def _hook_winners(
    found: list[tuple[str, str, str]],
    labels: list[str],
    skip: tuple[str, str] | None = None,
) -> dict[str, tuple[str, str]]:
    """The (raw, source) each hook override name holds in effect, the hooks seeing one
    value per variable. Claude Code writes each settings `env` entry into the process
    environment, replacing the value inherited from the shell, so the environment ranks
    last (`labels[0]`) and, among settings files, a later one wins. `skip` leaves one
    (name, source) entry out, to see what removing it exposes."""
    rank = {label: i for i, label in enumerate(reversed(labels))}
    best: dict[str, tuple[str, str]] = {}
    for name, raw, source in found:
        if (name, source) != skip and (name not in best or rank[source] < rank[best[name][1]]):
            best[name] = (raw, source)
    return best


def _positive_ms(entry: tuple[str, str] | None) -> float | None:
    """The bound the hooks read from `entry`, None when it is unset or ignored."""
    value = _js_number(entry[0]) if entry else math.nan
    return value if math.isfinite(value) and value > 0 else None


def _hook_bounds(winners: dict[str, tuple[str, str]]) -> tuple[float | None, float | None]:
    """(request bound, exit grace) the hooks use, None for the measured bound, which
    the doctor cannot know. The grace is the request bound unless LOOM_HOOK_EXIT_MS is
    a positive number; an ignored value never falls back to a lower source."""
    timeout = _positive_ms(winners.get("LOOM_HOOK_TIMEOUT_MS"))
    exit_ms = _positive_ms(winners.get("LOOM_HOOK_EXIT_MS"))
    return timeout, timeout if exit_ms is None else exit_ms


def _removal(lower: str | None, default: str) -> str:
    """`. Removing it applies <lower>.` when a lower entry exists, else `default`."""
    return default if lower is None else f". Removing it applies {lower}."


def _exit_grace_message(
    setting: str,
    grace: float,
    timeout: float | None,
    lower: str | None,
    lower_read: bool,
    redundant: bool,
) -> str:
    """What a valid LOOM_HOOK_EXIT_MS does, judged against the grace the hooks use
    without it: the request bound `timeout` when it is known, else the measured one.
    The grace bounds how long a hook stays up after its last send; it leaves the
    request bound alone. A lower entry the hooks ignore (not `lower_read`) leaves the
    grace at the request bound, so the entry does not repeat it."""
    bound = "the measured 3–8 s bound" if timeout is None else f"the {_ms(timeout)} bound"
    if redundant and lower_read:
        return f"{setting} repeats {lower}; it is redundant — remove it."
    if timeout is not None and grace == timeout:
        if redundant:
            return (
                f"{setting} equals the {_ms(timeout)} grace LOOM_HOOK_TIMEOUT_MS gives without "
                "it; it is redundant — remove it."
            )
        return f"{setting} equals the {_ms(timeout)} request bound{_removal(lower, '.')}"
    if grace < (_HOOK_BOUND_DEFAULT_MS if timeout is None else timeout):
        return (
            f"{setting}: a hook exits {_ms(grace)} after its last send, before a request "
            f"it sent can run out {bound}, so captures over a slow link are dropped"
            f"{_removal(lower, ' — remove it.')}"
        )
    if timeout is None and grace <= _HOOK_BOUND_MAX_MS:
        if lower is not None:
            return f"{setting} sets the grace to {_ms(grace)}. Removing it applies {lower}."
        return (
            f"{setting} replaces the grace the measured round trip sets (3–8 s) — "
            "remove it and let the round trip set it."
        )
    return (
        f"{setting}: a hook process can stay up to {_ms(grace)} after its last send "
        f"while its requests still abort at {bound}{_removal(lower, ' — remove it.')}"
    )


def _timeout_message(setting: str, value: float, lower: str | None, redundant: bool) -> str:
    """What a valid LOOM_HOOK_TIMEOUT_MS does, against the measured 3–8 s bound."""
    if redundant:
        return f"{setting} repeats {lower}; it is redundant — remove it."
    if value == _HOOK_BOUND_DEFAULT_MS:
        # Not redundant without a lower entry: the measured bound it replaces can be up to 8 s.
        return (
            f"{setting} fixes the request bound at 3000 ms"
            f"{_removal(lower, '. Remove it to use the measured 3–8 s bound.')}"
        )
    if value > _HOOK_BOUND_DEFAULT_MS:
        held = (
            f"{setting}: every blocking hook (session primer, code shunt, file "
            f"context, blast radius) may hold a tool call for {value / 1000:g} s"
        )
        if lower is not None:
            return f"{held}. Removing it applies {lower}."
        return (
            f"{held}. The bound derives from the round trip measured at session start "
            "(5× rtt, 3–8 s) — remove the override."
        )
    return (
        f"{setting} is below the built-in floor; captures over a slow link "
        "will be dropped"
        f"{_removal(lower, ' — remove it and let the measured round trip set the bound.')}"
    )


def _timer_message(
    entry: tuple[str, str, str],
    found: list[tuple[str, str, str]],
    labels: list[str],
    winners: dict[str, tuple[str, str]],
    in_session: bool,
) -> str:
    """The line for a LOOM_HOOK_TIMEOUT_MS or LOOM_HOOK_EXIT_MS `entry` (name, raw,
    source), judged by what the hooks read: a shadowed entry is not read at all, and
    removing the winner exposes the next lower entry for its name, so its effect is the
    change in both timers with and without it. In a session the shell's own value is
    hidden behind a settings entry, so removing a name's lowest settings entry may expose
    it: that entry is never named redundant."""
    name, raw, source = entry
    setting = f"{name}={_shown(raw)} in {source}"
    win_raw, win_source = winners[name]
    if win_source != source:
        return (
            f"{setting} is overridden by {name}={_shown(win_raw)} in {win_source}; "
            "the hooks do not read it — remove it."
        )
    rest = _hook_winners(found, labels, skip=(name, source))
    lower = None
    if name in rest:
        low_raw, low_source = rest[name]
        lower = f"{name}={_shown(low_raw)} in {low_source}"
        if _positive_ms(rest[name]) is None:
            lower += ", which the hooks ignore"
    before, after = _hook_bounds(winners), _hook_bounds(rest)
    # A shell value hidden behind it may reappear when a settings entry is the last one.
    hides_shell = in_session and name not in rest and source != "the environment"
    redundant = before == after and not hides_shell
    value = _js_number(raw)
    if not (math.isfinite(value) and value > 0):
        return (
            f"{setting} is not a finite positive number; the hooks ignore it"
            f"{_removal(lower, ' — remove it.')}"
        )
    if name == "LOOM_HOOK_EXIT_MS":
        lower_read = name in rest and _positive_ms(rest[name]) is not None
        return _exit_grace_message(setting, value, before[0], lower, lower_read, redundant)
    return _timeout_message(setting, value, lower, redundant)


def hook_override_check(home: Path, env: dict[str, str], project: Path | None) -> list[Check]:
    """One WARN per hook override found in the environment or in a settings
    file's `env` (which Claude Code applies to its hooks), saying what each
    one does."""
    sources: list[tuple[Mapping[str, Any], str]] = [(env, "the environment")]
    docs = _claude_settings_docs(home, project, env)
    for label, doc, _ in docs:
        sources.append((_object(doc, "env"), f"{label} env"))
    managed = {f"{label} env" for label, _, is_managed in docs if is_managed}
    found: list[tuple[str, str, str]] = []
    for name in _HOOK_OVERRIDES:
        for where, source in sources:
            value = (where or {}).get(name)
            raw = str(value or "")
            # An empty string in a settings file overrides the shell's value and the hooks
            # ignore it; an empty variable in the environment is the same as an unset one.
            if raw or (
                isinstance(value, str) and source != "the environment" and name in _HOOK_TIMERS
            ):
                found.append((name, raw, source))
    in_session = bool(env.get("CLAUDECODE") or env.get("CLAUDE_CODE_SESSION_ID"))
    if in_session:
        # In a session the environment holds Claude Code's copy of each settings value, not
        # the shell's own value, which the settings entry replaces; the copy is no file.
        in_settings = {name for name, _, source in found if source != "the environment"}
        found = [e for e in found if e[2] != "the environment" or e[0] not in in_settings]
    labels = [source for _, source in sources]
    winners = _hook_winners(found, labels)
    out: list[Check] = []
    for name, raw, source in found:
        if name == "LOOM_SHUNT_READ_CAP":
            why = (
                f"{name}={_shown(raw)} in {source}: the ranged-read cap is a bench arm "
                "(it measured no effect), not a product default — remove it unless you are "
                "measuring it."
            )
        else:
            why = _timer_message((name, raw, source), found, labels, winners, in_session)
        if source in managed:
            why += " It is in the managed settings: ask whoever sets them."
        out.append(("client:hook-override", WARN, why))
    return out


def _settings_document(path: Path) -> dict[str, Any]:
    """A Claude Code settings file, JSON or an MDM plist; {} when it is missing
    or not an object."""
    try:
        if path.suffix == ".plist":
            doc = plistlib.loads(path.read_bytes())
        else:
            doc = json.loads(_read(path) or "{}")
    except Exception:  # noqa: BLE001 — a malformed managed profile must not stop the doctor
        return {}
    return doc if isinstance(doc, dict) else {}


def _settings_object(path: Path, key: str) -> dict[str, Any]:
    """One object of a Claude Code settings file; {} when the file or the key
    is missing or not an object."""
    return _object(_settings_document(path), key)


def _object(doc: Mapping[str, Any], key: str) -> dict[str, Any]:
    value = doc.get(key)
    return value if isinstance(value, dict) else {}


# Where Claude Code reads the managed settings files.
_CLAUDE_MANAGED_DIRS = {
    "darwin": Path("/Library/Application Support/ClaudeCode"),
    "linux": Path("/etc/claude-code"),
    "win32": Path("C:/Program Files/ClaudeCode"),
}
# Where macOS keeps configuration profiles: the machine's, and one per user.
_CLAUDE_MDM_DIRS = {"darwin": Path("/Library/Managed Preferences")}
_CLAUDE_MDM_PROFILE = "com.anthropic.claudecode.plist"
_CLAUDE_CONTROL_KEYS = {"managedSourcesBehavior", "wslInheritsWindowsSettings"}

AdminSource = list[tuple[str, dict[str, Any]]]


def claude_dir(home: Path, env: Mapping[str, str] | None = None) -> Path:
    """Claude Code's config directory: CLAUDE_CONFIG_DIR, else ~/.claude."""
    configured = (env or {}).get("CLAUDE_CONFIG_DIR")
    return Path(configured) if configured else home / ".claude"


def _claude_config_file(home: Path, env: Mapping[str, str] | None, name: str) -> tuple[Path, str]:
    """A file of Claude Code's config directory, or `.claude.json`, which sits
    beside ~/.claude and inside CLAUDE_CONFIG_DIR; with its label."""
    configured = (env or {}).get("CLAUDE_CONFIG_DIR")
    if configured:
        path = Path(configured) / name
        return path, str(path)
    if name == ".claude.json":
        return home / name, "~/.claude.json"
    return home / ".claude" / name, f"~/.claude/{name}"


def _claude_project_folder(path: Path) -> str:
    """The folder Claude Code keeps a session's transcript in for `path`. Its
    JavaScript reads the path as UTF-8 with one U+FFFD per stray byte or
    cut-off sequence, as `decode("utf-8", "replace")` does, then writes `-` for
    each UTF-16 unit other than a letter or digit."""
    name = os.fsencode(path).decode("utf-8", "replace")
    return re.sub(r"[^A-Za-z0-9]", lambda m: "--" if ord(m[0]) > 0xFFFF else "-", name)


def _claude_start_dir(home: Path, env: Mapping[str, str]) -> Path:
    """The directory Claude Code started in, whose project settings it applies:
    the one this session's transcript folder (CLAUDE_CODE_SESSION_ID) is named
    for by `_claude_project_folder`. Its Bash tool keeps a `cd` between calls,
    so that is PWD or one above it, or else a working directory the transcript
    records. Otherwise PWD."""
    here = Path(env.get("PWD") or os.getcwd()).resolve()
    session = env.get("CLAUDE_CODE_SESSION_ID", "")
    if re.fullmatch(r"[\w-]+", session):
        transcript = next((claude_dir(home, env) / "projects").glob(f"*/{session}.jsonl"), None)
        if transcript is not None:
            candidates = itertools.chain((here, *here.parents), _transcript_cwds(transcript))
            folder = transcript.parent.name
            return next((d for d in candidates if _claude_project_folder(d) == folder), here)
    return here


def _transcript_cwds(transcript: Path) -> Iterator[Path]:
    """The working directories a transcript's first megabyte records."""
    try:
        with transcript.open("rb") as f:
            head = f.read(1 << 20)
    except OSError:
        return
    for line in head.splitlines():
        try:
            cwd = json.loads(line).get("cwd")
        except (ValueError, AttributeError):
            continue
        if isinstance(cwd, str) and cwd:
            yield Path(cwd)


def _claude_settings_docs(
    home: Path, project: Path | None, env: Mapping[str, str] | None = None
) -> list[tuple[str, dict[str, Any], bool]]:
    """The settings Claude Code applies in `project`, each with its label and
    whether it is managed, a later one winning for a key: the user's
    settings.json, then the project's `.claude/settings.json` and
    `.claude/settings.local.json`, then the managed settings
    (`_claude_managed_docs`). The project is the directory Claude Code starts
    in, not its git root."""
    user, user_label = _claude_config_file(home, env, "settings.json")
    docs = [(user_label, _settings_document(user), False)]
    if project is not None:
        for name in ("settings.json", "settings.local.json"):
            path = project / ".claude" / name
            # Run from the home directory, the project's settings.json is the
            # user's own; its settings.local.json still applies.
            if path.resolve() != user.resolve():
                docs.append((str(path), _settings_document(path), False))
    managed = _claude_managed_docs(claude_dir(home, env))
    return docs + [(label, doc, True) for label, doc in managed]


def _claude_admin_sources(claude: Path) -> list[AdminSource]:
    """Claude Code's admin sources, highest first, each its documents in the
    order they apply: the server-managed settings it caches in
    remote-settings.json; the machine's then the user's configuration profile
    (macOS), or the HKLM policy (Windows); then managed-settings.json and the
    managed-settings.d/*.json after it, hidden files skipped. The order of the
    two profiles is not documented; the user's wins here, as in macOS
    managed preferences."""
    remote = claude / "remote-settings.json"
    profiles: list[Path] = []
    mdm = _CLAUDE_MDM_DIRS.get(sys.platform)
    if mdm is not None:
        import pwd  # only where configuration profiles exist: macOS

        user = pwd.getpwuid(os.getuid()).pw_name
        profiles = [mdm / _CLAUDE_MDM_PROFILE, mdm / user / _CLAUDE_MDM_PROFILE]
    hklm = _windows_policy("HKLM")
    files: list[Path] = []
    managed = _CLAUDE_MANAGED_DIRS.get(sys.platform)
    if managed is not None:
        found = (managed / "managed-settings.d").glob("*.json")
        drop_ins = sorted(p for p in found if not p.name.startswith("."))
        files = [managed / "managed-settings.json", *drop_ins]
    return [
        [(str(remote), _settings_document(remote))],
        [(str(p), _settings_document(p)) for p in profiles] + ([hklm] if hklm else []),
        [(str(p), _settings_document(p)) for p in files],
    ]


def _claude_managed_docs(claude: Path) -> AdminSource:
    """The managed settings Claude Code applies, lowest first, which override
    every other file and only an administrator can change. The
    highest admin source that sets any key decides how they combine: by
    default only the highest one that sets a policy key applies; with
    `managedSourcesBehavior: "merge"` every admin source does, a higher one
    winning per key. The HKCU policy applies only when no admin source sets
    a policy key."""
    sources = [docs for docs in _claude_admin_sources(claude) if any(d for _, d in docs)]
    with_policy = [docs for docs in sources if any(set(d) - _CLAUDE_CONTROL_KEYS for _, d in docs)]
    if not with_policy:
        hkcu = _windows_policy("HKCU")
        return [hkcu] if hkcu else []
    behavior = [b for _, d in sources[0] if (b := d.get("managedSourcesBehavior")) is not None]
    if behavior and behavior[-1] == "merge":
        return [doc for docs in reversed(with_policy) for doc in docs]
    return with_policy[0]


def _windows_policy(hive: str) -> tuple[str, dict[str, Any]] | None:
    """The `Settings` JSON of Claude Code's policy key in `hive` (HKLM or
    HKCU) on Windows; None elsewhere or when it is missing or not an object."""
    if sys.platform != "win32":
        return None
    import winreg

    root = winreg.HKEY_LOCAL_MACHINE if hive == "HKLM" else winreg.HKEY_CURRENT_USER
    try:
        with winreg.OpenKey(root, r"SOFTWARE\Policies\ClaudeCode") as key:
            value, _ = winreg.QueryValueEx(key, "Settings")
        doc = json.loads(value)
    except (OSError, ValueError, TypeError):
        return None
    return (rf"{hive}\SOFTWARE\Policies\ClaudeCode", doc) if isinstance(doc, dict) else None


def _claude_merged(
    home: Path, project: Path | None, key: str, env: Mapping[str, str] | None = None
) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    for _, doc, _ in _claude_settings_docs(home, project, env):
        merged.update(_object(doc, key))
    return merged


def _claude_enabled(
    home: Path, project: Path | None, env: Mapping[str, str] | None = None
) -> dict[str, Any]:
    """`enabledPlugins` as Claude Code applies it in `project`."""
    return _claude_merged(home, project, "enabledPlugins", env)


def _claude_managed_off(
    home: Path, project: Path | None, env: Mapping[str, str] | None, plugin_id: str
) -> str | None:
    """The managed settings source that turns `plugin_id` off, or None when
    a user or project file decides it or it is on. `claude plugin enable`
    writes only those files, and refuses an id the managed settings turn off."""
    off_in = None
    for label, doc, managed in _claude_settings_docs(home, project, env):
        plugins = _object(doc, "enabledPlugins")
        if plugin_id in plugins:
            off_in = label if managed and plugins[plugin_id] is False else None
    return off_in


def _claude_move(
    home: Path,
    project: Path | None,
    env: Mapping[str, str] | None,
    plugin_id: str,
    endpoint: str = "<endpoint>",
) -> str:
    """The fix that replaces `plugin_id` with clickhouse-loom@loom. When the
    managed settings turn that id off, moving first would leave no plugin, so
    whoever sets them comes first."""
    reinstall = _claude_reinstall(plugin_id, endpoint)
    off_in = _claude_managed_off(home, project, env, "clickhouse-loom@loom")
    if off_in is None:
        return f"Fix: {reinstall}."
    return (
        f"The managed settings in {off_in}, which override every other settings file, "
        "turn clickhouse-loom@loom off. Fix: ask whoever sets them to turn it on, "
        f"then {reinstall}."
    )


def _claude_settings_env(
    home: Path, project: Path | None, env: Mapping[str, str] | None = None
) -> dict[str, str]:
    """The settings `env` Claude Code applies to its hooks in `project`."""
    merged = _claude_merged(home, project, "env", env)
    return {k: v for k, v in merged.items() if isinstance(v, str)}


# The PATH an app started from the Dock or a desktop launcher gets: no shell
# profile has run. (IDEs such as VS Code load the login shell's.)
GUI_PATH = "/usr/bin:/bin:/usr/sbin:/sbin"
WINDOWS = sys.platform == "win32"
DARWIN = sys.platform == "darwin"
# Of what Codex passes its MCP header helper (codex-rs rmcp-client
# DEFAULT_ENV_VARS), the part the launcher reads: no LOOM_NODE, no version
# manager's variables. LOOM_NODE_SYSTEM_DIRS is kept, as ensure-node.sh keeps
# it, so a test can replace the fixed directories.
CODEX_HELPER_ENV = ("HOME", "PATH", "LOOM_NODE_SYSTEM_DIRS")


def _plugin_version(name: str) -> tuple[int, ...]:
    """A plugin cache directory's version (1.2.10) as a sortable tuple."""
    return tuple(int(n) for n in re.findall(r"\d+", name))


def _claude_installs(home: Path, env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """installed_plugins.json's `plugins` map; empty when it is unreadable."""
    try:
        record = claude_dir(home, env) / "plugins" / "installed_plugins.json"
        installed = json.loads(_read(record))
        plugins = installed["plugins"]
    except (ValueError, KeyError, TypeError, AttributeError):
        return {}
    return plugins if isinstance(plugins, dict) else {}


def _claude_plugin_ids(home: Path, env: Mapping[str, str] | None = None) -> set[str]:
    """The loom plugin ids Claude Code records, in any scope."""
    return set(_CLAUDE_PLUGIN_IDS) & set(_claude_installs(home, env))


def _claude_plugin_record(
    home: Path, project: Path | None = None, env: Mapping[str, str] | None = None
) -> tuple[str, Path] | None:
    """The enabled user-scope install and its id (`clickhouse-loom@loom` or
    `loom@loom`). None when it is not installed there or the settings that
    apply in `project` disable it. A project-scope install is not checked.
    `clickhouse-loom@loom` wins when both names are installed."""
    enabled = _claude_enabled(home, project, env)
    plugins = _claude_installs(home, env)
    for plugin_id in _CLAUDE_PLUGIN_IDS:
        if enabled.get(plugin_id) is False:
            continue
        installs = plugins.get(plugin_id)
        if not isinstance(installs, list):
            continue
        user = next((i for i in installs if isinstance(i, dict) and i.get("scope") == "user"), None)
        path = user.get("installPath") if user else None
        if path:
            return plugin_id, Path(path)
    return None


def plugin_endpoint(base_url: str) -> str:
    """The MCP endpoint the Claude Code plugin's `server_url` names."""
    return f"{base_url.rstrip('/')}/mcp?toolset=coding&schema_profile=plugin"


def _claude_install(endpoint: str) -> str:
    """The command that installs the plugin. A marketplace added before is not
    refreshed by the add, and may not list clickhouse-loom yet."""
    return (
        "`claude plugin marketplace add ClickHouse/loom && claude plugin marketplace "
        "update loom && claude plugin install clickhouse-loom@loom "
        f'--config "server_url={endpoint}"`'
    )


def _claude_reinstall(plugin_id: str, endpoint: str = "<endpoint>") -> str:
    """The fix text that replaces `plugin_id`: the command, then the options to
    give again. Installing `clickhouse-loom@loom` beside a `loom@loom` that
    still loads runs both, so the old id is removed first, and a marketplace
    cloned before it listed `clickhouse-loom` is refreshed. The uninstall
    deletes the plugin's options, its token included, so `server_url` is given
    again and so is each other option that was set."""
    return (
        "`claude plugin marketplace update loom && claude plugin uninstall "
        f"{plugin_id} && claude plugin install clickhouse-loom@loom "
        f'--config "server_url={endpoint}"`, with a `--config` for each other option '
        "that was set, `token=…` too if one was set"
    )


def _launcher_check(sh: str, launcher: Path, env: dict[str, str]) -> tuple[int, str]:
    """`sh <launcher> --check`: its exit code and its one line. Raises
    OSError or TimeoutExpired when the launcher itself does not run."""
    r = subprocess.run(
        [sh, str(launcher), "--check"],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    return r.returncode, (r.stdout or r.stderr).strip()


_NO_NODE = 'No hook runs, and the MCP entry gets no token ("needs authentication").'
_NO_SH = "no POSIX sh: the hooks and the MCP header helper run `sh`."


def node_checks(home: Path, env: dict[str, str], project: Path | None = None) -> list[Check]:
    """The Node each installed plugin's hooks and MCP header helper run
    under in that client's environment: for Claude Code the `node` on its
    PATH, for Codex what the plugin's own launcher finds."""
    out: list[Check] = []
    found = _claude_plugin_record(home, project, env)
    if found is not None:
        out.append(_claude_node_check(home, env, found[1], found[0], project))
    codex = _codex_plugin_copy(home)
    # On Windows, Codex runs hooks and the helper through cmd.exe, not the launcher.
    if codex is not None and not WINDOWS:
        out.append(_codex_node_check(env, codex))
    return out


def _codex_plugin_copy(home: Path) -> Path | None:
    """The copy of the enabled Codex plugin the doctor checks: like the header helper,
    the newest copy with a launcher; with none, the newest copy, so a pre-launcher plugin
    is named. None when the plugin is not enabled, ~/.codex/config.toml does not parse
    (codex_checks reports it) or no copy is cached."""
    try:
        if not codex_plugin_enabled(tomllib.loads(_read(home / ".codex" / "config.toml"))):
            return None
    except tomllib.TOMLDecodeError:
        return None
    cached = [p for p in _codex_plugin_cache(home).glob("*") if p.is_dir()]
    launched = [p for p in cached if (p / "bin" / "loom-node").is_file()]
    return max(launched or cached, key=lambda p: _plugin_version(p.name), default=None)


def _path_node(env: dict[str, str]) -> tuple[int, str]:
    """The `node` on env's PATH: (0, its ready line), (1, why it cannot run
    the hooks), or (2, why it could not be asked)."""
    node = shutil.which("node", path=env.get("PATH", ""))
    if node is None:
        return 1, "no `node` on Claude Code's PATH."
    try:
        r = subprocess.run(
            [node, "--version"], env=env, capture_output=True, text=True, timeout=10, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        return 2, f"could not run {node}: {e}"
    version = r.stdout.strip()
    major = re.match(r"v(\d+)\.", version)
    if r.returncode != 0 or major is None or int(major.group(1)) < 18:
        return 1, f"the `node` on Claude Code's PATH, {node} ({version}), is not Node.js 18+."
    # fnm's per-shell link goes away with the shell: name the directory it points at.
    if "fnm_multishells" in node:
        node = os.path.join(os.path.realpath(os.path.dirname(node)), os.path.basename(node))
    return 0, f"Loom hook runtime ready: {node} ({version})"


def _hooks_run_node(install: Path) -> bool:
    """Whether the installed plugin's hooks run `node` with no shell; a
    plugin before 1.2.21 starts them through its launcher. An unreadable
    hooks.json reads as the current wiring."""
    try:
        hooks = json.loads((install / "hooks" / "hooks.json").read_text())["hooks"]
        return any(
            h.get("command") == "node"
            for groups in hooks.values()
            for g in groups
            for h in g["hooks"]
        )
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return True


def _claude_node_check(
    home: Path, env: dict[str, str], install: Path, plugin_id: str, project: Path | None
) -> Check:
    """Claude Code runs hooks and the helper with the `node` on its own PATH,
    its settings `env` applied: this shell's, or a GUI launch's with no
    profile. The fix names `plugin_id`: an update or status command for the
    other id does not reach this install."""
    name = "client:claude-code:node"
    if not install.is_dir():
        return (
            name,
            WARN,
            f"the installed plugin at {install} is not on disk. "
            f"{_claude_move(home, project, env, plugin_id)}",
        )
    if not _hooks_run_node(install):
        return (
            name,
            WARN,
            f"the installed plugin at {install} starts its hooks through an older wiring "
            f"this check does not judge. {_claude_update(home, project, env, plugin_id)}",
        )
    settings = _claude_settings_env(home, project, env)
    code, line = _path_node({**env, **settings})
    if code == 2:
        return (name, WARN, line)
    if code != 0:
        return (name, FAIL, f"{line} {_NO_NODE} Fix: /{plugin_id.split('@')[0]}:loom-status.")
    # Only a macOS Dock launch has the bare system PATH: a Windows GUI app
    # gets the user's PATH, a Linux desktop session its profile's.
    if not DARWIN:
        return (name, PASS, line)
    # A PATH in the settings reaches both runs, so this branch nearly always
    # means none set it: the user's settings.json is the place.
    gui_code, _ = _path_node({"HOME": str(home), "PATH": GUI_PATH, **settings})
    if gui_code != 0:
        return (
            name,
            WARN,
            f"{line}, but only with this shell's environment: Claude Code started from "
            "the Dock or a desktop launcher finds no Node.js 18+ as `node`. Fix: set PATH "
            f"in the `env` block of {_claude_config_file(home, env, 'settings.json')[1]} to "
            "the whole search path with that directory first, such as "
            '"/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin".',
        )
    return (name, PASS, line)


def _claude_update(
    home: Path, project: Path | None, env: Mapping[str, str] | None, plugin_id: str
) -> str:
    """The fix that updates the installed `plugin_id`: `loom@loom` gets no updates, so it
    is replaced."""
    if plugin_id == "loom@loom":
        return _claude_move(home, project, env, plugin_id)
    return "Fix: `claude plugin update clickhouse-loom@loom`."


_CODEX_UPDATE = "Fix: `codex plugin marketplace upgrade loom`."


def _codex_node_check(env: dict[str, str], install: Path) -> Check:
    """Codex runs hooks through a login shell, and the MCP header helper
    with only a few variables kept, LOOM_NODE not among them."""
    name = "client:codex:node"
    launcher = install / "bin" / "loom-node"
    if not launcher.is_file():
        return (
            name,
            WARN,
            f"the installed plugin at {install} predates the Node launcher: its hooks need "
            f"`node` on Codex's PATH. {_CODEX_UPDATE}",
        )
    sh = shutil.which("sh")
    if sh is None:
        return (name, FAIL, _NO_SH)
    helper_env = {k: env[k] for k in CODEX_HELPER_ENV if k in env}
    try:
        code, line = _launcher_check(sh, launcher, env)
        if code != 0:
            return (name, FAIL, f"{line} {_NO_NODE} Fix: $loom-status.")
        helper_code, _ = _launcher_check(sh, launcher, helper_env)
    except (OSError, subprocess.TimeoutExpired) as e:
        return (name, WARN, f"could not run {launcher}: {e}")
    if helper_code != 0:
        return (
            name,
            WARN,
            f"{line} for the hooks, but the MCP header helper, which Codex runs without "
            "LOOM_NODE or a version manager's variables, finds no Node. Fix: put that "
            "Node's directory on the PATH Codex starts with.",
        )
    return (name, PASS, line)


def flush_check(tmp: Path, now: float) -> Check:
    """Captures the hooks handed to a detached process that never finished:
    `loom-flush-<ms>-<pid>.json` (the flusher's) and `loom-record-<Event>-<ms>-<pid>.json`
    (the recording launcher's) files older than STALE_FLUSH_S."""
    name = "client:flush"
    stale = 0
    total = 0
    try:
        names = [p.name for p in tmp.iterdir() if p.is_file()]
    except OSError:
        names = []
    for n in names:
        m = _FLUSH_RE.match(n)
        if not m:
            continue
        total += 1
        if now - int(m.group(1)) / 1000 > STALE_FLUSH_S:
            stale += 1
    if stale:
        return (
            name,
            WARN,
            f"{stale} capture job(s) in {tmp} older than {STALE_FLUSH_S // 60} min never reached "
            "the server (the hooks fail open). Fix: the auth and namespace checks above; "
            "then delete loom-flush-*.json and loom-record-*.json.",
        )
    return (
        name,
        PASS,
        f"no stranded capture jobs in {tmp}" + (f" ({total} in flight)" if total else ""),
    )


# ---- the code hook ---------------------------------------------------------------------

# not a setting: above bin/loom-code-check.mjs's own 6 s bound, so its lines arrive
CODE_CHECK_TIMEOUT_S = 8
_CODE_CHECK = Path("bin") / "loom-code-check.mjs"
_CODE_HOOK = "client:code-hook"


def _no_code_check(carried: Carried) -> str:
    """Why the checkout is skipped, with the command that installs a client's code hook:
    `<client>` stands for the client, and `loom install` takes no such name."""
    return (
        f"skipped: needs Node 18+ and the code hook (`{carried.install('<client>')}`) or the "
        "Loom plugin"
    )


def code_hook_checks(
    home: Path,
    env: dict[str, str],
    cwd: Path,
    project: Path | None = None,
    carried: Carried = _NOTHING,
    unstarted: str = "",
) -> list[Check]:
    """One `client:code-hook:<client>` line for each client whose code hook `loom install`
    installed, or whose MCP entry it wrote without one; then what the code hook does in
    the checkout at `cwd`: `bin/loom-code-check.mjs --json` run with the Node and one copy
    of the hook (the copy of the first installed hook whose line does not fail, run with the
    Node that hook runs or, for one that runs in its client's process, the Node 18+ on PATH;
    else the Claude Code plugin's, else the Codex plugin's), its lines named
    `client:code-hook:<line>`. A client's files are found as `loom install` finds them,
    through HOME and the client's own variables. `unstarted` is why that script is not
    started (`_unstarted_check`): the `checkout` line then says it, and nothing is run."""
    try:
        shipped = bundle_version()
    except HookInstallError:
        shipped = ""
    out: list[Check] = []
    runner: tuple[str, Path] | None = None
    for client in HOOK_INSTALL_CLIENTS:
        state = hook_state(client)
        line = _hook_client_line(state, shipped, carried)
        if line is None:
            continue
        out.append(line)
        if runner is None and line[1] != FAIL:
            runner = _hook_code_check(state, env)
    found = runner or _plugin_code_check(home, env, project, carried)
    if isinstance(found, str) or unstarted:
        out.append((f"{_CODE_HOOK}:checkout", WARN, found if isinstance(found, str) else unstarted))
        return out
    return out + _code_check_lines(*found, cwd, env)


def _hook_client_line(state: HookState, shipped: str, carried: Carried = _NOTHING) -> Check | None:
    """The line of one client's code hook; None for a client with neither the hook nor an
    MCP entry `loom install` wrote."""
    client = state.client
    name = f"{_CODE_HOOK}:{client}"
    hook = HOOK_CLIENTS[client]
    label = hook.label
    entries = written_entries(client)
    # The fix rewrites the entry `loom install` wrote, when the file holds one such.
    fix = f"Fix: `{carried.install(client, entries[0] if len(entries) == 1 else 'loom')}`"
    if state.bundle is None:
        if not entries:
            return None
        missing = f"not installed; {label} agents are not steered to the index"
        # Where `loom install` puts no hook, the person has nothing to fix: it passes.
        if not hook.allow_verified:
            return (name, PASS, f"{missing} ({hook.install_hint}).")
        if WINDOWS:
            return (name, PASS, f"{missing} ({HOOK_PLATFORM_NOTE}).")
        return (name, WARN, f"{missing}. {fix}.")
    if state.problems:
        return (name, FAIL, f"{'; '.join(state.problems)}, so {label} runs no code hook. {fix}.")
    runs = f"in {label}'s process"
    if state.node:
        version = node_version(state.node)
        if not supported_node(version):
            return (
                name,
                FAIL,
                f"the Node it runs, {state.node}, is {version or 'not runnable'}, and the hook "
                f"needs Node 18+. {fix} with Node 18+ on PATH.",
            )
        runs = f"node {version} at {state.node}"
    detail = f"{tilde(state.config)} → {tilde(state.bundle)} ({runs}; {checked_clause(client)})"
    if shipped and _plugin_version(state.version) < _plugin_version(shipped):
        return (
            name,
            WARN,
            f"{detail}; its bundle {state.version} is older than this loom's {shipped}. "
            f"{fix} again.",
        )
    return (name, PASS, detail)


def _hook_code_check(state: HookState, env: dict[str, str]) -> tuple[str, Path] | None:
    """(the Node, the check script) of an installed hook's bundle: the Node the hook runs,
    or for a hook that runs in its client's process (OpenCode) the Node 18+ on PATH; None
    when the bundle has no check script or there is no such Node."""
    script = state.bundle / _CODE_CHECK if state.bundle else None
    if script is None or not script.is_file():
        return None
    node = state.node or _node_on_path(env)
    return (node, script) if node else None


def _plugin_code_check(
    home: Path, env: dict[str, str], project: Path | None, carried: Carried = _NOTHING
) -> tuple[str, Path] | str:
    """(the Node 18+ on PATH, the check script) of the enabled Claude Code plugin, else of
    the Codex plugin copy `_codex_plugin_copy` picks; else why the checkout is skipped,
    naming the update of a plugin on disk that predates the script."""
    claude = _claude_plugin_record(home, project, env)
    copies = (claude[1] if claude else None, _codex_plugin_copy(home))
    roots = [r for r in copies if r is not None and r.is_dir()]
    for root in roots:
        if (root / _CODE_CHECK).is_file():
            node = _node_on_path(env)
            return (node, root / _CODE_CHECK) if node else _no_code_check(carried)
    if not roots:
        return _no_code_check(carried)
    fix = (
        _claude_update(home, project, env, claude[0])
        if claude and roots[0] == claude[1]
        else _CODEX_UPDATE
    )
    return f"skipped: the Loom plugin at {tilde(roots[0])} is older than this check. {fix}"


def _node_on_path(env: dict[str, str]) -> str | None:
    """The `node` on env's PATH when it is Node 18 or newer."""
    node = shutil.which("node", path=env.get("PATH", ""))
    return node if node and supported_node(node_version(node)) else None


def _code_check_lines(node: str, script: Path, cwd: Path, env: dict[str, str]) -> list[Check]:
    """The check script's lines for the checkout at `cwd`, or one WARN saying why there
    are none: the last line the script wrote to stderr where it printed no JSON. The lines
    are the view of the hook copy that holds `script`, whose settings and saved state may
    differ from another copy's: the `checkout` line names it."""
    copy = f" (checked with {tilde(script.parents[1])})"
    try:
        run = subprocess.run(
            [node, str(script), "--json", "--cwd", str(cwd)],
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=CODE_CHECK_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as e:
        return [(f"{_CODE_HOOK}:checkout", WARN, f"could not run {script}: {e}{copy}")]
    try:
        lines = json.loads(run.stdout)["checks"]
        return [
            (
                f"{_CODE_HOOK}:{c['name']}",
                str(c["grade"]),
                str(c["detail"]) + (copy if c["name"] == "checkout" else ""),
            )
            for c in lines
        ]
    except (ValueError, KeyError, TypeError) as e:
        said = next((ln.strip() for ln in reversed(run.stderr.splitlines()) if ln.strip()), "")
        return [(f"{_CODE_HOOK}:checkout", WARN, f"could not run {script}: {said or e}{copy}")]


# ---- the driver ----------------------------------------------------------------------


def _checked_token(
    args: argparse.Namespace, home: Path, env: dict[str, str]
) -> tuple[str, str, str, str, str]:
    """The token as found, the token the checks present, its source, the line of
    `token_refusal`, and why the code hook's check script is not started
    (`_unstarted_check`). A token a header cannot carry goes on no request of these
    checks ('' in its place), is reported by that line, and is still what its other
    copies are compared with."""
    found, source = found_token(getattr(args, "token", None), home, env)
    refusal = token_refusal(found, source)
    # The script is started with `env` and no flag, so the token judged for it is the
    # one a run without `--token` finds.
    unflagged = token_refusal(*found_token(None, home, env)) if source == "--token" else refusal
    return found, "" if refusal else found, source, refusal, _unstarted_check(unflagged, refusal)


def _unstarted_check(unflagged: str, refusal: str) -> str:
    """Why the code hook's check script is not started; '' when it may be. `unflagged` is
    the line of `token_refusal` for the token a run with this environment and no
    `--token` finds: the script is started with that environment and no flag. `refusal`
    is the line the `client:token` check prints: where it names another token, the line
    of the refused one is given here, since no other check names it."""
    if not unflagged:
        return ""
    words = "skipped: no check script is started while the token"
    if unflagged == refusal:
        return f"{words} is refused; the `client:token` line has the fix"
    return f"{words} a run without --token finds is refused: {unflagged}"


def client_checks(
    args: argparse.Namespace,
    *,
    get_json: GetJson,
    post_json: PostJson,
    home: Path | None = None,
    env: dict[str, str] | None = None,
    tmp: Path | None = None,
    now: float | None = None,
) -> list[Check]:
    """Every client-side line, in reading order: server and the warnings it
    reports, token, auth, namespace, the two clients' wiring, the hooks' Node,
    each client's code hook and what it does in the current checkout, stranded
    captures, the native memory beside Loom."""
    home = home or Path.home()
    env = dict(os.environ if env is None else env)
    tmp = tmp or Path(env.get("TMPDIR") or "/tmp")
    now = time.time() if now is None else now
    base_url, url_src = resolve_server_url(getattr(args, "server_url", None), home, env)
    found, token, tok_src, refusal, unstarted = _checked_token(args, home, env)
    claims = jwt_claims(token) if token else {}
    # What a fix carries so that, run as printed, it acts where these checks looked.
    named = tuple(printed_server(base_url, home, env))
    carried = Carried(named, tuple(printed_token(token, home, env)))

    checks: list[Check] = []
    server, health = server_check(base_url, url_src, get_json)
    checks.append(server)
    checks.extend(server_warning_checks(health))
    checks.extend(session_gap_checks(health))
    agent = agent_mode(env)
    checks.append(
        token_check(
            token, tok_src, claims, now, base_url, agent=agent, server=named, refused=refusal
        )
    )
    checks.extend(token_shadow_check(found, tok_src, home, env))
    project = _claude_start_dir(home, env)
    checks.extend(hook_override_check(home, env, project))
    auth, rows = (
        auth_check(base_url, token, claims, post_json, agent=agent, server=named)
        if server[1] != FAIL
        else (
            ("client:auth", WARN, "skipped: the `client:server` check failed"),
            [],
        )
    )
    checks.append(auth)
    target = intended_namespace(home, env, claims)
    if tok_src == AGENT_SOURCE:
        # What the agent's own token reaches is the server's to say (the
        # token check names the command); none of these can ask it.
        why = "skipped in agent mode: these checks act for no one"
        where = (
            f"{target!r} (LOOM_NAMESPACE)"
            if env.get("LOOM_NAMESPACE", "").strip()
            else "the exchanged token's namespace"
        )
        checks.append(("client:namespace", WARN, f"{why}; the hooks write to {where}"))
        checks.append(("client:recording", WARN, why))
        checks.append(("client:reads", WARN, why))
    else:
        checks.append(namespace_check(target, rows, token, auth[1] == PASS))
        checks.append(recording_check(base_url, token, claims, target, post_json, auth[1] == PASS))
        checks.append(reads_check(base_url, token, claims, rows, post_json, auth[1] == PASS))
        if auth[1] == PASS:
            org = str(claims.get("org") or "dev")
            switch = capture_review_switch(home, env)
            checks.extend(capture_review_probe(base_url, token, org, target, post_json, switch))
    probe = post_json if server[1] != FAIL else None
    checks.extend(
        claude_code_checks(
            home, base_url, post_json=probe, now=now, project=project, env=env, carried=carried
        )
    )
    if claude_dir(home, env).is_dir():  # A Claude Code machine
        checks.extend(
            code_access_check(
                # The code shunt resolves the checkout from each tool call's cwd.
                _checkout_slug(Path(env.get("PWD") or os.getcwd())),
                base_url,
                [("plugin/hooks", token), *_user_scope_bearers(home, base_url, env)],
                probe,
            )
        )
    checks.extend(codex_checks(home, base_url, env=env, post_json=probe, now=now, carried=carried))
    checks.extend(node_checks(home, env, project))
    cwd = Path(env.get("PWD") or os.getcwd())
    checks.extend(code_hook_checks(home, env, cwd, project, carried, unstarted))
    checks.append(flush_check(tmp, now))
    from server.cli.native_memory import native_memory_checks  # it imports this module

    checks.extend(native_memory_checks(home, env, project))
    return checks


# ---- small helpers -------------------------------------------------------------------


def _detail(body: Any) -> str:
    d = body.get("detail") if isinstance(body, dict) else None
    if isinstance(d, dict):
        return str(d.get("message") or d.get("code") or d)[:200]
    return str(d or body)[:200]


def _read(p: Path) -> str:
    try:
        return p.read_text()
    except OSError:
        return ""


def _mentions(p: Path, *needles: str) -> bool:
    text = _read(p)
    return any(n in text for n in needles)


def _same_server(url: str, base_url: str) -> bool:
    """Same scheme+host+port, ignoring path and query (`/mcp?toolset=coding`)."""
    from urllib.parse import urlsplit

    if not url:
        return False
    a, b = urlsplit(url), urlsplit(base_url)
    return (a.scheme, a.netloc.lower()) == (b.scheme, b.netloc.lower())
