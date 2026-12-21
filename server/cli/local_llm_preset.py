"""The local-LLM preset: the settings lines that run Loom's model jobs on the Ollama of
this machine, and the sentences said with them. `loom lite` writes them into its data
directory's `loom.env` (`server.cli.lite`); install.sh keeps a POSIX copy of the same
lines and sentences, which `tests/unit/test_install_script.py` holds to this one. It
also holds the model-server probes (`ollama_answers`, `served_models`), which the
banner's lines use too, with no preset involved.
"""

from __future__ import annotations

import base64
import http.client
import io
import json
import urllib.request
from collections.abc import Mapping
from typing import Any
from urllib.parse import unquote, urlsplit

from server.core.llm_provider import DEFAULT_MODEL_BY_PROVIDER

# Ollama's default address, the one install.sh probes.
OLLAMA_ROOT = "http://localhost:11434"
# Lite's server reaches Ollama on loopback, where restricted content may go without an
# allowance (`server.llm.endpoint_posture`); install.sh's container reaches the host
# by Docker's name for it and adds one.
LITE_BASE_URL = f"{OLLAMA_ROOT}/v1"
CHOICES = ("ollama", "off")

OFFER = (
    "Ollama answers on this machine. Use it for extraction and the other model jobs "
    "({model}, no API key)? [Y/n] "
)
CHOSEN = "Loom will run its model jobs on Ollama ({model})"
JOBS_OFF = (
    "The capture verifier and the conflict resolver are off (their thresholds were set on "
    "hosted models), and entity tagging too (its pass would run out of time on a local model)"
)
# Models & keys saves its setup in the deployment's store, and Admin → Settings keeps an
# override of a LIVE preset key there too: both outlive a restart and beat the file.
SAVED_WINS = (
    "A configuration saved in Models & keys wins over {file}, and so does an Admin → "
    "Settings override of LOOM_LOCAL_LLM_BASE_URL, LOOM_EXTRACTION_QUEUE_MAX_BATCHES_PER_PASS "
    "or LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS: after the restart, choose Use environment "
    "configuration in Models & keys and reset each override in Admin → Settings"
)
PULL = "Pull the model before the first extraction: `ollama pull {model}`"
CONTEXT = (
    "Run Ollama with OLLAMA_CONTEXT_LENGTH=32768: extraction prompts are longer than its "
    "default window, which cuts them silently"
)
# Above the keys the preset appends to a file that holds none of them.
HEADER = "# Loom's model jobs on the Ollama of this machine (Loom Lite's --local-llm ollama)"
_PROBE_S = 3.0  # not a setting: how long a start waits for a model server to answer


def model() -> str:
    """The model the preset names: the local provider's default when it is written, which
    the file then keeps until `--local-llm ollama` writes the preset again, so a later
    default does not move a machine to a model it has not pulled."""
    return DEFAULT_MODEL_BY_PROVIDER["local"]


def preset(base_url: str) -> dict[str, str]:
    """The settings the preset writes for the model server at `base_url`, in install.sh's
    order."""
    return {
        "LOOM_LLM_PROVIDER": "local",
        "LOOM_LLM_MODEL": model(),
        "LOOM_LOCAL_LLM_BASE_URL": base_url,
        # The capture verifier drops facts and the conflict resolver retires rows on a
        # hosted model's judgment: both off rather than on the small model.
        "LOOM_MEMORY_EXTRACT_VERIFY_MODELS": "",
        "LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED": "false",
        # A CPU can take many minutes to read Loom's extraction prompt; the hosted default
        # would cut it short. An attempt that long outlasts the retry budget, so a call that
        # timed out is not tried again, and the extraction queue's pass (its lease follows)
        # holds one call at the timeout and a shorter second one.
        "LOOM_LLM_REQUEST_TIMEOUT_S": "1800",
        "LOOM_EXTRACTION_QUEUE_MAX_BATCHES_PER_PASS": "1",
        "LOOM_EXTRACTION_QUEUE_MAX_PASS_SECONDS": "3600",
        # A replay too long for this machine fails on its second try rather than hold the
        # queue for its default eight.
        "LOOM_EXTRACTION_QUEUE_MAX_ATTEMPTS": "2",
        # Entity tagging would queue behind extraction on a server that answers one request
        # at a time, and a tagging pass cut at its deadline writes nothing.
        "LOOM_ENTITY_EXTRACT_ENABLED": "false",
        # Jobs whose default names a hosted model take LOOM_LLM_MODEL.
        "LOOM_SESSION_BRIEF_LLM_MODEL": "",
        "LOOM_CODE_BISECT_LLM_RERANK_MODEL": "",
        "LOOM_TRACKER_DUPCHECK_RERANK_MODEL": "",
        "LOOM_RETRIEVAL_JUDGE_MODEL": "",
    }


def lite_preset() -> dict[str, str]:
    """The preset Lite writes, for Ollama on loopback: a call, so its model follows the
    default as `model()` does."""
    return preset(LITE_BASE_URL)


def _ending(line: str) -> str:
    return line[len(line.rstrip("\r\n")) :]


def _lead(line: str) -> str:
    """The whitespace dotenv's parser reads into a binding ahead of it: the blank lines
    above the binding and its indentation."""
    return line[: len(line) - len(line.lstrip())]


def _blank_lines(lead: str) -> str:
    """The whole lines of `lead`, without the indentation that follows the last."""
    return lead[: max(lead.rfind("\n"), lead.rfind("\r")) + 1]


def updated(text: str, values: Mapping[str, str]) -> tuple[str, list[str]]:
    """`text`, a dotenv file's, with each of `values` set, and the keys whose value that
    changes. The first binding of a key (`KEY=`, `export KEY=`, quoted or not) takes the
    value in place, unless it holds it already; a later binding of it, which dotenv
    would read over the first, is dropped; a key the file lacks is appended. A key
    matches in any letter case, as the server's settings read the file. Every other
    line, comments, blank lines and line endings included, is kept as it is, and so is a
    leading byte-order mark: read and write `text` with ``newline=""``."""
    from dotenv.parser import parse_stream

    # Parsed without the mark, which only newer dotenv readers drop themselves.
    bom = "\ufeff" if text.startswith("\ufeff") else ""
    bindings = list(parse_stream(io.StringIO(text.removeprefix(bom))))
    # The value the server reads for each key, as its settings read the file: dotenv keeps
    # a repeated key in its first place with its last value, then the spellings of a key
    # in any letter case are taken in that order, the later place winning.
    exact = {b.key: b.value for b in bindings if b.key is not None and not b.error}
    held = {key.upper(): value for key, value in exact.items()}
    out: list[str] = []
    seen: set[str] = set()
    for binding in bindings:
        line = binding.original.string
        key = binding.key.upper() if binding.key is not None else None
        if binding.error or key is None or key not in values:
            out.append(line)
        elif key in seen:
            # The blank lines above a dropped binding are lines of their own.
            out.append(_blank_lines(_lead(line)))
        else:
            seen.add(key)
            keep = binding.value == values[key]
            out.append(line if keep else f"{_lead(line)}{key}={values[key]}{_ending(line)}")
    body = "".join(out)
    missing = [k for k in values if k not in seen]
    if missing:
        newline = "\r\n" if "\r\n" in text else "\n"
        if body and not _ending(body):
            body += newline
        if not seen:
            body += HEADER + newline
        body += "".join(f"{k}={values[k]}{newline}" for k in missing)
    changed = [k for k in values if k in held and held[k] != values[k]]
    return bom + body, changed


_DEFAULT_PORTS = {"http": 80, "https": 443}


def _origin(url: str) -> tuple[str, str, int | None]:
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    port = parts.port
    return scheme, parts.hostname or "", None if port == _DEFAULT_PORTS.get(scheme) else port


class _WithinOrigin(urllib.request.HTTPRedirectHandler):
    """Follows a redirect only to the scheme, host and port of the request it answers, with
    the request's credential, as the server's model client does (`server.clients._http`).
    Another redirect is the answer, an error the probes read as no server there."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        if _origin(newurl) != _origin(req.full_url):
            return None
        hop = super().redirect_request(req, fp, code, msg, headers, newurl)
        if hop is not None:
            for name, value in req.unredirected_hdrs.items():
                hop.add_unredirected_header(name, value)
        return hop


def _get_json(url: str) -> Any:
    """The JSON body of a GET to `url`. A `user:password@` in it goes as Basic auth, as
    the server's httpx sends it, on each redirect within the same origin and to no other
    address (`_WithinOrigin`): the standard library would read it as part of the host,
    and put it in a proxy's CONNECT line. Loopback goes direct, as install.sh's `curl
    --noproxy '*'`: a proxy cannot reach a server on this machine."""
    from server.core.hosts import is_loopback_host

    parts = urlsplit(url)
    address = parts._replace(netloc=parts.netloc.rpartition("@")[2]).geturl()
    request = urllib.request.Request(address)
    if parts.username or parts.password:
        pair = f"{unquote(parts.username or '')}:{unquote(parts.password or '')}"
        basic = base64.b64encode(pair.encode()).decode()
        request.add_unredirected_header("Authorization", f"Basic {basic}")
    direct = is_loopback_host(parts.hostname or "")
    handlers: list[urllib.request.BaseHandler] = [_WithinOrigin()]
    if direct:
        handlers.append(urllib.request.ProxyHandler({}))
    with urllib.request.build_opener(*handlers).open(request, timeout=_PROBE_S) as answer:
        return json.load(answer)


def ollama_answers(root: str = OLLAMA_ROOT) -> bool:
    """Whether Ollama answers at `root` (`/api/version`, the probe install.sh sends)."""
    try:
        body = _get_json(f"{root}/api/version")
    except (OSError, ValueError, http.client.HTTPException):
        return False
    return isinstance(body, dict) and "version" in body


def served_models(base_url: str) -> set[str] | None:
    """The models the chat-completions server at `base_url` lists (`/models`), or None
    when none answers there."""
    try:
        body = _get_json(f"{base_url.rstrip('/')}/models")
    except (OSError, ValueError, http.client.HTTPException):
        return None
    listed = body.get("data") if isinstance(body, dict) else None
    if not isinstance(listed, list):
        return set()
    return {str(m.get("id")) for m in listed if isinstance(m, dict)}
