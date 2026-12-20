"""Every model client the factories can return names the module that reports its calls'
usage (`usage_reporter`), so the usage meter sees each provider call: a reporter moved or
deleted, or a client that sends requests while declaring it reports nothing, fails here.

Read from source (ast), not imported: some provider modules need an SDK only their
deployment installs. The factories are `server.embedding.embedder` (`_served`, `_build`),
`server.llm.client` (`_build_llm_client`, `get_llm_client_without_fallback`) and
`server.llm.agent.model_for`; a wrapper they return (the alias and prefix embedders, the
fallback client) is checked through the client it wraps, which the same factory returns.
"""

from __future__ import annotations

import ast
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FACTORIES = {
    "server.embedding.embedder": ("_served", "_build"),
    "server.llm.client": (
        "_build_llm_client",
        "_with_fallback",
        "get_llm_client_without_fallback",
    ),
    "server.llm.agent": ("model_for",),
}
WRAPPERS = {"AliasEmbedder", "PrefixEmbedder", "FallbackLLMClient"}
REPORTERS = ("report_llm(", "report_embed(", "report_charge(")
NETWORK = ("httpx", "boto3", "aiobotocore", "google.genai", "openai", "anthropic")


def _path(module: str) -> Path:
    return ROOT / (module.replace(".", "/") + ".py")


@cache
def _tree(module: str) -> ast.Module:
    return ast.parse(_path(module).read_text())


def _imported_names(module: str) -> dict[str, str]:
    """Every name `module` imports from a server module, anywhere in it: name -> module."""
    out: dict[str, str] = {}
    for node in ast.walk(_tree(module)):
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("server."):
            for alias in node.names:
                out[alias.asname or alias.name] = str(node.module)
    return out


def factory_classes() -> set[tuple[str, str]]:
    """(module, class) of every client the factories construct and return."""
    found: set[tuple[str, str]] = set()
    for module, functions in FACTORIES.items():
        names = _imported_names(module)
        local = {n.name for n in _tree(module).body if isinstance(n, ast.ClassDef)}
        for fn in ast.walk(_tree(module)):
            if not isinstance(fn, ast.FunctionDef) or fn.name not in functions:
                continue
            for ret in ast.walk(fn):
                call = ret.value if isinstance(ret, ast.Return) else None
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Name):
                    name = call.func.id
                    if name in local:
                        found.add((module, name))
                    elif name[:1].isupper() and name in names:
                        found.add((names[name], name))
    return {c for c in found if c[1] not in WRAPPERS}


def declared_reporter(module: str, cls: str) -> str | None:
    """The class's `usage_reporter`, through its server base classes; None when unset."""
    for node in _tree(module).body:
        if isinstance(node, ast.ClassDef) and node.name == cls:
            for item in node.body:
                if (
                    isinstance(item, ast.AnnAssign)
                    and isinstance(item.target, ast.Name)
                    and item.target.id == "usage_reporter"
                    and isinstance(item.value, ast.Constant)
                ):
                    return str(item.value.value)
            names = _imported_names(module)
            for base in node.bases:
                if isinstance(base, ast.Name) and base.id in names:
                    return declared_reporter(names[base.id], base.id)
            return None
    raise AssertionError(f"{module} defines no class {cls}")


def _imports_network(module: str) -> list[str]:
    hits = []
    for node in ast.walk(_tree(module)):
        if isinstance(node, ast.Import):
            mods = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            mods = [node.module or ""]
        else:
            continue
        hits += [m for m in mods if m.split(".")[0] in NETWORK or m.startswith(NETWORK)]
        hits += [m for m in mods if m.startswith("server.clients")]
    return hits


def reporter_problem(module: str, cls: str, reporter: str | None) -> str | None:
    """Why `cls` (defined in `module`) fails the rule, or None."""
    if reporter is None:
        return f"{module}.{cls} declares no usage_reporter"
    if reporter == "":
        network = _imports_network(module)
        return f"{module}.{cls} reports nothing but imports {network}" if network else None
    if not _path(reporter).is_file():
        return f"{module}.{cls} names {reporter}, which does not exist"
    source = _path(reporter).read_text()
    if not any(call in source for call in REPORTERS):
        return f"{module}.{cls} names {reporter}, which reports no usage"
    return None


def test_every_client_a_factory_returns_names_its_usage_reporter() -> None:
    classes = factory_classes()
    # The factories' clients, so a factory rewrite cannot silently empty the check.
    assert {c for _, c in classes} >= {
        "OpenAIEmbedder",
        "GeminiEmbedder",
        "CompatibleEmbedder",
        "BedrockEmbedder",
        "LocalEmbedder",
        "FakeNGramEmbedder",
        "OpenAILLMClient",
        "AnthropicLLMClient",
        "BedrockLLMClient",
        "VertexLLMClient",
        "LocalLLMClient",
        "FakeLLMClient",
        "HTTPAgentModel",
        "BedrockAgentModel",
        "VertexAgentModel",
        "FakeAgentModel",
    }
    problems = [
        p for m, c in sorted(classes) if (p := reporter_problem(m, c, declared_reporter(m, c)))
    ]
    assert problems == []


def test_the_assistant_models_are_reported_by_the_answer_loop() -> None:
    for module, cls in (
        ("server.llm.agent_http", "HTTPAgentModel"),
        ("server.llm.agent_bedrock", "BedrockAgentModel"),
        ("server.llm.agent_vertex", "VertexAgentModel"),
    ):
        assert declared_reporter(module, cls) == "server.assistant.app.agent"


def test_the_clients_that_book_through_billed_are_reported_by_billing() -> None:
    # LocalLLMClient inherits the OpenAI client's reporter.
    for module, cls in (
        ("server.llm.openai", "OpenAILLMClient"),
        ("server.llm.local", "LocalLLMClient"),
        ("server.llm.anthropic", "AnthropicLLMClient"),
        ("server.llm.vertex", "VertexLLMClient"),
    ):
        assert declared_reporter(module, cls) == "server.llm.billing"


def test_a_missing_or_silent_reporter_fails() -> None:
    assert "does not exist" in str(
        reporter_problem("server.llm.openai", "OpenAILLMClient", "server.llm.gone")
    )
    # A module with no report call: as if `_account`'s reports were removed.
    assert "reports no usage" in str(
        reporter_problem("server.llm.agent_http", "HTTPAgentModel", "server.llm.traits")
    )


def test_a_client_that_reports_nothing_must_send_nothing() -> None:
    assert reporter_problem("server.embedding.local", "LocalEmbedder", "") is None
    assert "imports" in str(reporter_problem("server.llm.local", "LocalLLMClient", ""))
    assert "imports" in str(reporter_problem("server.embedding.gemini", "GeminiEmbedder", ""))
