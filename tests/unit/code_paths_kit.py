"""What the shipped-index tests share: an externally indexed entry, a header that fits
it, and store rows of one small file."""

from __future__ import annotations

import hashlib
import uuid
from datetime import datetime
from typing import Any

from server import __version__
from server.code.domain.extract.extractor_stamp import (
    extractor_stamp,
    language_stamps,
    stage_stamps,
)
from server.code.domain.index import path_snapshot as fmt
from server.code.domain.index.repos import RepoConfig

ORG, NS = "acme", "code-x"
COMMIT, BASE, TIP = "c" * 40, "b" * 40, "d" * 40
MODEL = "fake-ngram-1024"


def entry(**overrides: Any) -> RepoConfig:
    """An operator entry another Loom instance indexes."""
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "repo": "acme/x",
        "git_dir": "",
        "git_remote": "https://example.invalid/acme/x.git",
        "git_branch": "main",
        "path_prefixes": ("",),
        "github_token": "",
        "indexer": "external",
        **overrides,
    }
    return RepoConfig(**fields)


def header(cfg: Any = None, **overrides: Any) -> fmt.PathsHeader:
    """A header that fits `cfg`, built by this process: a complete snapshot of one part
    at `COMMIT` unless the overrides say otherwise."""
    fields: dict[str, Any] = {
        "format_version": fmt.FORMAT_VERSION,
        "commit_sha": COMMIT,
        "complete": True,
        "total_parts": 1,
        "paths": 0,
        "build": __version__,
        "extractor_stamp": extractor_stamp(),
        "stage_stamps": stage_stamps(),
        "language_stamps": language_stamps(),
        "shape": fmt.shape_of(cfg if cfg is not None else entry()),
        "settings": fmt.row_settings(),
        **overrides,
    }
    if fields.get("base_sha"):
        fields["complete"] = False
    return fmt.PathsHeader(**fields)


def chunk_id(ns: str, path: str, scope: str, content: str) -> str:
    """The id the chunker gives a chunk of `content` (`Chunk.chunk_id`)."""
    digest = hashlib.sha256(content.encode()).hexdigest()
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"loom://code/{ns}/{path}#{scope}@{digest[:16]}"))


def chunk(path: str, scope: str, content: str, *, start: int = 1, ns: str = NS) -> fmt.ChunkRecord:
    """A function chunk as an indexer ships it."""
    return fmt.ChunkRecord(
        chunk_id=chunk_id(ns, path, scope, content),
        scope=scope,
        kind="function",
        start_line=start,
        end_line=start + content.count("\n"),
        content=content,
        content_hash=hashlib.sha256(content.encode()).hexdigest(),
        context_text=f"{path} {scope}\n{content}",
        lexemes=f"{path} {scope}",
        symbol_ids=[f"s:{scope}"],
        indexed_commit=COMMIT,
    )


def symbol(name: str, *, start: int = 1, commit: str = COMMIT) -> fmt.SymbolRecord:
    return fmt.SymbolRecord(
        qualified_name=name,
        symbol_id=f"s:{name}",
        name=name,
        kind="function",
        signature="()",
        start_line=start,
        end_line=start + 1,
        indexed_commit=commit,
    )


def snapshot(path: str, *bodies: tuple[str, str], commit: str = COMMIT) -> fmt.PathSnapshot:
    """A path with one function chunk and one symbol per (name, content), each on the
    lines after the one before."""
    chunks, symbols, line = [], [], 1
    for name, content in bodies:
        chunks.append(chunk(path, name, content, start=line))
        symbols.append(symbol(name, start=line))
        line += content.count("\n") + 1
    source = "".join(content for _, content in bodies).encode()
    return fmt.PathSnapshot(
        path=path,
        file=fmt.FileRecord(
            lang="python",
            module=path.rsplit("/", 1)[0] if "/" in path else "",
            content_hash=hashlib.sha256(source).hexdigest(),
            blob_sha="e" * 40,
            size_bytes=len(source),
            loc=line,
            chunk_count=len(chunks),
            symbol_count=len(symbols),
            indexed_commit=commit,
        ),
        chunks=[c.model_copy(update={"indexed_commit": commit}) for c in chunks],
        symbols=[s.model_copy(update={"indexed_commit": commit}) for s in symbols],
    )


# Store rows of one small file, as ClickHouse hands them back: a FixedString as bytes, a
# UUID as an object, and the columns a shipment leaves behind.
_STAMPS = {
    "org": "indexer-org",
    "namespace": NS,
    "tombstoned_at": None,
    "created_at": datetime(2001, 1, 1),
    "version": 7,
}
PATH = "src/util.py"
CONTENT = "def add(a, b):\n    return a + b\n"
STORE_ROWS: dict[str, Any] = {
    "file": {
        **_STAMPS,
        "path": PATH,
        "lang": "python",
        "module": "src",
        "content_hash": hashlib.sha256(CONTENT.encode()).hexdigest().encode(),
        "blob_sha": b"7" * 40,
        "size_bytes": len(CONTENT),
        "loc": 3,
        "chunk_count": 1,
        "symbol_count": 1,
        "index_error": "",
        "indexed_commit": COMMIT.encode(),
    },
    "chunks": [
        {
            **_STAMPS,
            "embedding_model": MODEL,
            "path": PATH,
            "chunk_id": uuid.UUID(chunk_id(NS, PATH, "add", CONTENT)),
            "scope": "add",
            "kind": "function",
            "start_line": 1,
            "end_line": 2,
            "content": CONTENT,
            "content_hash": hashlib.sha256(CONTENT.encode()).hexdigest().encode(),
            "context_text": "src/util.py add\n" + CONTENT,
            "context_description": "adds two numbers",
            "context_source": "llm",
            "lexemes": "src util py add a b return",
            "symbol_ids": ["s:add"],
            "doc_lines": [1],
            "embedding_dim": 1024,
            "embed_attempts": 0,
            "embed_last_error": "",
            "embed_failed_at": None,
            "indexed_commit": COMMIT.encode(),
        }
    ],
    "symbols": [
        {
            **_STAMPS,
            "tier": "treesitter",
            "qualified_name": "add",
            "symbol_id": "s:add",
            "name": "add",
            "kind": "function",
            "signature": "(a, b)",
            "return_type": "int",
            "path": PATH,
            "start_line": 1,
            "end_line": 2,
            "decl_paths": [],
            "doc_comment": "Adds.",
            "scip_symbol": "",
            "indexed_commit": COMMIT.encode(),
        }
    ],
    "edges": [
        {
            "org": "indexer-org",
            "namespace": NS,
            "tier": "treesitter",
            "edge_kind": "calls",
            "to_symbol_id": "s:mul",
            "from_symbol_id": "s:add",
            "path": PATH,
            "line": 2,
            "from_qualified_name": "add",
            "to_qualified_name": "mul",
            "confidence": 0.800000011920929,
            "indexed_commit": BASE.encode(),
            "created_at": datetime(2001, 1, 1),
            "max_version": 7,
            "is_live": 1,
        }
    ],
    "misses": [
        {
            "org": "indexer-org",
            "namespace": NS,
            "callee_name": "log",
            "path": PATH,
            "line": 2,
            "from_symbol_id": "s:add",
            "from_qualified_name": "add",
            "call_text": "log(a)",
            "disposition": "ambiguous",
            "candidates": 3,
            "indexed_commit": COMMIT.encode(),
            "created_at": datetime(2001, 1, 1),
            "max_version": 7,
            "is_live": 1,
        }
    ],
    "guards": [
        {
            "org": "indexer-org",
            "namespace": NS,
            "from_symbol_id": "s:add",
            "path": PATH,
            "guards": ["a > 0"],
            "guard_kinds": ["if"],
            "sites": [2],
            "site_callees": [1],
            "site_guards": [[0]],
            "indexed_commit": COMMIT.encode(),
            "created_at": datetime(2001, 1, 1),
            "is_live": 1,
        }
    ],
    "facets": [
        {
            **_STAMPS,
            "facet_kind": "tag",
            "name": "no-fasttest",
            "path": PATH,
            "ordinal": 1,
            "line": 1,
            "confidence": 0.5,
            "indexed_commit": b"\x00" * 40,  # a row written with no commit
        }
    ],
    "contracts": [
        {
            **_STAMPS,
            "facet_kind": "http_call",
            "name": "GET /v1/sum",
            "path": PATH,
            "ordinal": 0,
            "line": 2,
            "confidence": 0.75,
            "indexed_commit": BASE.encode(),
        }
    ],
}


def store_record() -> fmt.PathSnapshot:
    """`record_of` over `STORE_ROWS`."""
    return fmt.record_of(
        PATH,
        STORE_ROWS["file"],
        STORE_ROWS["chunks"],
        STORE_ROWS["symbols"],
        STORE_ROWS["edges"],
        STORE_ROWS["misses"],
        STORE_ROWS["guards"],
        STORE_ROWS["facets"],
        STORE_ROWS["contracts"],
    )


# The state of each namespace, by state key: (value, detail, version). A plain string is
# a value with no detail at version 1.
StateRows = dict[str, dict[str, Any]]
NOW_NS = 10**18  # ClickHouse's clock as the fake store reads it


def serve_state(ch: Any, states: StateRows, *, now_ns: int = NOW_NS) -> Any:
    """Route the three reads of `loom.code_index_state` a shipment's freshness takes
    (`state_with_clock`, `all_state`, `all_state_many`) on a `RecordingCH` to `states`,
    which a test may change between two reads. Returns `ch`."""

    def rows(namespaces: list[tuple[str, str]]) -> list[dict[str, Any]]:
        out = []
        for org, ns in namespaces:
            for key, row in sorted(states.get(ns, {}).items()):
                value, detail, version = row if isinstance(row, tuple) else (row, "", 1)
                out.append(
                    {
                        "org": org,
                        "namespace": ns,
                        "state_key": key,
                        "state_value": value,
                        "detail": detail,
                        "updated_at": None,
                        "version": version,
                        "now_ns": now_ns,
                    }
                )
        return out

    ch.on("now_ns", lambda _sql, p: rows([(p["org"], ns) for ns in p["nss"]]))
    ch.on("{pairs:Array", lambda _sql, p: rows([(o, n) for o, n in p["pairs"]]))
    ch.on(
        "SELECT state_key, state_value, detail, updated_at",
        lambda _sql, p: rows([(p["org"], p["ns"])]),
    )
    return ch


def state_reads(ch: Any) -> list[Any]:
    """The statements a `RecordingCH` sent that read `loom.code_index_state` and no other
    table: the state reads, not a data read with a state subquery."""
    return [
        s
        for s in ch.statements()
        if "FROM loom.code_index_state" in s.sql and s.sql.count("FROM loom.") == 1
    ]
