"""The addresses of an absorb's source deployment, as `instance.absorb` takes them: each
split into the address a transfer keeps and shows, with no password, and the password,
which it keeps sealed until the pass ends. Pure."""

from __future__ import annotations

import urllib.parse

# The purpose an absorb's credentials are sealed under (`server.core.secrets_at_rest`).
SEALED_PURPOSE = "instance-absorb"
# The query parameters a Postgres DSN keeps: libpq's names for the connection's TLS, which
# asyncpg reads, as a managed Postgres asks for (`verify-full` with its CA). Any other is
# refused: it could carry a credential the transfer would show.
PG_PARAMS = frozenset({"sslmode", "sslrootcert"})
SSL_MODES = frozenset({"disable", "allow", "prefer", "require", "verify-ca", "verify-full"})


class BadAddress(ValueError):
    pass


def _split(
    url: str, schemes: tuple[str, ...], shape: str, params: frozenset[str] = frozenset()
) -> tuple[str, str]:
    try:
        parsed = urllib.parse.urlsplit(url.strip())
    except ValueError:  # an unclosed or misplaced bracket around the host
        raise BadAddress(f"a {shape}") from None
    if parsed.scheme not in schemes or not parsed.hostname:
        raise BadAddress(f"a {shape}")
    if parsed.fragment or (parsed.query and not params):
        raise BadAddress(f"a {shape}, with no " + ("fragment" if params else "query or fragment"))
    if parsed.query:
        _check_params(parsed.query, shape, params)
    try:
        port = parsed.port
    except ValueError:
        raise BadAddress(f"a {shape}: the port is not a number") from None
    host = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
    user = urllib.parse.quote(urllib.parse.unquote(parsed.username or ""), safe="")
    netloc = f"{user}@{host}" if user else host
    if port is not None:
        netloc = f"{netloc}:{port}"
    kept = urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, parsed.query, ""))
    return kept, urllib.parse.unquote(parsed.password or "")


def _check_params(query: str, shape: str, params: frozenset[str]) -> None:
    try:
        pairs = urllib.parse.parse_qsl(query, keep_blank_values=True, strict_parsing=True)
    except ValueError:
        raise BadAddress(f"a {shape}") from None
    names = [name for name, _ in pairs]
    if other := sorted(set(names) - params):
        raise BadAddress(
            f"a {shape}, whose query holds only {' and '.join(sorted(params))}, not "
            f"{', '.join(other)}"
        )
    if len(set(names)) != len(names):
        raise BadAddress(f"a {shape}, naming each parameter once")
    mode = dict(pairs).get("sslmode")
    if mode is not None and mode not in SSL_MODES:
        raise BadAddress(f"a {shape}, with sslmode one of {', '.join(sorted(SSL_MODES))}")


def host(address: str) -> str:
    """The host of an address `clickhouse` or `postgres` kept, which names one."""
    return urllib.parse.urlsplit(address).hostname or ""


def clickhouse(url: str) -> tuple[str, str]:
    """The source's ClickHouse URL without its password, and the password it held."""
    return _split(url, ("http", "https"), "ClickHouse URL reads https://user@host:8443[/database]")


def postgres(dsn: str) -> tuple[str, str]:
    """The source's Postgres DSN without its password, and the password it held; its TLS
    parameters (`PG_PARAMS`) stay on the DSN."""
    return _split(
        dsn,
        ("postgres", "postgresql"),
        "Postgres DSN reads postgres://user@host:5432/database[?sslmode=verify-full]",
        PG_PARAMS,
    )
