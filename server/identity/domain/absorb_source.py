"""The addresses of an absorb's source deployment, as `instance.absorb` takes them: each
split into the address a transfer keeps and shows, with no password, and the password,
which it keeps sealed until the pass ends. Pure."""

from __future__ import annotations

import urllib.parse

# The purpose an absorb's credentials are sealed under (`server.core.secrets_at_rest`).
SEALED_PURPOSE = "instance-absorb"


class BadAddress(ValueError):
    pass


def _split(url: str, schemes: tuple[str, ...], shape: str) -> tuple[str, str]:
    try:
        parsed = urllib.parse.urlsplit(url.strip())
    except ValueError:  # an unclosed or misplaced bracket around the host
        raise BadAddress(f"a {shape}") from None
    if parsed.scheme not in schemes or not parsed.hostname:
        raise BadAddress(f"a {shape}")
    if parsed.query or parsed.fragment:
        raise BadAddress(f"a {shape}, with no query or fragment")
    try:
        port = parsed.port
    except ValueError:
        raise BadAddress(f"a {shape}: the port is not a number") from None
    host = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
    user = urllib.parse.quote(urllib.parse.unquote(parsed.username or ""), safe="")
    netloc = f"{user}@{host}" if user else host
    if port is not None:
        netloc = f"{netloc}:{port}"
    kept = urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))
    return kept, urllib.parse.unquote(parsed.password or "")


def clickhouse(url: str) -> tuple[str, str]:
    """The source's ClickHouse URL without its password, and the password it held."""
    return _split(url, ("http", "https"), "ClickHouse URL reads https://user@host:8443[/database]")


def postgres(dsn: str) -> tuple[str, str]:
    """The source's Postgres DSN without its password, and the password it held."""
    return _split(
        dsn, ("postgres", "postgresql"), "Postgres DSN reads postgres://user@host:5432/database"
    )
