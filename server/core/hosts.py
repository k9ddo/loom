"""The gate a host passes before loom connects to it, and DNS lookups on the event loop:
the outbound host allowlist (`egress_check`), the public-address check (`vet_host`) and
a name's TXT records (`txt_records`).

The outbound calls of a server process pass `egress_check`: the shared clients of
`server/clients/_http.py` and every client built by `egress_client` run it as their first
request hook, `vet_host` runs it before any lookup (the repository jobs' egress proxy
too), a boto3 client runs it before each send (`guard_boto_client`), the model download
and the cloud credential refresh run it before they open a connection, and a repository
job without the sandbox before it starts (`server/code/app/index/sandbox.py`).
`outbound_hosts_mode` decides what an unlisted host does: `off` checks nothing, `report`
tells the refusal observers (a log line, a metric and a ledger row, wired by
`server/wiring.py`) and sends, `enforce` tells them and refuses (`EgressRefused`). A host
is listed when `outbound_hosts_allowlist` names it or when it is loopback. While
`outbound_hosts_implicit` is true it is also listed when a URL in an endpoint setting
(`server.settings.ENDPOINT_SETTINGS`) or the inference gateway's host list names it,
and, for a live source's call and only for one, when it is a host of a live source of
the same org whose spec is approved (`live_org`, `set_approved_hosts`).

A host `vet_host` accepts must also be public: it resolves, and every address it resolves
to is globally reachable (`ipaddress.is_global`, not multicast) once an IPv4 address
carried inside IPv6 (mapped, compatible, NAT64) is unwrapped. The caller connects to the
address vetted here, so a second lookup cannot swap in another. Tracker sources, task and
memory webhooks, a namespace's classifier and the repository-job egress proxy share this
gate.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import json
import logging
import os
import re
import socket
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import dns.asyncresolver
import dns.exception
import dns.resolver
import httpx

from server.core import retirement
from server.core.errors import EgressRefused, caller_text
from server.core.ttl_cache import TtlCache
from server.settings import ENDPOINT_SETTINGS, settings
from server.settings._env import decode_json_or_b64
from server.settings.catalog import ascii_host, outbound_entries, url_host

log = logging.getLogger(__name__)

# The NAT64 well-known prefix: its low 32 bits are the IPv4 address a packet reaches
_NAT64 = ipaddress.ip_network("64:ff9b::/96")

EgressMode = Literal["off", "report", "enforce"]
# schemas/migrations/274_egress_gate.sql: the first release whose every outbound client runs
# `egress_check`. `outbound_hosts_mode=enforce` waits until every live process runs it.
EGRESS_MIGRATION = 274
# schemas/migrations/321_egress_implicit_gate.sql: the first release that reads
# `outbound_hosts_implicit`. Its `false` waits until every live process runs it, and so
# does `enforce` beside it (`egress_gate_migration`): an older one keeps listing the hosts
# of the endpoint settings.
EGRESS_IMPLICIT_MIGRATION = 321

# not a setting: how long a changed endpoint setting's host may go unseen by the check
_ALLOW_TTL_S = 5.0
# A URL inside a setting's value: the whole value, an entry of a comma list, a JSON string.
_SETTING_URL = re.compile(r"https?://[^\s,\"'<>]+", re.IGNORECASE)
# The component a refusal names, by the role this process enrolled as.
_COMPONENTS = {"server": "web", "worker": "workers"}

RefusalObserver = Callable[[str, str, EgressMode], None]
_observers: list[RefusalObserver] = []


def add_refusal_observer(fn: RefusalObserver) -> None:
    """Call `fn(host, component, mode)` for each call to an unlisted host in report or
    enforce mode; a second registration of the same function is a no-op."""
    if fn not in _observers:
        _observers.append(fn)


def _ip_or_none(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        return None


def _normal(host: str) -> str:
    """`host` as the allowlist spells it (`ascii_host`, no brackets around an address)."""
    bare = (host or "").strip().strip("[]")
    try:
        return ascii_host(bare)
    except ValueError:  # IDNA cannot encode it: no entry can name it either
        return bare.lower()


@dataclass(frozen=True, slots=True)
class Allowlist:
    """Allowlist entries indexed for the check every outbound call makes."""

    entries: tuple[str, ...]
    names: frozenset[str]
    suffixes: frozenset[str]  # each with its leading dot
    networks: tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]

    @classmethod
    def of(cls, entries: Iterable[str]) -> Allowlist:
        """Entries spelled as `outbound_entry` spells them, or bare hosts."""
        kept = tuple(dict.fromkeys(filter(None, (e.strip().lower().rstrip(".") for e in entries))))
        names, suffixes, networks = set(), set(), []
        for e in kept:
            if e.startswith("."):
                suffixes.add(e)
                continue
            try:
                networks.append(ipaddress.ip_network(e.strip("[]"), strict=False))
            except ValueError:
                names.add(e)
        return cls(kept, frozenset(names), frozenset(suffixes), tuple(networks))

    def admits(self, host: str) -> bool:
        """Whether `host` (as `_normal` spells it) is an exact entry, under a `.suffix`
        entry (its apex too) or, as an address literal, inside a CIDR entry. A CIDR never
        admits a name, and nothing is a wildcard."""
        ip = _ip_or_none(host)
        if ip is not None:
            return any(ip in net for net in self.networks)
        if host in self.names:
            return True
        tail = "." + host
        while tail not in self.suffixes:
            cut = tail.find(".", 1)
            if cut < 0:
                return False
            tail = tail[cut:]
        return True


def egress_listed(host: str, allowlist: Sequence[str]) -> bool:
    """Whether `allowlist` admits `host` (`Allowlist.admits`)."""
    return Allowlist.of(allowlist).admits(_normal(host))


def _setting_urls(name: str, value: str) -> list[str]:
    """The URLs in a setting's value: in its text with JSON's escaped slash (`\\/`) read
    as `/`, or in the JSON a `*_json` setting holds base64-encoded (`decode_json_or_b64`)."""
    text = value.replace("\\/", "/")
    if "://" not in text and name.endswith("_json"):
        with contextlib.suppress(ValueError):  # no base64 JSON: the text is all there is
            text = json.dumps(decode_json_or_b64(value, name), ensure_ascii=False)
    return _SETTING_URL.findall(text)


def configured_hosts() -> frozenset[str]:
    """The host of every URL an endpoint setting holds (`ENDPOINT_SETTINGS`: a URL, a
    comma list of them, a JSON object or array naming them, raw or base64-encoded),
    defaults included, and the inference gateway's hosts: the deployment's own
    configuration names them."""
    found = set(settings.gateway_hosts())
    for name in ENDPOINT_SETTINGS:
        value = getattr(settings, name)
        if value:
            found.update(url_host(url) for url in _setting_urls(name, value))
    found.discard("")
    return frozenset(found)


# Keyed by outbound_hosts_implicit and outbound_hosts_allowlist, so a change of either is
# seen at once; a changed endpoint setting within `_ALLOW_TTL_S`. Sender threads (boto3,
# the credential refresh, the model download) check beside the event loop, and a TtlCache
# is not thread-safe.
_allow_cache: TtlCache[tuple[bool, str], Allowlist] = TtlCache(
    _ALLOW_TTL_S, name="egress.allowlist", maxsize=1
)
_allow_lock = threading.Lock()


def _allowlist() -> Allowlist:
    key = (settings.outbound_hosts_implicit, settings.outbound_hosts_allowlist)
    with _allow_lock:
        found = _allow_cache.get(key)
        if found is None:
            # Built from the flag and the list the key holds, neither read again: an entry
            # never lists more than its key says, whatever an override changes meanwhile.
            implicit, named = key
            listed = sorted(configured_hosts()) if implicit else ()
            found = Allowlist.of((*outbound_entries(named), *listed))
            _allow_cache.put(key, found)
    return found


def effective_allowlist() -> tuple[str, ...]:
    """outbound_hosts_allowlist and, while `outbound_hosts_implicit` is true, the hosts of
    the configured endpoints (`configured_hosts`), as `Allowlist.of` keeps them."""
    return _allowlist().entries


def egress_gate_migration() -> int:
    """The migration every live process must run to check outbound hosts as this one
    does: the check's, or with `outbound_hosts_implicit` false in force here (stored, or
    from this process's startup settings) the one that reads that setting, since a
    process before it still lists the hosts of the endpoint settings. The save of
    `enforce` and the egress state both wait for it."""
    if settings.outbound_hosts_implicit:
        return EGRESS_MIGRATION
    return EGRESS_IMPLICIT_MIGRATION


def process_component() -> str:
    """What a refusal names as its sender: `web` for a server, `workers` for the worker
    process, `cli` for any other process (a command, the router)."""
    return _COMPONENTS.get(retirement.get_gate().role, "cli")


def is_loopback_host(host: str) -> bool:
    """`localhost` or a loopback address (127.0.0.0/8, ::1, IPv4-mapped too), bracketed or
    not: a bind address, a peer or a URL host that never leaves this machine. A name under
    `localhost` is not one: a resolver may send it upstream."""
    h = host.strip().strip("[]").lower()
    if h == "localhost":
        return True
    ip = _ip_or_none(h)
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return ip is not None and ip.is_loopback


# Per org, the hosts of its live sources whose spec is approved, as `_normal` spells them.
# Replaced whole, never changed in place, so a reader holds one snapshot or the next.
# Empty until the first read of them: none of them is listed before it.
_approved: Mapping[str, frozenset[str]] = {}


def set_approved_hosts(by_org: Mapping[str, Iterable[str]]) -> None:
    """Replace every org's approved live source hosts with what one read of them found."""
    global _approved
    _approved = {org: frozenset(map(_normal, found)) for org, found in by_org.items()}


def note_approved_hosts(org: str, found: Iterable[str]) -> None:
    """Add the hosts of a live source of `org` whose spec this process approved: this
    process lists them at once, every other one at its next read."""
    global _approved
    held = _approved.get(org, frozenset())
    _approved = {**_approved, org: held.union(map(_normal, found))}


def _listed(h: str, live_org: str) -> bool:
    """Whether a call to `h` (as `_normal` spells it) may go: loopback, admitted by the
    allowlist or, for a live source's call for `live_org` while `outbound_hosts_implicit`
    is true, an approved host of that org."""
    return (
        is_loopback_host(h)
        or _allowlist().admits(h)
        or (
            bool(live_org) and settings.outbound_hosts_implicit and h in _approved.get(live_org, ())
        )
    )


def unlisted_hosts(found: Iterable[str], *, live_org: str) -> list[str]:
    """The hosts of `found` that a live source's call for `live_org` reaches only while
    `outbound_hosts_mode` is not `enforce`, as the allowlist spells them, sorted, once each."""
    return sorted({h for h in map(_normal, found) if h and not _listed(h, live_org)})


# What a live source's refusal adds: a namespace admin registers the source, and only a
# platform admin can list its host.
_LIVE_REFUSAL = (
    "; a platform admin adds it with `loom settings set outbound_hosts_allowlist` or on "
    "Deployment settings (search outbound_hosts_allowlist): approving a live source adds "
    "no host while enforce is on"
)


def egress_check(host: str, *, component: str = "", live_org: str = "") -> str:
    """ "" when a call to `host` may go; in enforce mode, the refusal sentence for a host
    the allowlist does not admit. In report and enforce mode an unlisted host is told to
    the refusal observers, with `component` (this process's, by default). `live_org`: the
    org a live source's call is for, whose approved live source hosts are listed for it
    and for no other call, while `outbound_hosts_implicit` is true."""
    mode: EgressMode = settings.outbound_hosts_mode
    if mode == "off":
        return ""
    h = _normal(host)
    if not h or _listed(h, live_org):
        return ""
    who = component or process_component()
    for fn in tuple(_observers):
        try:
            fn(h, who, mode)
        except Exception as e:  # noqa: BLE001 — telemetry must never decide a send
            log.warning("egress: a refusal observer failed: %s", type(e).__name__)
    if mode == "report":
        return ""
    refused = f"{h} is not on the outbound host allowlist (outbound_hosts_mode=enforce)"
    return refused + _LIVE_REFUSAL if live_org else refused


async def egress_hook(request: httpx.Request) -> None:
    """An httpx request hook: `EgressRefused` for a request `egress_check` refuses, before
    any byte is sent. A pinned send (the `sni_hostname` extension) is not checked again:
    `vet_host` checked its name before the address was pinned."""
    if request.extensions.get("sni_hostname"):
        return
    refused = egress_check(request.url.raw_host.decode("ascii"))
    if refused:
        raise EgressRefused(refused)


def egress_hooks(
    hooks: Mapping[str, Sequence[Callable[..., Any]]] | None = None,
) -> dict[str, list[Callable[..., Any]]]:
    """httpx `event_hooks` with `egress_hook` ahead of `hooks`' request hooks: a refused
    request reaches no other hook, so no key, identity header or budget goes with it."""
    given = hooks or {}
    return {
        "request": [egress_hook, *given.get("request", ())],
        "response": [*given.get("response", ())],
    }


def egress_client(**kwargs: Any) -> httpx.AsyncClient:
    """An `httpx.AsyncClient` with `egress_hook` first (`egress_hooks`): the constructor of a
    client of its own (its transport, TLS or redirect rule) for a core module, which cannot
    import `server.clients`. `server.clients._http.new_client` is this."""
    return httpx.AsyncClient(**kwargs | {"event_hooks": egress_hooks(kwargs.get("event_hooks"))})


def guard_boto_client(client: Any) -> Any:
    """`client` (a boto3 client) with each request's host checked by `egress_check` before
    it is sent: a refusal raises `EgressRefused`, which botocore neither retries nor wraps."""
    client.meta.events.register("before-send", _boto_before_send)
    return client


def _boto_before_send(request: Any, **_: Any) -> None:
    refused = egress_check(url_host(request.url))
    if refused:
        raise EgressRefused(refused)


def _embedded_ipv4(
    ip: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    """The IPv4 address an IPv6 one carries (mapped `::ffff:a.b.c.d`,
    compatible `::a.b.c.d`, NAT64 `64:ff9b::a.b.c.d`), else `ip` itself."""
    if not isinstance(ip, ipaddress.IPv6Address):
        return ip
    if ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    if ip in _NAT64 or (int(ip) >> 32 == 0 and int(ip) > 1):
        return ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    return ip


def _is_public(address: str) -> bool:
    ip = _embedded_ipv4(ipaddress.ip_address(address))
    return bool(ip.is_global) and not ip.is_multicast


# Link-local and instance-metadata addresses: never reached, listed or not.
_NEVER = (
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("fd00:ec2::254/128"),
    ipaddress.ip_network("100.100.100.200/32"),
)
# The private ranges a listed host may resolve to: RFC 1918 and unique local addresses.
_PRIVATE = (
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("fc00::/7"),
)


def _never(address: str) -> bool:
    ip = _embedded_ipv4(ipaddress.ip_address(address))
    return ip.is_link_local or any(ip.version == n.version and ip in n for n in _NEVER)


def _is_listed_private(address: str) -> bool:
    """A loopback address, or one of an RFC 1918 or unique local range."""
    ip = _embedded_ipv4(ipaddress.ip_address(address))
    return ip.is_loopback or any(ip.version == n.version and ip in n for n in _PRIVATE)


def _resolve(host: str) -> list[str]:
    """The addresses `host` resolves to, in the resolver's order of preference."""
    infos = socket.getaddrinfo(host, None)
    return list(dict.fromkeys(str(i[4][0]) for i in infos))


_RESOLV_CONF = "/etc/resolv.conf"
# The in-loop resolver, with the resolv.conf modification time it was read at.
_resolver: tuple[int, dns.asyncresolver.Resolver] | None = None


def _async_resolver() -> dns.asyncresolver.Resolver:
    """The system's resolv.conf as an in-loop resolver, read again when the file
    changes (a container's DNS server can move without a restart)."""
    global _resolver
    try:
        changed = os.stat(_RESOLV_CONF).st_mtime_ns
    except OSError:
        changed = -1  # no file: dnspython refuses to build one, and the lookup fails closed
    if _resolver is None or _resolver[0] != changed:
        _resolver = (changed, dns.asyncresolver.Resolver(_RESOLV_CONF))
    return _resolver[1]


async def _resolve_in_loop(host: str) -> list[str]:
    """The A then AAAA addresses of `host`, looked up on the event loop from the
    system's resolv.conf nameservers: cancelling the wait ends the lookup, and no
    thread is left behind. Not /etc/hosts or nsswitch, and no search domains (a
    single-label name does not resolve); an address literal is itself."""
    try:
        return [str(ipaddress.ip_address(host))]
    except ValueError:
        pass
    resolver = _async_resolver()
    answers = await asyncio.gather(
        *(resolver.resolve(host, kind, raise_on_no_answer=False) for kind in ("A", "AAAA")),
        return_exceptions=True,
    )
    addrs: list[str] = []
    failed: list[BaseException] = []
    for answer in answers:
        if isinstance(answer, BaseException):
            failed.append(answer)
        else:
            addrs.extend(record.to_text() for record in answer)
    if not addrs and failed:
        raise failed[0]
    return list(dict.fromkeys(addrs))


class DnsError(OSError):
    """A lookup no nameserver answered, within its time or at all."""


async def txt_records(name: str, *, timeout_s: float) -> list[str]:
    """The TXT records published at `name`, each one's strings joined, looked up on the
    event loop as `_resolve_in_loop` looks up addresses; [] when the name or its TXT
    records do not exist. `DnsError` when no nameserver answers within `timeout_s`."""
    try:
        answer = await _async_resolver().resolve(
            name, "TXT", lifetime=timeout_s, raise_on_no_answer=False
        )
    except dns.resolver.NXDOMAIN:
        return []
    except dns.exception.DNSException as e:
        raise DnsError(f"the TXT lookup of {name} failed: {caller_text(e)}") from e
    return [b"".join(record.strings).decode("utf-8", "replace") for record in answer]


async def vet_host(
    host: str,
    *,
    allow_private: bool = False,
    name_address: bool = True,
    private_listed: bool = False,
    live_org: str = "",
) -> tuple[str, str]:
    """(refusal, address): refusal is "" when the host is acceptable, else one
    sentence saying why not; address is the validated one to connect to ("" when
    refused, or when `allow_private` (a dev stack) uses the name as given).
    `name_address=False` keeps the resolved address out of the refusal, for a
    caller whose refusal reaches someone who should not learn it. The host is looked
    up on the event loop (`_resolve_in_loop`), not in a thread: the names are a
    caller's, and a lookup cut by the caller's deadline holds nothing after it. An
    `allow_private` host is looked up by the system's resolver, /etc/hosts and
    search domains included: the operator listed it. A `private_listed` host (an operator
    listed it too) is looked up on the event loop like a public one, and every address
    may also be loopback or of an RFC 1918 or unique local range, never link-local or an
    instance-metadata address, which its refusal says. Every host passes `egress_check`
    first, before any lookup: the private-host list is not the outbound host allowlist.
    `live_org` is `egress_check`'s, for a live source's host. The first address is
    returned, so the caller pins it."""
    h = (host or "").strip()
    if not h:
        return "host is required", ""
    refused = egress_check(h, live_org=live_org)
    if refused:
        return refused, ""
    try:
        if allow_private:
            addrs = await asyncio.to_thread(_resolve, h)
        else:
            addrs = await _resolve_in_loop(h)
    except Exception as e:  # noqa: BLE001 — a name that does not resolve
        return f"{h} does not resolve ({type(e).__name__})", ""
    if not addrs:
        return f"{h} does not resolve", ""
    if allow_private:
        return "", ""
    for a in addrs:
        try:
            never = private_listed and _never(a)
            public = _is_public(a) or (private_listed and _is_listed_private(a))
        except ValueError:
            if name_address:
                return f"{h} resolved to {a!r}, not an address", ""
            return f"{h} did not resolve to an IP address", ""
        if never:
            return f"{h} resolves to a link-local or metadata address; Loom never reaches it", ""
        if not public:
            named = f" to {a}," if name_address else " to"
            return (
                f"{h} resolves{named} a private or local address; loom reaches only public hosts"
            ), ""
    return "", addrs[0]
