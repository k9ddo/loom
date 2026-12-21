"""The outbound host allowlist: what an entry may be, what it admits, which hosts the
deployment's own settings list, what `egress_check` does in each mode, and what is left
listed with `outbound_hosts_implicit` off: the allowlist and loopback."""

from __future__ import annotations

import base64
import json
import re
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import pytest
from pydantic import ValidationError

from server.core import hosts, ttl_cache
from server.settings import ENDPOINT_SETTINGS, Settings, settings
from server.settings.catalog import OUTBOUND_HOSTS_MAX, outbound_entries, outbound_entry
from tests.unit.clock_fake import ManualClock

Seen = list[tuple[str, str, str]]


@pytest.fixture
def seen(monkeypatch: pytest.MonkeyPatch) -> Iterator[Seen]:
    """The refusal observers replaced by one that records each call; the allowlist built
    afresh for each test."""
    calls: Seen = []
    monkeypatch.setattr(hosts, "_observers", [lambda h, c, m: calls.append((h, c, m))])
    hosts._allow_cache.clear()
    yield calls
    hosts._allow_cache.clear()


def _mode(
    monkeypatch: pytest.MonkeyPatch, mode: str, allowlist: str = "", *, implicit: bool = True
) -> None:
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", allowlist)
    monkeypatch.setattr(settings, "outbound_hosts_mode", mode)
    monkeypatch.setattr(settings, "outbound_hosts_implicit", implicit)


# ------------------------------------------------------------------ entries


@pytest.mark.parametrize(
    ("entry", "spelled"),
    [
        ("API.Example.COM.", "api.example.com"),
        (".Example.com", ".example.com"),
        ("bücher.example", "xn--bcher-kva.example"),
        ("198.51.100.0/24", "198.51.100.0/24"),
        ("198.51.100.77/24", "198.51.100.0/24"),
        ("198.51.100.4", "198.51.100.4/32"),
        ("2001:db8::1", "2001:db8::1/128"),
        ("2001:db8::/32", "2001:db8::/32"),
    ],
)
def test_an_entry_is_spelled_as_the_check_compares_it(entry: str, spelled: str) -> None:
    assert outbound_entry(entry) == spelled


@pytest.mark.parametrize(
    "entry",
    [
        "*",
        "*.example.com",
        ".com",
        "0.0.0.0/0",
        "::/0",
        "10.0.0.0/33",
        "example.com/path",
        "https://example.com",
        "example.com:443",
        "[2001:db8::1]",
    ],
)
def test_an_entry_that_is_no_host_suffix_or_range_is_refused(entry: str) -> None:
    with pytest.raises(ValueError, match="outbound_hosts_allowlist"):
        outbound_entry(entry)


def test_the_setting_refuses_a_bad_entry_and_a_list_past_its_bound() -> None:
    with pytest.raises(ValidationError, match="outbound_hosts_allowlist"):
        Settings.validated({"outbound_hosts_allowlist": "api.example.com, *"})
    too_many = ",".join(f"h{i}.example.com" for i in range(OUTBOUND_HOSTS_MAX + 1))
    with pytest.raises(ValidationError, match=f"at most {OUTBOUND_HOSTS_MAX}"):
        Settings.validated({"outbound_hosts_allowlist": too_many})


def test_enforce_with_no_list_is_refused_and_report_is_not() -> None:
    with pytest.raises(ValidationError, match="needs outbound_hosts_allowlist") as refused:
        Settings.validated({"outbound_hosts_mode": "enforce"})
    # The refusal names both routes: a list, or the implicit listing off.
    said = str(refused.value)
    assert "use report to see which hosts are called" in said
    assert "set outbound_hosts_implicit=false to admit the allowlist and loopback only" in said
    assert Settings.validated({"outbound_hosts_mode": "report"}).outbound_hosts_mode == "report"
    s = Settings.validated(
        {"outbound_hosts_mode": "ENFORCE", "outbound_hosts_allowlist": ".example.com"}
    )
    assert s.outbound_hosts_mode == "enforce"
    assert outbound_entries(s.outbound_hosts_allowlist) == (".example.com",)
    # A list of separators alone names no host.
    with pytest.raises(ValidationError, match="needs outbound_hosts_allowlist"):
        Settings.validated({"outbound_hosts_mode": "enforce", "outbound_hosts_allowlist": " , "})


def test_enforce_with_the_implicit_listing_off_loads_with_no_list() -> None:
    """Loopback only is an empty list with the listing off; the listing on still needs one."""
    s = Settings.validated({"outbound_hosts_mode": "enforce", "outbound_hosts_implicit": "false"})
    assert (s.outbound_hosts_mode, s.outbound_hosts_implicit) == ("enforce", False)
    assert outbound_entries(s.outbound_hosts_allowlist) == ()
    listed = Settings.validated(
        {
            "outbound_hosts_mode": "enforce",
            "outbound_hosts_implicit": False,
            "outbound_hosts_allowlist": "extractor",
        }
    )
    assert outbound_entries(listed.outbound_hosts_allowlist) == ("extractor",)
    with pytest.raises(ValidationError, match="needs outbound_hosts_allowlist"):
        Settings.validated({"outbound_hosts_mode": "enforce", "outbound_hosts_implicit": True})


# ------------------------------------------------------------------ matching


ENTRIES = ["api.example.com", ".acme.example", "198.51.100.0/24", "192.0.2.7/32", "2001:db8::/32"]


@pytest.mark.parametrize(
    ("host", "listed"),
    [
        ("api.example.com", True),
        ("API.example.com.", True),
        ("www.example.com", False),
        ("example.com", False),
        ("acme.example", True),
        ("a.b.acme.example", True),
        ("evilacme.example", False),
        ("acme.example.evil.test", False),
        ("198.51.100.9", True),
        ("198.51.101.1", False),
        ("192.0.2.7", True),
        ("[2001:db8::5]", True),
        ("2001:db9::5", False),
        ("", False),
    ],
)
def test_an_entry_admits_its_host_its_domain_or_its_range(host: str, listed: bool) -> None:
    assert hosts.egress_listed(host, ENTRIES) is listed


def test_a_range_never_admits_a_name() -> None:
    assert not hosts.egress_listed("198.51.100.1.nip.example", ["198.51.100.0/24"])


def test_configured_endpoints_and_gateway_hosts_are_listed(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.acme.example")
    monkeypatch.setattr(settings, "embedding_base_url", "https://embed.acme.example:8443/v1")
    found = hosts.configured_hosts()
    assert {"gateway.acme.example", "embed.acme.example"} <= found
    allow = hosts.effective_allowlist()
    assert "embed.acme.example" in allow and "gateway.acme.example" in allow


def test_every_default_endpoint_is_listed() -> None:
    """A fresh deployment's own defaults (a provider's base URL) never read as unlisted."""
    defaults = Settings.validated({})
    for name, field in type(defaults).model_fields.items():
        value = field.default
        if isinstance(value, str) and value.startswith(("http://", "https://")):
            host = hosts.url_host(value)
            assert host in hosts.configured_hosts(), name


def test_a_url_in_a_setting_loom_never_calls_lists_nothing(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A browser origin, a redirect target or Loom's own address is no destination: listing
    its host would let a webhook or a tracker reach it past the operator's list."""
    monkeypatch.setattr(settings, "cors_origins", "https://app.acme.example")
    monkeypatch.setattr(settings, "dashboard_redirect_url", "https://portal.acme.example/")
    monkeypatch.setattr(settings, "public_base_url", "https://loom.acme.example")
    found = hosts.configured_hosts()
    assert not {"app.acme.example", "portal.acme.example", "loom.acme.example"} & found
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check("app.acme.example")


# Settings whose name says they hold a URL that no checked sender calls.
_NOT_CALLED = {
    "cors_origins": "browser origins",
    "dashboard_redirect_url": "where a browser is redirected",
    "public_base_url": "Loom's own address",
    "oauth_issuer": "Loom's own issuer",
    "jwt_issuer": "the issuer Loom stamps",
    "jwt_trusted_issuers": "issuer names a token may carry, never fetched",
    "otel_excluded_urls": "path patterns",
    "otel_exporter_otlp_endpoint": "the telemetry exporter, left to network rules",
    "smtp_url": "the mail relay, left to network rules",
}
_URL_NAMED = re.compile(r"_(url|urls|endpoint|endpoints_json|issuer|issuers|issuers_json|origins)$")


def test_every_setting_named_for_a_url_is_an_endpoint_or_never_called() -> None:
    """A new URL setting is listed implicitly only once `ENDPOINT_SETTINGS` names it."""
    fields = Settings.model_fields
    assert ENDPOINT_SETTINGS <= fields.keys() and _NOT_CALLED.keys() <= fields.keys()
    assert not ENDPOINT_SETTINGS & _NOT_CALLED.keys()
    unsorted = {
        name
        for name in fields
        if _URL_NAMED.search(name) and name not in ENDPOINT_SETTINGS | _NOT_CALLED.keys()
    }
    assert unsorted == set(), "add each to ENDPOINT_SETTINGS or to _NOT_CALLED"


def test_a_changed_list_is_seen_at_once(seen: Seen, monkeypatch: pytest.MonkeyPatch) -> None:
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check("api.example.com") == ""
    assert hosts.egress_check("other.example.com")
    _mode(monkeypatch, "enforce", "api.example.com,other.example.com")
    assert hosts.egress_check("other.example.com") == ""


def test_a_changed_endpoint_setting_is_seen_once_the_ttl_ends(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(ttl_cache.time, "monotonic", clock.monotonic)
    _mode(monkeypatch, "enforce", "api.example.com")
    monkeypatch.setattr(settings, "embedding_base_url", "https://embed-a.acme.example/v1")
    assert hosts.egress_check("embed-a.acme.example") == ""
    monkeypatch.setattr(settings, "embedding_base_url", "https://embed-b.acme.example/v1")
    clock.advance(hosts._ALLOW_TTL_S / 2)
    assert hosts.egress_check("embed-b.acme.example")
    clock.advance(hosts._ALLOW_TTL_S / 2)
    assert hosts.egress_check("embed-b.acme.example") == ""
    assert hosts.egress_check("embed-a.acme.example")


def test_a_url_in_base64_or_escaped_json_is_listed(monkeypatch: pytest.MonkeyPatch) -> None:
    """`*_json` settings may hold base64-encoded JSON, and JSON may escape a slash."""
    issuers = {
        "https://id.acme.example": {"orgs": ["acme"], "jwks_url": "https://keys.acme.example/jwks"}
    }
    encoded = base64.b64encode(json.dumps(issuers).encode()).decode()
    monkeypatch.setattr(settings, "jwt_end_user_issuers_json", encoded)
    monkeypatch.setattr(
        settings, "rerank_endpoints_json", '{"main": "https:\\/\\/rerank.acme.example\\/v1"}'
    )
    assert {"id.acme.example", "keys.acme.example", "rerank.acme.example"} <= (
        hosts.configured_hosts()
    )


def test_sender_threads_share_one_build_of_the_allowlist(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """boto3, the credential refresh and the model download check from their own threads:
    one builds the allowlist while the others wait for it, so no two touch the cache at
    once."""
    builds: list[int] = []

    def configured() -> frozenset[str]:
        builds.append(1)
        time.sleep(0.05)
        return frozenset()

    monkeypatch.setattr(hosts, "configured_hosts", configured)
    _mode(monkeypatch, "enforce", "api.example.com")
    with ThreadPoolExecutor(max_workers=8) as pool:
        answers = list(pool.map(lambda _: hosts.egress_check("api.example.com"), range(8)))
    assert answers == [""] * 8 and len(builds) == 1


# ------------------------------------------------------------------ the implicit listing off


@pytest.mark.parametrize(
    ("setting", "host"),
    [("openai_base_url", "api.openai.com"), ("anthropic_base_url", "api.anthropic.com")],
)
def test_with_the_listing_off_a_default_endpoint_host_is_refused_and_told(
    setting: str, host: str, seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The hosts every deployment's defaults name are admitted with the listing on and
    refused with it off, under an empty allowlist."""
    monkeypatch.setattr(settings, setting, Settings.model_fields[setting].default)
    assert hosts.url_host(getattr(settings, setting)) == host
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check(host) == "" and seen == []
    _mode(monkeypatch, "enforce", implicit=False)
    assert hosts.egress_check(host, component="web") == (
        f"{host} is not on the outbound host allowlist (outbound_hosts_mode=enforce)"
    )
    assert seen == [(host, "web", "enforce")]


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "::1", "[::1]", "::ffff:127.0.0.1"])
def test_with_the_listing_off_a_loopback_send_goes(
    host: str, seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    _mode(monkeypatch, "enforce", implicit=False)
    assert hosts.egress_check(host) == ""
    assert seen == []


def test_with_the_listing_off_only_the_allowlist_is_listed(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An endpoint setting's host, an inference gateway host and an operator repository's
    remote host need an entry like any other host; an entry admits as with the listing on."""
    monkeypatch.setattr(settings, "embedding_base_url", "https://embed.acme.example:8443/v1")
    monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.acme.example")
    monkeypatch.setattr(settings, "code_git_remote", "https://git.acme.example/acme/w.git")
    unlisted = ["embed.acme.example", "gateway.acme.example", "git.acme.example"]
    _mode(monkeypatch, "enforce", "extractor, .listed.example", implicit=False)
    assert set(unlisted) <= hosts.configured_hosts()
    assert hosts.effective_allowlist() == ("extractor", ".listed.example")
    for host in ("extractor", "api.listed.example", "listed.example"):
        assert hosts.egress_check(host) == ""
    assert seen == []
    for host in unlisted:
        assert hosts.egress_check(host).startswith(f"{host} is not on the outbound host")
    assert [h for h, _, _ in seen] == unlisted
    # The same settings with the listing on admit each of them.
    _mode(monkeypatch, "enforce", "extractor, .listed.example")
    assert [hosts.egress_check(host) for host in unlisted] == ["", "", ""]


@pytest.mark.parametrize("name", sorted(ENDPOINT_SETTINGS))
def test_with_the_listing_off_no_endpoint_setting_lists_its_host(
    name: str, seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each endpoint setting by name: its host is listed while the listing is on and not
    once it is off, so a setting added to `ENDPOINT_SETTINGS` cannot widen loopback only."""
    host = f"{name.replace('_', '-')}.acme.example"
    monkeypatch.setattr(settings, name, f"https://{host}/v1")
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check(host) == ""
    _mode(monkeypatch, "enforce", "api.example.com", implicit=False)
    assert hosts.egress_check(host)
    assert seen == [(host, hosts.process_component(), "enforce")]


def test_under_report_with_the_listing_off_an_endpoint_host_is_reported_and_sent(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What an operator reads before enforce: every host the deployment calls that the
    allowlist does not name yet."""
    monkeypatch.setattr(settings, "embedding_base_url", "https://embed.acme.example/v1")
    _mode(monkeypatch, "report", "api.example.com")
    assert hosts.egress_check("embed.acme.example", component="web") == "" and seen == []
    _mode(monkeypatch, "report", "api.example.com", implicit=False)
    assert hosts.egress_check("embed.acme.example", component="web") == ""
    assert hosts.egress_check("api.example.com", component="web") == ""
    assert seen == [("embed.acme.example", "web", "report")]


def test_a_changed_listing_is_seen_at_the_next_check(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The flag is part of the allowlist's cache key: neither turn waits for the cached
    list's lifetime, on a clock that never moves."""
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(ttl_cache.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(settings, "embedding_base_url", "https://embed.acme.example/v1")
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check("embed.acme.example") == ""
    _mode(monkeypatch, "enforce", "api.example.com", implicit=False)
    assert hosts.egress_check("embed.acme.example")
    assert hosts.egress_check("api.example.com") == ""
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check("embed.acme.example") == ""


@pytest.mark.parametrize("implicit", [True, False])
def test_an_entry_holds_the_list_its_key_names_when_the_list_changes_meanwhile(
    implicit: bool, seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A sender thread reads the list for its key, an override replaces the list, and the
    thread then builds the entry: from the key, so when the first list is back within the
    cached entry's lifetime its entry admits no host of the second."""
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(ttl_cache.time, "monotonic", clock.monotonic)
    _mode(monkeypatch, "enforce", "first.example", implicit=implicit)

    class _Replaced:
        """The allowlist's lock, taken once an override replaced the list."""

        def __enter__(self) -> None:
            monkeypatch.setattr(settings, "outbound_hosts_allowlist", "second.example")

        def __exit__(self, *exc: object) -> None:
            return None

    with monkeypatch.context() as racing:
        racing.setattr(hosts, "_allow_lock", _Replaced())
        assert "second.example" not in hosts.effective_allowlist()
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "first.example")
    assert hosts.egress_check("first.example") == ""
    assert hosts.egress_check("second.example")


# ------------------------------------------------------------------ the check


def test_off_checks_nothing(seen: Seen, monkeypatch: pytest.MonkeyPatch) -> None:
    _mode(monkeypatch, "off")
    assert hosts.egress_check("unlisted.example.com") == ""
    assert seen == []


def test_report_tells_the_observers_and_lets_the_call_go(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    _mode(monkeypatch, "report", "api.example.com")
    assert hosts.egress_check("Unlisted.Example.com", component="workers") == ""
    assert hosts.egress_check("api.example.com") == ""
    assert seen == [("unlisted.example.com", "workers", "report")]


def test_enforce_refuses_with_a_sentence_naming_the_host(
    seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    _mode(monkeypatch, "enforce", "api.example.com")
    refused = hosts.egress_check("unlisted.example.com", component="web")
    assert refused == (
        "unlisted.example.com is not on the outbound host allowlist (outbound_hosts_mode=enforce)"
    )
    assert seen == [("unlisted.example.com", "web", "enforce")]


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1", "::1", "[::1]", "::ffff:127.0.0.1"])
def test_a_loopback_host_is_never_checked(
    host: str, seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check(host) == ""
    assert seen == []


@pytest.mark.parametrize("host", ["api.localhost", "64:ff9b::7f00:1"])
def test_a_name_under_localhost_and_a_translated_loopback_are_checked(
    host: str, seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A resolver may send a `.localhost` name upstream, and a NAT64 address leaves the host."""
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check(host)
    assert [h for h, _, _ in seen] == [host]


def test_a_failing_observer_never_decides_the_call(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(host: str, component: str, mode: str) -> None:
        raise RuntimeError("telemetry down")

    monkeypatch.setattr(hosts, "_observers", [broken])
    hosts._allow_cache.clear()
    _mode(monkeypatch, "report", "api.example.com")
    assert hosts.egress_check("unlisted.example.com") == ""
    _mode(monkeypatch, "enforce", "api.example.com")
    assert hosts.egress_check("unlisted.example.com")


@pytest.mark.parametrize(("role", "component"), [("server", "web"), ("worker", "workers")])
def test_the_component_defaults_to_the_process_role(
    role: str, component: str, seen: Seen, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Gate:
        pass

    gate = Gate()
    gate.role = role  # type: ignore[attr-defined]
    monkeypatch.setattr(hosts.retirement, "get_gate", lambda: gate)
    _mode(monkeypatch, "report", "api.example.com")
    hosts.egress_check("unlisted.example.com")
    assert seen == [("unlisted.example.com", component, "report")]


def test_an_observer_registers_once() -> None:
    def fn(host: str, component: str, mode: str) -> None:
        pass

    before = list(hosts._observers)
    try:
        hosts.add_refusal_observer(fn)
        hosts.add_refusal_observer(fn)
        assert hosts._observers.count(fn) == 1
    finally:
        hosts._observers[:] = before
