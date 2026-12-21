"""The senders that are no httpx client check the outbound host allowlist before they
connect: `vet_host` (and the webhook, tracker and classifier paths that share it) before
any lookup, a guarded boto3 client before each send, the model download and the cloud
credential refresh before they open a connection."""

from __future__ import annotations

import hashlib
import io
import urllib.request
import urllib.response
from collections.abc import Iterator
from email.message import Message
from typing import Any

import pytest

from server.core import hosts, webhooks
from server.core.errors import EgressRefused
from server.settings import settings
from tests.unit import _hosts
from tests.unit.no_egress import no_sockets

REFUSED = "unlisted.example.com is not on the outbound host allowlist (outbound_hosts_mode=enforce)"


@pytest.fixture
def enforce(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    seen: list[str] = []
    monkeypatch.setattr(hosts, "_observers", [lambda h, c, m: seen.append(h)])
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "hooks.example.com")
    monkeypatch.setattr(settings, "outbound_hosts_mode", "enforce")
    hosts._allow_cache.clear()
    yield seen
    hosts._allow_cache.clear()


@pytest.mark.asyncio
async def test_vet_host_refuses_an_unlisted_host_before_any_lookup(enforce: list[str]) -> None:
    with no_sockets():
        assert await hosts.vet_host("unlisted.example.com") == (REFUSED, "")
        assert await hosts.vet_host("unlisted.example.com", allow_private=True) == (REFUSED, "")
    assert enforce == ["unlisted.example.com", "unlisted.example.com"]


@pytest.mark.asyncio
async def test_vet_host_still_checks_a_listed_host_is_public(
    enforce: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _hosts.resolves(monkeypatch, lambda host: ["10.0.0.5"])
    refusal, address = await hosts.vet_host("hooks.example.com")
    assert "private or local address" in refusal and address == ""
    _hosts.resolves(monkeypatch, lambda host: ["93.184.216.34"])
    assert await hosts.vet_host("hooks.example.com") == ("", "93.184.216.34")
    assert enforce == []


@pytest.mark.asyncio
async def test_report_mode_looks_the_host_up_and_tells_the_observers(
    enforce: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    _hosts.resolves(monkeypatch, lambda host: ["93.184.216.34"])
    assert await hosts.vet_host("unlisted.example.com") == ("", "93.184.216.34")
    assert enforce == ["unlisted.example.com"]


@pytest.mark.asyncio
async def test_a_webhook_url_on_an_unlisted_host_is_refused_at_its_check(
    enforce: list[str],
) -> None:
    """A webhook's registration and each delivery run `pinned_target`."""
    with no_sockets():
        refusal, *_ = await webhooks.pinned_target("https://unlisted.example.com/hook")
        delivery = await webhooks.post(
            None, "https://unlisted.example.com/hook", {}, b"{}", ack_timeout_seconds=5
        )
    assert refusal == REFUSED
    assert not delivery.ok and delivery.error == f"refused: {REFUSED}"


class _Events:
    def __init__(self) -> None:
        self.handlers: dict[str, Any] = {}

    def register(self, event: str, handler: Any) -> None:
        self.handlers[event] = handler


class _BotoClient:
    def __init__(self) -> None:
        self.meta = type("Meta", (), {"events": _Events()})()


class _Request:
    def __init__(self, url: str) -> None:
        self.url = url


def test_a_guarded_boto3_client_checks_each_send(enforce: list[str]) -> None:
    client = hosts.guard_boto_client(_BotoClient())
    before_send = client.meta.events.handlers["before-send"]
    assert before_send(request=_Request("https://hooks.example.com/bucket/key")) is None
    with pytest.raises(EgressRefused, match="unlisted.example.com"):
        before_send(request=_Request("https://unlisted.example.com/bucket/key"))


def test_a_real_boto3_client_is_refused_before_it_connects(enforce: list[str]) -> None:
    boto3 = pytest.importorskip("boto3")
    session = boto3.session.Session(
        aws_access_key_id="AKIDEXAMPLE", aws_secret_access_key="secret", region_name="us-east-1"
    )
    client = hosts.guard_boto_client(
        session.client("s3", endpoint_url="https://unlisted.example.com")
    )
    with no_sockets(), pytest.raises(EgressRefused):
        client.list_buckets()


def test_a_bucket_request_goes_to_the_host_the_endpoint_setting_lists(
    enforce: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """With an endpoint setting, botocore addresses a bucket by path on the endpoint's own
    host, which the setting lists; with none, it sends to the bucket's AWS host, which no
    setting names."""
    boto3 = pytest.importorskip("boto3")
    monkeypatch.setattr(settings, "document_s3_endpoint_url", "https://objects.acme.example")
    hosts._allow_cache.clear()
    sent: list[str] = []

    class Sent(Exception):
        pass

    def would_send(request: Any, **_: Any) -> None:  # after the guard: the send it let go
        sent.append(request.url)
        raise Sent

    session = boto3.session.Session(
        aws_access_key_id="AKIDEXAMPLE", aws_secret_access_key="secret", region_name="eu-west-1"
    )
    endpoint = hosts.guard_boto_client(
        session.client("s3", endpoint_url=settings.document_s3_endpoint_url)
    )
    endpoint.meta.events.register("before-send", would_send)
    with no_sockets():
        with pytest.raises(Sent):
            endpoint.put_object(Bucket="acme-docs", Key="k", Body=b"x")
        with pytest.raises(Sent):
            endpoint.get_object(Bucket="acme-docs", Key="k")
    assert sent == ["https://objects.acme.example/acme-docs/k"] * 2 and enforce == []
    # With the implicit listing off the endpoint setting lists nothing.
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    with no_sockets(), pytest.raises(EgressRefused, match=r"^objects\.acme\.example is not"):
        endpoint.get_object(Bucket="acme-docs", Key="k")
    assert len(sent) == 2 and enforce == ["objects.acme.example"]
    monkeypatch.setattr(settings, "outbound_hosts_implicit", True)
    enforce.clear()
    aws = hosts.guard_boto_client(session.client("s3"))
    with no_sockets(), pytest.raises(EgressRefused, match=r"^acme-docs\.s3\.eu-west-1\."):
        aws.put_object(Bucket="acme-docs", Key="k", Body=b"x")
    assert enforce == ["acme-docs.s3.eu-west-1.amazonaws.com"]


class _Hub(urllib.request.HTTPSHandler):
    """The model hub redirects each file to its file host, which answers it; `asked`
    holds each URL either was asked for."""

    def __init__(self) -> None:
        super().__init__()
        self.asked: list[str] = []

    def https_open(self, req: urllib.request.Request) -> urllib.response.addinfourl:
        self.asked.append(req.full_url)
        headers, body, code = Message(), b"weights", 200
        if req.host == "huggingface.co":
            headers["Location"], body, code = "https://files.unlisted.example.com/f", b"", 302
        answer = urllib.response.addinfourl(io.BytesIO(body), headers, req.full_url, code)
        answer.msg = "Found" if code == 302 else "OK"  # type: ignore[attr-defined]
        return answer


@pytest.fixture
def hub(monkeypatch: pytest.MonkeyPatch) -> _Hub:
    """The download's opener, sending to `_Hub` instead of the network."""
    from server.embedding import local_models

    hub = _Hub()
    monkeypatch.setattr(
        local_models, "_OPENER", urllib.request.build_opener(local_models._EgressChecked, hub)
    )
    return hub


def _download(dest: Any) -> None:
    from server.embedding import local_models

    body = hashlib.sha256(b"weights").hexdigest()
    model = local_models.PinnedModel("0" * 40, {"model.onnx": body}, max_input_tokens=512)
    local_models._fetch("acme/model", model, "model.onnx", dest, staging=None)


def test_the_model_download_checks_before_it_opens(
    enforce: list[str], hub: _Hub, tmp_path: Any
) -> None:
    with pytest.raises(EgressRefused, match=r"^huggingface\.co is not on the outbound host"):
        _download(tmp_path / "model.onnx")
    assert hub.asked == [] and list(tmp_path.iterdir()) == []


def test_the_model_download_checks_each_redirect_before_it_follows_it(
    enforce: list[str], hub: _Hub, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    """A listed model hub that redirects to an unlisted file host is refused at the
    redirect, before the file host is asked; in report mode the redirect is followed and
    the file host reported."""
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "huggingface.co")
    hosts._allow_cache.clear()
    dest = tmp_path / "model.onnx"
    with pytest.raises(EgressRefused, match=r"^files\.unlisted\.example\.com is not"):
        _download(dest)
    assert hub.asked == [f"https://huggingface.co/acme/model/resolve/{'0' * 40}/model.onnx"]
    assert list(tmp_path.iterdir()) == []
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    _download(dest)
    assert dest.read_bytes() == b"weights"
    assert hub.asked[1:] == [hub.asked[0], "https://files.unlisted.example.com/f"]
    assert enforce == ["files.unlisted.example.com"] * 2


def test_the_credential_refresh_checks_each_request(enforce: list[str]) -> None:
    from server.llm import vertex_auth

    sent: list[str] = []

    def request(url: str, **kwargs: Any) -> Any:
        sent.append(url)
        return "answer"

    bounded = vertex_auth._BoundedRequest(request, deadline=float("inf"))
    with pytest.raises(EgressRefused):
        bounded("https://unlisted.example.com/token")
    assert bounded("https://hooks.example.com/token") == "answer"
    assert sent == ["https://hooks.example.com/token"]


# ------------------------------------------------------------------ repository jobs


@pytest.fixture
def spawned(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """A repository job without the sandbox records its argv and exits 0, starting nothing."""
    from server.code.app.index import sandbox

    argvs: list[list[str]] = []

    async def _exec(*argv: str, **_kw: Any) -> object:
        argvs.append(list(argv))
        return object()

    async def _result(proc: object, job: Any, secrets: object) -> Any:
        return sandbox.JobResult(0, b"", b"")

    monkeypatch.setattr(sandbox, "_available", False)
    monkeypatch.setattr(sandbox.asyncio, "create_subprocess_exec", _exec)
    monkeypatch.setattr(sandbox, "_result", _result)
    return argvs


async def _git_job(remote: str) -> Any:
    from server.code.app.index import gitrepo, sandbox

    return await sandbox.run_job(
        ["git", "ls-remote", remote], env={}, timeout_s=5, **gitrepo.remote_access(remote)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "remote", ["https://unlisted.example.com/acme/w.git", "git@unlisted.example.com:acme/w.git"]
)
async def test_a_plain_git_job_to_an_unlisted_remote_is_refused_before_it_starts(
    remote: str, enforce: list[str], spawned: list[list[str]]
) -> None:
    """The refusal is a fixed sentence an entry's viewers may read; the observers, which
    feed Health, have the host."""
    from server.code.domain.index.state import EGRESS_REMOTE_REFUSAL

    with pytest.raises(EgressRefused) as refused:
        await _git_job(remote)
    assert str(refused.value) == EGRESS_REMOTE_REFUSAL
    assert spawned == [] and enforce == ["unlisted.example.com"]
    await _git_job("https://hooks.example.com/acme/w.git")
    assert len(spawned) == 1


@pytest.mark.asyncio
async def test_with_the_listing_off_an_operator_repositorys_remote_needs_an_entry(
    enforce: list[str], spawned: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """`code_git_remote` lists its host only while the implicit listing is on: with it off
    the operator's own remote is refused before git starts, until the allowlist names it."""
    from server.code.domain.index.state import EGRESS_REMOTE_REFUSAL

    remote = "https://git.acme.example/acme/w.git"
    monkeypatch.setattr(settings, "code_git_remote", remote)
    hosts._allow_cache.clear()
    await _git_job(remote)
    assert len(spawned) == 1 and enforce == []
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    with pytest.raises(EgressRefused) as refused:
        await _git_job(remote)
    assert str(refused.value) == EGRESS_REMOTE_REFUSAL
    assert len(spawned) == 1 and enforce == ["git.acme.example"]
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", "git.acme.example")
    await _git_job(remote)
    assert len(spawned) == 2


@pytest.fixture
def git_proxy(monkeypatch: pytest.MonkeyPatch) -> str:
    """Network git goes through an operator's proxy: the proxy's host."""
    monkeypatch.setattr(settings, "code_git_proxy_url", "http://gitproxy.acme.example:3128")
    monkeypatch.setattr(settings, "code_git_proxy_identity", "loom")
    monkeypatch.setattr(settings, "code_git_proxy_token_file", "")
    hosts._allow_cache.clear()
    return "gitproxy.acme.example"


@pytest.mark.asyncio
async def test_with_the_listing_off_a_plain_git_job_needs_the_git_proxys_host_listed(
    enforce: list[str], spawned: list[list[str]], git_proxy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Git that goes through the proxy connects to the proxy, whose host the check is
    asked for beside the remote's. `code_git_proxy_url` lists it while the implicit
    listing is on; with it off the job is refused before git starts, until the allowlist
    names the proxy's host."""
    from server.code.domain.index.state import EGRESS_PROXY_REFUSAL

    remote = "https://hooks.example.com/acme/w.git"
    await _git_job(remote)
    assert len(spawned) == 1 and enforce == []
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    with pytest.raises(EgressRefused) as refused:
        await _git_job(remote)
    assert str(refused.value) == EGRESS_PROXY_REFUSAL
    assert len(spawned) == 1 and enforce == [git_proxy]
    monkeypatch.setattr(settings, "outbound_hosts_allowlist", f"hooks.example.com,{git_proxy}")
    await _git_job(remote)
    assert len(spawned) == 2 and enforce == [git_proxy]


@pytest.mark.asyncio
async def test_report_names_the_git_proxys_host_only_with_the_listing_off(
    enforce: list[str], spawned: list[list[str]], git_proxy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the listing on the proxy is the deployment's own configuration, so report
    counts no new host; with it off the proxy's host is reported, and the job runs."""
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    remote = "https://hooks.example.com/acme/w.git"
    await _git_job(remote)
    assert len(spawned) == 1 and enforce == []
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    await _git_job(remote)
    assert len(spawned) == 2 and enforce == [git_proxy]


@pytest.mark.asyncio
async def test_report_names_the_git_proxys_host_for_a_git_job_that_names_no_remote(
    enforce: list[str],
    spawned: list[list[str]],
    git_proxy: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    """A submodule update follows the URLs `.gitmodules` names, so it has no remote to ask
    the check for, and it still connects to the proxy: with the listing off report names
    the proxy's host, and the job runs."""
    from server.code.app.index import compiler_tier

    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    await compiler_tier.git(tmp_path, "submodule", "update", network=True)
    assert len(spawned) == 1 and enforce == [git_proxy]


@pytest.mark.asyncio
async def test_a_job_that_runs_no_git_never_asks_for_the_git_proxys_host(
    enforce: list[str], spawned: list[list[str]], git_proxy: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A dependency download does not go through the git proxy, so the proxy's host is
    not its to report."""
    from server.code.app.index import sandbox

    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    await sandbox.run_job(["go", "mod", "download"], env={}, timeout_s=5, network=True)
    assert len(spawned) == 1 and enforce == []


@pytest.mark.asyncio
async def test_a_plain_git_job_with_no_git_proxy_asks_for_its_remote_alone(
    enforce: list[str], spawned: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    await _git_job("https://hooks.example.com/acme/w.git")
    assert len(spawned) == 1 and enforce == []


@pytest.mark.asyncio
async def test_a_plain_network_job_that_names_no_remote_is_refused_under_enforce(
    enforce: list[str], spawned: list[list[str]], monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    """No proxy sees a plain job's connections: a harness's downloads and a submodule
    update's remotes cannot be checked, so enforce refuses them and report runs them."""
    from server.code.app.index import compiler_tier, sandbox
    from server.code.app.index.tier_health import ToolOutputError
    from server.code.domain.index.state import UNCHECKED_NETWORK_REFUSAL

    with pytest.raises(EgressRefused, match="names no remote"):
        await sandbox.run_job(["go", "mod", "download"], env={}, timeout_s=5, network=True)
    # a tier's jobs fail as the tier's own error, which its record keeps
    with pytest.raises(ToolOutputError) as submodules:
        await compiler_tier.git(tmp_path, "submodule", "update", network=True)
    with pytest.raises(ToolOutputError) as harness:
        await compiler_tier.run_harness(
            tmp_path / "run.sh", tmp_path, [], {}, out_dir=tmp_path, timeout_s=5, network=True
        )
    assert str(submodules.value) == str(harness.value) == UNCHECKED_NETWORK_REFUSAL
    assert spawned == []
    await sandbox.run_job(["go", "build"], env={}, timeout_s=5)
    monkeypatch.setattr(settings, "outbound_hosts_mode", "report")
    await sandbox.run_job(["go", "mod", "download"], env={}, timeout_s=5, network=True)
    await _git_job("https://unlisted.example.com/acme/w.git")
    assert len(spawned) == 3 and enforce == ["unlisted.example.com"]


@pytest.mark.asyncio
async def test_a_refused_clone_answers_a_fixed_reason_without_the_host(
    enforce: list[str], spawned: list[list[str]], tmp_path: Any
) -> None:
    from server.code.app.index import bootstrap
    from server.code.domain.index import state
    from tests.unit.code_fixtures import repo_config

    cfg = repo_config(
        git_dir=str(tmp_path / "clone.git"), git_remote="https://unlisted.example.com/acme/w.git"
    )
    reason = await bootstrap.clone_mirror(cfg)
    assert reason == state.EGRESS_REMOTE_REFUSAL and "unlisted" not in reason
    assert state.shown_clone_reason(reason) == reason and spawned == []


@pytest.mark.asyncio
async def test_a_clone_refused_for_the_git_proxys_host_answers_its_own_fixed_reason(
    enforce: list[str],
    spawned: list[list[str]],
    git_proxy: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    from server.code.app.index import bootstrap
    from server.code.domain.index import state
    from tests.unit.code_fixtures import repo_config

    monkeypatch.setattr(settings, "outbound_hosts_implicit", False)
    cfg = repo_config(
        git_dir=str(tmp_path / "clone.git"), git_remote="https://hooks.example.com/acme/w.git"
    )
    reason = await bootstrap.clone_mirror(cfg)
    assert reason == state.EGRESS_PROXY_REFUSAL and git_proxy not in reason
    assert state.shown_clone_reason(reason) == reason and spawned == []


@pytest.mark.asyncio
async def test_a_refused_mirror_fetch_fails_alone_and_the_pass_goes_on(
    enforce: list[str], spawned: list[list[str]], tmp_path: Any
) -> None:
    """A shared mirror on an unlisted host fails its batched fetch with the fixed reason,
    and its entry's own fetch is a fetch failure; the mirror on a listed host fetches."""
    from server.code.app.index import pass_fetch
    from server.code.app.index.pass_budget import CodeIngestResult
    from server.code.domain.index.state import EGRESS_REMOTE_REFUSAL
    from tests.unit.code_fixtures import repo_config

    def entries(name: str, host: str) -> list[Any]:
        (tmp_path / f"{name}.git").mkdir()
        return [
            repo_config(
                namespace=f"{name}-{branch}",
                git_dir=str(tmp_path / f"{name}.git"),
                git_remote=f"https://{host}/acme/{name}.git",
                git_branch=branch,
            )
            for branch in ("main", "next")
        ]

    refused, listed = entries("w", "unlisted.example.com"), entries("v", "hooks.example.com")
    result = CodeIngestResult()
    assert await pass_fetch.prefetch_mirrors([*refused, *listed], result) == 1
    assert result.errors == [f"mirror fetch {refused[0].git_dir}: {EGRESS_REMOTE_REFUSAL}"]
    assert [argv[-3:] for argv in spawned] == [
        [
            "https://hooks.example.com/acme/v.git",
            *(f"+refs/heads/{b}:refs/heads/{b}" for b in ("main", "next")),
        ]
    ]
    assert not await pass_fetch.fetch_entry(refused[0], refused[0].git_dir, None, result)
    assert result.tier_outcomes[("o", "w-main", "fetch")].endswith(EGRESS_REMOTE_REFUSAL)
    assert enforce == ["unlisted.example.com"] * 2 and len(spawned) == 1


def test_an_outbound_host_refusal_reads_as_an_egress_failure_with_its_fix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The fix names the sandbox only where the sandbox would run the job: under the git
    proxy setting it refuses network git, so a git job's one remedy is the list."""
    from datetime import UTC, datetime

    from server.code.domain.index import tier_health
    from server.code.domain.index.state import EGRESS_REFUSALS, UNCHECKED_NETWORK_REFUSAL

    sandbox = ", or run the workers where the sandbox runs."
    for proxy in ("", "http://gitproxy.acme.example:3128"):
        monkeypatch.setattr(settings, "code_git_proxy_url", proxy)
        for reason in EGRESS_REFUSALS:
            record = tier_health.failed(None, "fetch", f"GitError: {reason}", datetime.now(UTC))
            assert record.kind == "egress" and record.error.endswith(reason)
            assert "outbound_hosts_allowlist" in record.fix and "git proxy" not in record.fix
            if proxy and reason != UNCHECKED_NETWORK_REFUSAL:
                assert record.fix.endswith("List the host."), (proxy, reason)
            else:
                assert record.fix.endswith("List the host" + sandbox), (proxy, reason)
