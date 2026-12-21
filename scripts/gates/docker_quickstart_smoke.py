#!/usr/bin/env python3
"""Smoke the released Compose/installer path in an isolated, disposable stack.

    python scripts/gates/docker_quickstart_smoke.py --image loom:docker-smoke \
        --extractor-image loom-extractor:docker-smoke

Only this run's generated Compose project and volumes are removed on exit.
The script uses stdlib only and can run on a fresh CI runner without a Loom venv.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

# Run in a container: connects to argv[2]:argv[3] and prints the errno name, `timeout`
# or `connected`; `filtered` first applies the extractor child's socket filter.
EGRESS_PROBE = (
    "import errno, socket, sys\n"
    "address = socket.gethostbyname(sys.argv[2])  # DNS needs a socket too\n"
    "if sys.argv[1] == 'filtered':\n"
    "    from loom_extractor.child import no_new_privileges, no_sockets\n"
    "    no_new_privileges(); no_sockets()\n"
    "try:\n"
    "    socket.create_connection((address, int(sys.argv[3])), timeout=5)\n"
    "except OSError as e:\n"
    "    print(errno.errorcode.get(e.errno, 'timeout'))\n"
    "else:\n"
    "    print('connected')\n"
)
# What a connect attempt meets on a network with no route out; a refused or reset
# connection means a packet left and something answered.
NO_ROUTE = {"ENETUNREACH", "EHOSTUNREACH", "timeout"}


def egress(compose: list[str], service: str, mode: str, host: str, port: str) -> str:
    """What EGRESS_PROBE meets from inside `service`."""
    reach = subprocess.run(
        [*compose, "exec", "-T", service, "python", "-c", EGRESS_PROBE, mode, host, port],
        check=True,
        capture_output=True,
        text=True,
    )
    return reach.stdout.strip()


def request(base: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)


def run(*args: str, **kwargs) -> None:
    subprocess.run(args, check=True, **kwargs)


def update_env(path: Path, updates: dict[str, str]) -> None:
    """Replace managed entries without adding ambiguous duplicate dotenv keys."""
    pending = dict(updates)
    lines = []
    for line in path.read_text().splitlines():
        key = line.partition("=")[0]
        if key in updates:
            if key in pending:
                lines.append(f"{key}={pending.pop(key)}")
        else:
            lines.append(line)
    lines.extend(f"{key}={value}" for key, value in pending.items())
    path.write_text("\n".join(lines) + "\n")


def provider_fixture(image: str, root: Path) -> Path:
    """A network-only deterministic provider; no published ports or real keys."""
    override = root / "provider-smoke.json"
    source = ROOT / "scripts/gates/docker_provider_server.py"
    override.write_text(
        json.dumps(
            {
                "services": {
                    "provider-smoke": {
                        "image": image,
                        "entrypoint": ["python", "/provider-smoke.py"],
                        "volumes": [f"{source}:/provider-smoke.py:ro"],
                        "healthcheck": {
                            "test": [
                                "CMD",
                                "python",
                                "-c",
                                "import urllib.request; urllib.request.urlopen('http://localhost:8080/health',timeout=3)",
                            ],
                            "interval": "2s",
                            "timeout": "5s",
                            "retries": 20,
                        },
                    },
                    "loom": {"depends_on": {"provider-smoke": {"condition": "service_healthy"}}},
                }
            }
        )
    )
    return override


# What the offline phase sets on the server: the outbound host check refuses every host
# but loopback and the extractor service, the one host LOOM_DOCUMENT_EXTRACTOR_URL names
# in this stack (ClickHouse is outside the check), and adoption reports are off.
OFFLINE_ENVIRONMENT = {
    "LOOM_OUTBOUND_HOSTS_MODE": "enforce",
    "LOOM_OUTBOUND_HOSTS_IMPLICIT": "false",
    "LOOM_OUTBOUND_HOSTS_ALLOWLIST": "extractor",
    "LOOM_ADOPTION_TELEMETRY_ENABLED": "false",
}


def offline_search(compose: list[str], root: Path) -> None:
    """The stack again on a network with no route out (`internal`), its data kept, with
    the outbound host check enforcing and the implicit listing off: the server boots and
    embeds with the model its image carries, refuses the host an endpoint setting of its
    own names, and still reaches the extractor service, the one host its allowlist names."""
    override = root / "offline.json"
    override.write_text(
        json.dumps(
            {
                "networks": {"default": {"internal": True}},
                "services": {"loom": {"environment": OFFLINE_ENVIRONMENT}},
            }
        )
    )
    offline = [*compose, "-f", str(override)]
    run(*compose, "down", "--remove-orphans")
    try:
        services = ("clickhouse", "loom", "extractor")
        run(*offline, "up", "-d", "--wait", "--wait-timeout", "240", *services)
        got = egress(offline, "loom", "plain", "1.1.1.1", "443")
        assert got in NO_ROUTE, f"the offline stack reached out: {got}"
        check = (ROOT / "scripts/gates/docker_offline_search.py").read_text()
        run(*offline, "exec", "-T", "loom", "python", "-", input=check, text=True)
        extractor = (ROOT / "scripts/gates/docker_extractor_smoke.py").read_text()
        run(*offline, "exec", "-T", "loom", "python", "-", input=extractor, text=True)
    except BaseException:
        subprocess.run([*offline, "logs", "--tail", "100"], check=False)
        raise
    finally:
        run(*offline, "down", "--remove-orphans")


def latest_release() -> str:
    """The exact image `clickhouse/clickhouse-server:latest` names now."""
    script = ROOT / "dev" / "clickhouse_release.sh"
    return subprocess.run(
        ["bash", str(script)], check=True, stdout=subprocess.PIPE, text=True
    ).stdout.strip()


def smoke_mcp(inspector: Path, base: str, seeded_value: str) -> None:
    command = [
        str(inspector),
        "--cli",
        f"{base}/mcp",
        "--transport",
        "http",
        "--format",
        "json",
    ]
    listing = subprocess.check_output([*command, "--method", "tools/list"], text=True, timeout=45)
    tools = json.loads(listing)["result"]["tools"]
    assert any(tool["name"] == "loom_memory_get" for tool in tools), "memory read tool is missing"
    call = subprocess.check_output(
        [
            *command,
            "--method",
            "tools/call",
            "--tool-name",
            "loom_memory_get",
            "--tool-args-json",
            json.dumps(
                {"namespace": "local", "agent": "docker-smoke", "memory_key": "docker/smoke"}
            ),
        ],
        text=True,
        timeout=45,
    )
    result = json.loads(call)["result"]
    assert not result.get("isError"), result
    memory = result["structuredContent"]
    assert memory.get("found") and memory.get("value") == seeded_value, result
    print("PASS MCP client lists tools and reads seeded memory over HTTP")


def smoke(
    image: str, extractor_image: str, clickhouse_image: str, mcp_inspector: Path | None = None
) -> None:
    from scripts.release.build_stack_bundle import build
    from server import __version__

    with tempfile.TemporaryDirectory(prefix="loom-docker-smoke-") as temp:
        root = Path(temp)
        archive, checksum = build(__version__, root / "bundle", clickhouse_image)
        stack = root / "stack"
        env = {
            **os.environ,
            "LOOM_INSTALL_DIR": str(stack),
            "LOOM_INSTALL_BUNDLE": str(archive),
            "LOOM_INSTALL_CHECKSUM": str(checksum),
            "LOOM_SKIP_START": "1",
        }
        run("sh", str(ROOT / "install.sh"), env=env)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        repository, tag = image.rsplit(":", 1)
        extractor_repository, extractor_tag = extractor_image.rsplit(":", 1)
        # compose.yaml runs both images at LOOM_VERSION.
        assert extractor_tag == tag, f"{extractor_image} is not tagged {tag}, as {image} is"
        update_env(
            stack / ".env",
            {
                "LOOM_IMAGE_REPOSITORY": repository,
                "LOOM_EXTRACTOR_IMAGE_REPOSITORY": extractor_repository,
                "LOOM_VERSION": tag,
                "LOOM_PORT": str(port),
                "LOOM_CODE_INGEST_ENABLED": "false",
            },
        )
        compose = [
            "docker",
            "compose",
            "--project-directory",
            str(stack),
            "--env-file",
            str(stack / ".env"),
            "-f",
            str(stack / "compose.yaml"),
            "-f",
            str(provider_fixture(image, root)),
        ]
        base = f"http://127.0.0.1:{port}"
        identity = {"org": "dev", "namespace": "local", "agent": "docker-smoke"}
        try:
            # Match the installer's pull step, including the selected CPU architecture.
            # Loom itself is already built locally or published by the release job.
            run(*compose, "pull", "clickhouse")
            run(*compose, "up", "-d", "--wait", "--wait-timeout", "240")
            health = request(base, "/v1/health")
            assert health["status"] == "ok", health
            assert not health.get("schema", {}).get("pending"), health
            with urllib.request.urlopen(base + "/", timeout=10) as response:
                assert response.status == 200 and b"<html" in response.read()
            request(
                base,
                "/v1/memory.set",
                {**identity, "memory_key": "docker/smoke", "value": "Docker memory persists"},
            )
            saved = request(base, "/v1/memory.get", {**identity, "memory_key": "docker/smoke"})
            assert saved["found"] and saved["value"] == "Docker memory persists", saved
            if mcp_inspector is not None:
                smoke_mcp(mcp_inspector, base, saved["value"])
            extractor = (ROOT / "scripts/gates/docker_extractor_smoke.py").read_text()
            run(*compose, "exec", "-T", "loom", "python", "-", input=extractor, text=True)
            # The service's network is internal: no route out. Its network does hold
            # the server, so each extraction runs under a filter that makes no socket:
            # applied here as a child applies it, it refuses even loom:7777.
            for mode, host, port, want in (
                ("plain", "1.1.1.1", "443", NO_ROUTE),
                ("filtered", "loom", "7777", {"EPERM"}),
            ):
                got = egress(compose, "extractor", mode, host, port)
                assert got in want, f"the extractor's {mode} connection to {host}:{port}: {got}"
            code = (ROOT / "scripts/gates/docker_code_smoke.py").read_text()
            run(*compose, "exec", "-T", "loom", "python", "-", input=code, text=True)
            # Finish the explicit seed before the scheduled ingest worker starts.
            update_env(stack / ".env", {"LOOM_CODE_INGEST_ENABLED": "true"})
            run(*compose, "up", "-d", "--force-recreate", "--wait", "--wait-timeout", "120", "loom")
            run(
                *compose,
                "exec",
                "-T",
                "loom",
                "python",
                "-",
                "--link-lifecycle",
                input=code,
                text=True,
            )
            run(*compose, "restart", "loom")
            run(*compose, "up", "-d", "--wait", "--wait-timeout", "120")
            saved = request(base, "/v1/memory.get", {**identity, "memory_key": "docker/smoke"})
            assert saved["found"] and saved["value"] == "Docker memory persists", saved
            run(
                *compose,
                "exec",
                "-T",
                "loom",
                "python",
                "-",
                "--verify-only",
                input=code,
                text=True,
            )
            # Exercise the documented environment update path without paid API
            # calls. This proves recreation/persistence, not provider quality.
            update_env(stack / ".env", {"LOOM_LLM_MODEL": "fake-echo-docker-update"})
            run(*compose, "up", "-d", "--force-recreate", "--wait", "--wait-timeout", "120", "loom")
            models = request(base, "/v1/admin/models")
            assert models["llm_model"] == "fake-echo-docker-update", models
            saved = request(base, "/v1/memory.get", {**identity, "memory_key": "docker/smoke"})
            assert saved["found"] and saved["value"] == "Docker memory persists", saved
            offline_search(compose, root)
            from scripts.gates.docker_provider_smoke import smoke_providers

            smoke_providers(base, compose)
            print(
                "PASS Docker quickstart: healthy, dashboard, memory, extractor, "
                "compiler indexing, provider rebuild/recovery, restart persistence, "
                "environment update/recreation, offline search and extraction with only "
                "the extractor's host listed"
            )
        except BaseException:
            subprocess.run([*compose, "logs", "--tail", "100"], check=False)
            raise
        finally:
            subprocess.run([*compose, "down", "--volumes", "--remove-orphans"], check=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="A built or published image repository:tag")
    parser.add_argument(
        "--extractor-image", required=True, help="the extractor image, tagged as --image is"
    )
    parser.add_argument(
        "--clickhouse-image", help="the release the bundle names; default: the latest, resolved now"
    )
    parser.add_argument("--mcp-inspector", type=Path, help="path to the installed Inspector client")
    args = parser.parse_args()
    smoke(
        args.image,
        args.extractor_image,
        args.clickhouse_image or latest_release(),
        args.mcp_inspector,
    )
