"""Exercise the SDK analysis job's steps and its trusted task reporting, on loopback only."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import shutil
import socket
import socketserver
import ssl
import struct
import subprocess
import tempfile
import threading
import unittest
import zipfile
from http import HTTPStatus
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import yaml

from tests.unit.test_code_git_proxy_wire import _terminating_as

_ROOT = Path(__file__).resolve().parents[2]
_WORKFLOW = _ROOT / ".github/workflows/codeql.yml"
_BOT = {"login": "github-actions[bot]"}
# The size one source file may have in both checking steps of the SDK analysis job.
# Each step runs below at the bound and one byte over it: a step with another bound fails.
_PER_FILE_BOUND = 6 * 1024 * 1024


def _step_run(step: str) -> str:
    """The shell script that one step of the SDK analysis job runs."""
    steps = yaml.safe_load(_WORKFLOW.read_text())["jobs"]["analyze_sdks"]["steps"]
    return next(entry["run"] for entry in steps if entry.get("name") == step)


def _step_script(step: str) -> str:
    """The Python that one step of the SDK analysis job runs."""
    return _step_run(step).split("python3 - <<'PYCODE'\n", 1)[1].split("\nPYCODE\n", 1)[0]


class _API:
    def __init__(self) -> None:
        self.issues: list[dict] = []
        self.comments: dict[int, list[dict]] = {}
        self.requests: list[tuple[str, str]] = []

    def run(self, command, **kwargs):
        method, endpoint = command[3:5]
        assert command[:3] == ["gh", "api", "--method"]
        assert endpoint.startswith("repos/ClickHouse/loom/issues")
        self.requests.append((method, endpoint))
        data = json.loads(kwargs["input"]) if kwargs.get("input") else None
        if method == "GET":
            rows = (
                self.comments[int(endpoint.split("/")[-2])]
                if "/comments?" in endpoint
                else self.issues
            )
            return SimpleNamespace(stdout=json.dumps(rows))
        assert method == "POST" and data is not None
        if endpoint.endswith("/comments"):
            number = int(endpoint.split("/")[-2])
            row = {"id": len(self.comments[number]) + 1, "created_at": "fixed", "user": _BOT}
            row.update(data)
            self.comments[number].append(row)
        else:
            number = len(self.issues) + 1
            row = {"number": number, "user": _BOT, "state": "open", **data}
            self.issues.append(row)
            self.comments[number] = []
        return SimpleNamespace(stdout=json.dumps(row))


class SDKAnalysisPublisher(unittest.TestCase):
    def setUp(self) -> None:
        self.api = _API()
        self.results = {key: {"result": "success"} for key in ("analyze_sdks",)}
        text = _WORKFLOW.read_text().rsplit("          python3 - <<'PY'\n", 1)[1]
        self.source = "\n".join(line[10:] for line in text.splitlines() if line != "          PY")

    def publish(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            env = {
                "CODEQL_RESULTS": json.dumps(self.results),
                "GITHUB_RUN_ID": "1234",
                "GITHUB_STEP_SUMMARY": str(Path(directory) / "summary"),
            }
            with patch.dict(os.environ, env, clear=True), patch("subprocess.run", self.api.run):
                exec(compile(self.source, str(_WORKFLOW), "exec"), {})

    def test_success_does_not_create_a_task(self) -> None:
        self.publish()
        self.assertEqual(self.api.issues, [])
        self.assertEqual(len(self.api.requests), 1)

    def test_repeated_failure_has_one_task_without_comments(self) -> None:
        self.results["analyze_sdks"]["result"] = "failure"
        self.publish()
        self.publish()
        self.assertEqual(len(self.api.issues), 1)
        self.assertEqual(self.api.comments[1], [])

    def test_success_and_reappearance_each_append_one_status(self) -> None:
        self.results["analyze_sdks"]["result"] = "failure"
        self.publish()
        self.results["analyze_sdks"]["result"] = "success"
        self.publish()
        self.publish()
        self.results["analyze_sdks"]["result"] = "failure"
        self.publish()
        self.assertEqual(len(self.api.issues), 1)
        self.assertEqual(len(self.api.comments[1]), 2)

    def test_human_body_replacement_gets_one_recovery_status(self) -> None:
        self.results["analyze_sdks"]["result"] = "failure"
        self.publish()
        self.api.issues[0]["body"] = "Human diagnosis"
        self.publish()
        self.publish()
        self.assertEqual(self.api.issues[0]["body"], "Human diagnosis")
        self.assertEqual(len(self.api.issues), 1)
        self.assertEqual(len(self.api.comments[1]), 1)

    def test_closed_decision_is_preserved(self) -> None:
        self.results["analyze_sdks"]["result"] = "failure"
        self.publish()
        self.api.issues[0]["state"] = "closed"
        self.publish()
        self.assertEqual(self.api.issues[0]["state"], "closed")
        self.assertEqual(self.api.comments[1], [])

    def test_cancelled_and_skipped_jobs_create_no_task(self) -> None:
        self.results["analyze_sdks"]["result"] = "cancelled"
        self.publish()
        self.results["analyze_sdks"]["result"] = "skipped"
        self.publish()
        self.assertEqual(self.api.issues, [])

    def test_full_comment_window_refuses_without_another_write(self) -> None:
        self.results["analyze_sdks"]["result"] = "failure"
        self.publish()
        self.api.comments[1] = [{}] * 100
        with self.assertRaisesRegex(AssertionError, "history budget"):
            self.publish()
        self.assertEqual(len(self.api.issues), 1)
        self.assertEqual(len(self.api.comments[1]), 100)

    def test_api_refusal_propagates_without_retry(self) -> None:
        def refuse(command, **kwargs):
            self.api.requests.append(("GET", "refused"))
            raise subprocess.CalledProcessError(1, command)

        self.api.run = refuse
        with self.assertRaises(subprocess.CalledProcessError):
            self.publish()
        self.assertEqual(len(self.api.requests), 1)
        self.assertEqual(self.api.issues, [])

    def test_duplicate_identity_refuses_before_a_write(self) -> None:
        self.results["analyze_sdks"]["result"] = "failure"
        self.publish()
        self.api.issues.append(dict(self.api.issues[0]))
        writes = sum(method == "POST" for method, _ in self.api.requests)
        with self.assertRaisesRegex(AssertionError, "Duplicate SDK static analysis"):
            self.publish()
        self.assertEqual(sum(method == "POST" for method, _ in self.api.requests), writes)


class TrackedSDKSource(unittest.TestCase):
    def exercise(self, size: int) -> None:
        """Run the step on a Rust SDK that tracks its client and one more file of `size` bytes."""
        script = _step_script("Require nonzero tracked SDK source before extraction")
        names = ["sdk/rust/src/client.rs", "sdk/rust/src/wire_models.rs"]
        with tempfile.TemporaryDirectory() as directory:
            checkout = Path(directory) / "checkout"
            (checkout / "sdk/rust/src").mkdir(parents=True)
            (checkout / names[0]).write_bytes(b"pub struct Client;\n")
            (checkout / names[1]).write_bytes(b"/" * size)
            env = {
                "SDK_SOURCE": "sdk/rust/src",
                "SDK_SUFFIX": ".rs",
                "SDK_ANCHOR": names[0],
                "SDK_DATABASE": "rust",
                "RUNNER_TEMP": directory,
            }
            with (
                contextlib.chdir(checkout),
                patch.dict(os.environ, env, clear=True),
                # Stands in for `git ls-files`: the size assertion is what runs here.
                patch("subprocess.check_output", return_value="\n".join(names) + "\n"),
            ):
                exec(compile(script, str(_WORKFLOW), "exec"), {})
            recorded = json.loads((Path(directory) / "sdk-codeql-source.json").read_text())
            self.assertEqual(len(recorded), len(names))

    def test_a_file_at_the_per_file_bound_passes(self) -> None:
        self.exercise(_PER_FILE_BOUND)

    def test_a_file_one_byte_over_the_bound_is_refused_by_name_size_and_bound(self) -> None:
        refusal = (
            rf"^sdk/rust/src/wire_models\.rs is {_PER_FILE_BOUND + 1} bytes; "
            rf"the bound per file is {_PER_FILE_BOUND}$"
        )
        with self.assertRaisesRegex(AssertionError, refusal):
            self.exercise(_PER_FILE_BOUND + 1)

    def test_the_generated_rust_wire_models_fit_the_per_file_bound(self) -> None:
        size = (_ROOT / "sdk/rust/src/wire_models.rs").stat().st_size
        self.assertLess(size, _PER_FILE_BOUND)


class ExtractedSDKSource(unittest.TestCase):
    def exercise(
        self,
        archived: str,
        source: bytes,
        *,
        success: bool,
        original: bytes = b"package loom\n",
        refusal: str = "",
    ) -> None:
        script = _step_script("Require actual SDK bytes in the extracted source archive")
        with tempfile.TemporaryDirectory() as directory:
            # The step names files by their resolved path; macOS keeps temporary files under
            # a link (/var -> /private/var).
            root = Path(directory).resolve()
            workspace = root / "checkout"
            name = "sdk/go/client.go"
            expected_name = str(workspace / name).lstrip("/")
            (root / "sdk-codeql-source.json").write_text(
                json.dumps({expected_name: hashlib.sha256(original).hexdigest()})
            )
            archive = root / "sdk-codeql-databases/go/src.zip"
            archive.parent.mkdir(parents=True)
            selected = expected_name if archived == "client" else archived
            with zipfile.ZipFile(archive, "w") as output:
                output.writestr(selected, source)
            env = {
                "RUNNER_TEMP": directory,
                "GITHUB_WORKSPACE": str(workspace),
                "SDK_DATABASE": "go",
                "SDK_ANCHOR": name,
                "GITHUB_STEP_SUMMARY": str(root / "summary"),
            }
            with patch.dict(os.environ, env, clear=True):
                if success:
                    exec(compile(script, str(_WORKFLOW), "exec"), {})
                    self.assertIn("1 matching production SDK", (root / "summary").read_text())
                else:
                    with self.assertRaisesRegex(AssertionError, refusal):
                        exec(compile(script, str(_WORKFLOW), "exec"), {})

    def test_actual_client_bytes_establish_nonempty_source_presence(self) -> None:
        self.exercise("client", b"package loom\n", success=True)

    def test_a_readme_does_not_stand_in_for_extracted_sdk_code(self) -> None:
        self.exercise("README.md", b"documentation", success=False)

    def test_a_client_filename_with_different_bytes_is_rejected(self) -> None:
        self.exercise("client", b"different source", success=False)

    def test_another_project_client_is_not_the_selected_sdk(self) -> None:
        self.exercise("somewhere/sdk/go/client.go", b"package loom\n", success=False)

    def test_an_archived_file_at_the_per_file_bound_is_accepted(self) -> None:
        source = b"/" * _PER_FILE_BOUND
        self.exercise("client", source, success=True, original=source)

    def test_an_archived_file_one_byte_over_the_bound_is_refused_by_name_size_and_bound(
        self,
    ) -> None:
        source = b"/" * (_PER_FILE_BOUND + 1)
        refusal = (
            rf"sdk/go/client\.go is {len(source)} bytes; the bound per file is {_PER_FILE_BOUND}$"
        )
        self.exercise("client", source, success=False, original=source, refusal=refusal)


_BUNDLE = b"pinned analysis bundle\n" * 4096
_RESET = "reset during the TLS handshake"
_CUT = "reset halfway through the body"


def _reset(connection: socket.socket) -> None:
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    connection.close()


class _ReleaseHost(socketserver.TCPServer):
    """A TLS host on a free loopback port serving `body`. It answers its n-th connection
    with the n-th planned reply and every later one with the last: an HTTP status (200
    serves the body), `_RESET` or `_CUT`."""

    def __init__(self, tls: ssl.SSLContext, body: bytes, replies: list[int | str]) -> None:
        super().__init__(("127.0.0.1", 0), _ReleaseReply)
        self.tls, self.body, self.replies, self.connections = tls, body, replies, 0


class _ReleaseReply(socketserver.BaseRequestHandler):
    server: _ReleaseHost

    def handle(self) -> None:
        host = self.server
        reply = host.replies[min(host.connections, len(host.replies) - 1)]
        host.connections += 1
        if reply == _RESET:
            self.request.recv(4096)  # the ClientHello; curl then reads the RST: `curl: (35)`
            _reset(self.request)
            return
        status = 200 if reply == _CUT else int(reply)
        body = host.body if status == 200 else b""
        with host.tls.wrap_socket(self.request, server_side=True) as stream:
            with stream.makefile("rb") as request:
                while request.readline().strip():
                    pass  # the request head ends at a blank line, or at curl's hang-up
            stream.sendall(
                f"HTTP/1.1 {status} {HTTPStatus(status).phrase}\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
            )
            if reply == _CUT:
                stream.sendall(body[: len(body) // 2])
                _reset(stream)
            else:
                stream.sendall(body)


@unittest.skipIf(shutil.which("curl") is None, "needs curl on PATH")
class PinnedBundleDownload(unittest.TestCase):
    """The bundle download step, run as the job runs it, with curl against a local host."""

    def exercise(
        self, *replies: int | str, served: bytes = _BUNDLE
    ) -> tuple[subprocess.CompletedProcess[str], int]:
        """Run the step against a host planned with `replies`; the step's checksum is the
        one of `_BUNDLE`. Returns the step's result and the connections the host took."""
        script = _step_run("Download the pinned per-language analysis bundle")
        with tempfile.TemporaryDirectory() as directory:
            tls, authority, _ = _terminating_as("127.0.0.1", Path(directory))
            host = _ReleaseHost(tls, served, list(replies))
            serving = threading.Thread(target=host.serve_forever, args=(0.05,))
            serving.start()
            env = {
                "PATH": os.environ["PATH"],
                "HOME": directory,
                "RUNNER_TEMP": directory,
                "CURL_CA_BUNDLE": str(authority),
                "BUNDLE_URL": f"https://127.0.0.1:{host.server_address[1]}/bundle.tar.zst",
                "BUNDLE_SHA256": hashlib.sha256(_BUNDLE).hexdigest(),
            }
            try:
                # The job's `shell: bash` runs each step as `bash --noprofile --norc -eo pipefail`.
                result = subprocess.run(
                    ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
            finally:
                host.shutdown()
                host.server_close()
                serving.join()
            if result.returncode == 0:
                self.assertEqual((Path(directory) / "sdk-codeql.tar.zst").read_bytes(), _BUNDLE)
        return result, host.connections

    def test_a_reset_during_the_handshake_is_retried(self) -> None:
        result, connections = self.exercise(_RESET, 200)
        self.assertEqual((result.returncode, connections), (0, 2), result.stderr)

    def test_a_gateway_timeout_is_retried(self) -> None:
        result, connections = self.exercise(504, 200)
        self.assertEqual((result.returncode, connections), (0, 2), result.stderr)

    def test_a_retry_after_a_cut_body_writes_the_file_from_its_first_byte(self) -> None:
        result, connections = self.exercise(_CUT, 200)
        self.assertEqual((result.returncode, connections), (0, 2), result.stderr)

    def test_other_bytes_fail_the_checksum_without_a_retry(self) -> None:
        result, connections = self.exercise(200, served=b"another bundle\n")
        self.assertEqual((result.returncode, connections), (1, 1), result.stderr)
        self.assertIn("sdk-codeql.tar.zst: FAILED", result.stdout)

    def test_a_host_that_keeps_failing_fails_the_step_after_three_attempts(self) -> None:
        result, connections = self.exercise(504)
        self.assertEqual((result.returncode, connections), (22, 3), result.stderr)


if __name__ == "__main__":
    unittest.main()
