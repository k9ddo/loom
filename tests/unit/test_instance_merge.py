"""`loom instance merge`: the source flags, the map its renames give, the dry run's state
that `--apply` checks, the exporting child's settings, and the pull from a running
deployment's servers."""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import subprocess
import tarfile
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from server import __version__
from server.cli import instance_merge as merge
from server.cli.instance import register_instance_cli


@pytest.fixture
def lite_here(monkeypatch: pytest.MonkeyPatch) -> None:
    """This deployment runs Loom Lite, which takes in another Lite's directory."""
    from server.settings import settings

    monkeypatch.setattr(settings, "storage", "chdb")


def _parse(*argv: str) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    register_instance_cli(p.add_subparsers(dest="command"))
    return p.parse_args(["instance", "merge", *argv])


@pytest.mark.parametrize(
    ("argv", "said"),
    [
        (["--from", "https://src"], "--from needs --from-token-file"),
        (["--from-lite", "l", "--from-token-file", "t"], "--from-token-file goes with --from"),
        (["--from", "https://src", "--from-token-file", "t"], "name the source orgs"),
        (["--from", "https://u:p@src", "--from-token-file", "t", "--org", "a"], "address"),
        (["--from", "src", "--from-token-file", "t", "--org", "a"], "address"),
        (["--from-lite", "l", "--org", "a="], "write ORG or ORG=TARGET"),
        (["--from-lite", "l", "--org", "=b"], "write ORG or ORG=TARGET"),
        (["--from-lite", "l", "--org", "a", "--org", "a=b"], "names 'a' twice"),
        (["--from-bundle", "b", "--namespace", "n"], "a bundle holds its own"),
    ],
)
def test_the_source_flags_refuse_what_does_not_fit(argv: list[str], said: str) -> None:
    with pytest.raises(merge.MergeRefused, match=said.replace("(", r"\(")):
        merge.source_of(_parse(*argv))


def test_a_settings_file_that_is_not_there_is_refused(tmp_path: Path) -> None:
    args = _parse("--from-env", str(tmp_path / "nope.env"), "--org", "a")
    with pytest.raises(merge.MergeRefused, match="is not a settings file"):
        merge.source_of(args)


@pytest.mark.parametrize("authority", ["clickhouse", "postgres"])
def test_a_lite_directory_is_refused_on_a_server_deployment_before_its_export(
    authority: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A Loom Lite directory merges into another Lite; on a server deployment the merge
    names the move before it exports anything, as the import would after, on the directory
    it was given."""
    from server.settings import settings

    monkeypatch.setattr(settings, "storage_authority", authority)
    with pytest.raises(
        merge.MergeRefused,
        match=r"first \(`clickhouse-loom-lite --move --path \S+/l --to-clickhouse URL[^`]*` \(`loom "
        r"lite --move --path \S+/l --to-clickhouse URL[^`]*` with the `loom` CLI\), run on the source",
    ):
        merge.source_of(_parse("--from-lite", "l"))


@pytest.mark.usefixtures("lite_here")
def test_the_source_names_its_orgs_renames_and_absolute_place(tmp_path: Path) -> None:
    src = merge.source_of(
        _parse("--from-lite", str(tmp_path), "--org", "dev=alice", "--org", "ops=ops")
    )
    assert src == merge.Source("lite", str(tmp_path.resolve()), ("dev", "ops"), {"dev": "alice"})
    url = merge.source_of(_parse("--from", "https://src/", "--from-token-file", "t", "--org", "a"))
    assert (url.kind, url.where, url.orgs) == ("url", "https://src", ("a",))


def test_the_renames_join_the_operator_s_map() -> None:
    src = merge.Source("lite", "/l", ("dev",), {"dev": "alice"})
    given = "namespaces:\n  dev/notes: { rename: notes-old }\norgs:\n  ops: ops\n"
    got = yaml.safe_load(merge.merged_map(src, given))
    assert got == {
        "namespaces": {"dev/notes": {"rename": "notes-old"}},
        "orgs": {"ops": "ops", "dev": "alice"},
    }
    assert merge.merged_map(merge.Source("lite", "/l", ()), "") == ""


def test_a_rename_the_map_contradicts_is_refused() -> None:
    src = merge.Source("lite", "/l", ("dev",), {"dev": "alice"})
    with pytest.raises(merge.MergeRefused, match="--map lands dev in bob"):
        merge.merged_map(src, "orgs:\n  dev: bob\n")
    with pytest.raises(merge.MergeRefused, match="a map file is a YAML mapping"):
        merge.merged_map(src, "- dev\n")


def test_a_rename_to_an_org_no_cell_may_hold_is_refused_before_any_fetch() -> None:
    src = merge.Source("lite", "/l", ("dev",), {"dev": "*"})
    with pytest.raises(merge.MergeRefused):
        merge.merged_map(src, "")


def test_the_exporting_child_reads_only_the_source_s_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LOOM_CH_HOST", "target-host")
    monkeypatch.setenv("LOOM_JWT_SECRET", "target-secret")
    monkeypatch.setenv("PATH", "/usr/bin")
    lite = merge.source_env(merge.Source("lite", "/l", ()))
    assert not any(k.startswith("LOOM_") for k in lite)
    assert lite["PATH"] == "/usr/bin"
    env = merge.source_env(merge.Source("env", "/etc/b.env", ("a",)))
    assert {k: v for k, v in env.items() if k.startswith("LOOM_")} == {
        "LOOM_ENV_FILE": "/etc/b.env"
    }


@pytest.mark.parametrize(
    ("src", "argv"),
    [
        (
            merge.Source("lite", "/l", ("dev",), namespaces=("notes",)),
            [
                "lite",
                "--path",
                "/l",
                "--export",
                "--out",
                "{out}",
                "--org=dev",
                "--namespace=notes",
            ],
        ),
        (
            merge.Source("lite", "/l", ()),
            ["lite", "--path", "/l", "--export", "--out", "{out}"],
        ),
        (
            merge.Source("env", "/b.env", ("a", "b")),
            ["instance", "export", "--out", "{out}", "--org=a", "--org=b"],
        ),
    ],
)
def test_a_local_source_is_exported_by_a_child_under_its_own_settings(
    src: merge.Source, argv: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ran: list[tuple[list[str], dict[str, str]]] = []

    def fake_run(cmd: list[str], *, env: dict[str, str], check: bool) -> Any:
        ran.append((cmd, env))
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(subprocess, "run", fake_run)
    out = tmp_path / "bundle"
    merge.fetch(src, out, None)
    [(cmd, env)] = ran
    assert cmd[1:3] == ["-m", "server.cli"]
    assert cmd[3:] == [a.replace("{out}", str(out)) for a in argv]
    assert env == merge.source_env(src)


def test_a_failed_export_leaves_no_bundle(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    out = tmp_path / "bundle"

    def failing(cmd: list[str], **_: Any) -> Any:
        out.mkdir()
        (out / "memories.jsonl.gz.part").write_text("x")
        return subprocess.CompletedProcess(cmd, 3)

    monkeypatch.setattr(subprocess, "run", failing)
    with pytest.raises(SystemExit) as e:
        merge.fetch(merge.Source("env", "/b.env", ("a",)), out, None)
    assert e.value.code == 3
    assert not out.exists()


class _Imports:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(self, bundle: Path, map_file: Path, *, dry_run: bool, expect_plan: str) -> int:
        self.calls.append(
            {"bundle": bundle, "map": map_file.read_text(), "dry_run": dry_run, "plan": expect_plan}
        )
        return 0


@pytest.fixture
def imports(monkeypatch: pytest.MonkeyPatch) -> _Imports:
    fake = _Imports()
    monkeypatch.setattr(merge, "_import", fake)
    monkeypatch.setattr(merge, "_bundle_orgs", lambda src, bundle: None)
    return fake


def test_the_apply_writes_the_plan_of_the_bundle_the_dry_run_fetched(
    tmp_path: Path, imports: _Imports
) -> None:
    bundle, work = tmp_path / "b", tmp_path / "work"
    bundle.mkdir()
    flags = ["--from-bundle", str(bundle), "--org", "acme=beta", "--work", str(work)]
    assert merge.run_merge(_parse(*flags)) == 0
    assert sorted(p.name for p in work.iterdir()) == [merge.MAP, merge.STATE]
    assert merge.run_merge(_parse(*flags, "--apply", "--expect-plan", "0123456789abcdef")) == 0
    dry, applied = imports.calls
    assert dry == {
        "bundle": bundle.resolve(),
        "map": "orgs:\n  acme: beta\n",
        "dry_run": True,
        "plan": "",
    }
    assert applied == {**dry, "dry_run": False, "plan": "0123456789abcdef"}
    assert not work.exists()  # the apply clears what the merge wrote
    assert bundle.is_dir()  # and leaves the operator's bundle where it was


def test_an_apply_without_its_dry_run_is_refused(tmp_path: Path, imports: _Imports) -> None:
    bundle, work = tmp_path / "b", tmp_path / "work"
    bundle.mkdir()
    flags = ["--from-bundle", str(bundle), "--work", str(work)]
    with pytest.raises(merge.MergeRefused, match="holds no dry run"):
        merge.run_merge(_parse(*flags, "--apply"))
    assert merge.run_merge(_parse(*flags)) == 0
    with pytest.raises(merge.MergeRefused, match="run the dry run again with these flags"):
        merge.run_merge(_parse(*flags, "--org", "acme=beta", "--apply"))
    assert len(imports.calls) == 1  # neither refused apply ran an import


@pytest.mark.usefixtures("lite_here")
def test_a_failed_apply_keeps_the_bundle_for_the_run_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, imports: _Imports
) -> None:
    work = tmp_path / "work"
    src = merge.Source("lite", str(tmp_path / "lite"), ())

    def exported(s: merge.Source, out: Path, token_file: Path | None) -> None:
        out.mkdir()
        (out / "manifest.json").write_text("{}")

    monkeypatch.setattr(merge, "fetch", exported)
    flags = ["--from-lite", src.where, "--work", str(work)]
    assert merge.run_merge(_parse(*flags)) == 0
    assert (work / merge.BUNDLE / "manifest.json").exists()
    monkeypatch.setattr(merge, "_import", lambda *a, **k: 1)
    assert merge.run_merge(_parse(*flags, "--apply", "--expect-plan", "0" * 16)) == 1
    assert (work / merge.BUNDLE / "manifest.json").exists()


@pytest.mark.usefixtures("lite_here")
@pytest.mark.parametrize("stop", [KeyboardInterrupt, OSError])
def test_a_dry_run_stopped_part_way_leaves_nothing_the_next_one_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, imports: _Imports, stop: type[BaseException]
) -> None:
    """A fetch stopped part way (Ctrl-C, a full disk) leaves no bundle behind: the next dry
    run would refuse a bundle no state file names, and the bundle holds password hashes."""
    work = tmp_path / "work"
    work.mkdir()
    (work / "notes.txt").write_text("mine")
    flags = ["--from-lite", str(tmp_path / "lite"), "--work", str(work)]

    def stopped(s: merge.Source, out: Path, token_file: Path | None) -> None:
        out.mkdir()
        (out / "memories.jsonl.gz").write_text("x")
        raise stop()

    monkeypatch.setattr(merge, "fetch", stopped)
    with pytest.raises(stop):
        merge.run_merge(_parse(*flags))
    assert sorted(p.name for p in work.iterdir()) == ["notes.txt"]

    def exported(s: merge.Source, out: Path, token_file: Path | None) -> None:
        out.mkdir()
        (out / "manifest.json").write_text("{}")

    monkeypatch.setattr(merge, "fetch", exported)
    assert merge.run_merge(_parse(*flags)) == 0
    assert (work / merge.BUNDLE / "manifest.json").exists()


def test_a_bundle_dry_run_stopped_part_way_leaves_the_operator_s_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, imports: _Imports
) -> None:
    """A dry run of the operator's bundle that fails writing its own files removes them,
    and never the bundle, nor a directory of the operator's own in the work directory."""
    bundle, work = tmp_path / "b", tmp_path / "work"
    bundle.mkdir()
    (work / merge.BUNDLE).mkdir(parents=True)
    real = Path.write_text

    def full(self: Path, text: str, *args: Any, **kwargs: Any) -> int:
        if self.name == merge.STATE:
            raise OSError("No space left on device")
        return real(self, text, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", full)
    with pytest.raises(OSError, match="No space left"):
        merge.run_merge(_parse("--from-bundle", str(bundle), "--work", str(work)))
    assert bundle.is_dir()
    assert sorted(p.name for p in work.iterdir()) == [merge.BUNDLE]


def test_the_work_directory_keeps_the_operator_s_own_files(tmp_path: Path) -> None:
    work = tmp_path / "work"
    work.mkdir()
    (work / "notes.txt").write_text("mine")
    (work / merge.STATE).write_text(json.dumps({"source": "url:https://src"}))
    (work / merge.MAP).write_text("")
    (work / merge.BUNDLE).mkdir()
    (work / "bundle.tar").write_bytes(b"part")
    merge.clear(work)
    assert sorted(p.name for p in work.iterdir()) == ["notes.txt"]


@pytest.mark.parametrize("state", ['{"source": "bundle:/b"}', "{}", "[]", "not json"])
def test_a_bundle_no_state_file_names_as_fetched_stays(tmp_path: Path, state: str) -> None:
    """The bundle and its download go only when the state file names a source the merge
    fetched: one of `--from-bundle`, or a state file that names none, leaves them."""
    work = tmp_path / "work"
    (work / merge.BUNDLE).mkdir(parents=True)
    (work / "bundle.tar").write_bytes(b"mine")
    (work / merge.STATE).write_text(state)
    (work / merge.MAP).write_text("")
    merge.clear(work)
    assert sorted(p.name for p in work.iterdir()) == [merge.BUNDLE, "bundle.tar"]


def test_an_operator_s_bundle_in_the_work_directory_outlasts_the_dry_runs_and_the_apply(
    tmp_path: Path, imports: _Imports
) -> None:
    """`--from-bundle` may name `work/bundle`: neither a dry run run again nor the apply
    removes it, nor a `bundle.tar` of the operator's beside it."""
    work = tmp_path / "work"
    bundle = work / merge.BUNDLE
    bundle.mkdir(parents=True)
    (bundle / "manifest.json").write_text("{}")
    (work / "bundle.tar").write_bytes(b"mine")
    flags = ["--from-bundle", str(bundle), "--work", str(work)]
    assert merge.run_merge(_parse(*flags)) == 0
    assert merge.run_merge(_parse(*flags)) == 0
    assert merge.run_merge(_parse(*flags, "--apply", "--expect-plan", "0" * 16)) == 0
    assert sorted(p.name for p in work.iterdir()) == [merge.BUNDLE, "bundle.tar"]
    assert (bundle / "manifest.json").exists()
    assert len(imports.calls) == 3


def test_a_refused_bundle_dry_run_leaves_the_work_directory_as_it_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A bundle's --org refusal comes before the work directory changes: a first run
    leaves no directory behind, and a later one keeps the last dry run for its apply."""
    from server.cli import instance_bundle

    carried = type("Opened", (), {"manifest": {"orgs": ["acme"]}})()
    monkeypatch.setattr(instance_bundle.Bundle, "open", staticmethod(lambda path: carried))
    monkeypatch.setattr(merge, "_import", _Imports())
    bundle, work = tmp_path / "b", tmp_path / "work"
    bundle.mkdir()
    flags = ["--from-bundle", str(bundle), "--work", str(work)]
    with pytest.raises(merge.MergeRefused, match="carries no org globex"):
        merge.run_merge(_parse(*flags, "--org", "globex"))
    assert not work.exists()
    assert merge.run_merge(_parse(*flags)) == 0
    kept = (work / merge.STATE).read_text()
    with pytest.raises(merge.MergeRefused, match="carries no org globex"):
        merge.run_merge(_parse(*flags, "--org", "globex"))
    assert (work / merge.STATE).read_text() == kept
    assert merge.run_merge(_parse(*flags, "--apply", "--expect-plan", "0" * 16)) == 0


def test_a_bundle_dry_run_run_again_on_its_own_work_directory_goes_through(
    tmp_path: Path, imports: _Imports
) -> None:
    """The clear removes the work directory once it held only the last dry run's files, so
    the dry run makes it again, private, after the clear."""
    bundle, work = tmp_path / "b", tmp_path / "work"
    bundle.mkdir()
    flags = ["--from-bundle", str(bundle), "--work", str(work)]
    assert merge.run_merge(_parse(*flags)) == 0
    assert merge.run_merge(_parse(*flags, "--org", "acme=beta")) == 0
    assert sorted(p.name for p in work.iterdir()) == [merge.MAP, merge.STATE]
    assert work.stat().st_mode & 0o777 == 0o700
    applied = [*flags, "--org", "acme=beta", "--apply", "--expect-plan", "0" * 16]
    assert merge.run_merge(_parse(*applied)) == 0
    assert imports.calls[-1]["map"] == "orgs:\n  acme: beta\n"
    assert not work.exists()


@pytest.mark.usefixtures("lite_here")
def test_a_bundle_an_earlier_dry_run_fetched_may_be_named_with_from_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, imports: _Imports
) -> None:
    """`--from-bundle <work>/bundle` after a dry run that fetched it there reads that bundle:
    the clear leaves it, and from then on the bundle is the operator's."""
    work = tmp_path / "work"

    def exported(s: merge.Source, out: Path, token_file: Path | None) -> None:
        out.mkdir()
        (out / "manifest.json").write_text("{}")

    monkeypatch.setattr(merge, "fetch", exported)
    assert merge.run_merge(_parse("--from-lite", str(tmp_path / "lite"), "--work", str(work))) == 0
    flags = ["--from-bundle", str(work / merge.BUNDLE), "--org", "dev=beta", "--work", str(work)]
    assert merge.run_merge(_parse(*flags)) == 0
    assert merge.run_merge(_parse(*flags, "--apply", "--expect-plan", "0" * 16)) == 0
    assert imports.calls[-1]["bundle"] == (work / merge.BUNDLE).resolve()
    assert (work / merge.BUNDLE / "manifest.json").exists()


@pytest.mark.usefixtures("lite_here")
def test_a_stray_bundle_refusal_keeps_the_last_dry_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, imports: _Imports
) -> None:
    """A fetch refused by a bundle the last dry run's record names as the operator's leaves
    that dry run for its apply."""
    work = tmp_path / "work"

    def exported(s: merge.Source, out: Path, token_file: Path | None) -> None:
        out.mkdir()
        (out / "manifest.json").write_text("{}")

    monkeypatch.setattr(merge, "fetch", exported)
    lite = ["--from-lite", str(tmp_path / "lite"), "--work", str(work)]
    assert merge.run_merge(_parse(*lite)) == 0
    flags = ["--from-bundle", str(work / merge.BUNDLE), "--work", str(work)]
    assert merge.run_merge(_parse(*flags)) == 0
    kept = (work / merge.STATE).read_text()
    with pytest.raises(merge.MergeRefused, match="is no bundle the last dry run fetched"):
        merge.run_merge(_parse(*lite))
    assert (work / merge.STATE).read_text() == kept
    assert merge.run_merge(_parse(*flags, "--apply", "--expect-plan", "0" * 16)) == 0
    assert (work / merge.BUNDLE / "manifest.json").exists()


@pytest.mark.usefixtures("lite_here")
def test_a_download_no_dry_run_wrote_is_refused_before_the_fetch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, imports: _Imports
) -> None:
    """A fetch would write its download over `work/bundle.tar` and the apply would remove
    it, so a file there that no dry run wrote refuses the run, which leaves it."""
    work = tmp_path / "work"
    work.mkdir()
    (work / "bundle.tar").write_bytes(b"mine")

    def never(s: merge.Source, out: Path, token_file: Path | None) -> None:
        raise AssertionError("fetched")

    monkeypatch.setattr(merge, "fetch", never)
    with pytest.raises(
        merge.MergeRefused, match="bundle.tar is no bundle the last dry run fetched"
    ):
        merge.run_merge(_parse("--from-lite", str(tmp_path / "lite"), "--work", str(work)))
    assert (work / "bundle.tar").read_bytes() == b"mine"


def test_a_map_file_where_the_merge_writes_its_own_is_refused(
    tmp_path: Path, imports: _Imports
) -> None:
    """The dry run writes its map at `work/map.yaml` and the apply removes it, so an
    operator's map there would be rewritten, then lost."""
    bundle, work = tmp_path / "b", tmp_path / "work"
    bundle.mkdir()
    work.mkdir()
    (work / merge.MAP).write_text("orgs:\n  acme: beta\n")
    with pytest.raises(merge.MergeRefused, match="is the map the merge writes"):
        merge.run_merge(
            _parse(
                "--from-bundle", str(bundle), "--map", str(work / merge.MAP), "--work", str(work)
            )
        )
    assert (work / merge.MAP).read_text() == "orgs:\n  acme: beta\n"
    assert imports.calls == []


def test_a_bundle_merge_names_every_org_the_bundle_carries_or_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The import brings every org a bundle carries, so --org with a bundle renames: one
    left out would land under its own name, so a list that leaves one out is refused."""
    from server.cli import instance_bundle

    carried = type("Opened", (), {"manifest": {"orgs": ["acme", "globex"]}})()
    monkeypatch.setattr(instance_bundle.Bundle, "open", staticmethod(lambda path: carried))
    bundle = tmp_path / "b"

    def orgs(*flags: str) -> None:
        merge._bundle_orgs(merge.source_of(_parse("--from-bundle", str(bundle), *flags)), bundle)

    orgs()
    orgs("--org", "acme=beta", "--org", "globex")
    with pytest.raises(merge.MergeRefused, match="also carries globex, and a merge brings every"):
        orgs("--org", "acme")
    with pytest.raises(merge.MergeRefused, match="carries no org initech"):
        orgs("--org", "initech")


@pytest.mark.usefixtures("lite_here")
def test_a_bundle_directory_the_merge_did_not_write_is_left_alone(
    tmp_path: Path, imports: _Imports
) -> None:
    work = tmp_path / "work"
    (work / merge.BUNDLE).mkdir(parents=True)
    with pytest.raises(merge.MergeRefused, match="is no bundle the last dry run fetched"):
        merge.run_merge(_parse("--from-lite", str(tmp_path / "lite"), "--work", str(work)))
    assert (work / merge.BUNDLE).is_dir()


def _tar(files: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


class _Server:
    """A source deployment's instance ops: the export is queued, runs, then is ready."""

    def __init__(
        self, tar: bytes, *, status: str = "ready", sha256: str = "", version: str = __version__
    ) -> None:
        self.tar, self.status, self.version = tar, status, version
        self.sha256 = sha256 or hashlib.sha256(tar).hexdigest()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.gets = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer admin-token"
        if request.url.path == "/v1/health":
            return httpx.Response(200, json={"status": "ok", "version": self.version})
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        self.calls.append((op, body))
        half = len(self.tar) // 2
        parts = [self.tar[:half], self.tar[half:]]
        if op == "instance.export":
            return httpx.Response(200, json={"id": "t1", "status": "queued"})
        if op == "instance.transfer.get":
            self.gets += 1
            status = "running" if self.gets == 1 else self.status
            error = "an erasure is under way" if status == "failed" else ""
            return httpx.Response(
                200,
                json={
                    "id": "t1",
                    "status": status,
                    "parts": 2,
                    "sha256": self.sha256,
                    "error": error,
                },
            )
        if op == "instance.bundle.get_part":
            data = base64.b64encode(parts[body["seq"]]).decode()
            return httpx.Response(200, json={"seq": body["seq"], "parts": 2, "data_b64": data})
        if op == "instance.transfer.delete":
            return httpx.Response(200, json={"id": "t1", "status": "deleted"})
        return httpx.Response(404, json={"error": op})


@pytest.fixture
def source(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setattr(merge, "_POLL_S", 0)

    def serve(server: _Server) -> None:
        real = merge._Source.__init__

        def init(self: Any, url: str, token: str) -> None:
            real(self, url, token)
            self.http = httpx.Client(
                base_url=url,
                headers=self.http.headers,
                transport=httpx.MockTransport(server),
                follow_redirects=False,
            )

        monkeypatch.setattr(merge._Source, "__init__", init)

    return serve


def test_a_running_source_exports_and_its_bundle_arrives_whole(tmp_path: Path, source: Any) -> None:
    server = _Server(_tar({"manifest.json": b'{"orgs": ["acme"]}'}))
    source(server)
    out = tmp_path / "bundle"
    src = merge.Source("url", "https://src", ("acme",), namespaces=("notes",))
    merge.pull(src, out, "admin-token")
    assert (out / "manifest.json").read_bytes() == b'{"orgs": ["acme"]}'
    assert server.calls[0] == ("instance.export", {"orgs": ["acme"], "namespaces": ["notes"]})
    assert server.calls[-1] == ("instance.transfer.delete", {"transfer_id": "t1"})
    assert [op for op, _ in server.calls].count("instance.bundle.get_part") == 2
    assert not (tmp_path / "bundle.tar").exists()


def test_a_running_source_s_dry_run_run_again_exports_anew(
    tmp_path: Path, source: Any, imports: _Imports
) -> None:
    """The second dry run's clear removes the first one's bundle and, with it, the work
    directory, which the download needs again."""
    token = tmp_path / "admin.jwt"
    token.write_text("admin-token")
    work = tmp_path / "work"
    server = _Server(_tar({"manifest.json": b'{"orgs": ["acme"]}'}))
    source(server)
    flags = ["--from", "https://src", "--from-token-file", str(token), "--org", "acme"]
    assert merge.run_merge(_parse(*flags, "--work", str(work))) == 0
    assert merge.run_merge(_parse(*flags, "--work", str(work))) == 0
    assert [op for op, _ in server.calls].count("instance.export") == 2
    assert sorted(p.name for p in work.iterdir()) == [merge.BUNDLE, merge.MAP, merge.STATE]
    assert (work / merge.BUNDLE / "manifest.json").exists()


def test_a_source_on_another_release_is_refused_before_it_exports(
    tmp_path: Path, source: Any
) -> None:
    server = _Server(_tar({"manifest.json": b"{}"}), version="0.9.0")
    source(server)
    with pytest.raises(merge.MergeRefused, match="runs Loom 0.9.0 and this deployment Loom"):
        merge.pull(merge.Source("url", "https://src", ("acme",)), tmp_path / "b", "admin-token")
    assert server.calls == []


def test_a_damaged_bundle_is_refused_and_the_source_s_copy_dropped(
    tmp_path: Path, source: Any
) -> None:
    server = _Server(_tar({"manifest.json": b"{}"}), sha256="0" * 64)
    source(server)
    out = tmp_path / "bundle"
    with pytest.raises(merge.MergeRefused, match="arrived damaged"):
        merge.pull(merge.Source("url", "https://src", ("acme",)), out, "admin-token")
    assert not out.exists() and not (tmp_path / "bundle.tar").exists()
    assert server.calls[-1][0] == "instance.transfer.delete"


def test_a_failed_export_names_the_source_s_error(tmp_path: Path, source: Any) -> None:
    server = _Server(b"", status="failed")
    source(server)
    with pytest.raises(merge.MergeRefused, match="ended failed: an erasure is under way"):
        merge.pull(merge.Source("url", "https://src", ("acme",)), tmp_path / "b", "admin-token")
    assert server.calls[-1][0] == "instance.transfer.delete"


def test_a_refusing_source_is_named_with_its_answer(tmp_path: Path, source: Any) -> None:
    def refuse(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/health":
            return httpx.Response(200, json={"version": __version__})
        return httpx.Response(403, json={"error": "AUTH_INSUFFICIENT"})

    source(refuse)
    with pytest.raises(merge.MergeRefused, match="instance.export answered 403"):
        merge.pull(merge.Source("url", "https://src", ("acme",)), tmp_path / "b", "admin-token")


def test_a_token_file_must_hold_a_token(tmp_path: Path) -> None:
    empty = tmp_path / "t"
    empty.write_text("\n")
    with pytest.raises(merge.MergeRefused, match="is empty"):
        merge._token(empty)
    empty.write_text(" tok \n")
    assert merge._token(empty) == "tok"
