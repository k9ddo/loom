"""`loom instance merge`: bring another installation's orgs into this deployment in one
command (docs/operations/consolidation.md#merge-another-installation-in-one-command).

The source is a stopped Loom Lite data directory, the settings file of a deployment whose
stores this host reaches, a running deployment's servers, or a bundle an export wrote.
The dry run fetches the source's bundle into a work directory, writes the map the
`--org` renames give, and plans the import here, as `loom instance import` plans it.
`--apply` with the plan's digest writes that plan from the bundle the dry run fetched,
then removes a bundle it fetched: a second fetch is a later bundle, whose plan nobody
reviewed."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from server.cli._apply import add_apply_flags

STATE = "merge.json"  # what the dry run fetched, from where: --apply refuses another
BUNDLE = "bundle"
MAP = "map.yaml"
_TAR = "bundle.tar"
_OPEN = frozenset({"receiving", "queued", "running"})  # a transfer not yet ended
# not a setting: one run's pause between two reads of an export's state
_POLL_S = 2.0


class MergeRefused(SystemExit):
    """A refusal that names what settles it; the command exits 1 with it."""

    def __init__(self, message: str) -> None:
        super().__init__(f"loom instance merge: {message}")


@dataclass(frozen=True)
class Source:
    kind: str  # lite, env, url or bundle
    where: str  # the absolute path, or the URL
    orgs: tuple[str, ...]  # the source orgs to export; empty with lite or bundle: the default
    renames: dict[str, str] = field(default_factory=dict)  # source org: target org
    namespaces: tuple[str, ...] = ()

    def state(self, map_text: str) -> dict[str, Any]:
        """The record an apply checks: the dry run's source, selection and map."""
        return {
            "source": f"{self.kind}:{self.where}",
            "orgs": sorted(self.orgs),
            "namespaces": sorted(self.namespaces),
            "map_sha256": hashlib.sha256(map_text.encode()).hexdigest(),
        }


def add_merge_parser(isub: Any, run: Any) -> None:
    m = isub.add_parser(
        "merge",
        help="Bring another installation's orgs here in one command: fetch its bundle, plan "
        "the import, and with --apply and the plan's digest write it.",
    )
    src = m.add_mutually_exclusive_group(required=True)
    src.add_argument(
        "--from-lite",
        metavar="PATH",
        type=Path,
        help="A stopped Loom Lite's data directory, exported under its own settings and key, "
        "into another Loom Lite. To a server deployment, move it with `loom lite --move`",
    )
    src.add_argument(
        "--from-env",
        metavar="FILE",
        type=Path,
        help="The settings file of a deployment whose stores this host reaches, exported "
        "under those settings",
    )
    src.add_argument(
        "--from",
        dest="from_url",
        metavar="URL",
        help="A running deployment's address: its servers export the bundle for the token "
        "in --from-token-file",
    )
    src.add_argument(
        "--from-bundle",
        metavar="DIR",
        type=Path,
        help="A bundle `loom instance export` or `loom lite --export` wrote",
    )
    m.add_argument(
        "--from-token-file",
        type=Path,
        help="With --from: a file holding a token that wields platform_admin on the source",
    )
    m.add_argument(
        "--org",
        dest="orgs",
        action="append",
        default=[],
        metavar="ORG[=TARGET]",
        help="A source org to bring, and the org it lands in when that is another name "
        "(repeat; default: Lite's org with --from-lite, every org of the bundle with "
        "--from-bundle, which brings each of them, so name all of them or none)",
    )
    m.add_argument(
        "--namespace",
        dest="namespaces",
        action="append",
        default=[],
        help="Bring only this namespace of the orgs (repeat; default: every one)",
    )
    m.add_argument(
        "--map",
        type=Path,
        default=None,
        help="A map file for namespaces and subjects; the --org renames are added to it",
    )
    m.add_argument(
        "--work",
        type=Path,
        default=Path("loom-merge"),
        help="Where the dry run keeps the bundle and map for --apply (default: ./loom-merge)",
    )
    m.add_argument(
        "--expect-plan",
        default="",
        help="The digest the dry run printed: --apply refuses a plan that changed since",
    )
    add_apply_flags(m, writes="write the plan")
    m.set_defaults(func=run, apply_gated=False)  # the import's own hint names the digest


def source_of(args: argparse.Namespace) -> Source:
    """The source the flags name, refused when they do not fit together."""
    orgs, renames = _orgs(args.orgs)
    if args.from_token_file is not None and not args.from_url:
        raise MergeRefused("--from-token-file goes with --from")
    if args.from_url:
        if args.from_token_file is None:
            raise MergeRefused("--from needs --from-token-file: a platform admin's token")
        kind, where = "url", _url(args.from_url)
    elif args.from_lite is not None:
        # Known before the export, which the import would refuse on a server deployment.
        if why := _lite_refusal(args.from_lite):
            raise MergeRefused(why)
        kind, where = "lite", str(args.from_lite.expanduser().resolve())
    elif args.from_env is not None:
        kind, where = "env", str(args.from_env.expanduser().resolve())
        if not Path(where).is_file():
            raise MergeRefused(f"{where} is not a settings file")
    else:
        kind, where = "bundle", str(args.from_bundle.expanduser().resolve())
        if args.namespaces:
            raise MergeRefused("--namespace selects what an export writes: a bundle holds its own")
    if kind in ("env", "url") and not orgs:
        raise MergeRefused("name the source orgs to bring with --org")
    return Source(kind, where, tuple(orgs), renames, tuple(args.namespaces))


def _lite_refusal(path: Path) -> str | None:
    """Why this deployment takes in no Loom Lite directory, or None: a Lite merges into
    another Lite, and joins a server deployment once the directory `path` moved to that
    type."""
    from server.core import pg
    from server.core.lite_command import lite_flags
    from server.identity.domain import deployment_versions as rules
    from server.identity.domain.deployment_shapes import LITE, shape_of
    from server.settings import settings

    here = shape_of(settings.storage, pg.authority())
    return rules.shape_refusal(LITE, here, lite_flags(str(path)))


def _orgs(given: list[str]) -> tuple[list[str], dict[str, str]]:
    orgs: list[str] = []
    renames: dict[str, str] = {}
    for item in given:
        org, eq, target = item.partition("=")
        if not org or (eq and not target):
            raise MergeRefused(f"--org {item!r}: write ORG or ORG=TARGET")
        if org in orgs:
            raise MergeRefused(f"--org names {org!r} twice")
        orgs.append(org)
        if eq and target != org:
            renames[org] = target
    return orgs, renames


def _url(raw: str) -> str:
    url = raw.rstrip("/")
    if not url.startswith(("https://", "http://")) or "@" in url.partition("://")[2]:
        raise MergeRefused(f"--from {raw!r}: give the source's address, such as https://host")
    return url


def merged_map(src: Source, given: str) -> str:
    """The map file the import follows: the operator's, with the --org renames added."""
    import yaml

    from server.identity.domain.instance_map import MapError, load_map

    raw = yaml.safe_load(given) if given.strip() else {}
    if not isinstance(raw, dict):
        raise MergeRefused("--map: a map file is a YAML mapping")
    orgs = raw.setdefault("orgs", {})
    if not isinstance(orgs, dict):
        raise MergeRefused("--map: its orgs are a mapping of source org to target org")
    for org, target in src.renames.items():
        if orgs.get(org, target) != target:
            raise MergeRefused(f"--org {org}={target}, and --map lands {org} in {orgs[org]}")
        orgs[org] = target
    if not orgs:
        del raw["orgs"]
    text = yaml.safe_dump(raw, sort_keys=False, allow_unicode=True) if raw else ""
    try:
        load_map(text)
    except MapError as e:
        raise MergeRefused(str(e)) from None
    return text


def run_merge(args: argparse.Namespace) -> int:
    src = source_of(args)
    work = args.work.expanduser().resolve()
    if args.map and args.map.expanduser().resolve() == work / MAP:
        # the dry run writes its own map there, and the apply removes it
        raise MergeRefused(f"--map: {work / MAP} is the map the merge writes: keep yours elsewhere")
    try:
        given = args.map.read_text() if args.map else ""
    except OSError as e:
        raise MergeRefused(f"--map: {e}") from None
    map_text = merged_map(src, given)
    if args.dry_run:
        bundle = _prepare(src, work, map_text, args.from_token_file)
    else:
        bundle = _prepared(src, work, map_text)
    rc = _import(bundle, work / MAP, dry_run=args.dry_run, expect_plan=args.expect_plan)
    if rc == 0 and args.dry_run:
        held = "" if src.kind == "bundle" else f"the bundle waits in {work / BUNDLE}, and "
        print(f"{held}--apply writes this plan from it", file=sys.stderr)
    if rc == 0 and not args.dry_run:
        clear(work)
    return rc


def _prepare(src: Source, work: Path, map_text: str, token_file: Path | None) -> Path:
    """Fetch the source's bundle into `work` and write the map and state beside it."""
    fetched = src.kind != "bundle"
    bundle = work / BUNDLE if fetched else Path(src.where)
    # These refusals come before `work` changes, so they keep the last dry run; the fetch
    # replaces it.
    if not fetched:
        _bundle_orgs(src, bundle)
    elif not _last_fetched(work):  # else the clear removes the last fetch's files
        for stray in (bundle, work / _TAR):
            if stray.exists():  # the fetch would meet it, and the apply remove it
                raise MergeRefused(
                    f"{stray} is no bundle the last dry run fetched (a stopped run's, or one"
                    " of your own): remove it, or pass another --work"
                )
    if not fetched and bundle == work / BUNDLE:
        _discard(work, fetched=False)  # the bundle this run reads, whoever fetched it
    else:
        clear(work)
    # after the clear, which removes `work` once it holds nothing else
    work.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        if fetched:
            fetch(src, bundle, token_file)
        (work / MAP).write_text(map_text)
        (work / STATE).write_text(json.dumps(src.state(map_text), indent=2) + "\n")
    except BaseException:  # Ctrl-C too: the next run refuses a bundle no state file names
        _discard(work, fetched=fetched)
        raise
    return bundle


def _bundle_orgs(src: Source, bundle: Path) -> None:
    """Refuse --org naming an org the bundle does not carry, or leaving out one it does: the
    import brings every org a bundle carries, so --org only renames there."""
    from server.cli.instance_bundle import Bundle, BundleError

    try:
        carried = set(Bundle.open(bundle).manifest["orgs"])
    except (BundleError, OSError) as e:
        raise MergeRefused(f"{bundle}: {e}") from None
    if missing := sorted(set(src.orgs) - carried):
        raise MergeRefused(f"{bundle} carries no org {', '.join(missing)}")
    if src.orgs and (left := sorted(carried - set(src.orgs))):
        raise MergeRefused(
            f"{bundle} also carries {', '.join(left)}, and a merge brings every org a bundle "
            "carries: name each with --org, or export a bundle of only the orgs to bring"
        )


def _prepared(src: Source, work: Path, map_text: str) -> Path:
    """The bundle the dry run fetched for this source, selection and map."""
    try:
        held = json.loads((work / STATE).read_text())
    except (OSError, ValueError):
        raise MergeRefused(
            f"{work} holds no dry run: run the command without --apply first, review the "
            "plan, then apply it"
        ) from None
    if held != src.state(map_text):
        raise MergeRefused(
            f"{work} holds the dry run of {held.get('source')} with other orgs or another "
            "map: run the dry run again with these flags"
        )
    return Path(src.where) if src.kind == "bundle" else work / BUNDLE


def clear(work: Path) -> None:
    """Remove what a merge wrote in `work` (the bundle holds password hashes), and `work`
    once nothing else is in it. The bundle goes only when the state file names a source
    the merge fetched: `--from-bundle` may name the operator's own `work/bundle`."""
    if (work / STATE).exists():
        _discard(work, fetched=_last_fetched(work))


def _last_fetched(work: Path) -> bool:
    """Whether the state file in `work` names a source the merge fetched: not when there is
    none, or it names none, as whose bundle sits beside it is then unknown."""
    try:
        held = json.loads((work / STATE).read_text())
    except (OSError, ValueError):
        return False
    source = held.get("source") if isinstance(held, dict) else None
    return isinstance(source, str) and not source.startswith("bundle:")


def _discard(work: Path, *, fetched: bool) -> None:
    """Remove the merge's files from `work`, the bundle and its download when the merge
    fetched it there, and `work` once nothing else is in it."""
    if fetched:
        shutil.rmtree(work / BUNDLE, ignore_errors=True)
        (work / _TAR).unlink(missing_ok=True)
    for name in (MAP, STATE):
        (work / name).unlink(missing_ok=True)
    with suppress(OSError):  # it holds files of the operator's own
        work.rmdir()


def fetch(src: Source, out: Path, token_file: Path | None) -> None:
    """Write the source's bundle to `out`."""
    if src.kind == "url":
        assert token_file is not None  # source_of refuses --from without it
        pull(src, out, _token(token_file))
        return
    if src.kind == "lite":
        argv = ["lite", "--path", src.where, "--export", "--out", str(out)]
    else:
        argv = ["instance", "export", "--out", str(out)]
    argv += [f"--org={o}" for o in src.orgs] + [f"--namespace={n}" for n in src.namespaces]
    print(f"→ export from {src.where}", file=sys.stderr)
    done = subprocess.run(
        [sys.executable, "-m", "server.cli", *argv], env=source_env(src), check=False
    )
    if done.returncode:
        shutil.rmtree(out, ignore_errors=True)
        raise SystemExit(done.returncode)


def source_env(src: Source) -> dict[str, str]:
    """The exporting child's environment: this deployment's LOOM_ settings left out, so
    the source's own settings file is all it reads (Lite's is in its data directory)."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("LOOM_")}
    if src.kind == "env":
        env["LOOM_ENV_FILE"] = src.where
    return env


def _token(path: Path) -> str:
    try:
        token = path.read_text().strip()
    except OSError as e:
        raise MergeRefused(f"--from-token-file: {e}") from None
    if not token:
        raise MergeRefused(f"--from-token-file: {path} is empty")
    return token


def _import(bundle: Path, map_file: Path, *, dry_run: bool, expect_plan: str) -> int:
    from server.cli.instance import cmd_import

    args = argparse.Namespace(bundle=bundle, map=map_file, dry_run=dry_run, expect_plan=expect_plan)
    return cmd_import(args)


class _Source:
    """A running deployment's instance ops, called with a platform admin's token."""

    def __init__(self, url: str, token: str) -> None:
        import httpx

        self.url = url
        # A redirect would carry the token elsewhere: the operator passes the address.
        self.http = httpx.Client(
            base_url=url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=120,
            follow_redirects=False,
        )

    def call(self, op: str, body: dict[str, Any]) -> dict[str, Any]:
        import httpx

        try:
            r = self.http.post(f"/v1/{op}", json=body)
        except httpx.HTTPError as e:
            raise MergeRefused(f"{self.url}: {op}: {e}") from None
        if r.status_code != 200:
            raise MergeRefused(f"{self.url}: {op} answered {r.status_code}: {r.text[:400]}")
        got = r.json()
        if not isinstance(got, dict):
            raise MergeRefused(f"{self.url}: {op} answered no object")
        return got


def pull(src: Source, out: Path, token: str) -> None:
    """Ask the source's servers to export the orgs, wait for the bundle, download it
    checked against its SHA-256, unpack it into `out`, and drop the source's copy."""
    from server.cli.instance_bundle import BundleError, unpack

    source = _Source(src.where, token)
    with source.http:
        _same_release(source)
        body: dict[str, Any] = {"orgs": list(src.orgs)}
        if src.namespaces:
            body["namespaces"] = list(src.namespaces)
        t = source.call("instance.export", body)
        print(f"→ {src.where} exports {', '.join(src.orgs)} (transfer {t['id']})", file=sys.stderr)
        try:
            t = _ended(source, str(t["id"]))
            tar = out.parent / _TAR
            try:
                _download(source, t, tar)
                with tar.open("rb") as fh:
                    unpack(fh, out)
            except BundleError as e:
                shutil.rmtree(out, ignore_errors=True)
                raise MergeRefused(f"the bundle {src.where} sent: {e}") from None
            finally:
                tar.unlink(missing_ok=True)
        finally:
            _drop(source, str(t["id"]))


def _same_release(source: _Source) -> None:
    """Refuse, before an export, a source whose servers run another Loom release than this
    build: consolidation brings in a deployment of this one's version. The bundle's record
    of the migrations its stores applied is checked when the plan reads it."""
    import httpx

    from server import __version__

    try:
        r = source.http.get("/v1/health")
        theirs = r.json().get("version") if r.status_code == 200 else None
    except (httpx.HTTPError, ValueError, AttributeError) as e:
        raise MergeRefused(f"{source.url}: /v1/health: {e}") from None
    if theirs is None:
        raise MergeRefused(f"{source.url}: /v1/health answered {r.status_code} with no version")
    if theirs != __version__:
        raise MergeRefused(
            f"{source.url} runs Loom {theirs} and this deployment Loom {__version__}: "
            "consolidation brings in a deployment of this deployment's version and type. "
            "Upgrade the older one in place first (docs/operations/upgrades.md), then merge"
        )


def _ended(source: _Source, transfer_id: str) -> dict[str, Any]:
    while True:
        t = source.call("instance.transfer.get", {"transfer_id": transfer_id})
        if t["status"] not in _OPEN:
            break
        time.sleep(_POLL_S)
    if t["status"] != "ready":
        raise MergeRefused(
            f"{source.url}: the export ended {t['status']}: {t.get('error') or 'no error named'}"
        )
    return t


def _download(source: _Source, t: dict[str, Any], tar: Path) -> None:
    digest = hashlib.sha256()
    with open(tar, "xb", opener=_private) as fh:
        for seq in range(int(t["parts"])):
            part = source.call("instance.bundle.get_part", {"transfer_id": t["id"], "seq": seq})
            data = base64.b64decode(part["data_b64"])
            digest.update(data)
            fh.write(data)
    if digest.hexdigest() != t["sha256"]:
        raise MergeRefused(f"the bundle of transfer {t['id']} arrived damaged: run it again")


def _drop(source: _Source, transfer_id: str) -> None:
    """The source's stored bundle holds password hashes: it goes once fetched, or once the
    export failed. Where the source refuses, its retention drops it."""
    try:
        source.call("instance.transfer.delete", {"transfer_id": transfer_id})
    except MergeRefused as e:
        print(f"! {e}: the source keeps the bundle until its retention ends", file=sys.stderr)


def _private(path: str, flags: int) -> int:
    return os.open(path, flags, 0o600)
