"""`loom instance absorb`: bring every row another deployment's orgs hold into this
deployment, their history, conversations, tasks, runs and audit trail included
(docs/operations/consolidation.md#absorb-a-whole-installation).

Run on this deployment, with its settings. The source is another deployment of this
one's type and version (`server.identity.domain.deployment_versions`): its ClickHouse
(`--from-clickhouse`), and under the Postgres memory authority its Postgres too
(`--from-postgres`). Its orgs are new here. A dry run reports what the orgs hold and what stays
behind. `--apply --live` copies while the source still serves, holding back accounts,
grants and sign-in links, and under the Postgres authority Postgres and the originals' rows;
run it as often as wanted. The last run, `--apply` with every
process of the source stopped, copies what changed since, lands those, and fences the
source, which then refuses to start (`loom deployment move --release-source` undoes it);
a source that keeps other orgs serves them and refuses the absorbed ones.

`absorb` is the engine, which the `instance_transfers` worker runs too, for an
`instance.absorb` a platform admin queues from the dashboard or an SDK.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from server.cli import absorb_objects
from server.cli._apply import add_apply_flags
from server.core.lite_command import lite_flags
from server.identity.domain import deployment_versions as rules
from server.identity.domain.deployment_shapes import CLICKHOUSE, POSTGRES

PASSWORD_ENV = "LOOM_ABSORB_CH_PASSWORD"
PG_PASSWORD_ENV = "LOOM_ABSORB_PG_PASSWORD"
# The cache kinds an absorb raises under the Postgres authority, beside the grant cache's.
ANNOUNCED = ("blacklist", "config", "namespaces", "revocation")
ACTOR = "process:cli:instance"


class AbsorbRefused(Exception):
    """What the operator must change first: the command prints it, a transfer fails with it."""


Say = Callable[[str], None]


@dataclass(frozen=True)
class Request:
    """One absorb run, from the command line or a queued transfer."""

    clickhouse: str  # the source's ClickHouse URL; a password in it wins over the one below
    clickhouse_password: str = ""
    postgres: str | None = None  # the source's Postgres DSN, under the Postgres authority
    postgres_password: str | None = None
    orgs: tuple[str, ...] = ()  # empty: every org the source holds
    source_root: str | None = None  # the source's root secret: what it sealed is sealed again
    live: bool = False
    dry_run: bool = True
    actor: str = ACTOR


@dataclass
class Outcome:
    orgs: list[str]
    rows: int = 0
    landed: bool = False  # the last run ran: the orgs are served here, the source fenced
    owed: dict[str, int] = field(default_factory=dict)  # what the source's queues still hold


def add_absorb_parser(isub: Any) -> None:
    p = isub.add_parser(
        "absorb",
        help="Bring every row of another deployment's orgs here, history included: copy "
        "while it serves (--live), then a last pass with it stopped lands its accounts "
        "and fences it.",
    )
    p.add_argument(
        "--from-clickhouse",
        required=True,
        metavar="URL",
        help=f"The source's ClickHouse, https://user@host:8443[/database]; its password from "
        f"the URL or {PASSWORD_ENV}",
    )
    p.add_argument(
        "--from-postgres",
        metavar="DSN",
        default=None,
        help=f"The source's Postgres, when it runs the Postgres memory authority (as this "
        f"deployment must); its password from the DSN or {PG_PASSWORD_ENV}",
    )
    p.add_argument(
        "--org",
        dest="orgs",
        action="append",
        default=[],
        help="An org of the source to bring (repeat; default: every org it holds)",
    )
    p.add_argument(
        "--source-secret-file",
        type=Path,
        default=None,
        help="A file holding the source's root secret (its LOOM_JWT_SECRET): the credentials "
        "it sealed are sealed again here; without it they stay behind",
    )
    p.add_argument(
        "--live",
        action="store_true",
        help="Copy while the source serves, holding back its accounts, bots, grants and sign-in "
        "links; a later run without --live, with the source stopped, finishes",
    )
    add_apply_flags(p, writes="copy")
    p.set_defaults(func=_cli)


def _cli(args: argparse.Namespace) -> int:
    try:
        return run_absorb(args)
    except AbsorbRefused as e:
        raise SystemExit(f"loom instance absorb: {e}") from None


def run_absorb(args: argparse.Namespace) -> int:
    request = Request(
        clickhouse=args.from_clickhouse,
        clickhouse_password=os.environ.get(PASSWORD_ENV, ""),
        postgres=args.from_postgres,
        postgres_password=os.environ.get(PG_PASSWORD_ENV) or None,
        orgs=tuple(args.orgs),
        source_root=_root(args.source_secret_file),
        live=args.live,
        dry_run=args.dry_run,
    )
    out = absorb(request)
    if out.landed:
        _announce(out.orgs)
    return 0


def source_orgs(request: Request) -> list[str]:
    """The orgs the request names, else every org its source holds, read once the source
    passed the checks each pass runs first: a source of another version may hold none of
    the tables they are read from."""
    if request.orgs:
        return sorted(set(request.orgs))
    return _checked(request, print).held_there


def _held_there(src: Any, database: str, side: _PgSide | None) -> list[str]:
    """Every org the source holds: under the Postgres authority those of its Postgres
    namespaces, the authority, which its ClickHouse only mirrors, a delivery behind."""
    from server.cli import consolidate_ch as cc

    return side.orgs() if side is not None else cc.source_orgs(src, database)


def _address(request: Request) -> Any:
    from server.cli import move_ch

    try:
        return move_ch.parse_clickhouse_url(request.clickhouse, request.clickhouse_password)
    except move_ch.MoveRefused as e:
        raise AbsorbRefused(str(e)) from None


@dataclass(frozen=True)
class _Checked:
    """A source that passed the checks each pass runs first, and the orgs it holds."""

    there: tuple[Any, Any]  # the source's client and endpoint
    here: tuple[Any, Any]  # this deployment's
    pg_side: _PgSide | None  # under the Postgres authority
    deployment_id: str
    held_there: list[str]
    telemetry: _Telemetry


def _checked(request: Request, say: Say) -> _Checked:
    """Refuse a source this deployment takes no orgs from: its own stores, a source of
    another authority or version, or one a table rebuild left part way."""
    from server.cli import move_ch
    from server.settings import settings

    here_pg = _refuse_this_deployment(request)
    address = _address(request)
    source = move_ch.server_endpoint(address)
    target = move_ch.server_endpoint(_here(settings))
    if (address.host, address.port, address.database) == (
        settings.ch_host,
        int(settings.ch_port),
        settings.ch_database,
    ):
        raise AbsorbRefused("the source is this deployment's own ClickHouse")
    src, dst = move_ch.connect(source), move_ch.connect(target)
    side = _PgSide(request.postgres, request.postgres_password, settings.pg_dsn, say)
    pg_side = side if here_pg else None
    deployment_id = _source_checks(src, source.database, here_pg)
    try:
        move_ch.refuse_rebuilding(src, source.database)
    except move_ch.MoveRefused as e:
        raise AbsorbRefused(str(e)) from None
    _check_versions(src, source.database, dst, target.database, pg_side)
    _check_mode_steps(pg_side)
    telemetry = _check_roll_ups(src, source.database, dst, target.database)
    held_there = _held_there(src, source.database, pg_side)
    return _Checked((src, source), (dst, target), pg_side, deployment_id, held_there, telemetry)


@dataclass(frozen=True)
class _Telemetry:
    """The databases of the SLI roll-ups the schemas feed (`move_ch.telemetry_database`):
    the source's, and this deployment's, which holds one wherever the source does
    (`_check_roll_ups` refuses the rest)."""

    there: str | None
    here: str | None

    def pair(self) -> tuple[str, str] | None:
        """The source's roll-up database and this deployment's, which an absorb copies the
        orgs' minutes between; None where the source holds no roll-up."""
        if self.there is None:
            return None
        assert self.here is not None  # `_check_roll_ups` refuses a source roll-up with none here
        return self.there, self.here


def _check_roll_ups(src: Any, source_db: str, dst: Any, target_db: str) -> _Telemetry:
    """Refuse a source whose SLI roll-up this deployment has nowhere to take, or either
    side where more than one database's roll-up folds the schema's ledger."""
    from server.cli import move_ch

    try:
        theirs = move_ch.telemetry_database(src, source_db)
        ours = move_ch.telemetry_database(dst, target_db)
    except move_ch.MoveRefused as e:
        raise AbsorbRefused(str(e)) from None
    if theirs is not None and ours is None:
        raise AbsorbRefused(
            f"this deployment holds no SLI roll-up beside {target_db}: run this build's "
            "migrations here"
        )
    return _Telemetry(theirs, ours)


def absorb(request: Request, say: Say = print, stop: Callable[[], bool] = lambda: False) -> Outcome:
    """Run one absorb pass, a plan alone with `dry_run`; each line it reports goes to `say`.
    `stop` is asked between partitions: true ends the pass where it is, to resume later.
    The caller announces the orgs to this deployment's processes once they `landed`."""
    from server.cli import consolidate_ch as cc

    checked = _checked(request, say)
    (src, source), (dst, target) = checked.there, checked.here
    pg_side, held_there = checked.pg_side, checked.held_there
    named = _absorbed_orgs(request, held_there, source)
    absorb_id = _absorb_key(checked, named)
    done = cc.recorded(dst, target.database, absorb_id)
    if not done:
        _refuse_unheld(request.orgs, held_there, source)
    fence = _Fence((src, source.database), (dst, target.database), held_there, say)
    landed = _move_row(dst, target.database, absorb_id, "target")
    if landed and landed["state"] == "moved":
        # The cutover ran: copying again would bring the source's fence along with it. An
        # org named that the source let go before the absorb landed is none it took on.
        brought = cc.recorded_orgs(done)
        held_now = [o for o in named if o in held_there]
        _refuse_taken_on(brought, held_now, postgres=pg_side is not None)
        absorbed = [o for o in named if o in brought]
        say(f"✓ {', '.join(absorbed)} were absorbed here already")
        if request.dry_run:
            return Outcome(absorbed)
        fence.write(landed, absorbed)
        return Outcome(absorbed, landed=True)
    # An org named that the source let go since an earlier pass keeps the record's key and
    # leaves the pass, which deletes what was copied of it here (`_Landing._track_orgs`).
    orgs = [o for o in named if o in held_there]
    if not orgs:
        raise AbsorbRefused(f"{source.describe} holds none of {', '.join(named)} now")
    if not done:
        if set(orgs) != set(held_there):
            _refuse_beside_whole(checked)
        _refuse_beside_named(checked, orgs)
    copied = pg_side is not None and pg_side.copied(absorb_id)
    _check_pass(request, copied)
    owed = _preflight(request, checked, orgs, done, copied, say)
    copy = _Landing(
        (src, source), (dst, target), orgs, absorb_id, landed, pg_side, fence, checked.telemetry
    )
    left = copy.orgs_left(done, copied)
    if request.dry_run:
        if left:
            say(
                f"  {', '.join(left)} left the source since an earlier pass: the run deletes "
                "what was copied of them here"
            )
        return Outcome(orgs, owed=owed)
    if owed and not request.live:
        from server.cli.consolidate_pg import owed_text

        raise AbsorbRefused(owed_text(owed))
    return copy.run(request, done, owed, say, stop, committed=copied)


def record_key(deployment_id: str, orgs: list[str], held_there: list[str]) -> str:
    """The absorb's record: `*` for a pass that brings every org the source holds, named
    or not, however many it holds by the last pass; else the orgs it brings. Each unit is
    recorded with the run's orgs (`consolidate_ch.Absorb.org_set`), so an org that
    appeared since an earlier pass has its rows copied by the next."""
    whole = set(orgs) == set(held_there)
    return f"{_key_prefix(deployment_id)}{'*' if whole else ','.join(orgs)}"


def _key_prefix(deployment_id: str) -> str:
    """The start of the record key of every absorb from the source `deployment_id`."""
    return f"absorb:{deployment_id}:"


def _absorb_key(checked: _Checked, orgs: list[str]) -> str:
    """`record_key`, but a pass of every org the source holds takes the record of exactly
    these orgs when no absorb of the whole source applies to them: none was begun here and
    one of these orgs was (the source let its other orgs go since), or under the ClickHouse
    authority one landed that brought none of them (the source, released, took them on and
    let the orgs it brought go). The `*` record would refuse either pass: its first pass
    the rows the named one copied (`_target_checks`), and once landed the orgs it did not
    bring (`_refuse_taken_on`).

    A pass whose own key no pass recorded takes the one begun absorb it is a pass of, once
    the source let some of that absorb's orgs go: the pass names only orgs it copied, and
    each of those the source still holds, and for `*` every org the source holds. The pass
    then deletes what was copied of the others (`_Landing._track_orgs`); without this, the
    run of exactly those orgs that `_refuse_beside_named` asks for would key a record of
    its own and be refused again."""
    from server.cli import consolidate_ch as cc

    dst, target = checked.here
    key = _orgs_key(checked, orgs)
    if cc.recorded(dst, target.database, key):
        return key
    prefix = _key_prefix(checked.deployment_id)
    named, held = set(orgs), set(checked.held_there)
    found = [
        k
        for k, copied in cc.begun_absorbs(dst, target.database, prefix).items()
        if named <= set(copied)
        and set(copied) & held <= named
        and (k != f"{prefix}*" or held <= named)
    ]
    return found[0] if len(found) == 1 else key


def _orgs_key(checked: _Checked, orgs: list[str]) -> str:
    key = record_key(checked.deployment_id, orgs, checked.held_there)
    named = record_key(checked.deployment_id, orgs, [])
    if key == named:
        return key
    if _begun(checked, key):
        return named if _landed_apart(checked, key, orgs) else key
    return named if _begun(checked, named) else key


def _begun(checked: _Checked, key: str) -> bool:
    """Whether this deployment records a pass of the absorb `key`, landed or not."""
    from server.cli import consolidate_ch as cc

    dst, target = checked.here
    return bool(cc.recorded(dst, target.database, key)) or (
        _move_row(dst, target.database, key, "target") is not None
    )


def _landed_apart(checked: _Checked, key: str, orgs: list[str]) -> bool:
    """Whether the absorb `key` landed here bringing none of `orgs`, under the ClickHouse
    authority: under the Postgres one an absorb takes the whole source once, and an org the
    source took on since comes by a merge (`_refuse_taken_on`)."""
    from server.cli import consolidate_ch as cc

    if checked.pg_side is not None:
        return False
    dst, target = checked.here
    if not _landed(dst, target.database, key):
        return False
    return not set(cc.recorded_orgs(cc.recorded(dst, target.database, key))) & set(orgs)


def _refuse_taken_on(brought: list[str], orgs: list[str], *, postgres: bool) -> None:
    """Refuse orgs a landed absorb of every org the source held did not bring: the source
    took them on since (a released source serves again). Each comes by its own absorb, or
    under the Postgres authority, where an absorb brings every org the source holds and
    those it brought are held here, by a merge."""
    if taken := sorted(set(orgs) - set(brought)):
        them = "it" if len(taken) == 1 else "them"
        how = (
            f"merge {them} with `loom instance merge`"
            if postgres
            else f"bring {them} with " + " ".join(f"--org {o}" for o in taken)
        )
        raise AbsorbRefused(
            f"the absorb of every org the source held landed {', '.join(brought)} here; it "
            f"holds {', '.join(taken)} since: {how}"
        )


def _refuse_beside_whole(checked: _Checked) -> None:
    """Refuse a first pass of some of the source's orgs once an absorb of all of them was
    begun here and has not landed: that absorb copies these orgs already, and its last pass
    brings each org the source holds by then. Once it landed, an org the source took on
    since comes by its own absorb, and one it brought is refused as held here."""
    from server.cli import consolidate_ch as cc

    (dst, target), source = checked.here, checked.there[1]
    every = checked.held_there
    whole = record_key(checked.deployment_id, every, every)
    if _landed(dst, target.database, whole):
        return
    if cc.recorded(dst, target.database, whole):
        raise AbsorbRefused(
            f"an absorb of every org {source.describe} holds was begun here: run it again "
            "with no --org, which brings each org the source holds"
        )


def _refuse_beside_named(checked: _Checked, orgs: list[str]) -> None:
    """Refuse a first pass once an absorb of some of its orgs was begun here under another
    record, landed or not: the pass would copy them again, and its first pass refuses the
    rows that absorb copied as held here, toward a merge that absorb's next pass deletes.
    Each such absorb goes on with its own --org, and the orgs none of them brought come by
    theirs."""
    from server.cli import consolidate_ch as cc

    (dst, target), source = checked.here, checked.there[1]
    database = target.database
    prefix = _key_prefix(checked.deployment_id)
    begun = {k: o for k, o in cc.begun_absorbs(dst, database, prefix).items() if set(o) & set(orgs)}
    if not begun:
        return
    steps = [
        "run " + " ".join(f"--org {o}" for o in named) + " until it lands"
        for key, named in sorted(begun.items())
        if not _landed(dst, database, key)
    ]
    if rest := sorted(set(orgs).difference(*begun.values())):
        steps.append("bring the others with " + " ".join(f"--org {o}" for o in rest))
    which = " and of ".join(", ".join(named) for named in sorted(begun.values()))
    them = "an absorb of {} from {} was" if len(begun) == 1 else "absorbs of {} from {} were"
    raise AbsorbRefused(
        f"{them.format(which, source.describe)} begun here, which this pass would copy "
        f"again: {', then '.join(steps) or 'each landed here already'}"
    )


def _landed(dst: Any, database: str, key: str) -> bool:
    """Whether the absorb `key` ran its cutover here."""
    landed = _move_row(dst, database, key, "target")
    return landed is not None and landed["state"] == "moved"


def _check_pass(request: Request, copied: bool) -> None:
    """Refuse a pass while the source serves once a last pass copied its Postgres: the orgs
    are served here since, and what the source wrote after would not match that copy."""
    if request.live and copied:
        raise AbsorbRefused(
            "the last pass copied the source's Postgres, and the orgs are served here since: "
            "finish with the last pass, the source stopped (no --live)"
        )


def _refuse_this_deployment(request: Request) -> bool:
    """Refuse a deployment no absorb lands in, and a source whose Postgres this request
    names or leaves out against this deployment's type; whether this one runs under the
    Postgres authority."""
    from server.core import pg
    from server.settings import settings

    if settings.storage == "chdb":
        flags = lite_flags(settings.chdb_path)
        raise AbsorbRefused(rules.absorb_on_lite(flags, postgres=bool(request.postgres)))
    if settings.cell:
        raise AbsorbRefused("a cell of a cells deployment places orgs with `loom cell`")
    here_pg = pg.enabled()
    if request.postgres and not here_pg:
        raise AbsorbRefused(f"--from-postgres: {rules.shape_refusal(POSTGRES, CLICKHOUSE)}")
    if here_pg and not request.postgres:
        raise AbsorbRefused(f"--from-postgres: {rules.NAME_THE_POSTGRES}")
    return here_pg


def _absorbed_orgs(request: Request, held_there: list[str], source: Any) -> list[str]:
    """The orgs the pass brings: those the request names, else every org the source holds;
    under the Postgres authority every org the source holds."""
    from server.core import pg
    from server.identity.domain.instance_map import org_refusal

    for org in request.orgs:
        if reason := org_refusal(org):
            raise AbsorbRefused(f"--org {org!r}: {reason}")
    orgs = sorted(set(request.orgs)) or sorted(held_there)
    if not orgs:
        raise AbsorbRefused(f"{source.describe} holds no org")
    if pg.enabled() and (left := sorted(set(held_there) - set(orgs))):
        raise AbsorbRefused(
            f"the source would keep serving {', '.join(left)}, and under the Postgres authority "
            "it has no org directory to refuse the orgs it gave away: absorb every org it "
            "holds, or merge some with `loom instance merge`"
        )
    return orgs


def _refuse_unheld(named: Sequence[str], held_there: list[str], source: Any) -> None:
    """Refuse, on a first pass, an org the request names that the source holds no namespace
    of: a typo would key a record no absorb of every org finds. A later pass may name one
    the source let go since, which that first pass found there: the key finds the record,
    and the pass deletes what was copied of it here."""
    if missing := sorted(set(named) - set(held_there)):
        held = ", ".join(held_there[:20]) + (" …" if len(held_there) > 20 else "")
        raise AbsorbRefused(
            f"--org {', '.join(missing)}: {source.describe} holds no such org (it holds "
            f"{held or 'none'})"
        )


def _preflight(
    request: Request,
    checked: _Checked,
    orgs: list[str],
    done: Mapping[Any, Any],
    copied: bool,
    say: Say,
) -> dict[str, int]:
    """The checks before a copy, then its plan: what the source's Postgres still owes.
    `done` holds what earlier passes recorded, and `copied` says whether one's Postgres
    copy committed here."""
    (src, source), (dst, target), side = checked.there, checked.here, checked.pg_side
    resuming = bool(done) or copied
    _target_checks(dst, target.database, checked.telemetry.here, orgs, resuming)
    _refuse_custom_retention(src, source.database, orgs, side)
    _refuse_unrevoked(checked, orgs)
    found = {"ClickHouse": _bucket_objects(src, source.database, orgs)}
    if side is not None:
        found["Postgres"] = side.check(orgs, resuming)
    _check_bucket_objects(found, say)
    live = _serving(src, source.database) + (side.serving() if side is not None else [])
    if live and not request.live:
        raise AbsorbRefused(
            "the source still serves (" + ", ".join(live) + "): stop every process of it, or "
            "pass --live for a pass that holds back its accounts"
        )
    sli = checked.telemetry.there
    _plan(src, source, orgs, request, resuming, say, sli=sli, postgres=side is not None)
    return side.plan(orgs, request.live, copied) if side is not None else {}


def _refuse_unrevoked(checked: _Checked, orgs: list[str]) -> None:
    """Refuse while the source revokes outright a subject that names no org and this
    deployment does not (`absorb_revocations.refusal`), each side read from its authority."""
    from server.cli import absorb_revocations as ar

    (src, source), (dst, target), side = checked.there, checked.here, checked.pg_side
    if side is not None:
        why = side.revocation_refusal(orgs)
    else:
        why = ar.ch_refusal(src, source.database, dst, target.database, orgs)
    if why:
        raise AbsorbRefused(why)


@dataclass
class _Landing:
    """A pass's copy and, after its last run, the cutover: the record here, then the
    source's fence."""

    there: tuple[Any, Any]  # the source's client, its endpoint
    here: tuple[Any, Any]  # this deployment's
    orgs: list[str]
    absorb_id: str
    landed: dict[str, Any] | None  # the record an earlier run left here
    side: _PgSide | None
    fence: _Fence
    telemetry: _Telemetry

    def run(
        self,
        request: Request,
        done: dict[Any, Any],
        owed: dict[str, int],
        say: Say,
        stop: Callable[[], bool],
        *,
        committed: bool = False,
    ) -> Outcome:
        """`committed`: an earlier run's Postgres copy committed here."""
        from server.cli import consolidate_ch as cc
        from server.cli import move_ch
        from server.core import object_store as objects

        (_, source), (dst, target), orgs = self.there, self.here, self.orgs
        reseal = _resealer(request.source_root)
        a = cc.Absorb(
            source=source,
            target=target,
            orgs=list(orgs),
            run_id=uuid.uuid4().hex[:12],
            absorb_id=self.absorb_id,
            reseal=reseal,
            final=not request.live,
            progress=say,
            stop=stop,
            relocation=absorb_objects.here(),
            committed=committed,
        )
        if (side := self.side) is not None:
            # Every last pass: a copy recorded already is checked against the source again.
            a.commit = lambda: side.copy(a, reseal)
            a.after_copy = frozenset(absorb_objects.CH_TABLES)
        else:
            a.commit = lambda: self._revocations(say, a.held)
        if not request.live:
            self._settle(say, stop)
        row = self._row(request, source, target)
        _record_move(dst, target.database, row, say)
        self._track_orgs(done, committed, say)
        try:
            sli = cc.absorb_telemetry(a, self.telemetry.pair())
            report = cc.absorb_all(a)
            if sli:
                report.tables[:0] = sli.tables
        except cc.Diverged as e:
            raise AbsorbRefused(str(e)) from None
        except (move_ch.MoveRefused, RuntimeError, objects.ObjectStoreError) as e:
            raise AbsorbRefused(f"{e}; run it again to resume") from None
        say(f"✓ copied {report.rows:,} rows of {', '.join(orgs)}")
        if request.live:
            held = (
                "accounts, bots, grants and sign-in links"
                if self.side is None
                else "Postgres, the originals' rows, accounts, bots, grants and sign-in links"
            )
            say(f"  {held} wait for the last run, with the source stopped")
            return Outcome(orgs, rows=report.rows, owed=owed)
        landed = {**row, "state": "moved", "updated_at": datetime.now(UTC)}
        _record_move(dst, target.database, landed, say)
        self.fence.write(landed, orgs)
        return Outcome(orgs, rows=report.rows, landed=True)

    def _revocations(self, say: Say, held: list[str]) -> None:
        """With ClickHouse alone, copy the orgs' token revocations before the identity
        tables land (`absorb_revocations.carry_ch`), past the bots `held` leaves out; each
        last pass copies them again."""
        from server.cli import absorb_revocations as ar

        (src, source), (dst, target) = self.there, self.here
        n = ar.carry_ch(src, source.database, dst, target.database, self.orgs, held)
        say(f"  ✓ revoked_tokens: {n:,} revocation(s) of the orgs and their bots")

    def _settle(self, say: Say, stop: Callable[[], bool]) -> None:
        """Wait, before a last pass copies, until the source's roll-ups fold what its
        processes took last. A roll-up of the ledger still behind refuses: this deployment
        folds none of the ledger rows the absorb copies (`consolidate_ch.RESET`), so a row
        the source's views have not folded would count in no roll-up. The others are named.
        A pass `stop` cuts off ends as one stopped while it copies does."""
        from server.cli import move_ch

        (src, source), sli = self.there, self.telemetry.there
        late = move_ch.settle_ledger(src, source.database, say, telemetry=sli, stop=stop)
        if stop():
            raise AbsorbRefused("the absorb was stopped part way; run it again to resume")
        if late:
            raise AbsorbRefused(
                f"the source's roll-ups {', '.join(late)} have not folded the last rows of "
                "its ledger, and this deployment folds none of the ledger rows an absorb "
                "copies: let them catch up (the source's `system.view_refreshes` holds each "
                "one's status and last exception), then run the absorb again"
            )
        beat = self.side.last_beat_ms() if self.side is not None else 0
        behind = move_ch.settle_roll_ups(
            src, source.database, say, telemetry=sli, beat_ms=beat, stop=stop
        )
        if stop():
            raise AbsorbRefused("the absorb was stopped part way; run it again to resume")
        if behind:
            say(
                f"  the source's roll-ups {', '.join(behind)} have not refreshed since its "
                "processes stopped: their roll-ups of what it took last stay behind"
            )

    def _track_orgs(self, done: Mapping[Any, Any], committed: bool, say: Say) -> None:
        """Keep the absorb's record of the orgs it copied rows of here (`ORGS_RECORD`), and
        delete what earlier passes copied of an org the source no longer holds, which a
        pass of every org it holds left behind otherwise: the org never landed here, so
        those rows, the objects they name in this deployment's bucket and the state this
        deployment's workers derived from them are the absorb's alone. Once the Postgres
        copy committed, the orgs are served here and any change of them refuses, an org
        taken on included, before a unit copies a row of it."""
        from server.cli import consolidate_ch as cc
        from server.core import object_store as objects

        (dst, target), orgs = self.here, self.orgs
        before = cc.recorded_orgs(done)
        left = self.orgs_left(done, committed)
        if set(orgs) - set(before):
            cc.record_orgs(dst, target.database, self.absorb_id, [*before, *orgs])
        if not left:
            return
        # The objects first: a run that stops after them finds the rows naming them again.
        here = absorb_objects.here()
        copies = cc.copied_objects(dst, target.database, left, here.root) if here else []
        asyncio.run(objects.delete_locations(copies))
        dropped = cc.drop_orgs(dst, target.database, left)
        if sli := self.telemetry.here:
            dropped |= {f"{sli}.{t}": n for t, n in cc.drop_orgs(dst, sli, left).items()}
        state = self.side.drop_worker_state(left) if self.side is not None else 0
        cc.record_orgs(dst, target.database, self.absorb_id, orgs)
        say(
            f"  {', '.join(left)} left the source since an earlier pass; deleted what was "
            f"copied of them here: {sum(dropped.values()):,} rows, {len(copies):,} objects in "
            f"this deployment's bucket, {state:,} vector state rows"
        )

    def orgs_left(self, done: Mapping[Any, Any], committed: bool) -> list[str]:
        """The orgs earlier passes copied rows of that the source no longer holds; refused
        once the Postgres copy committed, when any change of the orgs refuses."""
        from server.cli import consolidate_ch as cc

        before = cc.recorded_orgs(done)
        if committed and set(self.orgs) != set(before):
            raise AbsorbRefused(
                f"this absorb's Postgres copy brought {', '.join(before)}, and the source "
                f"holds {', '.join(self.orgs)} now. The orgs have been served here since that "
                "copy, so neither side is overwritten: keep the source stopped from the last "
                "pass on"
            )
        return sorted(set(before) - set(self.orgs))

    def _row(self, request: Request, source: Any, target: Any) -> dict[str, Any]:
        """The pass's record here, in state `copying`."""
        shape = "clickhouse+postgres" if self.side is not None else "clickhouse"
        return {
            "move_id": self.absorb_id,
            "role": "target",
            "source": source.describe,
            "target": target.describe,
            "from_shape": shape,
            "to_shape": shape,
            "state": "copying",
            "started_at": self.landed["started_at"] if self.landed else datetime.now(UTC),
            "updated_at": datetime.now(UTC),
            "actor": request.actor,
        }


@dataclass(frozen=True)
class _PgSide:
    """The Postgres half of an absorb between two deployments under the Postgres authority:
    the source's DSN (its password apart), and this deployment's."""

    dsn: str | None
    password: str | None
    here: str
    say: Say = print

    def _run(self, work: Any) -> Any:
        from server.cli import move_pg

        async def go() -> Any:
            pair = move_pg.connected_pair(str(self.dsn), self.here, password=self.password)
            async with pair as (conn, here):
                return await work(conn, here)

        try:
            return asyncio.run(go())
        except OSError as e:
            raise AbsorbRefused(f"a Postgres could not be reached: {e}") from None

    def open_steps(self) -> tuple[list[str], list[str]]:
        """The first Postgres-mode boot's one-time steps open on the source's Postgres and on
        this deployment's (`_ch.open_mode_steps`)."""
        from server.cli._ch import open_mode_steps

        async def both(there: Any, here: Any) -> tuple[list[str], list[str]]:
            return await open_mode_steps(there), await open_mode_steps(here)

        got: tuple[list[str], list[str]] = self._run(both)
        return got

    def seal_marks(self) -> tuple[bool, bool]:
        """Whether a boot sealed the memory rows stored plain (`content_seal.MARKED`), on the
        source's Postgres and on this deployment's."""
        from server.memory.app.content_seal import MARKED

        async def both(there: Any, here: Any) -> tuple[bool, bool]:
            return bool(await there.fetchval(MARKED)), bool(await here.fetchval(MARKED))

        got: tuple[bool, bool] = self._run(both)
        return got

    def serving(self) -> list[str]:
        """The source's processes beating in its Postgres, where under the Postgres
        authority they beat (`move_pg.live_processes`)."""
        from server.cli import move_pg
        from server.core.instances import live_window_s

        window = live_window_s()
        rows = self._on_source(lambda conn: move_pg.live_processes(conn, window))
        return [f"{host} ({label})" for host, label, _ in rows]

    def last_beat_ms(self) -> int:
        """When a process of the source last beat in its Postgres (`move_pg.last_beat_ms`)."""
        from server.cli import move_pg

        return int(self._on_source(move_pg.last_beat_ms))

    def _on_source(self, work: Any) -> Any:
        """`work` run on a connection to the source's Postgres alone."""
        from server.cli import move_pg

        async def go() -> Any:
            conn = await move_pg.connect(str(self.dsn), password=self.password)
            try:
                return await work(conn)
            finally:
                await conn.close()

        try:
            return asyncio.run(go())
        except OSError as e:
            raise AbsorbRefused(f"the source's Postgres could not be reached: {e}") from None

    def orgs(self) -> list[str]:
        """Every org the source's Postgres holds namespaces of."""
        from server.cli import consolidate_pg as cp

        got: list[str] = self._on_source(cp.source_orgs)
        return got

    def own_retention(self, orgs: list[str]) -> list[str]:
        """The orgs and namespaces of `orgs` with retention of their own in the source's
        Postgres (`consolidate_pg.own_retention`)."""
        from server.cli import consolidate_pg as cp

        async def work(conn: Any) -> list[str]:
            return await cp.own_retention(conn, orgs)

        got: list[str] = self._on_source(work)
        return got

    def revocation_refusal(self, orgs: list[str]) -> str | None:
        """`absorb_revocations.refusal` over the source's Postgres and this one."""
        from server.cli import absorb_revocations_pg
        from server.cli import consolidate_pg as cp

        async def work(src: Any, here: Any) -> str | None:
            held = await cp.held_bots(here, orgs)
            return await absorb_revocations_pg.refusal(src, here, orgs, held)

        why: str | None = self._run(work)
        return why

    def copied(self, absorb_id: str) -> bool:
        """Whether the absorb's Postgres copy committed on this deployment's Postgres."""
        from server.cli import consolidate_pg as cp
        from server.cli import move_pg

        async def go() -> bool:
            here = await move_pg.connect(self.here)
            try:
                return await cp.copied(here, absorb_id) is not None
            finally:
                await here.close()

        try:
            return asyncio.run(go())
        except OSError as e:
            raise AbsorbRefused(f"this deployment's Postgres could not be reached: {e}") from None

    def drop_worker_state(self, orgs: list[str]) -> int:
        """Delete the vector state this deployment's workers wrote of `orgs`."""
        from server.cli import consolidate_pg as cp
        from server.cli import move_pg

        async def go() -> int:
            here = await move_pg.connect(self.here)
            try:
                return await cp.drop_worker_state(here, orgs)
            finally:
                await here.close()

        n: int = asyncio.run(go())
        return n

    def ledgers(self) -> tuple[list[str], list[str]]:
        """The migration files the source's Postgres and this one applied."""
        from server.cli.deployment_version import postgres_ledger

        async def work(src: Any, here: Any) -> tuple[list[str], list[str]]:
            return await postgres_ledger(src), await postgres_ledger(here)

        got: tuple[list[str], list[str]] = self._run(work)
        return got

    def check(self, orgs: list[str], resuming: bool) -> tuple[int, dict[str, str]]:
        """Refuse orgs this Postgres holds rows of; return how many of the source's
        Postgres rows name objects in its bucket (originals and context offloads), and one
        object under each root."""
        from server.cli import consolidate_pg as cp

        async def work(src: Any, here: Any) -> tuple[tuple[int, dict[str, str]], dict[str, int]]:
            return await cp.bucket_objects(src, orgs), await cp.held(here, orgs)

        found, held = self._run(work)
        if held and not resuming:
            raise AbsorbRefused(
                "this deployment's Postgres already holds rows of these orgs ("
                + ", ".join(f"{t} {n:,}" for t, n in sorted(held.items())[:5])
                + "): an absorb lands orgs that are new here"
            )
        objects: tuple[int, dict[str, str]] = found
        return objects

    def plan(self, orgs: list[str], live: bool, copied: bool) -> dict[str, int]:
        """Print what the Postgres copy brings, or that an earlier run's committed, and what
        the source still owes; return it."""
        from server.cli import consolidate_pg as cp

        async def work(src: Any, _here: Any) -> tuple[dict[str, int], dict[str, int]]:
            return await cp.held(src, orgs), await cp.owed(src, orgs)

        counts, owed = self._run(work)
        if copied:
            self.say(
                f"  postgres, copied by an earlier run: {sum(counts.values()):,} rows at the "
                "source, which the last run compares with what that copy recorded"
            )
        else:
            when = "the last run, with the source stopped" if live else "this run"
            self.say(f"  postgres, copied by {when}: {sum(counts.values()):,} rows")
        for table, n in sorted(counts.items()):
            self.say(f"    {table}: {n:,} rows")
        for what, n in sorted(owed.items()):
            self.say(f"  ✗ owed by the source: {n:,} {what}")
        return dict(owed)

    def copy(self, a: Any, reseal: Any) -> None:
        """The Postgres copy, which records itself in this deployment's Postgres in its own
        transaction (`loom.absorb_copies`); from then on no unit deletes a row of the orgs
        here (`Absorb.committed`)."""
        from server.cli import consolidate_pg as cp
        from server.cli.move_ch import MoveRefused

        try:
            report = asyncio.run(
                cp.absorb_postgres(
                    str(self.dsn),
                    self.here,
                    a.orgs,
                    reseal=reseal,
                    progress=a.progress,
                    source_password=self.password,
                    relocation=a.relocation,
                    absorb_id=a.absorb_id,
                )
            )
        except OSError as e:
            raise MoveRefused(f"a Postgres could not be reached: {e}") from None
        a.committed = True
        if report.copied_before:
            a.progress(
                f"  ✓ postgres: {report.rows:,} rows copied by an earlier run, which the "
                "source's rows still match"
            )
            return
        a.progress(
            f"  ✓ postgres: {report.rows:,} rows and {report.revocations:,} token "
            f"revocation(s) in one transaction, {report.partitions_added} journal "
            f"partition(s) added, {report.objects:,} object(s) copied into this deployment's "
            "bucket"
        )


async def announce(orgs: list[str]) -> None:
    """Tell this deployment's processes the orgs' accounts, grants and namespaces changed,
    as a write of them would: their caches read again at once rather than at their TTL."""
    from server.core import grant_cache, pg, pg_generations

    for org in orgs:
        for kind in (grant_cache.GRANTS, grant_cache.GROUPS, grant_cache.COLLECTIONS):
            await grant_cache.changed(org, kind=kind)
        if pg.enabled():
            async with pg.transaction() as conn:
                notices = await pg_generations.bump(conn, org, ANNOUNCED)
            await pg_generations.notify(notices)


def _announce(orgs: list[str]) -> None:
    from server.cli._ch import run_connected

    async def run(_ch: Any) -> None:
        await announce(orgs)

    run_connected(run, orgs=orgs)


def _here(settings: Any) -> Any:
    from server.cli.move_ch import ServerAddress
    from server.core.ch_target import ch_secure

    return ServerAddress(
        settings.ch_host,
        int(settings.ch_port),
        settings.ch_user,
        settings.ch_password,
        ch_secure(),
        settings.ch_database,
    )


def _source_checks(src: Any, database: str, here_pg: bool) -> str:
    """The source's deployment id, refused unless it runs this deployment's authority."""
    rows = src.query(
        f"SELECT authority, deployment_id FROM `{database}`.storage_authority FINAL LIMIT 1"
    ).result_rows
    if not rows or not rows[0][1]:
        raise AbsorbRefused("the source records no deployment: start a server on it once")
    authority, deployment_id = rows[0]
    if authority == "migrating":
        # Its Postgres holds the precopied memory heads alone: no documents, refusals or
        # erasure ledger yet.
        raise AbsorbRefused(
            "the source records `migrating`: its switch to Postgres has begun; finish it there "
            "with `loom authority switch --apply`, or undo it with `loom authority switch --abort`"
        )
    if authority not in ("clickhouse", "postgres"):
        raise AbsorbRefused(f"the source records the memory authority {authority!r}")
    there = CLICKHOUSE if authority == "clickhouse" else POSTGRES
    if why := rules.shape_refusal(there, POSTGRES if here_pg else CLICKHOUSE):
        raise AbsorbRefused(why)
    return str(deployment_id)


def _check_versions(
    src: Any, src_database: str, dst: Any, dst_database: str, side: _PgSide | None
) -> None:
    """This deployment's stores and the source's are at this build's version."""
    from server.cli import deployment_version as dv

    pg_there, pg_here = side.ledgers() if side is not None else ([], [])
    here = [dv.clickhouse_standing(dv.clickhouse_ledger(dst, dst_database))]
    there = [dv.clickhouse_standing(dv.clickhouse_ledger(src, src_database))]
    if side is not None:
        here.append(dv.postgres_standing(pg_here))
        there.append(dv.postgres_standing(pg_there))
    if why := rules.here_refusal(here) or rules.source_refusal(there):
        raise AbsorbRefused(why)


def _check_mode_steps(side: _PgSide | None) -> None:
    """Under the Postgres authority, refuse while a one-time step of the first Postgres-mode
    boot is open on either side: the copy carries the source's Postgres rows as its steps
    left them (a record head half built, say), and this deployment ran its own steps once.
    Refuse too while the source's plain memory rows wait for the seal a boot runs once and
    this deployment's boot already ran it: copied plain, they would stay plain here."""
    if side is None:
        return
    there, here = side.open_steps()
    if here:
        raise AbsorbRefused(
            f"this deployment's Postgres-mode step {here[0]} has not passed: run this build's "
            "`loom migrate` here, or start a server and wait until it serves"
        )
    if there:
        raise AbsorbRefused(
            f"the source's Postgres-mode step {there[0]} has not passed: run this build's "
            "`loom migrate` on the source, or start a server on it and wait until it serves"
        )
    there_sealed, here_sealed = side.seal_marks()
    if here_sealed and not there_sealed:
        raise AbsorbRefused(
            "the source's Postgres holds memory rows stored plain, which a boot of this build "
            "seals once and `loom migrate` does not: start a server on the source and wait "
            "until it serves"
        )


def _target_checks(
    dst: Any, database: str, sli: str | None, orgs: list[str], resuming: bool
) -> None:
    """On a first pass, refuse orgs this deployment's ClickHouse holds rows of, in its
    database or in the SLI roll-up's beside it (`sli`): every pass, the first included,
    deletes the orgs' rows in each unit it copies as its own copies."""
    from server.cli import consolidate_ch as cc

    if resuming:
        return
    if held := cc.held_orgs(dst, database, orgs):
        raise AbsorbRefused(
            "this deployment already holds "
            + ", ".join(sorted(held))
            + ": an absorb lands orgs that are new here; merge into an org that exists with "
            "`loom instance merge`"
        )
    rows = {
        (name if db == database else f"{db}.{name}"): by_org
        for db in filter(None, (database, sli))
        for name, by_org in cc.held_rows(dst, db, orgs).items()
    }
    if rows:
        named = sorted({org for by_org in rows.values() for org in by_org})
        shown = [f"{t} {sum(by_org.values()):,}" for t, by_org in sorted(rows.items())[:5]]
        more = f", and {len(rows) - 5} tables more" if len(rows) > 5 else ""
        raise AbsorbRefused(
            f"this deployment's ClickHouse holds rows of {', '.join(named)} ("
            + ", ".join(shown)
            + f"{more}), though no account, namespace or memory: an absorb replaces the orgs' "
            "rows in each table it copies, so it lands orgs that hold none here; bring them "
            "with `loom instance merge`, which adds to them"
        )


def _refuse_custom_retention(
    src: Any, database: str, orgs: list[str], side: _PgSide | None
) -> None:
    """An org or namespace with retention of its own: this deployment's TTLs would apply
    its defaults to the copied rows until its reconcile installs the source's values. Under
    the Postgres authority both are read from the source's Postgres: its ClickHouse keeps no
    org retention past the upgrade's copy, and mirrors its namespaces a delivery behind."""
    if side is not None:
        found = side.own_retention(orgs)
    else:
        found = [
            f"{o}/{n}" if n else o
            for o, n in src.query(
                f"SELECT org, '' FROM `{database}`.org_retention FINAL WHERE org IN "
                "{orgs:Array(String)} AND retention_days > 0 UNION ALL "
                f"SELECT org, namespace FROM `{database}`.namespaces FINAL WHERE org IN "
                "{orgs:Array(String)} AND (retention_days > 0 OR warm_days > 0)",
                parameters={"orgs": orgs},
            ).result_rows
        ]
    if found:
        raise AbsorbRefused(
            "retention of their own: "
            + ", ".join(sorted(found)[:10])
            + ". This deployment's TTLs would expire their rows by its defaults before its "
            "reconcile installs those values: clear them on the source, or merge with "
            "`loom instance merge`"
        )


def _bucket_objects(src: Any, database: str, orgs: list[str]) -> tuple[int, dict[str, str]]:
    """How many rows of the source's ClickHouse name originals it keeps as objects in its
    bucket (document_object_store=s3), and one object under each root."""
    count, roots = 0, dict[str, str]()
    for table in absorb_objects.CH_TABLES:
        for root, n, sample in src.query(
            f"SELECT {absorb_objects.CH_ROOT} AS root, count(), any(location) "
            f"FROM `{database}`.`{table}` WHERE org IN {{orgs:Array(String)}} "
            "AND location != '' GROUP BY root",
            parameters={"orgs": orgs},
        ).result_rows:
            count, roots = count + int(n), {**roots, str(root): str(sample)}
    return count, roots


def _check_bucket_objects(found: dict[str, tuple[int, dict[str, str]]], say: Say) -> None:
    """Refuse the objects the source keeps in its bucket that this deployment cannot copy
    (`absorb_objects`), or whose bucket its credentials do not read (one object of each
    root); else say where they go. `found` holds `_bucket_objects` per source store: under
    the Postgres authority its Postgres rows name the originals its ClickHouse rows name,
    and its context offloads too."""
    from server.core import object_store as objects

    count = max((n for n, _ in found.values()), default=0)
    roots = {r: sample for _, held in found.values() for r, sample in held.items()}
    if not count:
        return
    here = absorb_objects.here()
    if refused := absorb_objects.refusal(count, roots, here):
        raise AbsorbRefused(refused)
    assert here is not None
    unread = sorted(
        r for r, uri in roots.items() if not objects.readable(objects.Location.parse(uri))
    )
    if unread:
        raise AbsorbRefused(
            f"this deployment's bucket credentials do not read the source's objects under "
            f"{', '.join(unread)}: grant them read access there, or merge with "
            "`loom instance merge`, which carries their bytes"
        )
    say(
        f"  {count:,} rows name objects under {', '.join(sorted(roots))}: each object is "
        f"copied into this deployment's bucket ({here.root}) before its row lands"
    )


def _serving(src: Any, database: str) -> list[str]:
    """The source's processes beating in its ClickHouse (`move_ch.live_processes`)."""
    from server.cli import move_ch
    from server.core.instances import live_window_s

    rows = move_ch.live_processes(src, database, live_window_s())
    return [f"{host} ({label})" for host, label, _ in rows]


def _plan(
    src: Any,
    source: Any,
    orgs: list[str],
    request: Request,
    resuming: bool,
    say: Say,
    *,
    sli: str | None,
    postgres: bool = False,
) -> None:
    """Print the rows each table brings, the SLI roll-up's (in `sli`) included, those a pass
    while the source serves leaves to the last run marked: the identity tables, and under the
    Postgres authority (`postgres`) the originals' tables too (`Absorb.after_copy`)."""
    from server.cli import consolidate_ch as cc
    from server.core.ch_names import TELEMETRY

    tables = cc.org_tables(src, source.database)
    late = set(absorb_objects.CH_TABLES) if postgres else set()
    say(f"absorb {', '.join(orgs)} from {source.describe}{' (resuming)' if resuming else ''}")
    total = 0
    if sli:
        # Copied first in each pass (`consolidate_ch.absorb_telemetry`).
        for name, table in cc.org_tables(src, sli).items():
            n, _ = cc.org_tally(src, sli, table, orgs, None)
            if n:
                total += n
                say(f"  {TELEMETRY}.{name}: {n:,} rows")
    for name in cc.ordered(tables, late):
        n, _ = cc.org_tally(src, source.database, tables[name], orgs, None)
        if n:
            total += n
            last = request.live and (name in cc.IDENTITY_LAST or name in late)
            say(f"  {name}: {n:,} rows{' (with the last run)' if last else ''}")
    say(f"  {total:,} rows in all")
    sealed = sorted(cc.sealed_columns())
    if request.source_root is None:
        held = ", ".join(sealed)
        say(f"  stays behind without the source's root secret: the credentials in {held}")
    say("  stays behind: tokens and sign-in sessions (people sign in again), crawl approvals,")
    say("  caches, leases, and bots whose name another org holds here or that wield")
    say("  platform_admin; this deployment's audit verifier reports the windows the copied")
    say("  audit rows land in as late inserts")
    if request.live:
        say("  until the last run lands, use no token for these orgs here: each pass replaces")
        say("  their rows in the partitions it copies again, rows such a token wrote included")


def _root(path: Path | None) -> str | None:
    """The source's root secret, from `--source-secret-file`."""
    if path is None:
        return None
    try:
        root = path.read_text().strip()
    except OSError as e:
        raise AbsorbRefused(f"--source-secret-file: {e}") from None
    if not root:
        raise AbsorbRefused(f"--source-secret-file: {path} is empty")
    return root


def _resealer(root: str | None) -> Any:
    if root is None:
        return None
    from server.core.secrets_at_rest import sealed_from

    return lambda purpose, enc: sealed_from(purpose, enc, root)


@dataclass(frozen=True)
class _Fence:
    """What keeps the source from serving what is served here now."""

    there: tuple[Any, str]  # the source's client, its database
    here: tuple[Any, str]  # this deployment's
    held_there: list[str]  # every org the source holds
    say: Say = print

    def write(self, landed: dict[str, Any], orgs: list[str]) -> None:
        """Once: the whole source when no org of it is left (it then refuses to start),
        else each absorbed org, which the source's own org directory suspends. An org left
        counts unless it is suspended there and held here, given by an earlier absorb: one
        suspended for another reason keeps its rows where they are served from. A rerun
        after a crash between the target's record and this finishes it; a source released
        since stays released."""
        from server.cli import consolidate_ch as cc

        (src, database), (dst, here_db), say = self.there, self.here, self.say
        if _move_row(src, database, landed["move_id"], "source"):
            return
        states = _directory_states(src, database)
        others = [o for o in self.held_there if o not in orgs]
        given = cc.held_orgs(dst, here_db, others) if others else {}
        left = [
            o
            for o in others
            if states.get(o, {}).get("state", "active") == "active" or o not in given
        ]
        row = {**landed, "role": "source", "updated_at": datetime.now(UTC)}
        if not left:
            _record_move(src, database, {**row, "state": "moved"}, say)
            say("✓ absorbed. The source now refuses to start: its orgs are served here")
        else:
            _suspend(src, database, orgs, states)
            _record_move(src, database, {**row, "state": "copied"}, say)
            say(
                f"✓ absorbed. The source still serves {', '.join(left)}, and refuses "
                f"{', '.join(orgs)} (suspended in its org directory): delete them there with "
                "org.delete once this deployment serves them"
            )
        say("  Each person signs in here again, and agents and bots take new tokens from here.")


def _move_row(client: Any, database: str, move_id: str, role: str) -> dict[str, Any] | None:
    """The absorb's record in `database`.deployment_moves for `role`, a whole row."""
    from server.identity.store.deployment_moves import MOVE_COLUMNS

    rows = client.query(
        f"SELECT {', '.join(MOVE_COLUMNS)} FROM `{database}`.deployment_moves FINAL "
        "WHERE move_id = {m:String} AND role = {r:String}",
        parameters={"m": move_id, "r": role},
    ).result_rows
    return dict(zip(MOVE_COLUMNS, rows[0], strict=True)) if rows else None


def _directory_states(src: Any, database: str) -> dict[str, dict[str, Any]]:
    """The source's own org directory, a whole row per org."""
    from server.auth.local_orgs import COLUMNS

    rows = src.query(
        f"SELECT {', '.join(COLUMNS)} FROM `{database}`.org_directory FINAL"
    ).result_rows
    return {r[0]: dict(zip(COLUMNS, r, strict=True)) for r in rows}


def _suspend(src: Any, database: str, orgs: list[str], rows: dict[str, dict[str, Any]]) -> None:
    """Suspend each absorbed org in the source's own directory, as a platform admin's
    org.update would: the next version of its row, or a first row for an org that served
    from its tokens' claim alone. Its processes refuse the org (403 ORG_SUSPENDED) and
    their workers take none of its items; nothing of it is deleted."""
    from server.auth.local_orgs import COLUMNS

    now = datetime.now(UTC)
    written = []
    for org in orgs:
        row = rows.get(org)
        if row is not None and row["state"] != "active":
            continue  # suspended already, or deleting: either is refused
        if row is None:
            row = {c: None for c in COLUMNS} | {
                "org": org,
                "display_name": org,
                "origin": "backfill",
                "request_hash": "",
                "owner_claim_sha256": "",
                "owner_claim_version": 0,
                "created_at": now,
                "version": 0,
            }
        written.append(
            {
                **row,
                "version": row["version"] + 1,
                "updated_at": now,
                "state": "suspended",
                "suspended_at": now,
            }
        )
    if written:
        src.insert(
            f"{database}.org_directory",
            [[w[c] for c in COLUMNS] for w in written],
            column_names=list(COLUMNS),
            settings={"async_insert": 0},
        )


def _record_move(client: Any, database: str, row: dict[str, Any], say: Say = print) -> None:
    cols = list(row)
    client.insert(
        f"{database}.deployment_moves",
        [[row[c] for c in cols]],
        column_names=cols,
        settings={"async_insert": 0},
    )
    say(f"  recorded in {database}.deployment_moves ({row['role']})")
