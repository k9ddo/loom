"""Deployment-wide overrides of LIVE settings, and where each value in force came from.

`loom settings set` and `/v1/admin/settings.set` store an override as one
loom.runtime_overrides row (kind `setting`, key the field name). Every process
lays the stored values over its own settings on each refresh (`adopt`), so an
override binds the whole deployment within `runtime_overrides_refresh_seconds`
and outlives a restart. Only a LIVE field takes one (`server.settings._live`);
clearing it puts back the value the process started with (from the environment,
the dotenv file, the settings file or the default). A change, and a reset's
started-with value, is judged with the settings in force under the rules that join
settings at startup, and refused when it breaks one. A build that no longer has the
field, no longer reads it live, or whose field refuses the stored value, logs the row
once and ignores it, as it does an override that does not hold beside the others
stored (settings that refuse with no override at all judge none: each is taken as its
field takes it); `ignored` says why for as long as it lasts, which Health reads for the
outbound host mode. Another LIVE field a validator settles from an override (a Vertex
provider routes the assistant's model) is applied with it, stores nothing, and goes back
with it. A listing, the audit and a refusal show a URL's text after its `//` as `***` at
least up to its last `@` (`_SPANS`). A check judges the values in force in the process
that runs it: a `loom settings set` from a CLI started with another environment than the
servers' is judged against the CLI's, and each server judges the stored set again when it
adopts it.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from pydantic import ValidationError as PydanticValidationError

from server.core import runtime_overrides as ro
from server.core.errors import LoomServerError, ValidationError
from server.core.governance_fields import UNREAD
from server.core.repo_base import _CHClient
from server.settings import Settings, settings
from server.settings._env import is_secret_field
from server.settings._live import coerce, is_live, to_json

log = logging.getLogger(__name__)

KIND = ro.SETTING
# `change(expected=...)` not given: no compare-and-set.
NOT_GIVEN: Any = object()

# field -> the value this process held before its first override of it.
_started_with: dict[str, Any] = {}
# field -> the override in force in this process, or the value a validator settled from one.
_applied: dict[str, Any] = {}
# The fields of `_applied` a validator settled from another override; none is stored.
_derived: set[str] = set()
# Stored rows already reported as unusable, said once each.
_warned: set[tuple[str, str]] = set()
# field -> why the last `adopt` left its stored override out (`ignored`).
_left_out: dict[str, str] = {}
# Set by the first `adopt` in this process.
_adopted = False
# source -> the fields code outside this module set on `settings` (`register_source`).
_assigned: dict[str, Callable[[], Iterable[str]]] = {}
# A URL's userinfo may end at any `@` after its `//`: one span runs to the next whitespace (a
# password may hold an unencoded `/`), the other to the next `/` (it may hold whitespace).
# Each is masked up to its last `@` and a refusal counts an `@` in either, so a display hides
# whatever a refusal catches, at times more than the userinfo. Each match consumes its span:
# both passes are linear.
_SPANS = (re.compile(r"(//)(\S*)"), re.compile(r"(//)([^/]*)"))


def _masked(m: re.Match[str]) -> str:
    slashes, span = m.group(1), m.group(2)
    at = span.rfind("@")
    return m.group(0) if at < 0 else f"{slashes}***{span[at:]}"


def _has_url_at(value: Any) -> bool:
    """Whether a URL in `value` (its JSON text when not a string) holds an `@` after its
    `//`, within either span `_SPANS` masks, masked as `***@` or not. Such an `@` may end
    userinfo, though it need not (`http://host/v1?user=a@b`)."""
    text = value if isinstance(value, str) else json.dumps(value, default=str)
    return any("@" in m.group(2) for span in _SPANS for m in span.finditer(text))


_LIVE = frozenset(n for n, f in Settings.model_fields.items() if is_live(f))


class SettingMovedError(LoomServerError):
    """409 — the setting's value in force is not the `expected` one the change
    named, so nothing changed; `current` carries the value in force."""

    code = "PRECONDITION_FAILED"
    status_code = 409


def check(name: str, value: Any) -> Any:
    """`value` for LIVE field `name` (`check_field`), validated with the settings in force
    under the rules that join it to others, as at startup (a local assistant needs a model,
    Vertex its route, a required inference gateway every host); ValidationError otherwise."""
    checked = check_field(name, value)
    try:
        return _whole({name: checked})[name]
    except PydanticValidationError as e:
        raise _refusal(name, value, e, {}) from e


def check_field(name: str, value: Any) -> Any:
    """`value` validated for LIVE field `name` alone, which no other setting can make
    valid. A live value is stored in loom.runtime_overrides and the setting.changed audit,
    so no URL in it may hold an `@` after its `//`, which may end a credential."""
    field = Settings.model_fields.get(name)
    if field is None:
        raise ValidationError(f"no setting is named {name!r}")
    if not is_live(field):
        raise ValidationError(
            f"{name} is read once at startup: set LOOM_{name.upper()} and restart instead"
        )
    if _has_url_at(value):
        raise ValidationError(
            f"{name}: a live value is stored and audited, so no URL in it may hold an `@` "
            f"after its `//`: set LOOM_{name.upper()} in the environment instead"
        )
    try:
        return coerce(Settings, name, value)
    except PydanticValidationError as e:
        raise ValidationError(_redacted(f"{name}: {_rule(e)}, not {value!r}")) from e


def _redacted(value: Any) -> Any:
    """`value` with every URL in its text shown as `***` after its `//`, at least up to its
    last `@` (`_SPANS`): a value from the environment may hold a credential, and a listing,
    the audit and a refusal show it. The second span reads what the first left, so it can
    mask past the `@` a refusal counts (`//a/b@c d@e/f` shows as `//***@e/f`)."""
    if isinstance(value, str):
        for span in _SPANS:
            value = span.sub(_masked, value)
        return value
    if isinstance(value, list):
        return [_redacted(v) for v in value]
    if isinstance(value, dict):
        return {k: _redacted(v) for k, v in value.items()}
    return value


def _whole(values: Mapping[str, Any]) -> dict[str, Any]:
    """`values` laid over the settings in force and validated as one object, reading no
    source again (`Settings.validated`): the values the validators settle on for the
    names in `values` and for every other LIVE field they move off its value in force.
    Raises pydantic's ValidationError."""
    whole = Settings.validated(
        {**settings.model_dump(), **values},
        dashboard_local_llm_root=settings._dashboard_local_llm_root,
    )
    return {n: getattr(whole, n) for n in values} | {
        n: getattr(whole, n)
        for n in _LIVE - values.keys()
        if getattr(whole, n) != getattr(settings, n)
    }


def _settled(origin: Mapping[str, Any], fields: Mapping[str, Any]) -> dict[str, Any]:
    """The overrides `fields` laid over `origin` (`_whole`), and every other LIVE field the
    validators then move off `origin` or the value in force."""
    whole = _whole({**origin, **fields})
    return {
        n: v for n, v in whole.items() if n in fields or v != origin.get(n, getattr(settings, n))
    }


def _refusal(
    name: str, value: Any, e: PydanticValidationError, base: Mapping[str, Any]
) -> ValidationError:
    """Why `value` of `name`, laid over `base` and the settings in force, is refused: the
    rule it breaks, or, when those settings refuse without it, theirs, so the change is not
    blamed for them. No change is taken on settings that do not hold."""
    try:
        _whole(base)
    except PydanticValidationError as broken:
        return ValidationError(_redacted(f"{name}: not judged, {_unheld(broken)}"))
    return ValidationError(_redacted(f"{name}: {_rule(e)}, not {value!r}"))


def _unheld(e: PydanticValidationError) -> str:
    return f"the settings in force do not hold together ({_rule(e)})"


def _rule(e: PydanticValidationError) -> str:
    return str(e.errors()[0]["msg"])


async def refresh(*, ch: _CHClient | None = None) -> ro.Snapshot:
    """Adopt the stored overrides now, not at the next refresh; returns what was read."""
    snapshot = await ro.load(ch=ch)
    adopt(snapshot)
    return snapshot


async def change(
    name: str,
    value: Any = None,
    *,
    clear: bool = False,
    expected: Any = NOT_GIVEN,
    ch: _CHClient | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Store (or, with `clear`, remove) the override of `name` and apply it here.
    Returns the `row()` before and after, None for a field this build does not
    have. Stored first: a failed write changes no process. Clearing takes any name
    with a stored override, a field since removed included, and refuses one with none
    or one whose started-with value does not hold with the settings in force.
    `expected`: refuse unless that is the value in force after a fresh read of the
    table, so a change made since through another replica or the CLI is not
    overwritten unseen; two changes in the same instant can still both pass (the
    table has no conditional write). The process applies the rows it read with its own:
    one another replica stored meanwhile applies here at the next refresh."""
    snapshot = await refresh(ch=ch)
    known = name in Settings.model_fields
    before = row(name) if known else None
    previous = before["value"] if before else None
    if expected is not NOT_GIVEN and known:
        try:
            wanted, current = coerce(Settings, name, expected), getattr(settings, name)
            # A caller sends back what a listing showed it, a URL at least up to its last `@`
            # as ***: no override holds an `@` after a `//`, so for a LIVE field the shown
            # form hides only text from a started-with value. Any other field takes no
            # override, so its value in force cannot change here.
            matches = wanted == current or (
                not is_secret_field(name)
                and "***@" in str(expected)
                and _shown(name, wanted) == _shown(name, current)
            )
        except PydanticValidationError:
            matches = False
        if not matches:
            raise SettingMovedError(
                _redacted(
                    f"{name} is {previous!r}, not the expected {expected!r}; nothing changed"
                ),
                current=previous,
            )
    _judged(name, value, clear, snapshot)
    rows = dict(snapshot.get(KIND, {}))
    # What the governance journal compares an override with: the started-with value.
    default = to_json(Settings, name, started_with(name)) if known else UNREAD
    if clear:
        await ro.clear(KIND, (name,), default=default, ch=ch)
        del rows[(name,)]
    else:
        # Stored as written: what a validator derives from it (a Vertex model's route) holds
        # only beside the others, so each process derives it at its own adopt.
        rows[(name,)] = to_json(Settings, name, check_field(name, value))
        await ro.put(KIND, (name,), rows[(name,)], default=default, ch=ch)
    # Applied here as every process adopts it, with the fields a validator settles from it.
    adopt({KIND: rows})
    return before, row(name) if known else None


async def check_change(
    name: str, value: Any = None, *, clear: bool = False, ch: _CHClient | None = None
) -> Any:
    """What `change` refuses, judged with the overrides stored now, storing nothing: for a
    caller that records that a change starts only once it holds. It adopts the stored
    overrides first (`refresh`), as the periodic refresh does. Returns the checked value
    (None for `clear`); ValidationError otherwise."""
    return _judged(name, value, clear, await refresh(ch=ch))


def _judged(name: str, value: Any, clear: bool, snapshot: ro.Snapshot) -> Any:
    if not clear:
        return check(name, value)
    if (name,) not in snapshot.get(KIND, {}):
        raise ValidationError(f"{name} has no override to reset")
    if name in _applied:
        # The started-with value it goes back to holds with the others, as a set must.
        try:
            _whole({name: _started_with[name]})
        except PydanticValidationError as e:
            raise _refusal(name, _started_with[name], e, {}) from e
    return None


def adopted() -> bool:
    """Whether this process took the deployment's setting overrides once: before that, a
    LIVE setting reads the value the process started with, even where an operator
    overrode it. Readiness keeps its own flag (`boot._OVERRIDES_ADOPTED`): this one also
    turns on when an admin change refreshes the setting overrides alone, before the
    rate-limit and latency-budget ones were ever read."""
    return _adopted


def adopt(snapshot: ro.Snapshot) -> None:
    """Take the deployment's setting overrides (a `runtime_overrides.load()` snapshot)."""
    global _adopted, _derived
    stored = {
        (key[0] if len(key) == 1 else repr(key)): raw for key, raw in snapshot.get(KIND, {}).items()
    }
    _left_out.clear()
    fields: dict[str, Any] = {}
    for name, raw in stored.items():
        try:
            fields[name] = check_field(name, raw)
        except ValidationError as e:
            _ignored(name, raw, e)
    # Every override is judged over the value this process started with, not the applied one.
    origin = {n: _started_with[n] for n in _applied}
    wanted = _together(origin, fields, stored)
    for name, value in wanted.items():
        _apply(name, value)
    for name in _applied.keys() - wanted.keys():
        _restore(name)
    _derived = set(wanted.keys() - fields.keys())
    _adopted = True


def reset() -> None:
    """Test hook: put back each field an override set and forget the adoption, as at
    import."""
    global _adopted, _derived
    for name in list(_applied):
        _restore(name)
    _started_with.clear()
    _warned.clear()
    _left_out.clear()
    _derived = set()
    _adopted = False


def _together(
    origin: Mapping[str, Any], fields: Mapping[str, Any], stored: Mapping[str, Any]
) -> dict[str, Any]:
    """The overrides `fields` that hold together over `origin`, as the validators settle
    them, with the other LIVE fields they settle from them (`_settled`). When the whole
    set refuses, each is taken, in name order, once it holds beside those taken already (a
    provider stored before the model it needs is taken after it); one that never holds is
    logged and left out. Name order, not the table's read order, settles two that hold
    alone but not together, the same on every refresh and replica.
    When `origin` refuses with no override at all, nothing can be judged: every override
    is taken as its field takes it, since one may restrict, and that is logged once."""
    if not fields:
        return {}
    try:
        return _settled(origin, fields)
    except PydanticValidationError:
        pass
    try:
        _whole(origin)
    except PydanticValidationError as broken:
        said = ("", _rule(broken))
        if said not in _warned:
            _warned.add(said)
            log.warning(
                "setting overrides taken as stored, not judged: %s", _redacted(_unheld(broken))
            )
        return dict(fields)
    taken: dict[str, Any] = {}
    settled: dict[str, Any] = {}
    pending = dict(sorted(fields.items()))
    while pending:
        refused: dict[str, PydanticValidationError] = {}
        for name, value in pending.items():
            try:
                settled = _settled(origin, {**taken, name: value})
            except PydanticValidationError as e:
                refused[name] = e
                continue
            taken[name] = value
        if len(refused) == len(pending):
            for name, error in refused.items():
                _ignored(
                    name, stored[name], _refusal(name, stored[name], error, {**origin, **taken})
                )
            break
        pending = {n: fields[n] for n in refused}
    return settled


def _ignored(name: str, raw: Any, e: ValidationError) -> None:
    _left_out[name] = e.message
    if (name, repr(raw)) not in _warned:
        _warned.add((name, repr(raw)))
        log.warning("setting override %s ignored: %s", name, e.message)


def ignored(name: str) -> str | None:
    """Why the stored override of `name` is not in force in this process, as the log line
    says it, from the last `adopt`; None when it is in force or none is stored. The
    process then runs the value it started with."""
    return _left_out.get(name)


def started_with(name: str) -> Any:
    """`name`'s value with no override in force: what this process started with."""
    return _started_with[name] if name in _applied else getattr(settings, name)


def _apply(name: str, value: Any) -> None:
    if name not in _applied:
        _started_with[name] = getattr(settings, name)
    _applied[name] = value
    setattr(settings, name, value)


def _restore(name: str) -> None:
    if name in _applied:
        del _applied[name]
        setattr(settings, name, _started_with.pop(name))


def register_source(source: str, fields: Callable[[], Iterable[str]]) -> None:
    """Code outside this module that sets fields on `settings` (the dashboard's
    model configuration) names them through `fields`, so the listing shows
    `source` for them."""
    _assigned[source] = fields


def _sources() -> dict[str, str]:
    """field -> where its value in force came from: override, dashboard, env,
    env_file, settings_file, inferred (filled in at load from other settings) or
    default, in the order startup ranks them, from what each source supplied
    when `settings` loaded."""
    by_code = {name: source for source, fields in _assigned.items() for name in fields()}
    # The CLI and compose copy the dotenv file into the environment, and scripts/serve.sh
    # the web tier's fields: those stay the file's.
    copied = settings.loaded_from("env_copied_from_env_file") | settings.loaded_from(
        "env_copied_from_settings_file"
    )
    env = settings.loaded_from("env") - copied
    out = {}
    for name, field in Settings.model_fields.items():
        if name in _applied:
            # A field a validator settled from an override was filled in from other settings.
            out[name] = "inferred" if name in _derived else "override"
        elif name in by_code:
            out[name] = by_code[name]
        elif name in env:
            out[name] = "env"
        elif name in settings.loaded_from("env_file"):
            out[name] = "env_file"
        elif name in settings.loaded_from("settings_file"):
            out[name] = "settings_file"
        # No source named it, yet it is not the default: load computed it from
        # other settings (the LLM provider from LOOM_LLM_MODEL, a local model's width).
        elif name in settings._inferred_fields or getattr(settings, name) != field.get_default(
            call_default_factory=True
        ):
            out[name] = "inferred"
        else:
            out[name] = "default"
    return out


def _shown(name: str, value: Any) -> Any:
    """JSON for the listing and the audit; a set secret shows only its length
    (`Settings._mask`), a URL at least up to its last `@` as `***` (`_redacted`)."""
    if is_secret_field(name):
        return settings._mask(name, value)
    return _redacted(to_json(Settings, name, value))


def rows(*, prefix: str = "", changed: bool = False) -> list[dict[str, Any]]:
    """Every setting whose name starts with `prefix`: its value in force, its
    default, where the value came from and whether it takes an override.
    `changed` keeps the ones off their default or overridden."""
    from server.settings._describe import descriptions

    about = descriptions(Settings)
    sources = _sources()
    out = []
    for name, field in Settings.model_fields.items():
        if not name.startswith(prefix):
            continue
        value = getattr(settings, name)
        default = field.get_default(call_default_factory=True)
        if changed and value == default and sources[name] != "override":
            continue
        out.append(
            {
                "name": name,
                "env": f"LOOM_{name.upper()}",
                "value": _shown(name, value),
                "default": _shown(name, default),
                "source": sources[name],
                "live": is_live(field),
                "description": about.get(name, ""),
            }
        )
    return out


def row(name: str) -> dict[str, Any]:
    """The `rows()` entry of setting `name`; ValidationError when there is none."""
    if name not in Settings.model_fields:
        raise ValidationError(f"no setting is named {name!r}")
    return next(r for r in rows(prefix=name) if r["name"] == name)
