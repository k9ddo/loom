"""A namespace's `loom.code_index_state` rows, keyed by `state_key`."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import TypedDict

from server.core.datetimes import as_aware_utc
from server.core.errors import stored_caller_text


class StateEntry(TypedDict, total=False):
    """One state key's value, its free-form detail and when it was written.
    Readers `.get` each field: a missing key reads as unset."""

    value: str
    detail: str
    updated_at: datetime
    version: int  # the row's version (ClickHouse's clock in ns): set by the reads that need it


# state_key -> entry: what `CodeRepo.all_state` reads for one namespace.
IndexState = dict[str, StateEntry]


def written_at(entry: StateEntry | None) -> int:
    """When `entry` was written, as Unix seconds (its `updated_at`, naive UTC) on the
    clock of the server process that wrote it, the clock that also stamps
    `code_files.created_at`; 0 for no entry."""
    at = as_aware_utc((entry or {}).get("updated_at"))
    return int(at.timestamp()) if at else 0


# The state key of an entry's bootstrap stage, whose detail is JSON.
STAGE_KEY = "bootstrap_stage"
# The state row a repair writes after it rewrites the name table at a fixed commit.
NAME_TABLE_KEY = "name_table"
# Where a namespace's calibration took its probes: `namespace`, or, for the fixed
# corpus, the chunk-stage stamp (`extractor_stamp_chunk`) its chunks were at then.
CALIBRATION_SOURCE_KEY = "calibration_source"
# A file whose compiler-tier document the tier's last delta for it skipped (it failed
# to parse or convert) keeps the rows of an earlier state: `scip_stale:<tier>:<path>`
# holds that delta's commit, under the tier that applied it whatever the path's suffix,
# until a later delta of that tier applies or deletes the file and empties it once the
# whole apply has landed, applies at a commit that holds no file at the path
# (`_gone_at`), or applies once the entry no longer keeps the path (its scope or
# exclude globs changed). A build that writes no marks never empties one, and lists them in its
# whole-namespace state reads.
# `scip_stale_paths` reads these rows by key; the whole-namespace reads leave them out.
SCIP_STALE_PREFIX = "scip_stale:"
# The last shipment applied to an entry another Loom instance indexes: value = the batch
# id, detail = JSON of what the shipment was (`commit`, `base`, `complete`,
# `remote_head`, `ahead`, `paths`, `build`, `applied_at`). Its row's version is when it
# was applied, on ClickHouse's clock.
SHIPMENT_KEY = "index_shipment"
# The shipment whose apply began and has not reached its end: it is being applied, or
# its apply ended early (it failed, its entry went, its batch or parts expired) and the
# rounds it applied are in the index under a head it did not move. Value = the batch id,
# detail = the batch's commit; value '' when there is none.
SHIPMENT_UNFINISHED_KEY = "index_shipment_unfinished"
# A failed clone's reasons, as the mirror job writes them into the bootstrap stage's
# `{"reason": ...}` detail; `code.repos` and `code.index_status` show only these, and
# `CLONE_FAILED` for a reason in no shape the job writes.
CLONE_TIMED_OUT = "clone timed out; retrying next pass"
CLONE_FAILED = "git clone failed"
SANDBOX_REQUIRED_REFUSAL = (
    "repository job refused: LOOM_CODE_SANDBOX_REQUIRED is set and the sandbox "
    "cannot run here (the 'sandbox probe failed' warning says why)"
)
# Why a network git job did not run while LOOM_CODE_GIT_PROXY_URL is set
# (`server.code.app.index.git_proxy`): git then connects through that proxy or not at
# all. Fixed sentences that name settings, never their values or a host path.
GIT_PROXY_REFUSAL = "repository job refused: LOOM_CODE_GIT_PROXY_URL is set and "
GIT_PROXY_TOKEN_REFUSAL = (
    GIT_PROXY_REFUSAL + "the file LOOM_CODE_GIT_PROXY_TOKEN_FILE names cannot be read or "
    "holds no token"
)
GIT_PROXY_IDENTITY_REFUSAL = (
    GIT_PROXY_REFUSAL + "neither the repository entry (git_proxy_identity) nor "
    "LOOM_CODE_GIT_PROXY_IDENTITY names the identity to present"
)
GIT_PROXY_REMOTE_REFUSAL = (
    GIT_PROXY_REFUSAL + "the remote is not an https URL, the only kind that proxy carries"
)
GIT_PROXY_SANDBOX_REFUSAL = (
    GIT_PROXY_REFUSAL + "this host runs repository jobs in the sandbox, whose network "
    "does not go through that proxy"
)
GIT_PROXY_REFUSALS = (
    GIT_PROXY_TOKEN_REFUSAL,
    GIT_PROXY_IDENTITY_REFUSAL,
    GIT_PROXY_REMOTE_REFUSAL,
    GIT_PROXY_SANDBOX_REFUSAL,
)
# Why a network repository job did not run as a plain process (no sandbox here) while
# outbound_hosts_mode is enforce: no egress proxy sees its connections, so its remote's
# host is checked before it starts, and a job that names no remote (a dependency
# download, a submodule update) has no host to check. Fixed sentences that name no host:
# a clone's stage, a fetch's error and a tier's record show them to the entry's viewers,
# and Health names the host to a platform admin.
EGRESS_REFUSAL = "repository job refused: outbound_hosts_mode is enforce and "
EGRESS_REMOTE_REFUSAL = EGRESS_REFUSAL + "the remote's host is not on the outbound host allowlist"
UNCHECKED_NETWORK_REFUSAL = (
    EGRESS_REFUSAL + "without the sandbox the hosts of a network job that names no remote "
    "cannot be checked"
)
EGRESS_REFUSALS = (EGRESS_REMOTE_REFUSAL, UNCHECKED_NETWORK_REFUSAL)
# What a clone and the `ls-remote` before an add say when that proxy itself refused
# git's connection, followed by the status it answered: they show a fixed reason, never
# git's own words, and a refusal that read `exit 128` would name no cause.
GIT_PROXY_REFUSED = "the operator's git proxy (LOOM_CODE_GIT_PROXY_URL) refused the connection"
_CLONE_PROXY_REFUSED_RE = re.compile(
    rf"git clone failed: {re.escape(GIT_PROXY_REFUSED)} \(\d{{3}}\)"
)
_CLONE_EXIT_RE = re.compile(r"git clone failed \(exit -?\d+\)")
_CLONE_OSERROR = "clone failed: "
# A tier's detail after its base commit could not be read; anything after it is the
# harness's output, which names checkout paths on this host.
_BASE_UNKNOWN = "base unknown"


def shipment_unfinished(state: IndexState, *, external: bool) -> bool:
    """Whether the entry's state names a shipment whose apply has written to the index
    and has not reached its end (`SHIPMENT_UNFINISHED_KEY`). Rows of that shipment's
    commit are then live while `git_head` still names the commit before, so the index is
    not the one the head describes.

    Only an entry another Loom instance indexes (`external`) applies shipments. A row
    left on an entry this deployment indexes itself (one that turned local while a
    shipment was half applied) is inert: its own passes make its index."""
    return external and bool((state.get(SHIPMENT_UNFINISHED_KEY) or {}).get("value"))


def heal_recorded(state: IndexState) -> bool:
    """Whether the combined extractor stamp's detail names a heal `target`: a re-extraction
    a pass of this deployment began over the entry's rows and has not finished. A detail
    that is no JSON object names none."""
    try:
        detail = json.loads(str((state.get("extractor_stamp") or {}).get("detail") or "{}"))
    except ValueError:
        return False
    return isinstance(detail, dict) and bool(detail.get("target"))


def shipped_stage_converged(state: IndexState, stage: str) -> bool:
    """Whether an entry another Loom instance indexes has converged on `stage`: its rows
    are never of two extractors, so they have whenever the stage's recorded stamp is set
    and no heal is recorded, whatever this deployment's running stamps are."""
    recorded = str((state.get(f"extractor_stamp_{stage}") or {}).get("value") or "")
    return bool(recorded) and not heal_recorded(state)


def shown_detail(key: str, detail: str) -> str:
    """State row `key`'s detail as `code.index_status` and `code.repos` return it to a
    viewer. The bootstrap stage's `{"reason": ...}` keeps a reason only in a shape the
    mirror job writes (`shown_clone_reason`); a tier's `base unknown` detail drops the
    harness output after it, which names this host's paths. Any other detail is as
    stored."""
    if detail.startswith(_BASE_UNKNOWN):
        return _BASE_UNKNOWN
    if key != STAGE_KEY or not detail.startswith("{"):
        return detail
    try:
        parsed = json.loads(detail)
    except ValueError:
        return detail
    if not isinstance(parsed, dict) or "reason" not in parsed:
        return detail
    shown = shown_clone_reason(str(parsed["reason"]))
    if shown == parsed["reason"]:
        return detail
    return json.dumps({**parsed, "reason": shown})


def shown_clone_reason(reason: str) -> str:
    """A failed clone's reason kept only in a shape the mirror job writes: the exit,
    the timeout, the sandbox refusal, the outbound host refusal, a git proxy refusal
    (Loom's own, or the proxy's with its status) or `clone failed: <kind>`. Anything else
    (git's stderr, an OSError's path, a sandbox's message) can name this host's paths or
    another org's remote: it reads as CLONE_FAILED."""
    fixed = (CLONE_TIMED_OUT, CLONE_FAILED, SANDBOX_REQUIRED_REFUSAL)
    if reason in (*fixed, *GIT_PROXY_REFUSALS, *EGRESS_REFUSALS):
        return reason
    if _CLONE_EXIT_RE.fullmatch(reason) or _CLONE_PROXY_REFUSED_RE.fullmatch(reason):
        return reason
    if reason.startswith(_CLONE_OSERROR):
        kind = reason.removeprefix(_CLONE_OSERROR)
        return reason if kind and stored_caller_text(kind) == kind else CLONE_FAILED
    return CLONE_FAILED
