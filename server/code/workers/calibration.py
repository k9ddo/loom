"""Calibration for the code plane: a namespace gets its own thresholds once it is
embedded, again when the embedder changes, and again when a row taken from the fixed
corpus is outgrown by the namespace's chunks.

`code.calibrate` runs only when an operator calls it, so a namespace that never was
called serves the cluster's thresholds, and a row written under another embedder reads
as missing. A row that holds the bare label, written before the fingerprint, records no
embedding space: search keeps serving it, and a pass rewrites it under the served
space's key. A pass calibrates the first configured namespace that has no row naming the
served space and has finished embedding under it: its first index is built, no stub is
left to embed, and one live chunk carries a vector under the served label. Only when no
namespace without such a row is ready, it takes the first that has finished embedding
and whose row is recorded as taken from the fixed corpus before its chunks reached the
running chunk-stage stamp, so a release that moves that stamp queues no namespace ahead
of a ready one without such a row. A row written before its probe source was recorded is
kept. Only one namespace is calibrated a pass, so the cost stays bounded.

Which namespace is due is read from storage each pass, so a restart or a second replica
repeats nothing: the namespace's row, once written, answers it. The one thing a process
remembers is which namespaces were tried, and when: a namespace that fails, or runs past
the pass deadline and is cancelled, would otherwise end every pass and hold the queue
for the rest, so it waits out a cooldown and the next candidate is tried.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from server.code.app.index import erasing
from server.core import org_registry
from server.core.errors import caller_text
from server.core.ttl_cache import TtlCache
from server.llm import customer
from server.memory.app.embedder_calibration import (
    calibration_applies,
    get_namespace_calibration_stored_key,
    shared_key,
)
from server.settings import settings
from server.workers.status import record_pass, set_worker_identity

logger = logging.getLogger("loom.workers.code_calibration")

# One calibration is up to ~4,000 embedding calls, 16 in flight: the pass gets an hour
# rather than the 900 s default, so a slow provider does not cancel the same namespace
# every pass.
MAX_PASS_SECONDS = 3600.0  # not a setting: sized to one calibration, not to the interval

# Passes a failed namespace sits out.
_COOLDOWN_PASSES = 3


def cooldown_seconds() -> float:
    return float(settings.code_calibration_interval_seconds * _COOLDOWN_PASSES)


# Namespaces (org, namespace) cooling down after an attempt or failure; a restart forgets.
# An attempt is recorded before it runs and cleared on success, so a cancelled pass (the
# supervisor's deadline) cools down like a failed one.
_failed: TtlCache[tuple[str, str], bool] = TtlCache(
    cooldown_seconds, name="code.calibration_failed", maxsize=10_000
)


def forget_failures() -> None:
    _failed.clear()


@dataclass
class CodeCalibrationResult:
    checked: int = 0
    calibrated: str = ""
    errors: list[str] = field(default_factory=list)


async def _embedded(repo: Any, cfg: Any, model: str) -> bool:
    """Whether the namespace has finished embedding under `model`: its first index is
    built, no live stub is left under `model` (as `code_embed_recovery` reads it), and one
    live chunk carries a vector under it. A namespace still building or embedding, or with
    nothing embedded under `model` yet, waits for a later pass."""
    from server.code.app.index.bootstrap import BUILDING_STAGES, awaits_first_index
    from server.code.domain.index.state import STAGE_KEY

    org, ns = cfg.org, cfg.namespace
    # The first index embeds slice by slice: between two slices there is no stub yet.
    if await awaits_first_index(cfg, repo):
        return False
    if await repo.get_state(org, ns, STAGE_KEY) in BUILDING_STAGES:
        return False
    if await repo.pending_embed_chunks(org, ns, model, settings.code_embed_max_attempts, 1):
        return False
    return bool(await repo.has_embedded_chunk(org, ns, model))


async def _fixture_row_outgrown(repo: Any, org: str, ns: str, *, external: bool = False) -> bool:
    """Whether a row recorded as calibrated on the fixed corpus is owed another try: the
    namespace's chunks have reached the running chunk-stage stamp since. The chunker fills
    the doc rows the probes need, so the namespace may now give probes of its own; one
    still too small is tried once a stamp, and one calibrated before its first index wrote
    a chunk stamp records `unstamped`, so it is tried once that index completes. A row with
    no record, written before the source was recorded, is kept: an upgrade must not
    recalibrate every namespace calibrated before then, each up to ~4,000 embedding calls.
    An entry another Loom instance indexes (`external`) is at its own recorded stamps, not
    the running ones: a stamp a release moves leaves its chunks where they are, so its
    recorded chunk stamp counts once it is set."""
    from server.code.domain.extract.extractor_stamp import stage_stamps
    from server.code.domain.index.state import CALIBRATION_SOURCE_KEY

    states = await repo.get_states(org, ns, [CALIBRATION_SOURCE_KEY, "extractor_stamp_chunk"])
    source = states.get(CALIBRATION_SOURCE_KEY, "")
    chunks_at = states.get("extractor_stamp_chunk", "")
    reached = bool(chunks_at) if external else chunks_at == stage_stamps()["chunk"]
    fixture = source not in ("", "namespace")
    return bool(fixture and reached and source != chunks_at)


async def run_pass() -> CodeCalibrationResult:
    result = CodeCalibrationResult()
    with record_pass("code_calibration") as rec:
        await _run(result)
        rec.outcome = {
            "checked": result.checked,
            "calibrated": result.calibrated,
            "errors": len(result.errors),
        }
    return result


async def _run(result: CodeCalibrationResult) -> None:
    if not calibration_applies():
        return  # a fake embedder fails every probe: nothing to calibrate, nothing to log
    from server.code.app.admin import calibrate_namespace
    from server.code.domain.index.repos import configured_repos, externally_indexed
    from server.code.store.index import CodeRepo
    from server.embedding.embedder import get_embedder

    repo = CodeRepo()
    model = str(get_embedder().model_name)
    # A switched-off org's namespaces wait, and so do those being erased: a row written
    # after the purge would fail the erasure's residue check.
    off = await customer.switched_off_orgs()
    refused = await org_registry.work_refused()
    if refused is None:  # a shut cell gate: nothing may be taken
        return
    current: list[Any] = []  # holding a row under the served space, from the first sweep

    def candidates() -> Any:
        yield from ((c, False) for c in configured_repos())
        # Only when no namespace lacking a row under the served space is ready: outgrown rows.
        yield from ((c, True) for c in current)

    for cfg, outgrown in candidates():
        org, ns = cfg.org, cfg.namespace
        if not outgrown:  # the second sweep's namespaces passed these in the first
            if org in off or await erasing.being_erased(org, ns):
                continue
            if not org_registry.takes_work(org, refused):  # a suspended org's wait
                continue
            if (org, ns) in _failed:
                continue
            result.checked += 1
        try:
            if outgrown:
                external = externally_indexed(cfg)
                due = await _fixture_row_outgrown(
                    repo, org, ns, external=external
                ) and await _embedded(repo, cfg, model)
            elif await get_namespace_calibration_stored_key(org, ns) == shared_key(model):
                current.append(cfg)  # its row names the served space: a second-sweep candidate
                continue
            else:
                due = await _embedded(repo, cfg, model)
            if not due:
                continue
            set_worker_identity("code_calibration", org=org, namespace=ns)
            _failed.put((org, ns), True)
            with customer.for_org(org, namespace=ns):
                out = await calibrate_namespace(org, ns)
        except Exception as e:  # noqa: BLE001 — the next pass reads the namespace again
            logger.warning("code_calibration: %s/%s not calibrated: %s", org, ns, e)
            _failed.put((org, ns), True)
            result.errors.append(f"{org}/{ns}: {caller_text(e)}")
        else:
            _failed.pop((org, ns), None)
            result.calibrated = f"{org}/{ns}"
            logger.info(
                "code_calibration: %s/%s calibrated from %s probes (%s strata)",
                org,
                ns,
                out.probe_source,
                out.strata,
            )
        return  # one namespace a pass, calibrated or failed
