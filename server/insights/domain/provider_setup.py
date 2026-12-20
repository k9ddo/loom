"""Pure model-setting policy for single-provider onboarding."""

import json
from collections.abc import Mapping, Sequence
from typing import Any

# A rebuild's checkpointed steps, in order. Publish renames live tables first;
# cleanup and activate run only after every table was replaced.
REBUILD_PHASES = ("drain", "snapshot", "rebuild", "verify", "publish", "cleanup", "activate")


def committed_configuration(rows: Sequence[dict[str, Any]]) -> dict[str, Any] | None:
    """A reset is a committed revision, not permission to resurrect older saves."""
    return next((row for row in rows if row["state"] in ("active", "environment")), None)


def saved_configuration(rows: Sequence[dict[str, Any]]) -> dict[str, Any] | None:
    """The committed configuration of `rows` where it is one saved in Settings → Models &
    keys, whose model settings and keys serve; None where the environment's serve: nothing
    is committed, or a reset to the environment's is."""
    active = committed_configuration(rows)
    return None if active is None or active["state"] == "environment" else active


def pending_configuration(rows: Sequence[dict[str, Any]]) -> dict[str, Any] | None:
    """A failed rebuild still owns the transition until it is retried or discarded."""
    return next(
        (row for row in rows if row["state"] in ("queued", "rebuilding", "validating", "failed")),
        None,
    )


def pending_refusal(pending: Mapping[str, Any]) -> str:
    """Why a save or reset waits for the pending transition."""
    if pending["state"] == "failed":
        return "A failed model change is pending; retry or discard it in Admin > Models"
    return "Another model configuration is being applied"


def committed_descendant(rows: Sequence[dict[str, Any]], latest: str, ancestor: str) -> bool:
    """A subsequent key-only save may follow a rebuild before a replica refreshes."""
    by_id = {
        str(row["config_id"]): row
        for row in rows
        if row["state"] in ("active", "environment") and "config_id" in row
    }
    seen: set[str] = set()
    while latest in by_id and latest not in seen:
        if latest == ancestor:
            return True
        seen.add(latest)
        latest = str(by_id[latest].get("parent_id", ""))
    return False


def failed_phase(row: Mapping[str, Any]) -> str:
    """The step a failed rebuild stopped at; a row that never checkpointed stopped at
    drain. ValueError when the checkpoint cannot be read."""
    progress = json.loads(row["progress"] or "{}")
    phase = progress.get("phase", "drain") if isinstance(progress, dict) else None
    if phase not in REBUILD_PHASES:
        raise ValueError("Unreadable rebuild checkpoint")
    return str(phase)


def discarded_row(
    failed: Mapping[str, Any], parent: Mapping[str, Any] | None, version: int
) -> dict[str, Any]:
    """The failed transition's own id, committed again as the configuration in force.

    Every build reopens admission only for a committed descendant of the id it
    holds, so the failed id itself is rewritten. The parent's rebuild manifest and
    recipe are never copied: serving settings follow `parent_id` to them.
    """
    row = {**failed, "error_code": "", "version": version}
    if parent is None:
        return {
            **row,
            "state": "environment",
            "envelope": "",
            "progress": '{"action": "environment"}',
        }
    if parent["state"] == "active":
        return {**row, "state": "active", "envelope": parent["envelope"], "progress": "{}"}
    progress = json.loads(parent["progress"] or "{}")
    kept = {key: progress[key] for key in ("action", "environment") if key in progress}
    return {**row, "state": "environment", "envelope": "", "progress": json.dumps(kept)}


def llm_setup_settings(
    provider: str,
    model: str,
    overrides: Mapping[str, str],
    verification_models: Sequence[str] | None,
) -> dict[str, str]:
    """Resolve an explicit setup without changing production env defaults.

    Clear old per-job overrides so switching providers cannot keep using a prior
    provider unintentionally. Empty optional synthesis tiers remain disabled.
    Verification stays enabled on the selected main model unless explicitly changed.
    The caller supplies validated field names from LLMSetup.
    """
    values = dict.fromkeys(
        (
            "llm_fallback_model",
            "memory_ask_synth_model",
            "memory_ask_synth_model_cheap",
            "memory_ask_mid_model",
            "profile_consolidation_model",
            "reflection_distill_model",
            "code_link_revise_model",
            "session_brief_llm_model",
            "code_ask_llm_model",
            "code_search_hyde_model",
            "code_search_concept_expand_model",
            "code_bisect_llm_rerank_model",
            "code_summary_model",
            "code_draft_doc_model",
            "tracker_dupcheck_rerank_model",
            "tracker_dupcheck_judge_model",
            "retrieval_judge_model",
        ),
        "",
    )
    values.update(overrides)
    values.update(
        llm_provider=provider,
        llm_model=model,
        memory_extract_verify_models=",".join(
            [model] if verification_models is None else verification_models
        ),
    )
    return values
