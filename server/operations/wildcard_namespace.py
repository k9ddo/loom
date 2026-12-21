"""The write-shaped ops a call may still address to the namespace `*`.

`*` in a token claim names every namespace the token reaches, never one namespace. The
rule: a call that files something new under `*` is refused; rows already under `*` can
be read, settled, finished, removed or moved out.

A write-shaped op (`Operation.writes_in_namespace`) whose namespace is `*` is refused
with VALIDATION_FAILED by default (`Operation.refuses_wildcard_namespace`, checked by the
transports after authorization), a new op included. The ops below are the exceptions,
each with its reason. An admitted op with a branch that would file something new under
`*` refuses that branch in its handler, and a write by id that the gate cannot see
follows the same rule where it resolves the row: a memory row under `*` is never revised
(`id_namespace.refuse_wildcard_row`), while a task or question already there is still
answered and moved, which finishes work in flight.
"""

from __future__ import annotations

from typing import Final

_REMOVES = "removes or ends what is stored under `*`"
_SETTLES = "settles what is stored under `*`, adding no content"
_READS = "reads only"
_HOLDS = "holds what is stored under `*`, adding no content"
_CONTINUES = "continues a source registered under `*`, as a server-run source syncs into it"

ADMITTED: Final[dict[str, str]] = {
    "blacklist.sweep": _REMOVES,
    "code.repo.remove": _REMOVES,
    "code.repo.remove_all": _REMOVES,
    "collection.delete": _REMOVES,
    "conflicts.allowlist_remove": _REMOVES,
    "conflicts.bulk_accept": _SETTLES,
    "conflicts.resolve": _SETTLES,
    "conversation.delete": _REMOVES,
    "conversation.undo_import": _REMOVES,
    "conversation.unsave_message": _REMOVES,
    "curator.status": _READS,
    "erasure.suppressions_list": _READS,
    "erasure.suppressions_remove": _REMOVES,
    "facts.expire_by_adapter": _REMOVES,
    "grants.cancel_invite": _REMOVES,
    "grants.list_invites": _READS,
    "grants.revoke": _REMOVES,
    "grants.unshare_agent": _REMOVES,
    "inbox.principals": _READS,
    "knowledge.bulk_delete": _REMOVES,
    "knowledge.corrections.cancel": _REMOVES,
    "knowledge.corrections.get": _READS,
    "knowledge.corrections.list": _READS,
    "knowledge.dedup_list": _READS,
    "knowledge.dedup_resolve": _SETTLES,
    "knowledge.delete": _REMOVES,
    "knowledge.gaps.list": _READS,
    "knowledge.ingest_cancel": _REMOVES,
    "knowledge.ingest_retry": _SETTLES,
    "knowledge.legal_hold.get": _READS,
    "knowledge.legal_hold.list": _READS,
    "knowledge.legal_hold.place": _HOLDS,
    "knowledge.legal_hold.release": _REMOVES,
    "knowledge.legal_hold.update": _HOLDS,
    # The handler refuses `*` as the destination.
    "knowledge.move": "moves documents out of `*` into a namespace",
    "knowledge.query_history.list": _READS,
    "knowledge.query_history.remove": _REMOVES,
    "knowledge.reports.update": _SETTLES,
    "knowledge.source.push_status": _READS,
    "knowledge.source.remove": _REMOVES,
    "knowledge.source.worker.commit": _CONTINUES,
    "knowledge.source.worker.put": _CONTINUES,
    "knowledge.source.worker.renew": _CONTINUES,
    "knowledge.source.worker.stored": _CONTINUES,
    "knowledge.source.worker_assign_preview": _READS,
    "knowledge.source.worker_profiles": _READS,
    "knowledge.suites.dismiss_drafts": _REMOVES,
    "knowledge.suites.get": _READS,
    "knowledge.suites.list": _READS,
    "knowledge.suites.results": _READS,
    "memory.clear": _REMOVES,
    "memory.copy_rule.delete": _REMOVES,
    "memory.dedup_list": _READS,
    "memory.dedup_resolve": _SETTLES,
    "memory.definitions.list": _READS,
    "memory.delete": _REMOVES,
    "memory.delete_version": _REMOVES,
    "memory.demote": _REMOVES,
    "memory.exposure_summary": _READS,
    "memory.sweep_expired": _REMOVES,
    "memory.unlock": _REMOVES,
    "memory.unpin": _REMOVES,
    "namespace.delete": _REMOVES,
    "namespace.snapshot": _READS,
    "policy.delete": _REMOVES,
    "profile_schema.clear": _REMOVES,
    # The handlers refuse a new question and a reflection under `*`.
    "question.ask": "with `question_id`, reads a question asked under `*`",
    "run.complete": "ends a run an earlier build began under `*`",
    "run.progress": "reports on a run an earlier build began under `*`",
    "session.brief_close": _SETTLES,
    "session.brief_delete": _REMOVES,
    "skill.delete": _REMOVES,
    "task.cancel": _REMOVES,
    "webhook.deliveries": _READS,
    "webhook.list": _READS,
    "webhook.remove": _REMOVES,
    "working_memory.delete": _REMOVES,
}
