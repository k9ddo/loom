"""Erasure client. Scoped deletion across all configured backends.

# Erase what is filed under one user id, across all namespaces in the org
result = await admin.erasure.request_user_id(
    "alice@example.com", requester="ops@example.com",
)
assert result["status"] == "completed"
# What the person wrote under their own account is filed under another user id and stays
left = result["memories_written_left"]  # [{"namespace": "team-x", "memories": 2}]

# Erase one person's words and items across sources: preview, then erase what it answered
ids = {"emails": ["ana@acme.com"], "slack_user_ids": [], "speaker_names": []}
answer = await admin.erasure.speaker_preview(namespaces=["eng"], emails=ids["emails"])
started = await admin.erasure.request_speaker_from_preview(
    {"request": {"identifiers": ids}, "answer": answer}, requester="dana@acme.com",
)
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from loom.agent import Agent

_IDENTIFIER_KEYS = ("emails", "slack_user_ids", "speaker_names")
CHAT_KIND = "slack"  # a matched id of this kind is a chat member id the erasure keys
_NO_IDENTIFIER = "this preview names the person by no identifier an erasure takes"


def _added(values: Sequence[str], more: Sequence[str]) -> list[str]:
    """`values` then each of `more` not already among them, order kept."""
    out: list[str] = []
    for v in [*values, *more]:
        if v not in out:
            out.append(v)
    return out


def speaker_request_from_preview(
    preview: Mapping[str, Any],
    *,
    requester: str,
    keep_titles: Collection[str] = (),
    include_naming_decisions: bool = False,
    retitle_later: bool = True,
    reference: str = "",
    report_id: str = "",
    leave_mirrors: Collection[str] = (),
) -> dict[str, Any]:
    """The erasure.request body (without `org`) that erases what a speaker preview
    answered. `preview` is {"request": <the speaker_preview body>, "answer": <its answer>},
    the shape `loom erasure speaker preview --save` writes (extra keys ignored); of the
    request only `identifiers` is read. `keep_titles` holds NS/ADDRESS tokens of titles
    the erasure keeps; every other title it may rewrite is rewritten (a Slack channel's
    name is never sent: Slack owns it). The scope names the preview (`preview_id`, whose
    record the server keeps for 90 days) and the namespaces the answer checked, never
    those it left unchecked; its selection holds only the edits, each listed document
    whose selected names are not all its matched names ([] leaves it out), so the body
    never grows with the person's documents. Each chat member id the preview matched
    joins `slack_user_ids`, as it keyed every block the request names; an id the preview
    left out is matched in no block. Each other matched id (a code-host login) joins
    `upstream_ids` as `<kind>:<id>`: the erasure strips the change-history rows it wrote
    and keeps it out of later syncs. Each mirror line is included (`mirrors`), its copies
    erased too, unless `leave_mirrors` names its code. `report_id` names the removal
    request the erasure answers: the erasure takes it and resolves it when it finishes.
    ValueError, before anything is sent, for a token that names no title of the preview or
    a code that names no mirror line of it, and for a preview that names no identifier."""
    request = preview.get("request") or {}
    answer = preview.get("answer") or {}
    given = request.get("identifiers") or {}
    identifiers = {k: _added(list(given.get(k) or []), []) for k in _IDENTIFIER_KEYS}
    namespaces: list[str] = []
    selection: dict[str, dict[str, list[str]]] = {}
    titles: dict[str, dict[str, str]] = {}
    listed: set[str] = set()
    upstream: list[str] = []
    mirrors: dict[str, str] = {}
    for block in answer.get("namespaces") or []:
        ns = str(block["namespace"])
        namespaces.append(ns)
        for r in block.get("resolved") or []:
            identifiers["slack_user_ids"] = _added(
                identifiers["slack_user_ids"], list(r.get("member_ids") or [])
            )
        matched = block.get("matched_ids") or []
        chat = [m["id"] for m in matched if m.get("kind") == CHAT_KIND]
        identifiers["slack_user_ids"] = _added(identifiers["slack_user_ids"], chat)
        other = [f"{m['kind']}:{m['id']}" for m in matched if m.get("kind") != CHAT_KIND]
        upstream = _added(upstream, other)
        for line in block.get("mirrors") or []:
            mirrors[str(line["code"])] = "leave" if line["code"] in leave_mirrors else "include"
        for d in block.get("documents") or []:
            names = list(d.get("selected_names") or [])
            if set(names) != set(d.get("matched_names") or []):
                selection.setdefault(ns, {})[d["source_uri"]] = names
        for t in block.get("titles_naming") or []:
            token = f"{ns}/{t['source_uri']}"
            listed.add(token)
            if t.get("can_retitle"):
                choice = "keep" if token in keep_titles else "retitle"
                titles.setdefault(ns, {})[t["source_uri"]] = choice
    for token in keep_titles:
        if token not in listed:
            raise ValueError(f"keep_titles names no title of this preview: {token}")
    for code in leave_mirrors:
        if code not in mirrors:
            raise ValueError(f"leave_mirrors names no mirror line of this preview: {code}")
    if upstream:
        identifiers["upstream_ids"] = upstream
    if not any(identifiers.values()):
        raise ValueError(_NO_IDENTIFIER)
    scope = {
        "preview_id": str(answer.get("preview_id") or ""),
        "namespaces": namespaces,
        "identifiers": identifiers,
        "selection": selection,
        "titles": titles,
        **({"mirrors": dict(sorted(mirrors.items()))} if mirrors else {}),
        "include_naming_decisions": include_naming_decisions,
        "retitle_later": retitle_later,
    }
    body = {
        "scope_type": "speaker",
        # Compact, in this key order, as the dashboard's builder writes it.
        "scope_value": json.dumps(scope, separators=(",", ":"), ensure_ascii=False),
        "requester": requester,
        "preview_sha256": str(answer.get("preview_sha256") or ""),
        "reference": reference,
    }
    return {**body, "report_id": report_id} if report_id else body


class ErasureClient:
    def __init__(self, agent: Agent) -> None:
        self._agent = agent

    async def request(
        self,
        *,
        scope_type: str,
        scope_value: str,
        requester: str,
        urgency: str = "normal",
        reference: str = "",
        preview_sha256: str = "",
    ) -> dict[str, Any]:
        """Submit an erasure request. Returns the request payload with steps. `reference`
        is the request's ticket id, which status and list show; never the person's name
        or email. `preview_sha256`, for scope_type speaker only, is the hash the speaker
        preview answered (`request_speaker_from_preview` sends it from a saved preview)."""
        payload = {
            "org": self._agent.org,
            "scope_type": scope_type,
            "scope_value": scope_value,
            "requester": requester,
            "urgency": urgency,
        }
        if reference:
            payload["reference"] = reference
        if preview_sha256:
            payload["preview_sha256"] = preview_sha256
        return await self._agent.transport.post("/v1/erasure.request", payload)

    async def request_speaker_from_preview(
        self,
        preview: Mapping[str, Any],
        *,
        requester: str,
        keep_titles: Collection[str] = (),
        include_naming_decisions: bool = False,
        retitle_later: bool = True,
        reference: str = "",
        report_id: str = "",
        leave_mirrors: Collection[str] = (),
    ) -> dict[str, Any]:
        """Erase the words a speaker preview answered: posts
        `speaker_request_from_preview(...)`. The answer is `in_progress`; follow it with
        `status`. PRECONDITION_FAILED `preview_stale` when the person's words in a
        selected document changed since the preview: preview again. OVERLOADED
        `rollout_incomplete` while a request naming an upstream id or a mirror waits for
        every server to run this version: try again in a minute."""
        body = speaker_request_from_preview(
            preview,
            requester=requester,
            keep_titles=keep_titles,
            include_naming_decisions=include_naming_decisions,
            retitle_later=retitle_later,
            reference=reference,
            report_id=report_id,
            leave_mirrors=leave_mirrors,
        )
        return await self._agent.transport.post(
            "/v1/erasure.request", {"org": self._agent.org, **body}
        )

    async def request_user_id(
        self,
        user_id: str,
        *,
        requester: str,
        urgency: str = "normal",
    ) -> dict[str, Any]:
        """Erase every row filed under `user_id` (the end user an agent or an end-user
        token named), in every namespace of the org. What a person wrote under their own
        account is filed under another user id, usually `-`, and stays; the answer's
        `memories_written_left` counts those memories by namespace, and a namespace
        erasure removes them."""
        return await self.request(
            scope_type="user_id",
            scope_value=user_id,
            requester=requester,
            urgency=urgency,
        )

    async def request_namespace(
        self,
        namespace: str,
        *,
        requester: str,
        urgency: str = "normal",
    ) -> dict[str, Any]:
        return await self.request(
            scope_type="namespace",
            scope_value=namespace,
            requester=requester,
            urgency=urgency,
        )

    async def status(self, erasure_id: str) -> dict[str, Any] | None:
        result = await self._agent.transport.post("/v1/erasure.status", {"erasure_id": erasure_id})
        if not result.get("found"):
            return None
        return result

    async def export(
        self,
        *,
        scope_type: str,
        scope_value: str,
        requester: str,
        include_tombstoned: bool = True,
        section_limit: int = 10_000,
    ) -> dict[str, Any]:
        """Export all data Loom holds about a subject (data portability).

        Returns a dict with `counts` and per-section payloads (memory, knowledge,
        conversations, conversation_threads, agent_events, audit_log). Each section
        may carry `truncated=True` if it exceeded `section_limit`, and `conversations`
        also once its text passes the server's byte budget."""
        return await self._agent.transport.post(
            "/v1/erasure.export",
            {
                "org": self._agent.org,
                "scope_type": scope_type,
                "scope_value": scope_value,
                "requester": requester,
                "include_tombstoned": include_tombstoned,
                "section_limit": section_limit,
            },
        )

    async def export_user_id(
        self, user_id: str, *, requester: str, include_tombstoned: bool = True
    ) -> dict[str, Any]:
        return await self.export(
            scope_type="user_id",
            scope_value=user_id,
            requester=requester,
            include_tombstoned=include_tombstoned,
        )

    async def export_namespace(self, namespace: str, *, requester: str) -> dict[str, Any]:
        return await self.export(
            scope_type="namespace",
            scope_value=namespace,
            requester=requester,
        )

    async def speaker_preview(
        self,
        *,
        namespaces: list[str],
        emails: Sequence[str] = (),
        slack_user_ids: Sequence[str] = (),
        speaker_names: Sequence[str] = (),
        upstream_ids: Sequence[str] = (),
        left_out_slack_user_ids: Sequence[str] = (),
        selection: Mapping[str, Mapping[str, list[str]]] | None = None,
        earlier: Mapping[str, Mapping[str, list[str]]] | None = None,
        earlier_revisions: Mapping[str, Mapping[str, int]] | None = None,
    ) -> dict[str, Any]:
        """Preview one person's words and items across sources: the meeting, chat and
        written-thread documents and turns that match, each upstream id matched with the
        step that found it (`matched_ids`, in clear for you only), a repository's
        change-history rows by their login (`code_rows`), the mirrors of per-item sources,
        what could not be checked, names they may appear under, titles naming them,
        documents on legal hold, the decisions that quote or name them, and the forms a
        text may name them by (`search_forms`). `upstream_ids` are KIND:ID accounts
        (github:octo). `left_out_slack_user_ids` are member ids the preview found from an
        email that are not this person's: no block matches by them, and the request
        `speaker_request_from_preview` builds leaves them out. `["*"]` searches every
        namespace with meetings, chats or their change history (org admin); past the
        setting `erasure_preview_org_max_namespaces` it is refused 422
        `preview_org_too_large`, so name the namespaces, 500 a call.
        Changes nothing in the sources: it writes an audit row with hashed identifiers and
        its record (addresses and hashes, kept 90 days), and answers the record's
        `preview_id`, which `speaker_request_from_preview` puts in the erasure request."""
        identifiers: dict[str, Any] = {
            "emails": list(emails),
            "slack_user_ids": list(slack_user_ids),
            "speaker_names": list(speaker_names),
        }
        # Sent only when given, so a preview without them works against an older server.
        if upstream_ids:
            identifiers["upstream_ids"] = list(upstream_ids)
        if left_out_slack_user_ids:
            identifiers["left_out_slack_user_ids"] = list(left_out_slack_user_ids)
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespaces": list(namespaces),
            "identifiers": identifiers,
        }
        for key, value in (
            ("selection", selection),
            ("earlier", earlier),
            ("earlier_revisions", earlier_revisions),
        ):
            if value:
                payload[key] = {ns: dict(by_uri) for ns, by_uri in value.items()}
        return await self._agent.transport.post("/v1/erasure.speaker_preview", payload)

    async def suppressions_list(
        self,
        *,
        namespace: str,
        person_email: str = "",
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """The words speaker erasures keep out of `namespace`'s later syncs: one entry per
        erased person, newest first, with its erasure, date, reference and counts, never
        an identifier. `person_email` lists only that person's entry (Loom matches the
        email's hash). Pass the answer's `next_cursor` as `cursor` for the next page."""
        payload: dict[str, Any] = {"org": self._agent.org, "namespace": namespace, "limit": limit}
        if person_email:
            payload["person_email"] = person_email
        if cursor:
            payload["cursor"] = cursor
        return await self._agent.transport.post("/v1/erasure.suppressions_list", payload)

    async def suppressions_remove(
        self, *, namespace: str, entry_id: str, confirm: str
    ) -> dict[str, Any]:
        """Stop keeping one erased person's words out of `namespace`'s later syncs.
        `confirm` is the entry id again. Documents already rewritten stay as they are;
        the answer's `returns` says what comes back. `removed` is False for an entry
        already removed."""
        return await self._agent.transport.post(
            "/v1/erasure.suppressions_remove",
            {
                "org": self._agent.org,
                "namespace": namespace,
                "entry_id": entry_id,
                "confirm": confirm,
            },
        )

    # Last in the class: below it `list` names this method in annotations.
    async def list(
        self,
        *,
        limit: int = 50,
        status: str | None = None,
        cursor: str | None = None,
        person_email: str = "",
    ) -> dict[str, Any]:
        """Recent erasures, newest first. `person_email` finds the speaker erasures of the
        person with this email (admins; Loom matches the email's hash)."""
        payload: dict[str, Any] = {"org": self._agent.org, "limit": limit}
        if status:
            payload["status"] = status
        if cursor:
            payload["cursor"] = cursor
        if person_email:
            payload["person_email"] = person_email
        return await self._agent.transport.post("/v1/erasure.list", payload)


__all__ = ["CHAT_KIND", "ErasureClient", "speaker_request_from_preview"]
