"""The request fields a client checks the server applied.

A server a release behind serves a call whose field it does not know: it answers 200
without it and names a top-level field in `ignored_args`, and drops a field of each bulk
entry without naming it. This table names, per op, the fields a client checks and, per
field, the answer field only a server that applied it sends with a value ('':
`ignored_args` alone tells). The SDK generators copy the table into each generated SDK
(`loom.ops.APPLIED_FIELDS`, each TypeScript `OpSpec.appliedFields`, and the Ruby, Rust
and Go op tables), and each SDK raises its not-applied error when an answer shows a sent
field was not applied (Python and TypeScript raise `OlderReplicaError` for
`expected_revision`). A field of each item of a list is written `entries[].<name>` and
must name a proof. A row of an op that echoes the audience it read for names
`"audience": "audience"`: an SDK then counts an `X-Loom-Audience` request header as an
audience sent, and an answer without the echo as not applied."""

APPLIED_FIELDS: dict[str, dict[str, str]] = {
    # A server a release behind answers every row of the namespace, unfiltered, as though
    # each were about the document; it names the fields in `ignored_args`.
    "audit.list": {"document": "", "document_day": "", "document_source": ""},
    # A read that asked for the reading order: an older server answers the stored order,
    # and names `order` in `ignored_args`.
    "code.review_brief": {"order": ""},
    # The switches of automatic anchors, which `ignored_args` alone tells. A server that
    # stores the document set's card answers it in `card`.
    "code.repo.set_documents": {
        "auto_anchor_exclude": "",
        "auto_anchors": "",
        "body_marks": "",
        "description": "card",
        "item_descriptions": "card",
        "tags": "card",
    },
    # A server a release behind stores offers alone and answers without `read_back`.
    "code.repo.set_pr_decisions": {"read_back": "read_back"},
    # A server a release behind names the attribution opt-out lists and `dry_run` in
    # `ignored_args` and writes the call's other settings. `ignored_args` alone tells: a
    # current server answers no `attribution_preview` for empty lists, which change nothing.
    "collection.settings_set": {
        "attribution_opt_out_add": "",
        "attribution_opt_out_remove": "",
        "dry_run": "",
    },
    # A server a release behind answers the ledger sums without the measures, and names
    # `measures` in `ignored_args`.
    "cost.summary": {"measures": ""},
    # A server a release behind searches `namespace` alone, and names `namespaces` in
    # `ignored_args`.
    "decision.precedents": {"namespaces": ""},
    # A server a release behind writes the decision without its depends_on edges, and
    # supersedes none of the decisions `supersedes` names.
    "decision.record": {"depends_on": "", "supersedes": ""},
    # A server a release behind answers every erasure the caller may see, as though each
    # were the person's, and names `person_email` in `ignored_args`.
    "erasure.list": {"person_email": ""},
    # A server a release behind answers a closure with a plain walk of the relation, both
    # directions, trimmed per parent, with no chains, and names `closure` in
    # `ignored_args`.
    "facts.traverse": {"closure": ""},
    # A namespace's rules, the protected prefixes among them; a server that stores them
    # answers them in `document_rules`. A server that does not keep the `link_suggestions`
    # switch names it in `ignored_args`; nothing else in the answer tells. A server a
    # release behind names the attribution opt-out lists and `dry_run` there too and writes
    # the rest of the call; a current one answers no `attribution_preview` for empty lists.
    "namespace.register": {
        "archived_down_rank_factor": "",
        "archived_on": "",
        "attribution_opt_out_add": "",
        "attribution_opt_out_remove": "",
        "document_auto_anchors": "document_rules",
        "document_repo": "document_rules",
        "document_review": "document_rules",
        "dry_run": "",
        "link_suggestions": "",
        "preferred_namespaces": "",
        "protected_prefixes": "document_rules",
    },
    # A server that counts answers the counts on the rows it may; `ignored_args` tells.
    "namespace.list_mine": {"include_review_counts": ""},
    # A server a release behind stores the entry without its vocabulary fields and names
    # them in `ignored_args`.
    "namespace.register_ontology": {"code_refs": "", "transitive": "", "usage_notes": ""},
    # A server a release behind answers every entry, unfiltered, and names `names` in
    # `ignored_args`.
    "namespace.list_ontology": {"names": ""},
    # A server a release behind drafts from the namespace's memories alone, none from
    # code, and names the three fields in `ignored_args`.
    "namespace.tune": {"code_repos": "", "max_code_proposals": "", "sources": ""},
    # A server that stores a source's card answers it in `card`. A server a release behind
    # stores no `discover_org_wide` and names it in `ignored_args`.
    "knowledge.source.add": {
        "repo": "",
        "members_notified": "",
        "backfill_days": "",
        "recording_links": "",
        "archived_on": "",
        "authority": "card",
        "description": "card",
        "item_descriptions": "card",
        "item_tags": "card",
        "kind_options": "",
        "preferred_sources": "",
        "tags": "card",
        "discover_org_wide": "",
    },
    # As the add; a server whose card holds no examples answers `card` too, so
    # `ignored_args` alone tells whether `examples` was applied.
    "knowledge.source.update": {
        "repo": "",
        "members_notified": "",
        "read_again": "",
        "backfill_days": "",
        "recording_links": "",
        "confirm": "",
        "optout_reaction": "",
        "archived_on": "",
        "authority": "card",
        "description": "card",
        "examples": "",
        "item_descriptions": "card",
        "item_tags": "card",
        "kind_options": "",
        "preferred_sources": "",
        "tags": "card",
        "discover_org_wide": "",
    },
    # A guarded write answers `outcome`; a guarded bulk add answers `outcomes`. A bulk add
    # that reads `derived_from` answers `sources_linked`, one that reads `replaces`
    # `replaces_linked`. `change_note`, `decisions` and `expected_draft_sha256` change no
    # answer field of every answer: `ignored_args` alone tells.
    "knowledge.add": {
        "change_note": "",
        "decisions": "",
        "derived_from": "",
        "expected_draft_sha256": "",
        "expected_revision": "outcome",
        "replaces": "",
    },
    "knowledge.bulk_add": {
        "entries[].derived_from": "sources_linked",
        "entries[].expected_revision": "outcomes",
        "entries[].replaces": "replaces_linked",
    },
    "knowledge.delete": {"expected_revision": "outcome"},
    # Reads, whose fields `ignored_args` alone tells: a missing document answers
    # `line_count` null whether or not `lines` was applied, a document without hidden
    # passages answers alike with or without `include_hidden`, and a document that is no
    # meeting or chat answers no turns with or without `include_turns`. A server a
    # release behind serves the whole text for `chars`, and the first page again for a
    # continuation's `reply_offset`.
    "knowledge.get": {
        "chars": "",
        "draft": "",
        "draft_id": "",
        "include_hidden": "",
        "include_turns": "",
        "lines": "",
        "reply_offset": "",
        "turns_cursor": "",
    },
    "knowledge.citations.check": {"include_turns": ""},
    "knowledge.grep": {"include_hidden": ""},
    "knowledge.inspect": {
        "check_texts": "",
        "decisions_of": "",
        "document_budget_bytes": "",
        "finding": "",
        "sample_cursor": "",
        "section_budget_bytes": "",
    },
    "knowledge.list": {
        "cause": "",
        "deleted_only": "",
        "delimiter": "",
        "exclude_replaced": "",
        "has_open_draft": "",
        "hidden_not_checked": "",
        "holds_hidden_text": "",
        "mine": "",
        "my_drafts": "",
        "property_equals": "",
        "protected": "",
        "repo": "",
        "rests_on": "",
        "stale": "",
    },
    # A recheck answers a job like an upload's ingest. A server a release behind ingests an
    # audio or video upload as text and names `transcription` in `ignored_args`, as a
    # current one does for a file that is not audio or video.
    "knowledge.ingest": {"recheck_hidden": "", "transcription": ""},
    "knowledge.outline": {"include_hidden": ""},
    # A meeting's or chat's hit answers its first and last cited turns with or without
    # `include_turns`: `ignored_args` alone tells. A server that does not match whole
    # identifiers answers every chunk that holds the literal anywhere, and one a release
    # behind leaves no tag out. One that predates the reply budget answers past
    # `reply_chars` and runs the search again for a `page`, serving its first hits; one a
    # release behind answers every `page` with `page_expired`. One that does not fold
    # serves hits already seen and every passage of a document, and names `exclude` and
    # `collapse_documents`; `dedupe` is not checked, since serving the copies unfolded is
    # the answer `dedupe: false` gives. One a release behind ranks by no preference and
    # names `prefer`; `rewrite` is not checked, since a search with no rewrite is the
    # answer a deployment with the rewrite leg off gives.
    "knowledge.search": {
        "collapse_documents": "",
        "contains_whole": "",
        "date": "",
        "exclude": "",
        "exclude_tags": "",
        "include_hidden": "",
        "include_turns": "",
        "kinds": "",
        "lifecycle": "",
        "page": "",
        "prefer": "",
        "reply_chars": "",
        "sources": "",
    },
    # A server a release behind assigns a source every reader of the namespace reads, and
    # names `access` and `permission_lag_bound_s` in `ignored_args`; one before
    # `discover_org_wide` stores none and names it there.
    "knowledge.source.worker_assign": {
        "access": "",
        "permission_lag_bound_s": "",
        "discover_org_wide": "",
    },
    "knowledge.source.worker_assign_preview": {
        "access": "",
        "permission_lag_bound_s": "",
        "discover_org_wide": "",
    },
    "knowledge.synthesize": {"include_hidden": "", "include_turns": ""},
    # A server that confirms answers `confirm_results`; one that protects, `protected`.
    "knowledge.update_metadata": {
        "auto_anchors": "",
        "check": "",
        "confirm": "confirm_results",
        "expected_revision": "outcome",
        "hidden_visible": "hidden_visible",
        "replaces": "",
        "protected": "protected",
    },
    # `change_note`, `decisions` and `expected_draft_sha256` change no answer field of
    # every answer: `ignored_args` alone tells.
    "knowledge.upsert": {
        "change_note": "",
        "decisions": "",
        "derived_from": "",
        "expected_draft_sha256": "",
        "expected_revision": "outcome",
        "replaces": "",
    },
    # The documents part, whose fields are absent when empty: `ignored_args` alone tells.
    "memory.for_file": {"include_documents": ""},
    # A server a release behind answers every hit, whatever its date, any one of `tags`
    # enough and no tag left out, and names the date window and the tag fields in
    # `ignored_args`.
    "memory.search": {"exclude_tags": "", "since": "", "tags_every": "", "until": ""},
    # The tag fields, as for memory.search: a server a release behind scores candidates
    # carrying any one of `tags` and leaves no tag out.
    "memory.search_trace": {"exclude_tags": "", "tags_every": ""},
    # A server a release behind stores the edge as a plain re-link: the call's fields and
    # the caller as its author, at to_key.
    "memory.link": {"reaffirm": "", "successor_key": ""},
    # The answer echoes no class: `ignored_args` alone tells.
    "memory.set_from_messages": {"source_class": ""},
    # No answer field proves it was applied: `ignored_args` alone tells.
    "namespace.worklist": {"upstream_key": ""},
    # A server a release behind lists the first ops again for a continuation's `cursor`,
    # and names it in `ignored_args`.
    "ops.capabilities": {"cursor": ""},
    # A server a release behind lists every run of the namespaces read, as though each
    # were the pull request's, and lists no presence of other namespaces' runs; it names
    # `pr_number` and `my_repos` in `ignored_args`.
    "run.active": {"my_repos": "", "pr_number": ""},
    # A window and the tag fields, as for memory.search; `include_turns` as for
    # knowledge.search. A server a release behind gives the live sources its own deadline
    # and names `live_deadline_ms` in `ignored_args`. One a release behind serves hits
    # without the literal filters, and names `contains`, `contains_whole`, `match` and
    # `uri_prefix` in `ignored_args`, and answers past `reply_chars`. `exclude`,
    # `collapse_documents`, `prefer` and the unchecked `rewrite` as for knowledge.search.
    "search.query": {
        "collapse_documents": "",
        "contains": "",
        "contains_whole": "",
        "date": "",
        "exclude": "",
        "exclude_tags": "",
        "include_turns": "",
        "kinds": "",
        "lifecycle": "",
        "live_deadline_ms": "",
        "match": "",
        "order": "",
        "prefer": "",
        "reply_chars": "",
        "since": "",
        "sources": "",
        "tags_every": "",
        "until": "",
        "uri_prefix": "",
    },
    # A server a release behind lists the namespace's briefs unfiltered, closed workstreams
    # among them, and names the filters in `ignored_args`; an empty list proves nothing.
    "session.brief_list": {
        "branch": "",
        "key_prefixes": "",
        "repo": "",
        "saved_within_days": "",
        "state": "",
    },
    # A server a release behind makes the decision a dry run asks it to judge, and answers
    # without `dry_run`.
    "skill.decide": {"dry_run": "dry_run"},
    # A server a release behind lists every question, another person's too, and counts no
    # fleet's questions; `ignored_args` alone tells.
    "task.counts": {"question_namespaces": ""},
    "task.list": {"for_me": ""},
}
