/**
 * The document sources registered in a namespace for Loom to pull its documents from
 * (`knowledge.source.*`), as the repository card and the Library show them: the wire
 * shapes, the last sync in plain words, and the add form. Pure: no I/O, no React.
 */

import { PROVIDER_LABELS } from "./connections";
import { NotAppliedError, notApplied } from "./notApplied";
import { fmtInt, listTimeTitle, momentAhead, relativeTime, sentenceCase, utcDate } from "./format";
import { parseChTime } from "./chTime";
import { ApiError } from "./errors";
import { wieldedRoles } from "./role";
import type { AppState } from "./state";
import type { CascadeCounts } from "../api/assistant";
import type { SourceCardSummary } from "../api/catalog";

/** A file whose write a required regression suite holds, as a source's status lists it. */
export interface HeldDocument {
  source_uri: string;
  suite: string;
  revision: number;
  /** "" for a token narrowed below the namespace, which is served no counts either. */
  state: string;
  passed?: number | null;
  failed?: number | null;
  unavailable?: number | null;
  /** The revision's cases whose pinned evidence changed or is gone, left out of the counts;
   *  absent from a server a release behind. */
  drifted?: number | null;
  /** The hash results are recorded under. */
  content_sha256: string;
}

/** A source's sync state: a request waiting for the worker, and what its last turn did. */
export interface KnowledgeSourceSync {
  /** When `sync_now` asked for a pass the worker has not run yet; "" = none waiting. */
  requested_at: string;
  /** When the worker last finished a turn on the source; "" = never. */
  last_synced_at: string;
  /** ok · failed · rate_limited · credential_invalid · credential_revoked · provider_removed ·
   *  upstream_budget_unavailable; "" = never run. A source assigned to a worker subject also
   *  answers importing · needs_reconnect · blocked · revoked. */
  status: string;
  /** Only on an assigned source: why it is `blocked` or `failed`; "" on any other status. */
  reason?: string;
  /** Only on an assigned source: when its worker subject last read it without an error. */
  verified_at?: string;
  /** Only on an assigned source: when its copies were last removed because its connection
   *  had not been verified within the deployment's bound; "" = never. */
  copies_expired_at?: string;
  /** Only on an assigned source: when a turn that lists every document last completed its
   *  listing; "" when none has, and while one has started and not completed. Absent from
   *  an older server. */
  last_full_at?: string;
  /** Only on an assigned source: how many copies its last full listing no longer named
   *  and did not retire, because they were more than the share one turn may retire; 0
   *  when none is held. Absent from an older server. */
  absent_held?: number;
  /** With `absent_held` above 0: the copies the source held when that listing was
   *  measured; 0 otherwise. Absent from an older server. */
  copies?: number;
  /** Only on an assigned source: true while it is not paused, its last turn ended ok or
   *  importing, and nobody verified it for more than a day; its copies are still stored.
   *  Absent from an older server. */
  silent?: boolean;
  /** Only on an assigned source: when its copies stop being served unless its worker
   *  verifies the connection first; a time in the past has happened. Absent from an older
   *  server. */
  copies_withheld_at?: string;
  /** Only on an assigned source: when its copies are deleted unless its worker verifies
   *  the connection first. Absent from an older server. */
  copies_delete_at?: string;
  /** How many copies of an assigned source are withheld now; null or absent for a source
   *  that is not withheld or is past its deletion time. */
  copies_withheld?: number | null;
  /** Only on an assigned source: seconds between its last two turns that ended without an
   *  error, and until the first turn of its second pass the seconds its schedule gives.
   *  Absent from an older server. */
  verified_gap_seconds?: number;
  /** Only on an assigned source: `withhold` or `delete` when its turns arrive less often
   *  than the bound past which its copies are withheld or deleted; "" when neither. Absent
   *  from an older server. */
  outside_bound?: string;
  /** On an assigned source, when its next turn is due ("" while it waits for a person). */
  next_due_at?: string;
  /** On a source whose last turn ended rate_limited, when its upstream budget lets the next
   *  request out; "" otherwise, and absent from an older server. */
  paused_until?: string;
  /** Only on an assigned source: what its reader counted in the last turn that reported it,
   *  by name. Absent from an older server. */
  reader_stats?: Record<string, number>;
  /** Only on an assigned source: true when its worker's field profile changed after copies
   *  were made, so some may hold what the earlier one let leave, until a full listing sends
   *  every document again or finds it current and runs its absence check. Absent from an
   *  older server. */
  profile_changed?: boolean;
  /** Slack only: every change Slack's history shows made before this time is reflected in
   *  Loom; moves about once a day. "" until every channel was read again once; absent from
   *  an older server. */
  slack_changes_reflected_at?: string;
  /** Slack only: every edit of a reply in a thread with a message in the last 7 days made
   *  before this time is reflected; usually about 20 hours behind now. */
  slack_reply_edits_reflected_at?: string;
  /** Slack only: the same for threads quiet for more than 7 days. */
  slack_old_reply_edits_reflected_at?: string;
  /** Slack only: since when every turn found the token revoked; "" while it is not.
   *  Absent from an older server. */
  revoked_since?: string;
  /** With `revoked_since`: when the source's copies are deleted for good unless the token
   *  is rotated first; "" otherwise. Absent from an older server. */
  revoked_purge_at?: string;
  documents_seen: number;
  changed: number;
  removed: number;
  /** Documents not ingested. */
  unconverted: number;
  /** Why, as reason -> documents. */
  unconverted_reasons: Record<string, number>;
  /** Documents not written because another writer's document holds their address. */
  skipped: number;
  /** Why the turn failed, or what a turn that did not fail noted; "" when neither. */
  error: string;
  /** Which bound cut the last turn short; empty or absent when none did. */
  cut_reason?: string;
  /** The files a required regression suite holds, by address, at most 20. Absent from an
   *  older server and empty for a source whose copies are in a mirror: read as none. */
  checks_held?: HeldDocument[];
  /** How many files a suite holds, the ones `checks_held` does not list included. */
  checks_held_total?: number;
  /** How many values the source's documents hold aside, counted to 201; null for a
   *  source whose copies are in a mirror or when the count could not be read, absent
   *  from an older server. */
  held_now?: number | null;
  /** Credential-shaped values the last turn masked. Absent from an older server. */
  secrets_masked?: number;
  /** Credential-shaped values the last turn held apart behind a placeholder. */
  secrets_held?: number;
  /** Documents the last turn did not write because the source's secret policy refuses
   *  a document that holds a credential-shaped value. */
  documents_refused?: number;
}

/** Who reads the copies a source stores, as the server states it in codes. A later server
 *  may send a code this dashboard does not know; `accessRuleWords` words each. */
export interface AccessRule {
  reader_policy: string;
  /** Why nobody reads an `unavailable` source's copies; "" for another policy. */
  reason?: string;
  /** Whether the source stores copies; null when the server does not say. */
  stores_copy?: boolean | null;
  /** Whether a later pass may import documents the items do not name now; null when the
   *  server does not say, or does not show this caller the items. */
  later_matches?: boolean | null;
  /** The provider's shares the permission check does not follow. */
  limits?: string[];
  /** A mirrored source assigned to a worker: the seconds each copy's access list is
   *  trusted, as reads apply it now; null or absent for any other source. */
  permission_lag_bound_s?: number | null;
  /** The source's own bound is above the deployment's cap, which reads apply instead. */
  capped?: boolean;
}

/** One channel of a slack source, as list, inspect, a check and a probe answer it. */
export interface KnowledgeSourceChannel {
  /** The channel's id (C…). */
  id: string;
  /** Its name without '#'; "" before a probe or a sync read it. */
  name: string;
  /** ok, channel_private, channel_external, archived, not_in_channel or channel_not_found;
   *  a later build may answer another. */
  status: string;
  /** When reading started, ISO UTC; "" in a probe's answer. */
  read_from: string;
  /** The UTC day ("YYYY-MM-DD") reading reaches back to: the backfill window before
   *  `read_from`, or the source retention's cut-off when later; "" in a probe's answer and
   *  absent from an older server. */
  read_floor?: string;
  /** The oldest UTC day Slack returned for the channel in its last completed walk; "" before
   *  one. */
  oldest_seen?: string;
  /** Stored copies older than what Slack still returns, kept, as that walk counted them. */
  beyond_api_window?: number;
  /** A channel the follow item found: pending_notice, reading, stopped, follow_capped or
   *  overlap; "" or absent for a channel the source names. */
  follow?: string;
  /** With `follow`: when the follow item first matched the channel, when it began to wait
   *  for its notice and when its notice was confirmed, ISO UTC; "" when not. */
  followed_since?: string;
  pending_since?: string;
  confirmed_at?: string;
}

/** A Slack source's follow item and how its last resolution went, as list and inspect
 *  answer it to a caller shown the items; null without a follow item. */
export interface KnowledgeSourceFollow {
  include: string[];
  exclude: string[];
  resolved_at: string;
  read: string;
  /** The channels waiting for their notice, and since when the longest has waited. */
  pending: number;
  oldest_pending_since: string;
  skipped_count: number;
  skipped: string[];
  overlap: string[];
}

/** Documents by item type, as a retention preview and a pending change count them. */
export interface RetentionByType {
  meeting_transcript?: number;
  slack_thread?: number;
  slack_channel_day?: number;
  other_document?: number;
}

/** A recording source's Zoom check: Loom asked Zoom about each transcript it holds, the
 *  evidence deleting what Zoom deleted is turned on against. `stale`: done more than 7 days
 *  ago. A later server may send another state. */
export interface StoreCheck {
  state: "none" | "running" | "done" | "failed" | "stale" | (string & {});
  checked: number;
  total: number;
  missing_at_store: number;
  started_at?: string | null;
  finished_at?: string | null;
  usable_until?: string | null;
  error: string;
}

/** What a retention change deletes for good when it applies, counted as of `as_of`. */
export interface WouldDelete {
  documents: number;
  by_type: RetentionByType;
  decisions_deleted: number;
  restorable: false;
  decisions_kept: number;
  /** False past 5,000 documents: the decision counts are then lower bounds. */
  decisions_exact: boolean;
  /** Counted documents under a legal hold: namespace admins only. */
  documents_on_hold?: number | null;
  /** Chat threads kept with their newer messages that lose those past retention, every
   *  earlier version included; held threads are counted in shortened_on_hold. */
  shortened?: number | null;
  /** Chat threads under a legal hold that lose them when the hold is released: namespace
   *  admins only. */
  shortened_on_hold?: number | null;
  unknown_time: number;
  as_of: string;
  expires_at: string;
  preview_sha256: string;
  /** Turning deletion of what Zoom deleted on: the check these documents come from. */
  store_check?: StoreCheck | null;
}

/** A confirmed change that deletes a source's documents when its hour has passed.
 *  `previous`, `next` and `confirmed_by` are answered to a namespace admin alone. */
export interface PendingChange {
  id: string;
  /** retention, store_check, or rule:<rule id> (rule alone for a non-admin); a later
   *  server may send another. */
  cause: string;
  deletes_at: string;
  documents: number;
  by_type: RetentionByType;
  previous?: Record<string, unknown> | null;
  next?: Record<string, unknown> | null;
  confirmed_by?: string | null;
}

/** One active exclusion rule, as list and inspect answer a namespace admin. */
export interface RuleOut {
  rule_id: string;
  /** title_contains, participant, meeting, occurrence, thread, document, author, label,
   *  container, path_prefix or min_length; "unreadable" for a rule the server could not
   *  read; a later server may send another. */
  kind: string;
  /** The kind's typed value; {} when unreadable. */
  value: Record<string, string>;
  /** Why the rule exists; a document rule's note is the excluded document's title. */
  note: string;
  created_by: string;
  created_at: string | null;
  /** Stored items the rule deleted for good. */
  removed: number;
  /** Items it kept out of the store's current listing window. */
  excluded: number;
  unchecked: number;
  /** The id of its pending change; "" when none. */
  pending_change: string;
}

/** A stored item an exclusion rule matches, as a rule preview samples it. */
export interface RuleSample {
  title: string;
  /** A recording's topic, or a Slack message's first line; "" otherwise. */
  first_line: string;
  item_time: string | null;
  matched_field: string;
  matched_text: string;
}

/** What one added or removed exclusion rule matches among the stored items. */
export interface RulePreview {
  /** The rule's position in `add`; null for a removal. */
  index: number | null;
  /** A removed rule, the stored rule an added one repeats, or on a call that wrote, the id
   *  an added rule was written under. */
  rule_id: string;
  kind: string;
  /** Stored items the rule deletes whole. */
  matches: number;
  /** Stored items some, not all, of whose messages it matches. */
  partial: number;
  /** The first 20 matches. */
  sample: RuleSample[];
  /** Stored items the rule cannot be decided on, and why; they stay. */
  unchecked: { count: number; reason: string };
  /** name_only, over_half; a later server may send another. */
  warnings: string[];
  /** A document rule on a recording transcript: its series' meeting id; "" otherwise. */
  meeting_id: string;
}

/** The retention that deletes a source's documents first. */
export interface EffectiveRetention {
  days: number;
  owner: "source" | "namespace" | "org";
  clock: "item_time" | "ingest_time";
}

/** A reader option's value: a word, a number, a switch, or one level of those by name. */
type ReaderOptionLeaf = string | number | boolean;
export type ReaderOptions = Record<string, ReaderOptionLeaf | Record<string, ReaderOptionLeaf> | null>;

/** A source's upstream budget as the budget store holds it, answered to a namespace admin
 *  alone. `state`: "ok", "throttled" (a rate limit in the last 24 hours), "paused" or
 *  "unknown" (no request yet); a later server may send another. */
export interface KnowledgeSourceRate {
  state: string;
  /** Requests a second: declared (an admin's, else the upstream's documented rate),
   *  learned from rate limits, and let out now; null for none. */
  declared_rps: number | null;
  learned_rps: number | null;
  rate_rps: number | null;
  /** When the budget lets the next request out, ISO UTC to the second: the instant the
   *  sync status names. "" when not paused. */
  paused_until: string;
  rate_limited_24h: number;
}

/** A namespace admin's declared upstream rate for a source, as stored; null for none. */
export interface KnowledgeSourceRateBudget {
  declared_rps: number | null;
  burst: number | null;
  /** A rate per method class of the kind's client, such as a chat method. */
  classes: Record<string, number>;
}

export interface KnowledgeSource {
  /** Whether an active legal hold names the source, the holds that do, the source's
   *  documents any hold preserves, and per cause the deletions of its documents that wait
   *  on a hold: answered to a namespace admin alone. */
  on_hold?: boolean;
  hold_ids?: string[];
  documents_on_hold?: number;
  deferred_deletions?: Record<string, number> | null;
  /** Days after an item's own time its copy is deleted for good (0: none), and what that
   *  reaches: "discussions" or "all", "" for a source whose copies live elsewhere. Absent
   *  from an older server. */
  retention_days?: number;
  retention_scope?: string;
  /** The retention that deletes its documents first; null for none. */
  effective_retention?: EffectiveRetention | null;
  /** Documents past retention not deleted yet, and documents in scope with no item time
   *  (never deleted by retention), as of the source's last governance pass. */
  retention_pending?: number;
  retention_unknown_time?: number;
  /** Confirmed changes that delete documents when their hour has passed. */
  pending_changes?: PendingChange[];
  /** True when Loom could not read the stored retention: the values above are then the
   *  defaults, not what was saved. */
  retention_unreadable?: boolean;
  /** A recording source: whether citations of its transcripts carry the Zoom share link;
   *  false for any other source, absent from an older server. */
  recording_links?: boolean;
  /** A recording source: whether Loom deletes its copies of transcripts Zoom deleted;
   *  false for any other source, absent from an older server. */
  follow_store?: boolean;
  /** A recording source's Zoom check, answered to a namespace admin alone. */
  store_check?: StoreCheck | null;
  /** A recording source: whether its credential reads meeting participants, and when
   *  "unavailable", the scope it lacks; "" for any other source. */
  participants?: "" | "available" | "unavailable";
  missing_scope?: string;
  /** Active exclusion rules by kind, and the items they kept out of the store's current
   *  listing window by rule kind: served to every reader, absent from an older server. */
  rule_counts?: Record<string, number>;
  excluded_items?: Record<string, number>;
  /** The active exclusion rules with their values and notes: a namespace admin alone; null
   *  or absent to anyone else. */
  rules?: RuleOut[] | null;
  name: string;
  kind: string;
  /** "shared", "connected", "crawl" or "worker"; a later build may write another, which
   *  this one serves no action for but Retire. A worker source is paused, resumed,
   *  refreshed and retired, a registration's selection is edited, and the subject that
   *  assigned an assigned source edits its assignment and accepts the loss of the copies
   *  a held retirement keeps (`sourceActions`). */
  credential_mode: string;
  /** Who connected a connected source, as the server answers its verified owner and the
   *  place's administrators; "" or absent to anyone else. */
  owner_subject?: string;
  /** The caller is the verified owner of a connected source or of a source worker's
   *  registration; false for a source assigned to a worker subject. */
  owned_by_caller?: boolean;
  /** Whether a worker source is paused, as every reader of the place is answered; false
   *  for any other source. Absent from a server that pauses none. */
  paused?: boolean;
  /** "namespace" or "mirrored"; a later build may write another. */
  access: string;
  /** Who reads the source's copies; absent from an older server. */
  access_rule?: AccessRule | null;
  /** A source assigned to a worker subject, answered to a namespace admin alone: copies
   *  whose access list is past the source's bound now (left out when they could not be
   *  counted), documents its last turn could not store for want of a list, and those its
   *  worker kept back because the server stored no lists. Absent to anyone else. */
  access_stale?: number | null;
  access_missing?: number | null;
  withheld_n1?: number | null;
  /** The ids and filters the source reads, in the form that names ids per kind; {} when
   *  an item has no place in it. Never a credential. */
  config: Record<string, unknown>;
  /** What the source reads, one object per item with its `type`; absent from an older
   *  server. */
  items?: Record<string, unknown>[];
  /** The file kinds a gdrive source reads; absent from an older server. */
  include?: string[];
  /** A slack source's channels, its days of earlier threads and the notice to post in
   *  them; absent on any other source and from an older server. */
  channels?: KnowledgeSourceChannel[];
  /** A slack source's follow item; null without one, absent from an older server. */
  follow?: KnowledgeSourceFollow | null;
  backfill_days?: number | null;
  /** The backfill window in days, or the source retention when shorter, which counts back
   *  from today, not from a channel's `read_from`; each channel's `read_floor` is the day it
   *  reads back to. */
  read_floor_days?: number | null;
  notice?: string;
  /** A slack source's opt-out reaction, the emoji name without colons; "" when none and on
   *  any other kind, absent from an older server. */
  optout_reaction?: string;
  /** What the source's document writes do with a credential-shaped value; "" follows the
   *  deployment default. Absent from an older server. */
  secret_policy?: string;
  /** How many allow patterns the source keeps; the patterns are not answered. */
  secret_allow_pattern_count?: number;
  created_by: string;
  created_at: string;
  sync: KnowledgeSourceSync;
  /** Only on a source assigned to a worker subject: the subject whose token syncs it, the
   *  reader that worker runs, and the subject that assigned it, which alone changes it.
   *  Absent or "" on any other. */
  worker_subject?: string;
  reader?: string;
  /** Only on an assigned source: the reader profile's options as its worker last reported
   *  them; null before the first turn that reports them, absent from an older server. */
  reader_options?: ReaderOptions | null;
  managed_by?: string;
  /** Only on an assigned source: the most documents it imports. */
  max_documents?: number;
  /** Only on an assigned source: the start of the address of every copy it keeps; ""
   *  on any other. Absent from an older server. */
  uri_prefix?: string;
  /** How many documents the source's exclusion list keeps out of it; 0 for a source with
   *  no list and for a list the server cannot read. Absent from an older server. */
  excluded?: number;
  /** Whether decisions are mined from the source's documents; false on a mirrored or
   *  assigned source, which is never mined. Absent from an older server. */
  mine_decisions?: boolean;
  /** A shared source of a native kind's options, to a caller shown its items; null for a
   *  source that takes none, absent from an older server. */
  kind_options?: KnowledgeSourceKindOptions | null;
  /** The document item types the stored author-tag choice covers; null when
   *  `kind_options` is. */
  author_tag_types?: string[] | null;
  /** How the source is read: indexed, a rolling window, a cache or live; a server without
   *  the field sends none. */
  mode?: string;
  /** How far the source's import has come, in the server's words; a server without the
   *  field sends none. */
  progress?: { summary: string } | null;
  /** Only on a source worker's registration: how it reads, its refresh interval and how
   *  many resources it selected, as the server answers every reader of the place. Null or
   *  absent on any other source, and on a registration the server cannot read. */
  worker?: {
    mode: "live" | "snapshot" | "selected_refresh";
    interval_seconds?: number | null;
    resource_count?: number;
    /** The worker and profile it runs on, answered to its owner with the writer role and
     *  to a namespace administrator. */
    worker_id?: string | null;
    profile_digest?: string;
    /** The owner's account on that profile, answered to that owner alone. */
    connection_id?: string | null;
    /** How its last turn ended, when, and when a refresh request that waits was made:
     *  answered to its owner with the writer role and to a namespace administrator, ""
     *  to them when nothing is recorded yet; null or absent to anyone else. */
    status?: string | null;
    last_synced_at?: string | null;
    requested_at?: string | null;
    /** When a turn last read a resource early because its server said it had changed:
     *  answered as the state above is, "" when no turn did; absent from an older server. */
    hinted_at?: string | null;
    /** The registration's id, which a replacement of its selection names, and whether
     *  other members read it through their own accounts: answered to its owner with the
     *  writer role alone, by a server that replaces selections. */
    source_id?: string | null;
    team_access?: boolean | null;
    /** The selected resource ids in stored order: to that owner, on inspect alone. */
    resources?: string[] | null;
  } | null;
  /** Its upstream budget, answered to a namespace admin alone; absent for anyone else,
   *  when the budget store did not answer and from an older server. */
  rate?: KnowledgeSourceRate | null;
}

/** The mining switch's label, on the add form and the item editor. */
export const MINE_DECISIONS_LABEL = "Mine decisions from these documents";
/** What the switch does, under it. */
export const MINE_DECISIONS_HELP =
  "Off: the documents are still copied and searched, and no decision is saved from them. Decisions already saved stay.";

/** A shared source of a native kind's options; each null takes the kind's default. */
export interface KnowledgeSourceKindOptions {
  /** Whether the source's documents are tagged `author:<name>` from their stamped author. */
  author_tags?: boolean | null;
  /** gdrive: whether each file's copy ends with its comments; absent from an older server. */
  include_comments?: boolean | null;
  /** slack: who reads the copies of the private channels it reads; absent for public channels. */
  private_channels?: { access: PrivateAccess } | null;
  /** slack: a person stated that the namespace's readers are its private channels' audience. */
  audience_attested?: boolean | null;
}

/** Who reads a private slack source's copies: each channel's current members, or every
 *  reader of the namespace. Set when the source is added. */
export type PrivateAccess = "members" | "namespace";

/** The author-tag choice on the add form and the item editor: `default` sends nothing and
 *  the kind's default applies. */
export type AuthorTagsChoice = "default" | "on" | "off";
export const AUTHOR_TAGS_LABEL = "Author tags";
export const AUTHOR_TAGS_HELP =
  "On: each document is tagged author:<name>, the person who created it, and documents already copied are retagged. Kind default: no author tag.";
const AUTHOR_TAGS_CHOICES: readonly { value: AuthorTagsChoice; label: string }[] = [
  { value: "default", label: "Kind default" },
  { value: "on", label: "On" },
  { value: "off", label: "Off" },
];

/** The choices offered: a stored value cannot be set back to the kind's default (an
 *  update keeps what it does not send), so only a source with none offers it. */
export function authorTagsChoices(stored: AuthorTagsChoice = "default") {
  return AUTHOR_TAGS_CHOICES.filter((c) => c.value !== "default" || stored === "default");
}

export function authorTagsChoice(options: KnowledgeSourceKindOptions | null | undefined): AuthorTagsChoice {
  const stored = options?.author_tags;
  return stored === true ? "on" : stored === false ? "off" : "default";
}

/** The `kind_options` a choice sends: none for the kind's default. */
export function authorTagsBody(choice: AuthorTagsChoice): { kind_options?: { author_tags: boolean } } {
  return choice === "default" ? {} : { kind_options: { author_tags: choice === "on" } };
}

export const COMMENTS_LABEL = "Comments";
export const COMMENTS_HELP =
  "Each file's copy ends with its comments and their replies, at most 500. A file takes the change at its next write.";

/** A shared Drive source's comments choice as stored; null: no checkbox, for another kind,
 *  a source that takes no options, or a server that does not answer the choice. */
export function commentsChoice(s: Pick<KnowledgeSource, "kind" | "kind_options">): boolean | null {
  const stored = s.kind === "gdrive" ? s.kind_options?.include_comments : undefined;
  return typeof stored === "boolean" ? stored : null;
}

/** Whether a source has a mining switch: a shared source its namespace reads, on a server
 *  that states the value. A mirrored or assigned source is never mined. */
export function hasMiningSwitch(s: Pick<KnowledgeSource, "credential_mode" | "access" | "mine_decisions">): boolean {
  return s.credential_mode === "shared" && s.access === "namespace" && s.mine_decisions !== undefined;
}

/** A document a source wrote, as knowledge.source.inspect lists it. */
export interface KnowledgeSourceDocument {
  source_uri: string;
  title: string;
  /** As a document entry answers it, to a namespace admin alone. */
  on_hold?: boolean;
  hold_ids?: string[];
  source_revision: string;
  ingested_at: string;
  /** The upstream's id of the document, as an exclusion of it keeps it; "" for a mirrored
   *  source's document. Absent from an older server. */
  document_id?: string;
  /** The document's source date (a meeting's start, a file's last change); "" when
   *  unknown or, for a mirrored source, before its turn map exists. Absent from an older
   *  server. */
  item_time?: string;
  /** How precisely its turn map places its turns: "turn", "marker", "section", or "" for
   *  none yet (or a document that is no meeting or chat) and for a reader not shown the
   *  source's details. Absent from an older server. */
  time_precision?: string;
}

/** How a source's documents were retired and removed over a window of days, as
 *  knowledge.source.inspect answers it to an admin of the namespace. */
export interface SourceRetirements {
  days: number;
  /** Per mechanism and cause: the documents removed, purged or waiting on a legal hold, and
   *  when the newest was recorded. The mechanism is "" for records that name none. */
  counts: { mechanism: string; cause: string; count: number; last_at: string }[];
  /** The newest retirement a listing decided in the window. */
  last_listing?: {
    at: string;
    pass_id: string;
    listing_count: number;
    listing_digest: string;
    /** "" for a source that runs under no reader profile. */
    profile_digest: string;
    retired: number;
  } | null;
}

/** The words for each way a retirement is decided; an unknown one reads as itself. */
export const MECHANISM_WORDS: Record<string, string> = {
  listing: "Absent from a complete listing",
  lookup: "Its own lookup answered gone",
  feed: "Reported gone by the worker",
  scope_change: "Left what the source reads",
  retention: "Retention passed",
  rule: "Matched an exclusion rule",
  privacy_exclusion: "On the exclusion list",
  opt_out: "Opted out",
  source_removed: "The source was removed",
  revocation: "Access revoked or expired",
  erasure: "Erased",
  "": "Not recorded",
};

/** How a retirement was decided, in words. */
export function mechanismWords(mechanism: string): string {
  return MECHANISM_WORDS[mechanism] ?? mechanism;
}

/** The first characters of a digest, as the Retirements panel shows it; "none" for none. */
export function digestPrefix(digest: string): string {
  return digest ? digest.slice(0, 8) : "none";
}

/** knowledge.source.inspect: the source and the documents it wrote. */
export interface KnowledgeSourceDetail extends KnowledgeSource {
  documents: KnowledgeSourceDocument[];
  /** The source's card: its description, tags, authority grade and archive, and to a
   *  namespace admin its item descriptions and tags. Absent from an older server, and null
   *  when the cards could not be read. */
  card?: Partial<SourceCardSummary> | null;
  /** What the subject that assigned a source wrote for it, answered to that subject alone:
   *  the host's connection and its generation, the approved profile, how the items are
   *  read and whether a pass asks only for changes. Null or absent to anyone else. */
  assignment?: {
    ref: string;
    generation: number;
    profile_digest: string;
    selection: string;
    changed_since: boolean;
  } | null;
  /** Whether the read check holds a current listing of the provider's permissions:
   *  "fresh", "stale" or "unknown". The server answers a connected source's to its owner,
   *  and that of a shared or crawl source those permissions decide to the place's
   *  administrators; "" to anyone else and for any other source; absent from an older
   *  server. A later server may send a code this dashboard does not know; `evidenceWords`
   *  words each. */
  permission_evidence?: string;
  /** The documents the source's exclusion list keeps out of it, in the order they were
   *  excluded; [] for a source with no list and for a list the server cannot read.
   *  Absent from an older server. */
  exclusions?: KnowledgeSourceExclusion[];
  /** Its declared upstream rate, answered to a namespace admin for a source that takes
   *  one; absent for anyone else, for a crawl source and from an older server. */
  rate_budget?: KnowledgeSourceRateBudget | null;
  /** Decisions mined from its documents that the cascade retired, deleted for good or kept
   *  after their document was removed. Absent from an older server. */
  cascade?: CascadeCounts;
  /** Decisions mined from its live documents: those a removal would retire and those a
   *  person stands behind (approximate: an edit by a person is not read). Absent from an
   *  older server. */
  decisions?: { unfrozen: number; frozen: number };
  /** Its meeting and chat documents by the time precision of their turn maps: `turn`,
   *  `marker`, `section`, and `pending` for those with no map (an older build's transcript
   *  the backfill has not reached, or a document whose map write failed). {} for a source
   *  with none, for a mirrored source and for a reader not shown its details; absent from an
   *  older server. */
  time_precision_counts?: Record<string, number>;
  /** How its documents were retired and removed over the days it names, answered to an
   *  admin of the namespace (for a mirrored source, a platform admin alone); absent for
   *  anyone else and from an older server. */
  retirements?: SourceRetirements | null;
}

export interface KnowledgeSourceList {
  sources: KnowledgeSource[];
  /** Whether this deployment runs the sync worker. */
  enabled: boolean;
  /** False where add would refuse the namespace; absent from an older server. */
  accepts_sources?: boolean;
  /** False where the operator turned add and rotate off; absent from an older server. */
  self_service?: boolean;
  /** Whether a slack source may read private channels here, for a caller who may add
   *  sources; whether the namespace is restricted is `namespace.get`'s. Absent from an
   *  older server. */
  slack_private_channels?: boolean;
  /** How many of the namespace's assigned sources lost their copies to the age bound
   *  within seven days, how many are silent and how many have withheld copies; absent
   *  from an older server. */
  copy_counts?: CopyCounts;
}

export interface CopyCounts {
  expired_sources_week: number;
  silent_sources: number;
  /** Absent from an older server. */
  withheld_sources?: number;
}

/** What the Sources toggle adds to its name while sources have withheld copies: "1 source
 *  has withheld copies"; "" at zero and when the server sent no count. */
export function withheldSourcesWords(counts: CopyCounts | null | undefined): string {
  const n = counts?.withheld_sources ?? 0;
  if (n <= 0) return "";
  return n === 1 ? "1 source has withheld copies" : `${n} sources have withheld copies`;
}

/** What the Sources toggle adds to its name while sources hold a retirement: "1 holds a
 *  retirement". It counts the listed sources whose row draws the held line, an assigned
 *  source with `absent_held` above 0, so the mark and the rows agree; "" at zero. */
export function absentHeldSourcesWords(
  sources: readonly Pick<KnowledgeSource, "kind" | "worker_subject" | "managed_by" | "sync">[],
): string {
  const n = sources.filter((s) => isAssignedSource(s) && absentHeldLine(s.sync) !== "").length;
  if (n <= 0) return "";
  return n === 1 ? "1 holds a retirement" : `${n} hold a retirement`;
}

/** The line above a namespace's sources: how many are silent and how many lost their
 *  copies this week, each sentence only when its count is above zero; "" when both are
 *  zero or the server sent no counts. */
export function copyCountsLine(counts: CopyCounts | null | undefined): string {
  const sources = (n: number) => `${n} ${n === 1 ? "source" : "sources"}`;
  const lines: string[] = [];
  if ((counts?.silent_sources ?? 0) > 0)
    lines.push(`${sources(counts?.silent_sources ?? 0)} not verified for more than a day.`);
  if ((counts?.expired_sources_week ?? 0) > 0)
    lines.push(`Copies expired this week: ${sources(counts?.expired_sources_week ?? 0)}.`);
  return lines.join(" ");
}

/** What a silent source's row says: for how many whole days nobody verified it, counted
 *  from its creation when it never was; "" for a source that is not silent. */
export function silentLine(sync: KnowledgeSourceSync, createdAt: string, now: Date = new Date()): string {
  if (sync.silent !== true) return "";
  const since = parseChTime(sync.verified_at) ?? parseChTime(createdAt);
  const days = since ? Math.max(Math.floor((now.getTime() - since.getTime()) / 86_400_000), 1) : 1;
  return `Not verified for ${days} ${days === 1 ? "day" : "days"}`;
}

/** What an assigned source's access counts say to a namespace admin, as `loom knowledge
 *  source list` words them: each part only when its count is above zero; "" when every
 *  count is zero or the server answered none (any other caller). */
export function accessCountsLine(
  source: Pick<KnowledgeSource, "access_stale" | "access_missing" | "withheld_n1">,
): string {
  const parts: string[] = [];
  const stale = source.access_stale ?? 0;
  const missing = source.access_missing ?? 0;
  const kept = source.withheld_n1 ?? 0;
  if (stale > 0) parts.push(`${stale} copies withheld because their access list is older than its bound`);
  if (missing > 0) parts.push(`${missing} documents not stored because they have no list`);
  if (kept > 0) parts.push(`${kept} kept back by the worker`);
  return parts.join("; ");
}

export interface KnowledgeSourceProbe {
  documents: number;
  /** More than `documents` match: the count is a lower bound. */
  more: boolean;
  sample: string[];
  checked?: number;
  sampled?: boolean;
  /** A slack source's channels as probed, and whether its token names people: with
   *  "unavailable", `missing_scope` is the first scope it lacks. */
  channels?: KnowledgeSourceChannel[];
  participants?: "" | "available" | "unavailable";
  missing_scope?: string;
}

export interface KnowledgeSourceAddResult {
  name: string;
  kind: string;
  namespace: string;
  config: Record<string, unknown>;
  probe: KnowledgeSourceProbe;
  dry_run: boolean;
  /** Who would read the source's copies; absent from an older server. */
  access_rule?: AccessRule | null;
  /** The request fields the server did not know: a build a release behind names `repo`. */
  ignored_args?: string[];
  /** A slack source: its channels, its days of earlier threads and the notice to post. */
  channels?: KnowledgeSourceChannel[];
  backfill_days?: number | null;
  notice?: string;
  /** A recording source's recording links as added; absent from an older server. */
  recording_links?: boolean;
}

export interface KnowledgeSourceCheckResult extends KnowledgeSourceProbe {
  name: string;
  reachable: boolean;
  summary: string;
  checked_at: string;
}

export interface KnowledgeSourceRotateResult {
  name: string;
  probe: KnowledgeSourceProbe;
  rotated_at: string;
}

/** What a call that changes a worker source says of its stored copies: `kept`,
 *  `retiring`, `expiring` (with the two times) or `none`; "" for any other source, and
 *  absent from an older server. `copiesWords` words it. */
export interface SourceCopies {
  copies?: string;
  /** With `expiring`: when the copies stop being served, and when they are deleted. */
  copies_withheld_at?: string;
  copies_delete_at?: string;
}

/** Why documents leave a source and who asked: an email address or a principal
 *  (`user:<id>`); "" for the signed-in person, whom the server records. */
export interface RemovalAsk {
  reason: RemovalReason;
  requester: string;
}

/** The reasons a removal records, as the server takes them (`removals.REASONS`). */
export const REMOVAL_REASONS = ["privacy", "legal", "quality", "other"] as const;
export type RemovalReason = (typeof REMOVAL_REASONS)[number];

/** The words of a removal's reason and requester, and of the refusal of a requester. */
export const REMOVAL_WORDS = {
  reason: "Reason",
  reasons: { privacy: "Privacy", legal: "Legal", quality: "Quality", other: "Other" },
  requester: "Requester",
  requesterHelp: (me: string) =>
    `Who asked: an email address or a user id (user:<id>). Leave it empty for ${me || "yourself"}.`,
  requesterInvalid: "The requester must be an email address or a user id (user:<id>).",
  forGood: "Remove its documents for good (cannot be restored)",
  forGoodBody: "Every copy of its documents is deleted, at once or over the next sync passes, and cannot be restored.",
} as const satisfies { reasons: Record<RemovalReason, string> } & Record<string, unknown>;

/** Whether a call was refused for its requester, which is neither an email address nor a
 *  principal. */
export function isRequesterInvalid(e: unknown): boolean {
  return e instanceof ApiError && e.detail.reason === "requester_invalid";
}

/** A retirement that removed the source's documents for good, by what the server answered:
 *  a mirrored source's count is withheld; what the request's bound left, the worker removes. */
export function removedForGoodMessage(name: string, out: KnowledgeSourceRemoveResult): string {
  if (out.documents_withheld) return `Retired ${name}; its copies are being removed for good`;
  const left = out.documents_pending;
  if (left === 0) return `Retired ${name}; its documents are removed for good`;
  return `Retired ${name}; ${left === 1 ? "1 document is" : `${left} documents are`} still being removed for good`;
}

/** A removal for good a server a release behind answered: it names `reason` and `requester`
 *  in `ignored_args` and retires the documents restorably, which a removal for good of the
 *  retired source takes once every server runs this release. */
export function notRemovedForGoodMessage(name: string): string {
  return (
    `Retired ${name}, but the server that answered is a release behind: its documents are retired restorably, ` +
    `not removed for good. Once the upgrade completes, remove them for good with ` +
    `loom knowledge source remove --name ${name} --confirm ${name} --delete-documents.`
  );
}

export interface KnowledgeSourceRemoveResult extends Pick<SourceCopies, "copies"> {
  name: string;
  /** Live documents the recorded delete request covers; 0 when they are kept. */
  documents_pending: number;
  /** Of the source's live documents, those a legal hold preserves: they stay until the
   *  hold is released. 0 without the delete request; absent from an older server. */
  documents_on_hold?: number;
  /** A removal for good of a mirrored source's documents: no count is answered. */
  documents_withheld?: boolean;
  /** A removal for good: the change that records it. */
  change_id?: string;
  /** The request fields the server did not read: a server a release behind names `reason`
   *  and `requester` and retires the documents restorably. */
  ignored_args?: string[];
}

export interface KnowledgeSourceSyncNowResult extends Pick<SourceCopies, "copies"> {
  name: string;
  /** Whether this deployment runs the sync worker, and for a source worker's registration
   *  also keeps worker copies; always true for an assigned source. */
  enabled: boolean;
  /** The earliest time the source's turn starts, which it does within a minute of it; ""
   *  when the request waits for the sync worker's next pass. Absent from an older server. */
  starts_after?: string;
  /** The request fields the server that answered did not read: one a release behind
   *  names `accept_absent` here and records a plain full request. */
  ignored_args?: string[];
}

/** What `knowledge.source.update` answers a pause or a resume of a worker source. */
export interface KnowledgeSourcePauseResult extends SourceCopies {
  name: string;
}

export const SYNC_OFF = "Sync is off on this deployment: sources are stored and checked, but nothing pulls from them.";

/** When the turn a recorded sync request asked for starts. `worker`: the kind of a worker
 *  source. A worker subject syncs an assigned one, so its next check starts the turn; a
 *  source worker's registration is read again at its next turn in the sync worker's pass,
 *  which runs one only while the deployment also keeps worker copies. No time, or one
 *  that does not parse, is a request that waits for the sync worker's pass. */
export function syncRequestWords(
  out: Pick<KnowledgeSourceSyncNowResult, "enabled" | "starts_after">,
  worker: WorkerKind | null = null,
): string {
  if (!out.enabled && worker === "registered")
    return "Requested. Nothing runs until sync and stored worker copies are on for this deployment.";
  if (!out.enabled) return "Requested. Sync is off on this deployment: nothing runs until it is on.";
  if (worker === "assigned") return "Requested. Its worker starts it at its next check.";
  if (worker === "registered") return "Requested. It is read again at its next turn.";
  const at = parseChTime(out.starts_after);
  if (!at) return "Requested. It starts at the next scheduled pass.";
  return at.getTime() <= Date.now()
    ? "Sync starts within a minute"
    : `Sync starts at ${listTimeTitle(out.starts_after)}`;
}

/** What the copy calls the place a source lives on; a collection is never a namespace. */
export type PlaceNoun = "repository" | "namespace" | "collection";

/** A source's access rule in the dashboard's words. */
export interface AccessRuleWords {
  /** The server stated a policy this dashboard words: Add waits for one. */
  stated: boolean;
  /** Who reads the copies. */
  policy: string;
  /** One line per share of the provider's that the permission check does not follow. */
  limits: string[];
  /** How a token that is no person reads; "" unless the provider's permissions decide. */
  token: string;
  /** How long each copy's access list is trusted, and whether the deployment's cap cuts
   *  the source's own bound; "" unless the server answers a bound. */
  bound: string;
  /** Whether Loom keeps a copy; "" when the server does not say. */
  copy: string;
  /** Whether later matches are imported; "" when the server does not say. */
  later: string;
}

// Maps, so a code that happens to name an object member (`toString`) has no sentence.
const POLICY_WORDS = new Map<string, (noun: PlaceNoun) => string>([
  [
    "collection_wide",
    (noun) => `Everyone who can see this ${noun} can read the copies. The provider's permissions are not checked.`,
  ],
  [
    "source_permission_checked",
    (noun) =>
      `Someone reads a copy only if they can see this ${noun} and the provider's permissions, as Loom last listed them, also admit them.`,
  ],
  ["owner_only", (noun) => `Only the source's owner reads the copies, whoever can see this ${noun}.`],
  [
    "current_team_access",
    (noun) =>
      `The source's owner reads it, and each member of this ${noun} who links their own account reads it through that account.`,
  ],
]);

// The same rules in a list's few words: who reads the copies.
const POLICY_SHORT = new Map<string, string>([
  ["collection_wide", "Everyone here"],
  ["source_permission_checked", "Per provider permissions"],
  ["owner_only", "Its owner"],
  ["current_team_access", "Its owner and linked members"],
  ["unavailable", "Nobody for now"],
]);

/** Who reads a source's copies, in a list column's few words; "—" where the server states
 *  no rule, or one this dashboard does not know. */
export function readerPolicyShort(rule: AccessRule | null | undefined): string {
  return POLICY_SHORT.get(rule?.reader_policy ?? "") ?? "—";
}

const UNAVAILABLE_WORDS = new Map([
  ["auth_off", "Nobody can read the copies while sign-in is off on this deployment."],
  [
    "mirrored_sources_off",
    "Nobody can read the copies: an operator of this deployment has permission-checked sources turned off.",
  ],
  [
    "worker_copies_off",
    "Nobody can read this source: an operator of this deployment has stored copies of worker sources turned off.",
  ],
  ["worker_paused", "Nobody can read this source while it is paused."],
]);

const LIMIT_WORDS = new Map([
  ["groups_not_expanded", "A file shared only with a group is shown to no one through that group."],
  ["selected_groups_only", "Only the groups this source selects, and the groups inside them, count."],
  ["link_shares_not_read", "A file shared only by link is shown to no one through the link."],
]);

/** The policies under which the provider's permissions decide who reads a copy. */
const PERMISSION_POLICIES = ["source_permission_checked", "owner_only"];

/** The one place a rule's codes become sentences. It words only what the answer carries:
 *  no rule, `not_stated` and a code this dashboard does not know never read as a known rule.
 *  `worker`: the rule is a source worker's registration's, which selects exact resources,
 *  keeps a copy only in some modes and has no permission listing. */
export function accessRuleWords(rule: AccessRule | null | undefined, noun: PlaceNoun, worker = false): AccessRuleWords {
  if (!rule || rule.reader_policy === "not_stated")
    return {
      stated: false,
      policy: "This server does not say who can read the copies.",
      limits: [],
      token: "",
      bound: "",
      copy: "",
      later: "",
    };
  const code = rule.reader_policy;
  const known = POLICY_WORDS.get(code);
  // A live registration keeps no copy for the sentence to name.
  const liveOwner = worker && code === "owner_only" && rule.stores_copy === false;
  const policy = liveOwner
    ? `Only the source's owner reads it, whoever can see this ${noun}.`
    : known
      ? known(noun)
      : code === "unavailable"
        ? worker && rule.reason === "mirrored_sources_off"
          ? // The registration this reason stops is a live one, which keeps no copy.
            "Nobody can read this source: an operator of this deployment has permission-checked sources turned off, which a live read also needs."
          : (UNAVAILABLE_WORDS.get(rule.reason ?? "") ?? "Nobody can read the copies on this deployment for now.")
        : "This server states a rule this dashboard does not know.";
  return {
    stated: known !== undefined || code === "unavailable",
    policy,
    // A set: two limits this dashboard does not know share one line.
    limits: [
      ...new Set(
        (rule.limits ?? []).map(
          (limit) => LIMIT_WORDS.get(limit) ?? "This server names a limit this dashboard does not know.",
        ),
      ),
    ],
    token:
      !worker && PERMISSION_POLICIES.includes(code)
        ? "An agent's or a service account's token reads as no person: it gets only what the provider shares with anyone."
        : "",
    bound: boundWords(rule),
    copy:
      rule.stores_copy === true
        ? "Loom keeps a copy of each document."
        : rule.stores_copy === false
          ? "Read from the provider when asked; no copy is kept."
          : "",
    later:
      rule.later_matches === true
        ? "Documents that match later are imported too."
        : rule.later_matches === false
          ? worker
            ? "Only the selected resources; nothing is added later."
            : "Only the files selected are imported."
          : "",
  };
}

/** How long a mirrored source's copies trust their access lists; "" without a bound. */
function boundWords(rule: AccessRule): string {
  const bound = rule.permission_lag_bound_s;
  if (!bound) return "";
  const trusted = `Each copy's access list is trusted for ${durationWords(bound)} after the worker read it`;
  return rule.capped
    ? `${trusted}: this deployment's cap. The source's own bound is longer and applies again once a platform admin raises the cap.`
    : `${trusted}.`;
}

/** Seconds as their largest whole unit: "5 minutes", "6 hours", "1 day". */
function intervalWords(seconds: number): string {
  const units = [
    [86_400, "day"],
    [3600, "hour"],
    [60, "minute"],
    [1, "second"],
  ] as const;
  const [size, unit] = units.find(([each]) => seconds % each === 0) ?? [1, "second"];
  const n = seconds / size;
  return `${n} ${unit}${n === 1 ? "" : "s"}`;
}

/** How a source worker's registration reads, beside its kind on the source's row: its
 *  mode, a refreshed selection's interval, and that a copy is stored when the access
 *  rule says one is kept. "" for any other source, a registration the server answered
 *  no block for, and a mode this dashboard does not know. */
export function workerModeWords(
  s: Pick<KnowledgeSource, "kind" | "worker" | "worker_subject" | "managed_by" | "access_rule">,
): string {
  if (!isWorkerSource(s) || isAssignedSource(s) || !s.worker) return "";
  const copy = s.access_rule?.stores_copy === true ? ", copy stored" : "";
  switch (s.worker.mode) {
    case "live":
      return "read live";
    case "snapshot":
      return `snapshot${copy}`;
    case "selected_refresh": {
      const every = s.worker.interval_seconds;
      return `refreshed${every ? ` every ${intervalWords(every)}` : ""}${copy}`;
    }
    default:
      return "";
  }
}

/** A source's Permissions row: a warning badge, "" for none, and its sentence. */
export interface EvidenceWords {
  badge: string;
  text: string;
}

/** Whether the read check holds a current listing of the provider's permissions for a
 *  source whose copies those permissions decide, in words; null for a source with no
 *  such state. The server answers a connected source's state to its owner alone, and
 *  that of a source no person owns (a shared credential or a crawl) to the place's
 *  administrators: anyone else, and an older server, get no row for it. A code this
 *  dashboard does not know reads as one that could not be read, never as current. */
export function evidenceWords(
  detail: Pick<
    KnowledgeSourceDetail,
    "credential_mode" | "access_rule" | "owned_by_caller" | "permission_evidence" | "sync"
  >,
): EvidenceWords | null {
  const policy = detail.access_rule?.reader_policy ?? "";
  const code = detail.permission_evidence ?? "";
  if (detail.credential_mode === "shared" || detail.credential_mode === "crawl") {
    if (policy !== "source_permission_checked" || code === "") return null;
    if (code === "fresh") return { badge: "", text: "Current." };
    // One sentence whether or not a first sync has ended: an administrator may be shown
    // no sync time to tell the two apart.
    if (code === "stale")
      return {
        badge: "Not current",
        text: "Nobody can read these copies now: no current listing of the provider's permissions vouches for them. A sync that completes its listing makes them current.",
      };
    return { badge: "", text: "Not known. Open the source again in a moment." };
  }
  if (detail.credential_mode !== "connected" || !PERMISSION_POLICIES.includes(policy)) return null;
  switch (code) {
    case "":
      return { badge: "", text: detail.owned_by_caller ? "Not stated for now." : "Shown to the source's owner." };
    case "fresh":
      return { badge: "", text: "Current." };
    case "stale":
      // No listing exists before the first sync ends: the source is new, not out of date.
      return detail.sync.last_synced_at
        ? {
            badge: "Not current",
            text: "Nobody can read these copies now: no current listing of the provider's permissions vouches for them. Sync now, on the source's row, starts one.",
          }
        : { badge: "", text: "Not listed yet. Nobody can read the copies until the first sync completes." };
    default:
      return { badge: "", text: "Could not be read. Open the source again in a moment." };
  }
}

/** Each kind by the store it reads, as the add form names it; a recording keeps its generic
 *  label, since stored ones may predate the Zoom-only provider. */
const KIND_LABEL: Record<string, string> = {
  ...PROVIDER_LABELS,
  recording: "meeting transcripts",
  slack: "Slack channels",
  mcp: "worker source",
};

export function kindLabel(kind: string): string {
  return KIND_LABEL[kind] ?? kind;
}

/** A source item's type and filter fields, in the words the forms and lists use. */
export const ITEM_LABELS: Record<string, string> = {
  folder: "Folder",
  file: "File",
  shared_drive: "Shared drive",
  filter: "Files matching",
  page: "Page",
  database: "Database",
  project: "Project",
  channel: "Channel",
  name_contains: "name contains",
  modified_after: "changed after",
  in: "in folder",
};

export function sourceConfigText(value: unknown): string {
  if (Array.isArray(value)) return value.join(", ");
  return typeof value === "string" ? value : JSON.stringify(value);
}

/** A stored item as a label, retaining its id and filter values. */
export function sourceItemText(item: Record<string, unknown>): string {
  const { type, recursive, ...rest } = item;
  const label = (key: string) => ITEM_LABELS[key] ?? key;
  const fields = Object.entries(rest).map(([key, value]) =>
    key === "id" ? sourceConfigText(value) : `${label(key)}: ${sourceConfigText(value)}`,
  );
  return [label(String(type)), ...fields, ...(recursive ? ["(with subfolders)"] : [])].join(" ");
}

/** The credential field's label for a kind, in the add and rotate forms. */
const CREDENTIAL_LABEL: Record<string, string> = {
  gdrive: "Service account key (JSON; stored encrypted, never shown again)",
  linear: "Read-only API key (stored encrypted, never shown again)",
  notion: "Integration token (stored encrypted, never shown again)",
  recording: "Read-only credential (JSON; stored encrypted, never shown again)",
  slack: "Bot token (xoxb-…; stored encrypted, never shown again)",
};

export function credentialLabel(kind: string): string {
  return CREDENTIAL_LABEL[kind] ?? "Credential (stored encrypted, never shown again)";
}

export type SyncTone = "ok" | "warn" | "danger" | "muted";

export interface SyncBadge {
  text: string;
  tone: SyncTone;
  /** The badge's tooltip: what the state means. */
  tip: string;
}

/** What stopped a turn short, by the server's `cut_reason`. */
const CUT_LINE: Record<string, string> = {
  documents: "Stopped at the per-pass document limit",
  time: "Stopped at the per-pass time limit",
  rate_limited: "Stopped by the source's rate limit",
  reader_bound: "Stopped at the reader's own limit before the end of the listing",
  absence_check: "Ran out of time before it checked which documents the listing no longer names",
};

/** What stopped the last turn short and when it goes on; "" when nothing did. A later
 *  server may send a word this dashboard does not know, which is shown as it is. A rate
 *  limit waits the end of its back-off: the upstream budget's pause (`paused_until`), or
 *  an assigned source's next turn (`next_due_at`). A cut absence check waits the source's
 *  interval (`next_due_at`), and that turn lists the source again from its start. A
 *  source cut any other way is due at once, and the server then answers the time of the
 *  list call as its `next_due_at`. So an assigned source goes on at its worker's next
 *  turn, and every other source at the next sync pass. */
export function cutLine(sync: KnowledgeSourceSync, credentialMode?: string): string {
  const word = sync.cut_reason;
  if (!word) return "";
  const what = CUT_LINE[word] ?? `Stopped early (${word})`;
  const nextRun = credentialMode === "worker" ? "its worker's next turn" : "the next sync pass";
  if (word === "absence_check")
    return `${what}; lists the source again at ${listTimeTitle(sync.next_due_at) || nextRun}.`;
  const next = word === "rate_limited" ? listTimeTitle(sync.paused_until || sync.next_due_at) : "";
  return `${what}; continues at ${next || nextRun}.`;
}

/** Why a source is `blocked`: for an assigned source the reason its worker subject
 *  reported, for another what Loom could not read, so the sync stops. */
export const BLOCKED_LINE: Record<string, string> = {
  server_off: "The connection was turned off for this agent.",
  mapping_changed:
    "The connection's tools changed or are no longer allowed: check the connection's tool policy, then approve the mapping again.",
  tool_not_allowed: "This connection is not allowed for this agent.",
  retention_unreadable:
    "Sync stopped: Loom couldn't read this source's retention settings, so it reads and deletes nothing.",
  exclusion_rules_unreadable:
    "Sync stopped: Loom couldn't read the exclusion rules, so it reads nothing that a rule might exclude.",
  holds_unreadable: "Sync stopped: Loom couldn't read this namespace's legal holds, so it deletes nothing.",
  suppression_unreadable:
    "Sync stopped: Loom couldn't read the words kept out after erasures, so it writes nothing that could bring them back.",
  optout_unreadable:
    "Sync stopped: Loom couldn't read the namespace's attribution opt-out list, so it writes no meeting that could name someone on it.",
};

/** What an admin does about a source blocked by what Loom could not read: save its
 *  retention or its exclusion rules again, or ask for a sync once the store reads. A map,
 *  so a reason that names an object member has no action. */
export const BLOCKED_ACTION: ReadonlyMap<string, "retention" | "rules" | "sync"> = new Map([
  ["retention_unreadable", "retention"],
  ["exclusion_rules_unreadable", "rules"],
  ["holds_unreadable", "sync"],
  ["suppression_unreadable", "sync"],
  ["optout_unreadable", "sync"],
]);

/** The pending-deletion dialog's title and buttons, which no second "Cancel" sits beside. */
export const STOP_DELETION_TITLE = "Stop the pending deletion?";
export const STOP_DELETION = "Stop the deletion";
export const KEEP_PENDING = "Keep it";

/** The row's retention, "Retention 30 days"; "" for none. */
export function retentionLine(s: Pick<KnowledgeSource, "retention_days">): string {
  const days = s.retention_days ?? 0;
  return days > 0 ? `Retention ${days} ${days === 1 ? "day" : "days"}` : "";
}

const TYPE_NOUNS: Record<string, [string, string]> = {
  meeting_transcript: ["meeting transcript", "meeting transcripts"],
  slack_thread: ["Slack thread", "Slack threads"],
  slack_channel_day: ["Slack channel day", "Slack channel days"],
  other_document: ["document", "documents"],
};

/** An item type's noun for `n` of it: "meeting transcript", "Slack threads"; an unknown
 *  type reads as itself. */
export function typeNoun(type: string, n: number): string {
  const [one, many] = TYPE_NOUNS[type] ?? [type, type];
  return n === 1 ? one : many;
}

/** "214 meeting transcripts and 3 documents": the counts of `byType` above 0; `documents`
 *  documents when none is. */
export function typedCounts(byType: RetentionByType | null | undefined, documents = 0): string {
  const parts = Object.entries(byType ?? {})
    .filter(([, n]) => typeof n === "number" && n > 0)
    .map(([t, n]) => `${n} ${typeNoun(t, n as number)}`);
  if (!parts.length) return documentsWord(documents);
  return parts.length === 1 ? parts[0] : `${parts.slice(0, -1).join(", ")} and ${parts[parts.length - 1]}`;
}

/** What stopping a pending change keeps, as the dialog's body says it. */
export function stopDeletionBody(change: Pick<PendingChange, "cause" | "previous">): string {
  if (change.cause === "store_check") return "Deleting what Zoom deleted stays off, and nothing is deleted.";
  if (isRuleChange(change)) return "The rule is removed, and nothing is deleted.";
  const days = change.previous?.retention_days;
  const back = typeof days === "number" && days > 0 ? `${days} ${days === 1 ? "day" : "days"}` : "none";
  return `Retention goes back to ${back}, and nothing is deleted.`;
}

/** Whether a pending change is an exclusion rule's: `knowledge.source.set_rules` stops it,
 *  removing the rule. */
export function isRuleChange(change: Pick<PendingChange, "cause">): boolean {
  return change.cause === "rule" || change.cause.startsWith("rule:");
}

/** The kinds whose sync checks every listed item against retention before it is fetched,
 *  as the server's `source_controls.RETENTION_KINDS` says (tests/unit/test_source_retention_words.py
 *  keeps the two equal): the server refuses retention on another kind (`kind_not_ready`). */
export const RETENTION_KINDS: readonly string[] = ["recording", "gdrive", "notion", "linear", "slack"];

/** Each kind by its product's name, as the server's refusals name it. */
const PRODUCT_NAMES: Record<string, string> = {
  recording: "Zoom",
  slack: "Slack",
  gdrive: "Google Drive",
  notion: "Notion",
  linear: "Linear",
};

/** Why a kind takes no retention yet, in the server's `kind_not_ready` words; "" for a kind
 *  that takes it. */
export function retentionNotReady(kind: string): string {
  if (RETENTION_KINDS.includes(kind)) return "";
  return `This Loom version does not apply retention or exclusion rules to ${PRODUCT_NAMES[kind] ?? kind} sources yet.`;
}

/** Whether a source takes retention: one whose copies live in the namespace, added with a
 *  shared credential. The server refuses it on any other (`not_governable`). */
export function takesControls(s: Pick<KnowledgeSource, "kind" | "credential_mode" | "access">): boolean {
  return s.credential_mode === "shared" && s.access === "namespace" && !isWorkerSource(s);
}

/** The reason the row menu's Privacy and retention… gives on a source that takes none. */
export const NO_CONTROLS_REASON =
  "Retention and exclusion rules apply to a source whose copies live in this namespace.";

/** The dialog that sets a source's retention and recording links, by the menu item that opens it. */
export const PRIVACY_AND_RETENTION = "Privacy and retention…";

/** How long a source with no retention of its own keeps its documents, after "kept",
 *  by kind; the SDK's `loom sources show` prints the same (`cli_sources.KEPT_WHILE`, tests/unit/test_source_retention_words.py). */
export const KEPT_WHILE: Record<string, string> = {
  recording: "until someone deletes them in Loom",
  gdrive: "while Drive has them",
  slack: "while Slack has them",
  notion: "while Notion has them",
  linear: "while Linear has them",
};

/** What a recording source that deletes what Zoom deleted keeps, after "kept"; the SDK
 *  prints the same (`cli_sources.KEPT_WHILE_FOLLOWING`). */
export const KEPT_WHILE_FOLLOWING = "while Zoom has them";

/** A source's row and details with no retention: "No retention: kept while Drive has them". */
export function noRetentionLabel(kind: string, following = false): string {
  const kept = following && kind === "recording" ? KEPT_WHILE_FOLLOWING : KEPT_WHILE[kind];
  return kept ? `No retention: kept ${kept}` : "No retention";
}

/** Deleting what the store deleted, by kind: a recording source's switch and its helper,
 *  and the read-only line of a kind that always does. */
export const STORE_WORDS = {
  label: "Delete transcripts Zoom has deleted",
  help: "Zoom deletes cloud recordings after your account's retention period. When this is on, Loom deletes its copies of those too, with the decisions mined only from them.",
  checkNow: "Check Zoom now",
  checkAgain: "Check again",
  review: "Review and turn on…",
  turnOn: "Turn on",
  required: "Loom needs a finished Zoom check first.",
  stale: "The Zoom check is older than 7 days.",
  notApplied: "This server can't apply follow-the-store yet. Turn it on in Privacy and retention… after the upgrade.",
} as const;

/** The words of the follow-the-store fields, for a write an older server did not apply. */
export const STORE_FIELD_LABELS: Readonly<Record<string, string>> = {
  follow_store: STORE_WORDS.label,
  start_store_check: "the Zoom check",
};

/** The Zoom check a `start_store_check` write started. An older server answers without
 *  one, naming the field as ignored or not: a NotAppliedError, never a check. */
export function startedStoreCheck(out: {
  store_check?: StoreCheck | null;
  ignored_args?: string[] | null;
}): StoreCheck {
  const sent = ["start_store_check"];
  if (out.store_check && !notApplied(out, sent).length) return out.store_check;
  throw new NotAppliedError("knowledge.source.set_retention", sent, { labels: STORE_FIELD_LABELS });
}

/** The read-only line of a kind whose documents deleted at the store always go; "" for a
 *  recording source, which has a switch, and for a kind that names none. */
export function storeAlwaysLine(kind: string): string {
  if (kind === "slack") return "Messages deleted in Slack are removed from Loom. Always on.";
  if (kind === "gdrive" || kind === "notion" || kind === "linear")
    return "Documents deleted at the store are removed from Loom. Always on.";
  return "";
}

/** "Dec 20, 2026", the date in UTC. */
export function utcDay(iso: string | null | undefined): string {
  const at = iso ? new Date(iso) : null;
  if (!at || Number.isNaN(at.getTime())) return "";
  return at.toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" });
}

function count(n: number | undefined): string {
  return (n ?? 0).toLocaleString("en-US");
}

/** A Zoom check's counts in words: "Zoom no longer has 412 of 1,030 transcripts." */
export function storeMissingLine(check: StoreCheck): string {
  return `Zoom no longer has ${count(check.missing_at_store)} of ${count(check.total)} transcripts.`;
}

/** Until when a done check turns deletion on, as a sentence; "" without the date. */
export function storeUsableLine(check: StoreCheck): string {
  const day = utcDay(check.usable_until);
  return day ? `You can turn on deletion from this check until ${day}.` : "";
}

/** The Privacy and retention… step before a check is done: what the check does, with why
 *  the last one is not usable. `held`: the transcripts Loom holds now. */
export function storeCheckIntro(check: StoreCheck | null | undefined, held: number): string[] {
  const lines: string[] = [];
  if (check?.state === "failed") lines.push(`Zoom check stopped: ${check.error.replace(/\.$/, "")}.`);
  if (check?.state === "stale") lines.push(STORE_WORDS.stale);
  const each = held > 0 ? `each of the ${count(held)} transcripts it holds` : "each transcript it holds";
  lines.push(
    `Loom first asks Zoom about ${each}. This changes nothing and takes up to 6 hours. You can close this dialog: the source row shows when the check is done.`,
  );
  return lines;
}

/** A source row's line of its Zoom check, for an admin, with the action it offers; null
 *  when no check ran, and for a source that deletes what Zoom deleted already, whose
 *  sweeps ask Zoom and which takes no check. */
export function storeCheckRowLine(
  check: StoreCheck | null | undefined,
  following: boolean,
): { text: string; action: "review" | "again" | null } | null {
  if (!check || following) return null;
  switch (check.state) {
    case "running":
      return { text: `Checking Zoom: ${count(check.checked)} of ${count(check.total)} transcripts.`, action: null };
    case "done":
      return {
        text: ["Zoom check finished:", storeMissingLine(check), storeUsableLine(check)].filter(Boolean).join(" "),
        action: "review",
      };
    case "failed":
      return { text: `Zoom check stopped: ${check.error.replace(/\.$/, "")}.`, action: "again" };
    case "stale":
      return { text: STORE_WORDS.stale, action: "again" };
    default:
      return null;
  }
}

/** What turning retention off keeps, as one sentence: "Documents are kept while Drive has
 *  them."; a recording source that deletes what Zoom deleted keeps them while Zoom has them. */
export function keptWithoutRetention(kind: string, following = false): string {
  const noun = kind === "recording" ? "Transcripts" : kind === "slack" ? "Threads" : "Documents";
  const kept = following && kind === "recording" ? KEPT_WHILE_FOLLOWING : KEPT_WHILE[kind];
  return `${noun} are kept ${kept ?? "until someone deletes them in Loom"}.`;
}

/** A source's retention scope as the dialog picks it: "" while none is picked. */
export type RetentionScope = "" | "discussions" | "all";

/** Whether a kind's retention scope is fixed to every document: it holds no meeting
 *  transcripts, and the server takes retention there only with `all` named. */
export function allDocumentsOnly(kind: string): boolean {
  return kind === "notion" || kind === "linear";
}

/** The days field's words, around the number: "Delete meeting transcripts [30] days after
 *  the meeting". */
export function retentionSentence(kind: string, scope: RetentionScope): { lead: string; tail: string } {
  if (kind === "recording") return { lead: "Delete meeting transcripts", tail: "days after the meeting" };
  if (kind === "slack") return { lead: "Delete threads", tail: "days after their last message" };
  return {
    lead: kind === "gdrive" && scope !== "all" ? "Delete meeting transcripts" : "Delete documents",
    tail: "days after the document's last change",
  };
}

/** **Applies to** on a Drive source, and what each choice reaches. */
export const APPLIES_TO_OPTIONS = [
  { value: "discussions" as const, label: "Meeting transcripts only" },
  { value: "all" as const, label: "Every document in this source" },
];

/** Under **Applies to**: what "Every document" deletes besides transcripts; under the days
 *  field of a source that holds no transcripts, why it reaches every document. "" else. */
export function scopeNote(kind: string, scope: RetentionScope, days: number): string {
  if (allDocumentsOnly(kind))
    return "Every document. This source holds no meeting transcripts, so retention applies to every document.";
  if (kind === "gdrive" && scope === "all")
    return `Specs, runbooks and other files nobody has edited for ${plural(days, "day")} will be deleted too.`;
  return "";
}

/** "30 days after the meeting": a retention as Source details and the SDK's `loom sources
 *  show` print it (`cli_sources.retention_clause`); "" for none. */
export function retentionClause(days: number, scope: string, kind: string): string {
  if (days <= 0) return "";
  const span = plural(days, "day");
  if (kind === "recording") return `${span} after the meeting`;
  if (kind === "slack") return `${span} after the conversation`;
  if (scope === "discussions") return `${span} after each document's last change, for meeting transcripts`;
  return `${span} after each document's last change`;
}

/** The retention below the source's own that deletes its documents first, in words; "" when
 *  it is the source's own or none applies. */
export function effectiveRetentionLine(e: EffectiveRetention | null | undefined): string {
  if (!e || e.owner === "source" || e.days <= 0) return "";
  const who = e.owner === "org" ? "Your organization's retention" : "Namespace retention";
  return `${who} deletes documents ${plural(e.days, "day")} after they were added.`;
}

/** "214 meeting transcripts", or with several types "214 documents (200 meeting
 *  transcripts, 14 documents)". */
function countedTypes(byType: RetentionByType, documents: number): string {
  const parts = Object.entries(byType)
    .filter(([, n]) => typeof n === "number" && n > 0)
    .map(([t, n]) => `${n} ${typeNoun(t, n as number)}`);
  if (parts.length === 1) return parts[0];
  const total = documentsWord(documents);
  return parts.length ? `${total} (${parts.join(", ")})` : total;
}

/** What a retention preview deletes and keeps, a sentence for each count above 0. Never a
 *  clock time: the hour starts at the confirm, which comes later. */
export function previewSentences(
  w: WouldDelete,
  kind: string,
  scope: RetentionScope,
  days: number,
  /** The documents are what a Zoom check found Zoom deleted, not past retention. */
  deletedAtZoom = false,
): string[] {
  const atLeast = w.decisions_exact ? "" : "at least ";
  const transcriptsOnly = Object.entries(w.by_type).every(([t, n]) => !n || t === "meeting_transcript");
  const lines: string[] = [];
  if (w.documents > 0) {
    const one = w.documents === 1;
    const what = countedTypes(w.by_type, w.documents);
    const decisions = w.decisions_deleted
      ? `${one ? "It" : "They"} and ${atLeast}${plural(w.decisions_deleted, "decision")} mined only from ${one ? "it" : "them"}`
      : one
        ? "It"
        : "They";
    const why = deletedAtZoom
      ? `${one ? "was" : "were"} deleted at Zoom`
      : `${one ? "is" : "are"} older than ${plural(days, "day")}`;
    lines.push(
      `${what} ${why}. ${decisions} will be deleted 1 hour after you confirm, and cannot be restored. Until then, Cancel on the source's row stops it.`,
    );
  }
  if (w.decisions_kept > 0) {
    const one = w.decisions_kept === 1;
    const kept = plural(w.decisions_kept, "decision");
    lines.push(
      `${w.decisions_exact ? kept : `At least ${kept}`} a person kept (pinned, confirmed, edited or with an outcome) ${one ? "stays, with its quotes" : "stay, with their quotes"} from these ${transcriptsOnly ? "transcripts" : "documents"}, and ${one ? "is" : "are"} marked 'Source gone'.`,
    );
  }
  const held = w.documents_on_hold ?? 0;
  if (held > 0) {
    const noun = kind === "recording" || scope === "discussions" ? "transcript" : "document";
    lines.push(
      `${plural(held, noun)} ${held === 1 ? "is" : "are"} on legal hold and will be deleted when the hold is released.`,
    );
  }
  const shortened = w.shortened ?? 0;
  if (shortened > 0) {
    const one = shortened === 1;
    // The line of deleted documents says how to stop the change; without one, this does.
    const stop = w.documents > 0 ? "" : " Until then, Cancel on the source's row stops it.";
    lines.push(
      `${plural(shortened, "thread")} ${one ? "keeps its" : "keep their"} newer messages. ${one ? "Its" : "Their"} messages older than ${plural(days, "day")} will be deleted 1 hour after you confirm, from every earlier version too, and cannot be restored.${stop}`,
    );
  }
  const heldThreads = w.shortened_on_hold ?? 0;
  if (heldThreads > 0) {
    lines.push(
      `${plural(heldThreads, "thread")} on legal hold ${heldThreads === 1 ? "loses its" : "lose their"} messages older than ${plural(days, "day")} when the hold is released.`,
    );
  }
  if (w.unknown_time > 0)
    lines.push(
      `${documentsWord(w.unknown_time)} ${w.unknown_time === 1 ? "has" : "have"} no date and ${w.unknown_time === 1 ? "is" : "are"} kept.`,
    );
  return lines;
}

/** Whether a preview asks for the typed confirm: it deletes at least one document, or
 *  older messages of a chat thread, held ones included. */
export function previewDeletes(w: WouldDelete): boolean {
  return w.documents + (w.documents_on_hold ?? 0) + (w.shortened ?? 0) + (w.shortened_on_hold ?? 0) > 0;
}

/** A preview that deletes nothing now: "No meeting transcript is older than 30 days. They
 *  will be deleted as they pass 30 days." */
export function quietSentence(kind: string, scope: RetentionScope, days: number): string {
  const noun =
    kind === "slack"
      ? "thread"
      : kind === "recording" || (kind === "gdrive" && scope !== "all")
        ? "meeting transcript"
        : "document";
  const span = plural(days, "day");
  return `No ${noun} is older than ${span}. They will be deleted as they pass ${span}.`;
}

type ChangeCounts = Pick<PendingChange, "cause" | "by_type" | "documents" | "deletes_at">;

/** What a pending change deletes: its documents by type, or, for a chat source's retention
 *  change that deletes none, the older messages of the threads it cuts (`threads`, when a
 *  preview counted them). */
function changeCounts(change: ChangeCounts, kind: string, threads = 0): string {
  if (change.documents > 0 || change.cause !== "retention" || kind !== "slack") {
    return typedCounts(change.by_type, change.documents);
  }
  return `older messages of ${threads > 0 ? plural(threads, "thread") : "chat threads past retention"}`;
}

/** A retention change already waits: what it deletes, when, and what the person may do. */
export function waitingLine(change: ChangeCounts, kind: string): string {
  return `A deletion is pending: ${changeCounts(change, kind)} will be deleted ${momentAhead(change.deletes_at)}. Stop it, or wait until it applies.`;
}

/** The toast after a retention was saved: the days, and the deletion it opened, which the
 *  row's Cancel stops; `shortened`, the chat threads its preview said lose older messages. */
export function retentionSavedToast(
  days: number,
  change: PendingChange | null | undefined,
  kind: string,
  shortened = 0,
): string {
  const set = `Retention set to ${plural(days, "day")}.`;
  if (!change) return set;
  return `${set} ${sentenceCase(changeCounts(change, kind, shortened))} will be deleted ${momentAhead(change.deletes_at)}. Until then, Cancel on the source's row stops it.`;
}

/** What retiring a source keeps of its retention when its documents stay: the retention
 *  ends, and each pending deletion is cancelled. */
export function retireRetentionLines(days: number, changes: readonly PendingChange[]): string[] {
  const lines = days > 0 ? ["Its retention ends with it: the documents you keep stay until someone deletes them."] : [];
  if (!changes.length) return lines;
  const byType: Record<string, number> = {};
  let documents = 0;
  for (const c of changes) {
    documents += c.documents;
    for (const [t, n] of Object.entries(c.by_type ?? {})) byType[t] = (byType[t] ?? 0) + (n ?? 0);
  }
  lines.push(
    `The pending deletion of ${typedCounts(byType, documents)} is cancelled; they stay with the documents you keep.`,
  );
  return lines;
}

/** Privacy and retention…'s words, by step. */
export const PRIVACY_WORDS = {
  title: "Privacy and retention",
  deleteAutomatically: "Delete automatically",
  appliesTo: "Applies to",
  unreadable:
    "Loom couldn't read this source's saved retention, so it has stopped reading and deleting. The values below are defaults, not what was saved. Set the retention you want and save.",
  changeUnreadable:
    "Loom couldn't read a pending change of this source. Cancel it to go on: nothing it would delete is deleted.",
  cancelUnreadable: "Cancel the unreadable change",
  stale: "The documents changed since this preview. Review the new counts and confirm again.",
  deleteAndSave: "Delete and save",
  turnOff: "Turn off",
  turnOnLinks: "Turn on links",
  adminOnly: "Only a namespace admin can change these.",
  retentionAdminOnly: "Only a namespace admin can change retention.",
  linksAdminOnly: "Only a namespace admin can change recording links.",
  applied: "This change has already been applied.",
  typeName: "Type the source's name to confirm.",
  holds: "Loom couldn't read this namespace's legal holds. Try again in a minute.",
  noUnreadable: "Loom found no unreadable change of this source.",
  linksUnsupported: "Not changed: the server that answered does not support recording links yet. Try again.",
} as const;

/** A Slack source's opt-out reaction, the last field of Privacy and retention…'s Exclusion
 *  rules section. */
export const OPTOUT_WORDS = {
  label: "Opt-out reaction (emoji name)",
  placeholder: "no_entry_sign",
  help: "A thread whose first message carries this reaction, and any unthreaded message that carries it, is not read, and is removed if Loom holds it. Needs the reactions:read scope.",
  save: "Save reaction",
  set: "Set reaction",
  cleared:
    "Loom stops removing threads for the reaction. Removals waiting on a legal hold are cancelled when the hold ends; removed threads come back at their channel's next read.",
  scope: "This token lacks reactions:read. Add the scope to the app, reinstall it, then rotate the credential.",
} as const;

/** A reaction as the server stores it (`slack.optout_name`): colons and spaces stripped,
 *  lower-cased; "" for none. */
export function optoutName(raw: string): string {
  return raw.replace(/^[ :]+|[ :]+$/g, "").toLowerCase();
}

/** The typed-name step's title: "Set :no_entry_sign: as the opt-out reaction?" */
export function optoutConfirmTitle(reaction: string): string {
  return `Set :${reaction}: as the opt-out reaction?`;
}

/** The typed-name step's body, with the documents the source holds as the server counted
 *  them: Loom cannot count the threads with the reaction before it reads Slack. */
export function optoutConfirmBody(reaction: string, documents: number): string {
  return `Loom removes every stored thread whose first message carries :${reaction}:, and every unthreaded message that carries it, the next time it reads the channel (within a day). This source holds ${documents.toLocaleString("en-US")} ${documents === 1 ? "document" : "documents"}; Loom cannot count the ones with the reaction before it reads Slack.`;
}

/** The line above a notice a change rewrote: "The notice changed. Post the new text in
 *  #design and #eng:" */
export function noticeChangedLead(names: readonly string[]): string {
  const where = channelPhrase(names);
  return `The notice changed. Post the new text in ${where || "each channel"}:`;
}

/** The ok channels a slack source reads, by name, as a notice's lead names them: not a
 *  followed channel it does not read. */
export function okChannelNames(channels: readonly KnowledgeSourceChannel[] | undefined): string[] {
  return (channels ?? [])
    .filter((c) => (!c.status || c.status === "ok") && (!c.follow || c.follow === "reading"))
    .map((c) => c.name || c.id);
}

/** A Slack source's opt-out row in Source details' Excluded list. */
export function optoutRow(reaction: string): string {
  return `Threads with the :${reaction}: reaction`;
}

/** What every reader of a Slack source is told of its opt-out reaction. */
export function optoutLine(reaction: string): string {
  return `To leave out your messages, add the :${reaction}: reaction to a message, or to the first message of its thread.`;
}

/** The button on the opt-out row: it opens Privacy and retention… at the reaction field. */
export const OPEN_THE_SETTING = "Open the setting";

/** The toast after turning retention off. */
export function retentionOffToast(name: string): string {
  return `Automatic deletion is off for ${name}.`;
}

/** What turning recording links on asks, after its title: the transcripts whose citations
 *  gain a link, as the server counted them. */
export function linksConfirmLine(transcripts: number): string {
  return `Citations of ${transcripts.toLocaleString("en-US")} ${transcripts === 1 ? "transcript" : "transcripts"} will carry a Zoom link that agents may paste.`;
}

/** The toast after recording links were turned on or off, as the SDK's `loom sources
 *  links` prints it. */
export function linksToast(name: string, on: boolean): string {
  return on
    ? `Recording links are on for ${name}. Citations gain each meeting's Zoom share link, without its passcode, over the next sync passes.`
    : `Recording links are off for ${name}. Citations stop carrying them now, and the next sync pass removes them from storage.`;
}

/** A pending change as Source details lists it: "214 meeting transcripts will be deleted
 *  at 14:00 UTC (in 58 min)." */
export function pendingChangeLine(change: ChangeCounts, kind: string): string {
  return `${sentenceCase(changeCounts(change, kind))} will be deleted ${momentAhead(change.deletes_at)}.`;
}

/** A source's retention as its row and its details state it, "" when the server answered
 *  none or a source takes none: the days, else what keeps its documents. Values Loom could
 *  not read are never shown as saved, and "No retention" is not said beside a pending
 *  deletion, which would say two things at once. */
export function retentionSummary(
  s: Pick<
    KnowledgeSource,
    | "kind"
    | "credential_mode"
    | "access"
    | "retention_days"
    | "retention_scope"
    | "retention_unreadable"
    | "pending_changes"
    | "follow_store"
  >,
): string {
  if (s.retention_days === undefined || s.retention_unreadable || !takesControls(s)) return "";
  const clause = retentionClause(s.retention_days, s.retention_scope ?? "", s.kind);
  if (clause) return `Retention: ${clause}`;
  return s.pending_changes?.length ? "" : noRetentionLabel(s.kind, s.follow_store === true);
}

/** The server's bound on a source's retention (`source_controls.MAX_RETENTION_DAYS`). */
export const MAX_RETENTION_DAYS = 36500;

/** What keeps a typed day count from being sent; "" for a whole number from 1 to
 *  MAX_RETENTION_DAYS. */
export function retentionDaysProblem(text: string): string {
  const t = text.trim();
  const n = Number(t);
  return /^[0-9]+$/.test(t) && n >= 1 && n <= MAX_RETENTION_DAYS
    ? ""
    : `Retention: a whole number of days from 1 to ${MAX_RETENTION_DAYS.toLocaleString("en-US")}.`;
}

/** "1 day", "30 days". */
function plural(n: number, noun: string): string {
  return `${n} ${noun}${n === 1 ? "" : "s"}`;
}

/** Why an assigned source's turn `failed`, by the reason its worker subject reported. A
 *  map, so a reason that happens to name an object member (`toString`) has no sentence. */
const FAILED_REASON = new Map([
  ["rate_limited", "The source limited how often Loom may ask."],
  ["upstream_unavailable", "The source did not answer."],
  ["timeout", "The source took too long to answer."],
  ["protocol", "The source answered in a form Loom could not read."],
  ["internal", "Loom failed while it synced."],
]);

/** The documents an assigned source's last turn left out, one line per cause: the source
 *  is at its document limit, or the model gateway refused their embedding call; none when
 *  it imported everything it listed. */
export function notImported(sync: KnowledgeSourceSync, maxDocuments = 0): string[] {
  const docs = (n: number) => `${documentsWord(n)} not imported`;
  const overCap = sync.unconverted_reasons.over_cap ?? 0;
  const overBudget = sync.unconverted_reasons.over_budget ?? 0;
  const lines: string[] = [];
  if (overCap) lines.push(`${docs(overCap)}: the source is at its limit${maxDocuments ? ` of ${maxDocuments}` : ""}.`);
  if (overBudget)
    lines.push(
      `${docs(overBudget)}: the model gateway refused ${overBudget === 1 ? "its" : "their"} embedding call for this namespace.`,
    );
  return lines;
}

/** "1 document" / "12 documents". */
function documentsWord(n: number): string {
  return `${n} ${n === 1 ? "document" : "documents"}`;
}

/** The badge of an assigned source whose last full listing dropped more copies than one
 *  turn may retire, and the label of that state in the source's details. */
export const RETIREMENT_HELD = "Retirement held";

/** The badge of an assigned source whose field profile changed after its copies were made
 *  (`sync.profile_changed`). */
export const PROFILE_CHANGED = "Field profile changed: rewriting at next full pass";

/** What an assigned source's row says while a retirement is held: how many copies its
 *  last full listing no longer named, of how many, that they stay searchable, and what
 *  releases them. "" when none is held, and for a server that sends no count. */
export function absentHeldLine(sync: Pick<KnowledgeSourceSync, "absent_held" | "copies">): string {
  const held = sync.absent_held ?? 0;
  if (!(held > 0)) return "";
  const copies = sync.copies ?? 0;
  const one = held === 1;
  const what = copies > 0 ? `${held} of ${copies} documents` : documentsWord(held);
  return one
    ? `${what} is no longer listed at the source. Loom kept it, because a listing that drops this many at once is not trusted. It stays searchable until a full sync lists it again or someone accepts the loss.`
    : `${what} are no longer listed at the source. Loom kept them, because a listing that drops this many at once is not trusted. They stay searchable until a full sync lists them again or someone accepts the loss.`;
}

/** What an assigned source's row says while its copies are gone because nobody verified
 *  its connection within the deployment's bound: from their removal until a turn ends
 *  after it. The list carries no bound, so the line counts how long the connection went
 *  unverified, from the source's creation when it never was; "" otherwise. */
export function copiesExpired(sync: KnowledgeSourceSync, createdAt: string): string {
  const expired = parseChTime(sync.copies_expired_at);
  if (!expired) return "";
  const synced = parseChTime(sync.last_synced_at);
  if (synced && synced > expired) return "";
  const since = parseChTime(sync.verified_at) ?? parseChTime(createdAt);
  const hours = since ? Math.floor((expired.getTime() - since.getTime()) / 3_600_000) : 0;
  const days = Math.floor(hours / 24);
  const unchecked = days >= 2 ? `${days} days` : hours >= 1 ? `${hours} ${hours === 1 ? "hour" : "hours"}` : "too long";
  return `Copies removed: the connection was not checked for ${unchecked}. They are imported again at the next sync.`;
}

/** What an assigned source's row says while its copies are withheld and their deletion
 *  is still ahead: how many, since when nobody verified the connection (from the
 *  source's creation when nobody ever did), and when they are deleted. "" before the
 *  withhold time, after the deletion time, when the source holds no copy, and for a
 *  server that sends no times. The count is the server's; a server time is compared with
 *  this browser's clock, so a count may be absent, and the line then names none. */
export function copiesWithheld(sync: KnowledgeSourceSync, createdAt: string, now: number = Date.now()): string {
  const withheldAt = parseChTime(sync.copies_withheld_at);
  const deleteAt = parseChTime(sync.copies_delete_at);
  if (!withheldAt || !deleteAt || withheldAt.getTime() >= now || deleteAt.getTime() < now) return "";
  const copies = sync.copies_withheld;
  if (copies === 0) return "";
  const withheld = copies == null ? "Copies withheld" : `${copies} ${copies === 1 ? "copy" : "copies"} withheld`;
  const since = listTimeTitle(sync.verified_at) || listTimeTitle(createdAt);
  const deleted = listTimeTitle(sync.copies_delete_at);
  return `${withheld}: not verified since ${since}. Deleted on ${deleted} unless the worker verifies them.`;
}

/** A measured gap between two turns as one whole figure, rounded to the nearest: minutes
 *  (at least 1) below an hour, hours below two days, days from there. The unit follows
 *  the rounded figure, so 3,570 seconds read "1 hour", never "60 minutes". */
function gapWords(seconds: number): string {
  const count = (n: number, unit: string) => `${n} ${unit}${n === 1 ? "" : "s"}`;
  const minutes = Math.max(Math.round(seconds / 60), 1);
  if (minutes < 60) return count(minutes, "minute");
  const hours = Math.round(seconds / 3600);
  return hours < 48 ? count(hours, "hour") : count(Math.round(seconds / 86_400), "day");
}

/** What an assigned source's row says when its turns arrive less often than a copy bound,
 *  with the gap between its turns when the server measured one; "" when they do not, and
 *  for a word this build does not know. */
export function outsideBound(sync: Pick<KnowledgeSourceSync, "outside_bound" | "verified_gap_seconds">): string {
  const then = sync.outside_bound === "withhold" ? "withheld" : sync.outside_bound === "delete" ? "deleted" : "";
  if (!then) return "";
  const gap = sync.verified_gap_seconds ?? 0;
  const turns = gap > 0 ? `Turns arrive about every ${gapWords(gap)}, less often` : "Turns arrive less often";
  return `${turns} than the bound: its copies will be ${then} between turns.`;
}

/** The last sync as one badge. A turn that ended `ok` with a `cut_reason` reads
 *  "Incomplete", with what stopped it and when it goes on (`cutLine`); one with an
 *  `error` and no reason left a note and reads "Synced with a note", whatever the text
 *  says; one that left neither and holds a retirement reads "Retirement held", with
 *  `absentHeldLine` as its tip, where it would read "Synced". An
 *  assigned source's status says who acts next: nobody (`importing`, `failed`), or a
 *  person where the account was connected or the source was assigned. Its failed turn
 *  says why it failed, by its `reason`, and when it is retried. `withheld` is an
 *  assigned source's `copiesWithheld` line: over a status that waits for nobody (`ok`,
 *  `importing`, never run) the badge says the copies are withheld; a status that names
 *  its own remedy keeps its badge. */
export function syncBadge(
  sync: KnowledgeSourceSync,
  credentialMode?: string,
  maxDocuments = 0,
  withheld = "",
  now: number = Date.now(),
): SyncBadge {
  if (withheld && ["", "ok", "importing"].includes(sync.status))
    return { text: "Copies withheld", tone: "warn", tip: withheld };
  const cut = cutLine(sync, credentialMode);
  switch (sync.status) {
    case "":
      return { text: "Never synced", tone: "muted", tip: "Loom has not synced this source yet." };
    case "importing":
      return { text: "Importing", tone: "muted", tip: cut || "First import in progress." };
    case "needs_reconnect":
      return { text: "Needs reconnecting", tone: "warn", tip: "Reconnect the account where it was connected." };
    case "blocked":
      return {
        text: "Blocked",
        tone: "warn",
        tip: BLOCKED_LINE[sync.reason ?? ""] ?? `Not synced. Reason: ${sync.reason || "not given"}.`,
      };
    case "revoked":
      return { text: "Access withdrawn", tone: "danger", tip: "Access was withdrawn at the provider." };
    case "ok": {
      const limits = notImported(sync, maxDocuments);
      if (limits.length) return { text: "Synced with a note", tone: "warn", tip: limits.join(" ") };
      if (cut) return { text: "Incomplete", tone: "warn", tip: cut };
      if (sync.error) return { text: "Synced with a note", tone: "warn", tip: `The last sync noted: ${sync.error}.` };
      // The turn ended ok and wrote no error, and copies of documents the source no
      // longer lists stay in search: the row must not read "Synced".
      const held = absentHeldLine(sync);
      if (held) return { text: RETIREMENT_HELD, tone: "warn", tip: held };
      return { text: "Synced", tone: "ok", tip: "The last sync read every changed document." };
    }
    case "provider_removed":
      return {
        text: "Meet sync retired",
        tone: "warn",
        tip: "Add a Google Drive source for Meet transcripts and notes. Existing documents stay unless you ask to delete them.",
      };
    case "rate_limited": {
      // A future end of the upstream budget's pause, or an assigned source's next turn, is
      // the time the next request goes out; a past or empty one waits for the next pass.
      const ahead = (at: string | undefined) => {
        const due = parseChTime(at);
        return !!due && due.getTime() > now ? at : "";
      };
      return {
        text: "Rate limited",
        tone: "warn",
        tip: cutLine({
          ...sync,
          cut_reason: "rate_limited",
          paused_until: ahead(sync.paused_until),
          next_due_at: ahead(sync.next_due_at),
        }),
      };
    }
    case "upstream_budget_unavailable":
      return {
        text: "Waiting to sync",
        tone: "warn",
        tip: "Loom could not check the upstream's rate limit, so it sent nothing; the next pass tries again.",
      };
    case "credential_revoked": {
      // Both times come with the status: the deletion date is derived from the first.
      const since = listTimeTitle(sync.revoked_since);
      const purge = listTimeTitle(sync.revoked_purge_at);
      const due = parseChTime(sync.revoked_purge_at);
      // Once the time has passed a rotation no longer saves the copies: it lets Loom read again.
      const tip = !(since && purge)
        ? "Slack revoked this source's token. Rotate it, or Loom deletes the source's copies."
        : due && due.getTime() <= now
          ? `Slack revoked this source's token on ${since}. Loom has been deleting the source's copies since ${purge}; rotate it to read the source again.`
          : `Slack revoked this source's token on ${since}. Rotate it before ${purge}, or Loom deletes the source's copies then.`;
      return { text: "Credential revoked", tone: "danger", tip };
    }
    case "credential_invalid":
      return {
        text: "Credential refused",
        tone: "danger",
        tip:
          credentialMode === "connected"
            ? "Your account connection stopped working. Reconnecting replaces it and retires the sources that use it, this one included, with their imported copies: add them again afterwards."
            : credentialMode === "crawl"
              ? "The delegated access was refused. Check the source and its delegation; a key that no longer works is replaced with knowledge.source.rotate."
              : "The stored credential no longer works: rotate it.",
      };
    case "failed":
      // An assigned source's failure carries its reason, and its worker subject retries
      // it. A reason of a later server is shown as it was sent.
      if (sync.reason) {
        const next = listTimeTitle(sync.next_due_at);
        const why = FAILED_REASON.get(sync.reason) ?? `The sync failed (${sync.reason}).`;
        return {
          text: "Sync failed",
          tone: "danger",
          tip: `${why} Retried by itself${next ? `, next at ${next}` : ""}.`,
        };
      }
      return {
        text: "Sync failed",
        tone: "danger",
        tip: sync.error ? `The last sync failed: ${sync.error}.` : "The last sync failed.",
      };
    default:
      return { text: sync.status, tone: "warn", tip: sync.error || sync.status };
  }
}

/** "40 documents listed · 3 written · 1 retired · 2 not converted · 1 skipped · 2 held by a
 *  suite"; "" before a first turn. The source's details list the held files. */
export function syncCounts(sync: KnowledgeSourceSync): string {
  if (!sync.status) return "";
  const parts = [`${sync.documents_seen} ${sync.documents_seen === 1 ? "document" : "documents"} listed`];
  parts.push(`${sync.changed} written`);
  if (sync.removed) parts.push(`${sync.removed} retired`);
  if (sync.unconverted) parts.push(`${sync.unconverted} not converted`);
  if (sync.skipped) parts.push(`${sync.skipped} skipped`);
  if (sync.checks_held_total) parts.push(`${sync.checks_held_total} held by a suite`);
  if (sync.secrets_masked)
    parts.push(`${sync.secrets_masked} ${sync.secrets_masked === 1 ? "secret" : "secrets"} masked`);
  if (sync.secrets_held) parts.push(`${sync.secrets_held} ${sync.secrets_held === 1 ? "secret" : "secrets"} held`);
  if (sync.documents_refused) parts.push(`${sync.documents_refused} refused for a secret`);
  return parts.join(" · ");
}

const REASON_LABEL: Record<string, string> = {
  no_address: "no https link",
  no_extractor: "file type not readable",
  too_large: "over the size limit",
  extractor_unavailable: "file reading unavailable",
  "write_refused:CHECKS_REQUIRED": "held by a required suite",
  profile_refused: "refused by the field profile",
};

/** Why documents were not converted, most first: "file type not readable: 2; http_404: 1".
 *  A reason the card has no words for is shown as the server wrote it. */
export function unconvertedDetail(reasons: Record<string, number>): string {
  return Object.entries(reasons)
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([reason, n]) => `${REASON_LABEL[reason] ?? reason}: ${n}`)
    .join("; ");
}

// ---------------------------------------------------------------------------
// The add form
// ---------------------------------------------------------------------------

/** The kinds the add form serves, in the order the form offers them. */
const SOURCE_KINDS = ["gdrive", "linear", "notion", "recording", "slack"] as const;
type SourceKind = (typeof SOURCE_KINDS)[number];

/** The kinds only a shared credential reads, which the place's admins alone add: no
 *  account choice and no links-or-ids choice. */
export function sharedOnlyKind(kind: string): boolean {
  return kind === "recording" || kind === "slack";
}

/** What the form says about each kind: the dialog's description, what a passed check
 *  read, and what to ask for when no credential is typed. */
export const KIND_FORM: Record<SourceKind, { about: string; reads: string; noCredential: string }> = {
  gdrive: {
    about:
      "A shared folder of documents, presentations, PDFs, .pptx decks and .docx documents, including Meet notes and transcripts saved as documents. Share it read-only with a service account and paste the account's key; Loom checks the key and the folders before anything is stored.",
    reads: "The key reads the folders",
    noCredential: "Paste the service account's key.",
  },
  linear: {
    about:
      "The documents of a project tracker's projects. Paste a read-only API key of an account that sees the projects; Loom checks the key and the projects before anything is stored.",
    reads: "The key reads the projects",
    noCredential: "Paste the read-only API key.",
  },
  notion: {
    about:
      "A page store's pages and databases. Share them with an integration that has read content access and paste its token; Loom checks the token and every page and database before anything is stored.",
    reads: "The token reads the pages and databases",
    noCredential: "Paste the integration token.",
  },
  recording: {
    about:
      "Zoom cloud recording transcripts. Paste a server-to-server app's JSON credential (account_id, client_id, client_secret) with read-only scopes; Loom checks it and every meeting id before anything is stored. For Meet notes and transcripts, choose Google Drive.",
    reads: "The credential reads the meetings",
    noCredential: "Paste the read-only credential.",
  },
  slack: {
    about:
      "The threads of public Slack channels, read with the bot token of an internal app you created in your workspace, with channels:history and channels:read. Add users:read and users:read.email to show names and match people exactly, and reactions:read for an opt-out reaction. Loom refuses a token that can read private channels or direct messages, or that can write. Invite the app to each channel.",
    reads: "The token reads",
    noCredential: "Paste the app's bot token.",
  },
};

/** A private slack source's description, in place of `KIND_FORM.slack.about`. */
export const SLACK_PRIVATE_ABOUT =
  "The threads of private Slack channels, read with the bot token of an internal app you created in your workspace, with channels:history, channels:read, groups:history, groups:read, users:read and users:read.email. Add reactions:read for an opt-out reaction. Loom refuses a token that can read direct messages, or that can write. Invite the app to each channel.";

/** What the Private channels section of a slack add says. */
export const SLACK_PRIVATE_WORDS = {
  legend: "Private channels",
  read: "Read private channels instead of public ones",
  readHelp:
    "A namespace reads either the public or the private channels of one workspace. Who reads the copies is set now and cannot be changed later.",
  access: "Who can find the copies",
  members: "Members of each channel",
  membersHint: "Each copy is readable by the channel's current members only; people who leave lose it.",
  namespace: (title: string) => `Everyone with access to ${title}`,
  namespaceHint: "Includes people who are not members of the channel.",
  attest: (title: string) => `The readers of ${title} are the intended audience of these channels`,
  restrict:
    "Private channels need a restricted namespace. A person with a direct admin grant here restricts it with this command, which cannot be undone:",
  command: (namespace: string) => `loom namespace set ${namespace} classification=restricted --apply`,
  guide: "Restricted namespaces",
};

/** Add choices name the active stores; stored recordings keep their generic kind label. */
export const KIND_OPTIONS = SOURCE_KINDS.map((k) => ({
  value: k,
  label: k === "recording" ? "Zoom transcripts" : k === "slack" ? KIND_LABEL.slack : PROVIDER_LABELS[k],
}));

/** The file kinds a shared folder's `include` takes, with the words the form shows. */
export const INCLUDE_OPTIONS = [
  { value: "docs", label: "Documents" },
  { value: "slides", label: "Presentations" },
  { value: "pdf", label: "PDF files" },
  { value: "pptx", label: ".pptx decks" },
  { value: "docx", label: ".docx documents" },
  { value: "sheets", label: "Spreadsheets" },
  { value: "xlsx", label: ".xlsx workbooks" },
  { value: "md", label: "Markdown files" },
  { value: "txt", label: "Text files" },
  { value: "csv", label: "CSV files" },
  { value: "html", label: "HTML files" },
] as const;

/** The kinds a folder takes unless its form says otherwise: the server's default
 *  `include` (GDRIVE_DEFAULT_INCLUDE), which leaves .docx, the spreadsheets and the text
 *  files out. */
export const DEFAULT_INCLUDE = ["docs", "slides", "pdf", "pptx"] as const;

/** Each kind's id fields live side by side, so switching the kind keeps them; only the
 *  chosen kind's are sent, and the credential is cleared. `credentialMode` is the account:
 *  `worker` is a worker subject's connection, whose fields are an `AssignmentDraft` and
 *  which is never sent through `sourceAddBody`. */
export interface SourceForm {
  name: string;
  kind: SourceKind;
  credentialMode: "shared" | "connected" | "worker";
  inputMode: "ids" | "links";
  links: string;
  /** gdrive: folder ids or folder links, one per line or comma-separated. */
  folders: string;
  include: string[];
  /** linear: project ids (UUIDs). */
  projects: string;
  /** notion: page ids and database ids, or their links. */
  pages: string;
  databases: string;
  /** recording: Zoom meeting ids. */
  meetings: string;
  /** slack: channel links or ids, one per line. */
  channels: string;
  /** slack: the days of earlier threads to read, as typed. */
  backfillDays: string;
  /** slack: the person said each channel's members were told; cleared by `slackFormChange`. */
  membersNotified: boolean;
  /** slack: who reads the copies of the private channels it reads; "" reads public channels. */
  privateChannels: "" | PrivateAccess;
  /** slack, namespace access: the person said the namespace's readers are the audience. */
  audienceAttested: boolean;
  /** slack: a contact for removal requests, added to the notice shown; never sent. */
  contact: string;
  /** slack: Follow channels, and its include and exclude patterns as typed, one a line. */
  follow: boolean;
  followInclude: string;
  followExclude: string;
  /** Held in the dialog only: sent with add, never shown back. */
  credential: string;
  /** Shared credential only: whether decisions are mined from the documents. */
  mineDecisions: boolean;
  /** Shared credential only: the repository its documents describe (`repoValue`); "" none. */
  repo: string;
  /** Shared credential only: whether its documents are to be tagged `author:<name>`. */
  authorTags: AuthorTagsChoice;
  /** Shared gdrive only: whether each file's copy ends with its comments. Off for a new source. */
  comments: boolean;
  /** recording: whether citations carry each meeting's Zoom share link; on for a new source. */
  recordingLinks: boolean;
  /** Shared credential on a kind that takes retention (`RETENTION_KINDS`): Delete
   *  automatically, the days as typed, and on gdrive what it reaches. Off for a new source. */
  retentionOn: boolean;
  retentionDays: string;
  retentionScope: "discussions" | "all";
  /** Shared recording source: delete the transcripts Zoom deletes, from the first sync
   *  pass. Off for a new source. */
  followStore: boolean;
}

/** `include` with `kind` ticked or unticked, always in INCLUDE_OPTIONS order, so a box
 *  unticked and ticked again gives the form the check passed. */
export function toggleInclude(include: readonly string[], kind: string): string[] {
  const next = include.includes(kind) ? include.filter((k) => k !== kind) : [...include, kind];
  return INCLUDE_OPTIONS.map((o) => o.value).filter((v) => next.includes(v));
}

export function emptySourceForm(): SourceForm {
  return {
    name: "",
    kind: "gdrive",
    credentialMode: "shared",
    inputMode: "ids",
    links: "",
    folders: "",
    include: [...DEFAULT_INCLUDE],
    projects: "",
    pages: "",
    databases: "",
    meetings: "",
    channels: "",
    backfillDays: "30",
    membersNotified: false,
    privateChannels: "",
    audienceAttested: false,
    contact: "",
    follow: false,
    followInclude: "",
    followExclude: "",
    credential: "",
    mineDecisions: true,
    repo: "",
    authorTags: "default",
    comments: false,
    recordingLinks: true,
    retentionOn: false,
    retentionDays: "30",
    retentionScope: "discussions",
    followStore: false,
  };
}

// The server's rules (server/knowledge/domain/sources.py), checked here so Check stays
// off until the server would read the config; the server checks them again.
const NAME_RE = /^[a-z][a-z0-9_-]{1,31}$/;
const FOLDER_ID_RE = /^[A-Za-z0-9_-]{10,128}$/;
const PROJECT_ID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const PAGE_ID_RE = /^[0-9a-f]{32}$/;
const MEETING_ID_RE = /^[0-9]{9,12}$/;
// Each kind takes 1 to 20 ids; a page store's pages and databases count together.
const MAX_IDS = 20;
/** A gdrive source's item cap: the server's `MAX_ITEMS` (server/knowledge/domain/sources.py). */
export const MAX_GDRIVE_ITEMS = 300;

// What separates the ids typed into a field: any space, comma or line break; a meeting
// id is shown with spaces inside it, so its field splits on commas and lines only.
const ANY_SPACE = /[\s,]+/;
const LINES = /[\r\n,]+/;

/** The pieces of what was typed, each normalised, empty ones and duplicates dropped. */
function pieces(text: string, separators: RegExp, normal: (piece: string) => string): string[] {
  const out: string[] = [];
  for (const piece of text.split(separators)) {
    const value = normal(piece);
    if (value && !out.includes(value)) out.push(value);
  }
  return out;
}

/** The folder ids in what was typed: a bare id, or the id after `/folders/` in a pasted
 *  folder link. Duplicates are dropped, the order kept. */
export function folderIds(text: string): string[] {
  return pieces(text, ANY_SPACE, (p) => /\/folders\/([^/?#]+)/.exec(p)?.[1] ?? p);
}

/** Project ids, lower-cased as the server stores them; any other piece (a pasted link)
 *  is kept as typed, so the form can name it. */
export function projectIds(text: string): string[] {
  return pieces(text, ANY_SPACE, (p) => (PROJECT_ID_RE.test(p.toLowerCase()) ? p.toLowerCase() : p));
}

/** A bare id (dashed or not), a peek link's `p=` (pages field), or the 32 hex digits ending
 *  a link's last path segment; a link in the wrong field, or anything else, is kept as
 *  typed so the form names it. Lower-case without dashes; the server stores it dashed. */
function pageStoreId(piece: string, inPages: boolean): string {
  if (!piece.includes("/")) return bareId(piece) || piece;
  const page = inPages ? /[?&]p=([^&#]*)/.exec(piece)?.[1] : undefined;
  if (page !== undefined) return bareId(page) || piece;
  if (inPages ? isDatabaseLink(piece) : isPageLink(piece)) return piece;
  // The id is the whole segment, or what follows the title's last `-`.
  const segment = (piece.split(/[?#]/)[0] ?? "").replace(/\/+$/, "").split("/").pop() ?? "";
  return /(?:^|-)([0-9a-f]{32})$/.exec(segment.toLowerCase())?.[1] ?? piece;
}

/** A page store id with or without dashes as its 32 lower-case hex digits, or "". */
function bareId(text: string): string {
  const hexes = text.toLowerCase().replace(/-/g, "");
  return PAGE_ID_RE.test(hexes) ? hexes : "";
}

/** A link to a database's view: a `v=` and no `p=`. */
function isDatabaseLink(piece: string): boolean {
  return /[?&]v=/.test(piece) && !/[?&]p=/.test(piece);
}

/** A peek link to a page from its parent page: a `p=` and no `v=`. */
function isPageLink(piece: string): boolean {
  return /[?&]p=/.test(piece) && !/[?&]v=/.test(piece);
}

/** Page ids; a peek link gives the page it opens. */
export function pageIds(text: string): string[] {
  return pieces(text, ANY_SPACE, (p) => pageStoreId(p, true));
}

/** Database ids; a peek link gives its database, never the page it opens. */
export function databaseIds(text: string): string[] {
  return pieces(text, ANY_SPACE, (p) => pageStoreId(p, false));
}

/** Zoom meeting ids with the spaces they are shown with dropped (`812 3456 7890`).
 *  Any other piece is kept as typed, so the form can name it. */
export function meetingIds(text: string): string[] {
  return pieces(text, LINES, (p) => {
    const digits = p.replace(/\s+/g, "");
    return /^[0-9]{1,12}$/.test(digits) ? digits : p.trim();
  });
}

/** Meeting ids' problems. Spaced digits left whole are too long for one id; 18 or more
 *  of them (two ids of at least 9) are two ids on one line. */
function zoomProblems(ids: string[]): string[] {
  const joined = ids.filter((id) => /\s/.test(id) && /^[0-9\s]+$/.test(id) && id.replace(/\s/g, "").length >= 18);
  const rest = ids.filter((id) => !joined.includes(id));
  // Only joined runs typed: there are ids, they are just on one line.
  const problems =
    joined.length > 0 && rest.length === 0
      ? []
      : idProblems(rest, MEETING_ID_RE, "meeting id", "a meeting id (9-12 digits)");
  if (joined.length > 0) problems.push(`Put one meeting id per line, or comma-separated: ${joined.join("; ")}.`);
  return problems;
}

// A slack channel's id, and the links that name one (server/knowledge/domain/slack.py).
const CHANNEL_ID_RE = /^C[A-Z0-9]{6,20}$/;
// A private source's channel id also starts with G (PRIVATE_CHANNEL_ID_RE there).
const PRIVATE_CHANNEL_ID_RE = /^[CG][A-Z0-9]{6,20}$/;
const ARCHIVES_RE = /^https:\/\/[a-z0-9][a-z0-9-]*(?:\.[a-z0-9-]+)*\.slack\.com\/archives\/(C[A-Za-z0-9]{6,20})\/?$/i;
const CLIENT_RE = /^https:\/\/app\.slack\.com\/client\/T[A-Za-z0-9]{6,20}\/(C[A-Za-z0-9]{6,20})\/?$/i;
// A message's link: its `p` and 16 digits, or a reply's `thread_ts`.
const MESSAGE_LINK_RE = /\/p\d{16}|thread_ts=/;
/** A slack source's channels: the server's MAX_SLACK_CHANNELS. */
export const MAX_SLACK_CHANNELS = 50;

/** How many channels a slack form may name: the follow item, when Follow channels is on,
 *  takes one of the MAX_SLACK_CHANNELS items, as the server counts it. */
export function slackChannelCap(follow: boolean): number {
  return MAX_SLACK_CHANNELS - (follow ? 1 : 0);
}
/** A follow item's patterns in each of its lists, and one pattern: the server's
 *  MAX_FOLLOW_GLOBS and _GLOB_RE (MAX_GLOB_CHARS characters at most). */
export const MAX_FOLLOW_GLOBS = 20;
export const FOLLOW_GLOB_RE = /^[a-z0-9_*?-]{1,100}$/;
/** The channels one update confirms: the server's MAX_CONFIRM_CHANNELS. */
export const MAX_CONFIRM_CHANNELS = 100;
/** The channels the waiting list and the confirm dialog show a page. */
export const CHANNEL_PAGE = 50;

/** The patterns typed one a line, as the server stores them: trimmed, lower-cased, each
 *  once, empty lines left out. */
export function followPatterns(text: string): string[] {
  return [
    ...new Set(
      text
        .split(/\r?\n/)
        .map((line) => line.trim().toLowerCase())
        .filter(Boolean),
    ),
  ];
}

/** A follow item of the patterns typed. */
export function followItem(include: string, exclude: string): { type: "follow"; include: string[]; exclude: string[] } {
  return { type: "follow", include: followPatterns(include), exclude: followPatterns(exclude) };
}

/** What the server would refuse in one list of patterns, each line named by its number. */
function patternListProblems(label: string, text: string): string[] {
  const problems: string[] = [];
  text.split(/\r?\n/).forEach((line, index) => {
    const pattern = line.trim().toLowerCase();
    if (!pattern || FOLLOW_GLOB_RE.test(pattern)) return;
    problems.push(
      pattern.length > 100
        ? `${label}, line ${index + 1}: at most 100 characters.`
        : `${label}, line ${index + 1}: use a-z, 0-9, -, _, * and ?.`,
    );
  });
  if (followPatterns(text).length > MAX_FOLLOW_GLOBS) problems.push(`${label}: at most ${MAX_FOLLOW_GLOBS} patterns.`);
  return problems;
}

/** What the server would refuse in a follow item's patterns; [] when it takes them. */
export function followPatternProblems(include: string, exclude: string): string[] {
  return [...patternListProblems("Include", include), ...patternListProblems("Exclude", exclude)];
}

/** A source's follow item from its items: its patterns, or null without one. */
export function storedFollowItem(items: readonly Record<string, unknown>[] | undefined): {
  include: string[];
  exclude: string[];
} | null {
  const item = (items ?? []).find((i) => i.type === "follow");
  if (!item) return null;
  const list = (v: unknown) => (Array.isArray(v) ? v.filter((x): x is string => typeof x === "string") : []);
  return { include: list(item.include), exclude: list(item.exclude) };
}

/** Whether a slack form follows channels by name and names none, so its add needs no
 *  statement: nothing of a followed channel is read before its notice is confirmed. */
export function slackFollowOnly(f: SourceForm): boolean {
  return f.kind === "slack" && f.follow && slackChannelIds(f.channels).length === 0;
}

/** The `follow` states of the channels the waiting list shows, and is shown for. */
export const WAITING_STATES: readonly string[] = ["pending_notice"];

/** The waiting list's heading in a source's details, which the form, the work list and the
 *  CLI's words name. */
export const WAITING_HEADING = "Channels waiting for their notice";

/** How to settle a waiting channel without reading it, wherever waiting channels are
 *  listed. */
export const SETTLE_WITHOUT_READING =
  "Not to be read? Remove the app from the channel (it leaves this list after two syncs, nothing read), or add an exclude pattern.";

/** A source's channels waiting for their notice, the longest waiting first. */
export function waitingChannels(source: Pick<KnowledgeSource, "channels">): KnowledgeSourceChannel[] {
  return (source.channels ?? [])
    .filter((c) => WAITING_STATES.includes(c.follow ?? ""))
    .sort((a, b) => (a.pending_since ?? "").localeCompare(b.pending_since ?? "") || a.name.localeCompare(b.name));
}

/** A Slack row's note of the channels waiting for their notice; "" when none waits. */
export function waitingNote(source: Pick<KnowledgeSource, "kind" | "follow">): string {
  const n = source.kind === "slack" ? (source.follow?.pending ?? 0) : 0;
  return n > 0 ? `${fmtInt(n)} waiting` : "";
}

/** The count a reader below the place's administrator is shown of the waiting channels. */
export function waitingCountLine(n: number): string {
  return n === 1
    ? "1 channel waits for an admin to confirm its notice."
    : `${fmtInt(n)} channels wait for an admin to confirm their notice.`;
}
/** The most days of earlier threads a slack source reads: the server's MAX_BACKFILL_DAYS. */
export const MAX_BACKFILL_DAYS = 3650;
/** A slack form's backfill window refused: outside 0 to MAX_BACKFILL_DAYS. */
export const BACKFILL_PROBLEM = `Read back 0 to ${MAX_BACKFILL_DAYS.toLocaleString("en-US")} days.`;

/** Whether a typed backfill window is a whole number of days from 0 to MAX_BACKFILL_DAYS. */
export function backfillDaysValid(days: string): boolean {
  const d = days.trim();
  return /^\d+$/.test(d) && Number(d) <= MAX_BACKFILL_DAYS;
}

/** The channel ids in what was typed, one per non-empty line: an id upper-cased, or the
 *  channel of an `…slack.com/archives/C…` or `app.slack.com/client/T…/C…` link. A message
 *  link, or anything else, is kept as typed so `configProblems` names it. Duplicates are
 *  dropped, the order kept. A private source (`priv`) also takes a `G` id. */
export function slackChannelIds(text: string, priv = false): string[] {
  const id = priv ? PRIVATE_CHANNEL_ID_RE : CHANNEL_ID_RE;
  return pieces(text, /[\r\n]+/, (line) => {
    const p = line.trim();
    if (!p || MESSAGE_LINK_RE.test(p)) return p;
    if (id.test(p.toUpperCase()) && !p.includes("/")) return p.toUpperCase();
    const linked = ARCHIVES_RE.exec(p)?.[1] ?? CLIENT_RE.exec(p)?.[1];
    return linked ? linked.toUpperCase() : p;
  });
}

/** What keeps a slack form's channels, follow patterns and window from being checked: a
 *  source with Follow channels on may name no channel, and its follow item takes one of
 *  the MAX_SLACK_CHANNELS items, as the server counts it. */
function slackProblems(f: SourceForm): string[] {
  const priv = f.privateChannels !== "";
  const ids = slackChannelIds(f.channels, priv);
  const problems = ids.length === 0 && !f.follow ? ["Add at least one channel."] : [];
  if (f.follow) problems.push(...followPatternProblems(f.followInclude, f.followExclude));
  const cap = slackChannelCap(f.follow);
  if (ids.length > cap) {
    problems.push(f.follow ? `At most ${cap} channels beside the follow item.` : `At most ${cap} channels.`);
  }
  for (const line of ids.filter((id) => !(priv ? PRIVATE_CHANNEL_ID_RE : CHANNEL_ID_RE).test(id))) {
    problems.push(
      MESSAGE_LINK_RE.test(line)
        ? `${line}: a message link; link the channel (…/archives/C…), or exclude the thread with an exclusion rule`
        : `Not a ${priv ? "" : "public "}channel link or id: ${line}`,
    );
  }
  if (!backfillDaysValid(f.backfillDays)) problems.push(BACKFILL_PROBLEM);
  return problems;
}

export function normalisedName(name: string): string {
  return name.trim().toLowerCase();
}

/** A list of ids: at least one, at most MAX_IDS, each matching `re`. */
function idProblems(ids: string[], re: RegExp, what: string, notOne: string): string[] {
  if (ids.length === 0) return [`Add at least one ${what}.`];
  const problems = ids.length > MAX_IDS ? [`At most ${MAX_IDS} ${what}s.`] : [];
  const bad = ids.filter((id) => !re.test(id));
  if (bad.length > 0) problems.push(`Not ${notOne}: ${bad.join(", ")}.`);
  return problems;
}

function isHttpsLink(link: string): boolean {
  try {
    const url = new URL(link);
    return url.protocol === "https:" && url.hostname !== "";
  } catch {
    return false;
  }
}

/** Pasted content links, as the add form and the item editor both check them: no more
 *  links than the kind's item cap, and each a complete https address. */
export function sourceLinkProblems(kind: string, links: string[]): string[] {
  const max = kind === "gdrive" ? MAX_GDRIVE_ITEMS : kind === "slack" ? MAX_SLACK_CHANNELS : MAX_IDS;
  const problems = links.length > max ? [`Use at most ${max} links.`] : [];
  if (links.some((link) => !isHttpsLink(link))) problems.push("Use complete https links, one per line.");
  return problems;
}

function configProblems(f: SourceForm): string[] {
  if (f.kind === "slack") return slackProblems(f);
  if (f.inputMode === "links" && f.kind !== "recording") {
    const links = sourceLinks(f.links);
    const problems = links.length ? [] : ["Paste at least one content link."];
    problems.push(...sourceLinkProblems(f.kind, links));
    if (f.kind === "gdrive" && !f.include.length) problems.push("Pick at least one file kind.");
    return problems;
  }
  switch (f.kind) {
    case "gdrive": {
      const problems = idProblems(folderIds(f.folders), FOLDER_ID_RE, "folder", "a folder id");
      if (f.include.length === 0) problems.push("Pick at least one file kind.");
      return problems;
    }
    case "linear":
      return idProblems(projectIds(f.projects), PROJECT_ID_RE, "project", "a project id (a UUID)");
    case "notion": {
      const pages = pageIds(f.pages);
      const databases = databaseIds(f.databases);
      const all = [...pages, ...databases];
      if (all.length === 0) return ["Add at least one page or database."];
      const problems = all.length > MAX_IDS ? [`At most ${MAX_IDS} pages and databases in all.`] : [];
      const linked = pages.filter(isDatabaseLink);
      if (linked.length > 0) problems.push(`Paste a database link under Databases: ${linked.join(", ")}.`);
      const pageLinks = databases.filter(isPageLink);
      if (pageLinks.length > 0) problems.push(`Paste a page link under Pages: ${pageLinks.join(", ")}.`);
      const bad = all.filter((id) => !PAGE_ID_RE.test(id) && !linked.includes(id) && !pageLinks.includes(id));
      if (bad.length > 0) problems.push(`Not an id (32 hex digits): ${bad.join(", ")}.`);
      return problems;
    }
    case "recording":
      return zoomProblems(meetingIds(f.meetings));
  }
}

/** What is wrong with a source's name as typed; "" when the server takes it as
 *  `normalisedName` sends it. */
export function sourceNameProblem(name: string): string {
  return NAME_RE.test(normalisedName(name))
    ? ""
    : "Name: 2-32 lower-case letters, digits, - or _, starting with a letter.";
}

/** What keeps the form from being checked, one line each; [] when it can be. */
export function sourceFormProblems(f: SourceForm): string[] {
  const problems: string[] = [];
  const name = sourceNameProblem(f.name);
  if (name) problems.push(name);
  problems.push(...configProblems(f));
  const credential = f.credential.trim();
  if (f.credentialMode === "shared" && !credential) problems.push(KIND_FORM[f.kind].noCredential);
  else if (f.kind === "slack" && !credential.startsWith("xoxb-"))
    problems.push("Paste a bot token: it starts with xoxb-.");
  if (formRetention(f)) {
    const days = retentionDaysProblem(f.retentionDays);
    if (days) problems.push(days);
  }
  return problems;
}

/** Whether the add form sends a retention: Delete automatically is on, the credential is
 *  shared and the kind takes it. */
function formRetention(f: SourceForm): boolean {
  return f.retentionOn && f.credentialMode === "shared" && RETENTION_KINDS.includes(f.kind);
}

/** Whether the add form turns on deleting what Zoom deleted: a shared recording source. */
export function formFollowStore(f: SourceForm): boolean {
  return f.followStore && f.credentialMode === "shared" && f.kind === "recording";
}

/** The retention an add sends, or null for none: notion and linear name `all`, which the
 *  server needs there; gdrive names the scope picked; a recording source takes no scope,
 *  and names `follow_store` when it deletes what Zoom deleted. */
function addRetention(
  f: SourceForm,
): { retention_days?: number; retention_scope?: "discussions" | "all"; follow_store?: true } | null {
  const follow = formFollowStore(f) ? { follow_store: true as const } : {};
  if (!formRetention(f)) return formFollowStore(f) ? follow : null;
  const retention_days = Number(f.retentionDays.trim());
  if (allDocumentsOnly(f.kind)) return { retention_days, retention_scope: "all" };
  return f.kind === "gdrive" ? { retention_days, retention_scope: f.retentionScope } : { retention_days, ...follow };
}

/** The chosen kind's config, in the keys the server reads for it. */
function sourceConfig(f: SourceForm): Record<string, unknown> {
  switch (f.kind) {
    case "gdrive":
      return { folder_ids: folderIds(f.folders), include: [...f.include] };
    case "linear":
      return { project_ids: projectIds(f.projects) };
    case "notion":
      return { page_ids: pageIds(f.pages), database_ids: databaseIds(f.databases) };
    case "recording":
      return { provider: "zoom", ids: meetingIds(f.meetings) };
    case "slack":
      // A slack source takes items, never config: `sourceAddBody` sends them.
      return {};
  }
}

/** Whether anything but the kind was typed, so the problems list can wait. */
export function sourceFormTouched(f: SourceForm): boolean {
  return [
    f.name,
    f.links,
    f.folders,
    f.projects,
    f.pages,
    f.databases,
    f.meetings,
    f.channels,
    f.followInclude,
    f.followExclude,
    f.credential,
  ].some((v) => v !== "");
}

/** Preserve each selected address; the server resolves and checks its provider and type. */
export function sourceLinks(text: string): string[] {
  return [...new Set(text.split(/\s+/).filter(Boolean))];
}

/** A shared add's `kind_options`: the author tags chosen and, on gdrive, the comments ticked;
 *  none when both take the kind's default. */
function addKindOptions(f: SourceForm): { kind_options?: KnowledgeSourceKindOptions } {
  const options: KnowledgeSourceKindOptions = {
    ...authorTagsBody(f.authorTags).kind_options,
    ...(f.kind === "gdrive" && f.comments ? { include_comments: true } : {}),
  };
  return Object.keys(options).length ? { kind_options: options } : {};
}

/** A slack add's `kind_options`: the author tags chosen and the private channels' access,
 *  with the audience statement for namespace access; none for public channels and the
 *  kind's default tags. */
function slackKindOptions(f: SourceForm): { kind_options?: KnowledgeSourceKindOptions } {
  const options: KnowledgeSourceKindOptions = {
    ...authorTagsBody(f.authorTags).kind_options,
    ...(f.privateChannels ? { private_channels: { access: f.privateChannels } } : {}),
    ...(f.privateChannels === "namespace" && f.audienceAttested ? { audience_attested: true } : {}),
  };
  return Object.keys(options).length ? { kind_options: options } : {};
}

export function sourceAddBody(org: string, namespace: string, f: SourceForm, dryRun: boolean) {
  const retention = addRetention(f);
  // A slack source: its channels as items, the bare token, the window and the person's
  // statement; the contact is the form's alone.
  if (f.kind === "slack")
    return {
      org,
      namespace,
      name: normalisedName(f.name),
      kind: f.kind,
      items: [
        ...slackChannelIds(f.channels, f.privateChannels !== "").map((id) => ({ type: "channel", id })),
        ...(f.follow ? [followItem(f.followInclude, f.followExclude)] : []),
      ],
      credential: f.credential.trim(),
      backfill_days: Number(f.backfillDays.trim()),
      members_notified: f.membersNotified,
      ...(f.mineDecisions ? {} : { mine_decisions: false }),
      ...(f.repo ? { repo: f.repo } : {}),
      ...slackKindOptions(f),
      dry_run: dryRun,
    };
  return {
    org,
    namespace,
    name: normalisedName(f.name),
    kind: f.kind,
    ...(f.inputMode === "links" && f.kind !== "recording"
      ? { links: sourceLinks(f.links), ...(f.kind === "gdrive" ? { include: [...f.include] } : {}) }
      : { config: sourceConfig(f) }),
    ...(f.credentialMode === "connected"
      ? { credential_mode: "connected" as const }
      : // On is the server's default, so only off is sent; no repository is its default too.
        {
          credential: f.credential.trim(),
          ...(f.mineDecisions ? {} : { mine_decisions: false }),
          ...(f.repo ? { repo: f.repo } : {}),
          ...addKindOptions(f),
          ...(retention ? { retention } : {}),
        }),
    ...(f.kind === "recording" ? { recording_links: f.recordingLinks } : {}),
    dry_run: dryRun,
  };
}

/** A fingerprint of everything the check read: Add stays off until the form it would
 *  send is the one that passed. */
export function sourceFormFingerprint(f: SourceForm): string {
  // Neither the statement, the links switch nor the source's options are what was checked:
  // changing them keeps the check. A slack source's private access is: the check reads
  // other scopes and channels for it, and its notice names who finds the copies.
  const {
    members_notified: _,
    recording_links: __,
    kind_options: ___,
    ...checked
  } = sourceAddBody("", "", f, true) as Record<string, unknown>;
  return JSON.stringify(f.kind === "slack" ? { ...checked, private_channels: f.privateChannels } : checked);
}

/** `next` with the members' statement cleared when what it was given for changed: the
 *  channels, the window, the credential or the contact the notice carries. */
export function slackFormChange(prev: SourceForm, next: SourceForm): SourceForm {
  const moved = sourceFormFingerprint(prev) !== sourceFormFingerprint(next) || prev.contact !== next.contact;
  return moved && next.membersNotified ? { ...next, membersNotified: false } : next;
}

/** Channels by name for a sentence: "#design", "#design and #eng", "#design, #eng and
 *  #ops", and from four on "#design, #eng and 2 more channels". A channel with no name
 *  yet is its id. */
export function channelPhrase(names: readonly string[]): string {
  const shown = names.map((n) => (/^C[A-Z0-9]+$/.test(n) || n.startsWith("#") ? n : `#${n}`));
  if (shown.length <= 1) return shown[0] ?? "";
  if (shown.length <= 3) return `${shown.slice(0, -1).join(", ")} and ${shown[shown.length - 1]}`;
  return `${shown[0]}, ${shown[1]} and ${shown.length - 2} more channels`;
}

/** The read window in words. */
export function windowPhrase(days: number): string {
  if (days === 0) return "from now on";
  return days === 1
    ? "including threads started in the last day"
    : `including threads started in the last ${days} days`;
}

/** The members' statement as its checkbox says it. */
export function attestationLabel(names: readonly string[], days: number, again = false): string {
  const these = names.length === 1 ? "this channel" : "these channels";
  return `I've told the members of ${channelPhrase(names)} that Loom reads ${these}${again ? " again" : ""}${days ? ", " : " "}${windowPhrase(days)}`;
}

/** The notice to post, with the contact the form holds appended; the contact is never sent. */
export function noticeWithContact(notice: string, contact: string): string {
  const to = contact.trim();
  return to ? `${notice} You can also write to ${to}.` : notice;
}

/** A channel's status in short words (the server's `_STATUS_WORDS`). */
export const CHANNEL_SHORT: Record<string, string> = {
  ok: "readable",
  channel_private: "private",
  channel_external: "shared with another organisation",
  archived: "archived",
  not_in_channel: "the app is not in it",
  channel_not_found: "deleted in Slack",
};

/** A channel as a line names it: "#design", else its id. */
export function channelName(c: Pick<KnowledgeSourceChannel, "id" | "name">): string {
  return c.name ? `#${c.name}` : c.id;
}

/** A channel with its id: "#design (C0123ABCD)", or the id alone before it has a name. */
export function channelLabel(c: Pick<KnowledgeSourceChannel, "id" | "name">): string {
  return c.name ? `#${c.name} (${c.id})` : c.id;
}

/** A refused slack check or add, one line per failure: each channel the server named,
 *  else the token's refusal by its reason. Null for an error that is not a slack refusal's
 *  shape, which the caller words as any other. */
export function slackRefusalLines(error: unknown): string[] | null {
  if (!error || typeof error !== "object" || !("detail" in error)) return null;
  const detail = (error as { detail: Record<string, unknown> }).detail ?? {};
  const bot = typeof detail.bot_name === "string" ? detail.bot_name : "";
  const channels = Array.isArray(detail.channels) ? detail.channels : [];
  if (channels.length > 0)
    return channels.map((raw) => {
      const c = (raw ?? {}) as Record<string, unknown>;
      const id = String(c.id ?? "");
      const label = typeof c.name === "string" && c.name ? `#${c.name}` : id;
      switch (c.reason ?? c.status) {
        case "not_in_channel":
          return bot
            ? `The app is not in ${label}. Invite it with /invite @${bot}, then check again.`
            : `Invite the app to ${label}, then check again.`;
        case "channel_private":
          return `${label} is private. Loom reads public channels only.`;
        case "channel_external":
          return `${label} is shared with another organisation. Loom does not read shared channels.`;
        case "channel_not_found":
          return `${id} is not a channel of this workspace.`;
        case "archived":
          return `${label} is archived. There is nothing new to read.`;
        default:
          return `${label}: ${String(c.reason ?? c.status ?? "")}`;
      }
    });
  const scope = typeof detail.scope === "string" ? detail.scope : "";
  switch (detail.reason) {
    case "scope_refused":
      return [`This token can read or change more than Loom allows (${scope}). Create a token without that scope.`];
    case "scope_missing":
      return [`This token lacks ${scope}. Add it to the app and reinstall it.`];
    case "scopes_unknown":
      return ["Slack did not say which scopes this token holds, so Loom cannot accept it."];
    case "org_install":
      return ["The app is installed for a whole Enterprise org. Install it in one workspace."];
    case "rotating_token":
      return ["Token rotation is on for this app. Turn it off, reinstall, and paste the new xoxb- token."];
    case "not_a_bot_token":
      return ["Paste the app's bot token: it starts with xoxb-."];
    case "other_workspace":
      return ["This token belongs to another Slack workspace than the source's."];
    case "rate_limited": {
      const wait = Number(detail.retry_after_s);
      return [`Slack limited the requests. Check again ${wait > 0 ? `in ${wait} s` : "in a minute"}.`];
    }
    default:
      return null;
  }
}

/** What a token without the scopes that name people cannot do; "" when it has them. */
export function missingScopeLine(probe: Pick<KnowledgeSourceProbe, "participants" | "missing_scope">): string {
  if (probe.participants !== "unavailable") return "";
  if (probe.missing_scope === "users:read")
    return "Without users:read, threads show member IDs instead of names, and people cannot be found by name or email.";
  if (probe.missing_scope === "users:read.email")
    return "Without users:read.email, people cannot be found by email address.";
  if (probe.missing_scope?.startsWith("meeting:"))
    return `Without ${probe.missing_scope}, meetings are stored with no participants.`;
  return "";
}

/** A slack source's channel items as the list answered them; from its items, with no
 *  name and status `ok`, when the answer carries none. The channels its follow item found
 *  are left out: Remove and Read again do not apply to them. */
export function slackChannelsOf(source: Pick<KnowledgeSource, "channels" | "items">): KnowledgeSourceChannel[] {
  if (source.channels?.length) return source.channels.filter((c) => !c.follow);
  return (source.items ?? [])
    .filter((item) => item.type === "channel")
    .map((item) => ({
      id: String(item.id ?? ""),
      name: "",
      status: "ok",
      read_from: String(item.read_from ?? ""),
    }));
}

/** A slack source's row: how many channel items it reads. */
export function slackRowLine(source: Pick<KnowledgeSource, "channels" | "items">): string {
  const n = slackChannelsOf(source).length;
  return n === 1 ? "1 channel" : `${n} channels`;
}

/** What a channel's status means for its threads, worded for what is true while the
 *  removal runs (a turn removes up to 500 threads, and a held thread waits for its hold's
 *  end); "" for `ok`. A status of a later build is named as it is. */
export function channelStatusWords(status: string, name: string): string {
  const c = name.startsWith("#") || /^C[A-Z0-9]+$/.test(name) ? name : `#${name}`;
  switch (status) {
    case "ok":
      return "";
    case "channel_private":
      return `${c} became private. Loom removes the threads it read from it and reads it no more.`;
    case "channel_external":
      return `${c} is now shared with another organisation. Loom removes the threads it read from it and reads it no more.`;
    case "archived":
      return `${c} is archived. Its threads stay, and nothing new is read.`;
    case "not_in_channel":
      return `The app was removed from ${c}. Nothing was deleted. Invite it back, then read the channel again.`;
    case "channel_not_found":
      return `${c} was deleted in Slack. Loom removes the threads it read from it.`;
    default:
      return `${c}: ${status}`;
  }
}

/** Whether Read again serves a channel: one that became private or shared, or that the
 *  app left. Not an archived one, which the server refuses, nor a deleted one, which has
 *  nothing to read and is removed from the source instead. */
export function canReadAgain(status: string): boolean {
  return ["channel_private", "channel_external", "not_in_channel"].includes(status);
}

/** Past this a Slack source is behind Slack's deletions and edits (`LoomSlackFollowBehind`). */
export const SLACK_BEHIND_MS = 26 * 3600 * 1000;

/** How far a Slack source follows Slack's deletions and edits: the older of its walk's and
 *  its recent reply round's times, a warning past `SLACK_BEHIND_MS`; null while either is
 *  empty. */
export function slackFollowLine(
  sync: Pick<KnowledgeSourceSync, "slack_changes_reflected_at" | "slack_reply_edits_reflected_at">,
  now: number = Date.now(),
): { text: string; behind: boolean } | null {
  const times = [sync.slack_changes_reflected_at, sync.slack_reply_edits_reflected_at];
  const parsed = times.map((t) => ({ t: t ?? "", at: parseChTime(t) }));
  if (parsed.some((p) => !p.at)) return null;
  const oldest = parsed.reduce((a, b) => (b.at!.getTime() < a.at!.getTime() ? b : a));
  const when = listTimeTitle(oldest.t);
  if (now - oldest.at!.getTime() > SLACK_BEHIND_MS)
    return { text: `Behind: messages deleted or edited in Slack since ${when} may still show in Loom.`, behind: true };
  return { text: `Messages deleted or edited in Slack are reflected up to ${when}.`, behind: false };
}

// One formatter for every rate the dashboard prints: two significant digits, so a
// documented 50 a minute reads 0.83, not 0.8333333333333334.
const RPS = new Intl.NumberFormat(undefined, { maximumSignificantDigits: 2 });

/** A rate in requests a second, as every surface prints it. */
export function rpsWords(n: number): string {
  return `${RPS.format(n)} req/s`;
}

// The server's bounds on a declared rate (`rate_budget.RPS_MIN`, `RPS_MAX`), which also
// caps a burst.
const RPS_MIN = 0.01;
const RPS_MAX = 10_000;
// The longest the requests of a declared rate hold its budget back
// (`rate_budget.HOLD_MAX_S`): a burst is at most this many seconds of requests at the
// lowest rate it shapes.
const HOLD_MAX_S = 100;

/** The declared rate's field, in both forms that set it. An assigned source's worker sends
 *  its requests itself, outside Loom's budget, so its form says the rate is only stored. */
export const RATE_WORDS = {
  label: "Declared rate (requests a second)",
  hint: "For each kind of request the source sends. Empty: each runs at the upstream's documented rate.",
  assignedHint:
    "Stored with the source and shown in its details. Its worker sends its own requests, which this rate does not pace.",
  wrong: "A rate of at least 0.01 and at most 10,000.",
} as const;

/** A declared rate as a field holds it: null for an empty field, NaN for one that is no
 *  rate the server takes (0.01 to 10,000; a burst at least 1). */
export function rpsOf(text: string, least = RPS_MIN): number | null {
  const t = text.trim();
  if (!t) return null;
  const n = Number(t);
  return Number.isFinite(n) && n >= least && n <= RPS_MAX ? n : Number.NaN;
}

/** The largest burst the declared `rates` take, as the server bounds it
 *  (`rate_budget.burst_max`, rounded to a millionth); 0 for none. */
export function burstMax(rates: readonly number[]): number {
  return rates.length ? Math.round(HOLD_MAX_S * Math.min(...rates) * 1e6) / 1e6 : 0;
}

// A bound to a millionth, as the server computes it: fewer digits could show one it refuses.
const bound = (n: number) => n.toLocaleString("en-US", { maximumFractionDigits: 6 });

/** Why a burst of `cap` at most is all its rate takes, as a burst field shows it. */
export function burstLong(cap: number): string {
  return `At most ${bound(cap)} at this rate, so a later change of the rate waits ${HOLD_MAX_S} seconds at most.`;
}

/** Why a stored burst of `burst` needs a higher rate, as a rate field that keeps the burst
 *  shows it. */
export function rateLowForBurst(burst: number): string {
  return `At least ${bound(burst / HOLD_MAX_S)} with the stored burst of ${bound(burst)}, so a later change of the rate waits ${HOLD_MAX_S} seconds at most.`;
}

/** A source's budget as its Rate column shows it: `lead` before a time the column draws
 *  as a list time, else `text`, with a tip that names its limit. "—" with no rate
 *  recorded. The limit is an admin's declared rate or the upstream's documented one, which
 *  the budget does not tell apart, so the tip calls it neither. */
export function rateWords(rate: KnowledgeSourceRate | null | undefined): {
  text: string;
  lead?: string;
  time?: string;
  tip: string;
} {
  if (!rate || rate.state === "unknown") return { text: "—", tip: "" };
  const declared = rate.declared_rps;
  const tip = [
    declared !== null ? `Limit ${rpsWords(declared)}` : "No declared or documented limit",
    rate.learned_rps !== null ? `learned ${rpsWords(rate.learned_rps)} from rate limits` : "",
    rate.rate_rps !== null ? `now ${rpsWords(rate.rate_rps)}` : "",
  ]
    .filter(Boolean)
    .join("; ");
  if (rate.state === "paused" && parseChTime(rate.paused_until))
    return {
      text: `Paused until ${listTimeTitle(rate.paused_until)}`,
      lead: "Paused until",
      time: rate.paused_until,
      tip,
    };
  if (rate.state === "throttled") return { text: `Throttled · ${rate.rate_limited_24h} in 24 h`, tip };
  const known = rate.learned_rps ?? declared;
  if (known !== null) return { text: rpsWords(known), tip };
  if (rate.rate_rps !== null) return { text: `${rpsWords(rate.rate_rps)} (not declared)`, tip };
  return { text: "—", tip };
}

/** When a rate-limited source's next request goes out; "" unless that is ahead. */
export function rateLimitLine(
  sync: Pick<KnowledgeSourceSync, "status" | "paused_until">,
  now: number = Date.now(),
): string {
  const until = parseChTime(sync.paused_until);
  if (sync.status !== "rate_limited" || !until || until.getTime() <= now) return "";
  return `Rate limited; continues at ${listTimeTitle(sync.paused_until)} (${relativeTime(sync.paused_until)}).`;
}

/** Whether a Slack source's row shows its raw error: not the one a channel the app left
 *  failed the turn with (`not_in_channel: #design`), which the row's channel line already
 *  says. Any other error is shown. */
export function slackErrorShown(
  sync: Pick<KnowledgeSourceSync, "error">,
  channels: readonly Pick<KnowledgeSourceChannel, "id" | "name" | "status">[],
): boolean {
  return !channels.some((c) => c.status === "not_in_channel" && sync.error === `not_in_channel: #${c.name || c.id}`);
}

/** The words a source form shows for each field it sends that an older server may not
 *  apply. */
export const SOURCE_FIELD_LABELS: Readonly<Record<string, string>> = {
  repo: "the repository",
  members_notified: "the statement that members were told",
  recording_links: "recording links",
  retention: "retention",
  optout_reaction: "the opt-out reaction",
  read_again: "reading the channel again",
  add_links: "the links to add",
  remove_items: "the items to remove",
  mine_decisions: MINE_DECISIONS_LABEL,
  backfill_days: "the days of earlier threads to read",
  include: "the file kinds to pull",
  kind_options: "the source's options",
  archived_on: "the archive date",
  preferred_sources: "the preferred sources",
  secret_policy: "the secret policy",
  secret_allow_patterns: "the allow patterns",
};

/** The secret policies a namespace admin picks from, in the order the dialog lists them. */
export const SECRET_POLICY_OPTIONS = [
  { value: "", label: "Deployment default", hint: "The policy the deployment sets for every source." },
  { value: "redact", label: "Mask", hint: "The value is replaced with [secret removed: kind]." },
  {
    value: "hold",
    label: "Hold apart",
    hint: "The value is kept sealed apart behind a placeholder, out of search and fetch.",
  },
  { value: "refuse", label: "Refuse the document", hint: "A document that holds one is not stored." },
] as const;

/** The allow patterns a textarea holds: one per line, blank lines dropped. */
export function allowPatterns(text: string): string[] {
  return text
    .split("\n")
    .map((line) => line.trim())
    .filter(Boolean);
}

/** An add's words: it sends the mining switch only to turn mining off. */
export const SOURCE_ADD_LABELS: Readonly<Record<string, string>> = {
  ...SOURCE_FIELD_LABELS,
  mine_decisions: "decision mining off",
};

/** The next step after an add stored without the field: the source exists, so adding it
 *  again answers 409. A field no dashboard control sets on every source that exists (the
 *  repository, the members' statement, the mining switch, the days of earlier threads, the
 *  file kinds) has none: its line ends at what the source lacks. */
export const SOURCE_FIELD_THEN: Readonly<Partial<Record<string, string>>> = {
  recording_links: "Turn recording links on once every replica runs this build.",
  retention: "Open Privacy and retention… after the upgrade.",
  kind_options: "Set the source's options in Edit items after the upgrade.",
};

/** The keys every add carries, which any server reads: where the source goes, its name and
 *  kind, how it reads (a credential or the person's connection), what it reads, and
 *  whether the add is a check. */
const SOURCE_ADD_FRAME: ReadonlySet<string> = new Set([
  "org",
  "namespace",
  "name",
  "kind",
  "credential",
  "credential_mode",
  "items",
  "links",
  "config",
  "dry_run",
]);

/** The fields of an add that an older server may store the source without: every field of
 *  the body `sourceAddBody` builds beside its frame. Recording links sent off are not
 *  counted: off is the server's default, so the source stands as asked without them. */
export function sourceAddSent(f: SourceForm): string[] {
  const body: Record<string, unknown> = sourceAddBody("", "", f, false);
  return Object.keys(body).filter((k) => !SOURCE_ADD_FRAME.has(k) && !(k === "recording_links" && body[k] === false));
}

/** The add form's Recording links switch: its label and its help. */
export const RECORDING_LINKS_LABEL = "Recording links";
export const RECORDING_LINKS_HELP =
  "Citations carry each meeting's Zoom share link with no passcode, which agents may paste. Zoom's sharing settings decide who can open it. People outside your Zoom account may be asked for the recording's passcode. The link opens the recording at its start.";

/** A Zoom transcript's row and turn list when its source's recording links are off. */
export const RECORDING_LINKS_OFF = "No link: recording links are off for this source";

/** Under a Zoom recording's link. */
export const ZOOM_PASSCODE_LINE = "People outside the host's Zoom account may be asked for the recording's passcode.";

/** The line a recording source whose credential cannot read participants shows, naming
 *  the scope to add. */
export function participantsUnavailableLine(scope: string): string {
  return `Participants: unavailable. Add the scope ${scope || "meeting:read:list_past_participants:admin"} to the Zoom app and rotate the credential.`;
}

/** The "Turn times" line of a source's details: how many of its transcripts (or chats)
 *  place each turn in time, from `time_precision_counts`. "" when the source has none. */
export function turnTimesLine(kind: string, counts: Record<string, number> | undefined): string {
  const n = (key: string) => Math.max(0, Math.trunc(Number(counts?.[key]) || 0));
  const [turn, marker, section, pending] = [n("turn"), n("marker"), n("section"), n("pending")];
  const total = turn + marker + section + pending;
  if (!total) return "";
  const count = (value: number) => value.toLocaleString("en-US");
  if (kind === "gdrive") {
    const line = [
      `${count(marker)} Meet ${marker === 1 ? "transcript has its" : "transcripts have their"} time markers.`,
    ];
    if (pending) line.push(`${count(pending)} ${pending === 1 ? "is" : "are"} still being read.`);
    if (section) line.push(`${count(section)} ${section === 1 ? "has" : "have"} none Loom can read.`);
    return line.join(" ");
  }
  if (kind === "slack") {
    return `${count(turn)} of ${count(total)} ${total === 1 ? "conversation has" : "conversations have"} per-message times.`;
  }
  const line = `${count(turn)} of ${count(total)} ${total === 1 ? "transcript has" : "transcripts have"} per-turn times.`;
  const rest = [
    pending ? `${count(pending)} ${pending === 1 ? "is" : "are"} being read again` : "",
    section
      ? `${count(section)} ${section === 1 ? "has only its" : "have only their"} 5-minute section: Zoom no longer has ${section === 1 ? "it or it" : "them or they"} could not be read`
      : "",
  ].filter(Boolean);
  return rest.length ? `${line} ${rest.join("; ")}.` : line;
}

/** Under the members' checkbox, until it is ticked. */
export const TICK_ONCE_POSTED = "Tick this box once the notice is posted in each channel.";

/** The members' checkbox's help. */
export const ATTESTATION_HELP =
  "Check first: Loom confirms each channel is public and has the app. Then post the notice in each channel and tick this box. Loom records your name and the time.";

/** A retirement that keeps a namespace source's documents (`removedForGoodMessage` words
 *  one that removes them). Mirrored counts are withheld. */
export function retiredMessage(
  name: string,
  pending: number,
  enabled: boolean,
  access: KnowledgeSource["access"],
  assigned = false,
): string {
  // An assigned source's removal retires its copies in the request; what its bound
  // leaves, the retirement worker finishes.
  if (assigned)
    return pending === 0
      ? `Retired ${name}; its copies are removed`
      : `Retired ${name}; ${pending === 1 ? "1 copy is" : `${pending} copies are`} still being removed`;
  if (access === "mirrored")
    return enabled
      ? `Retired ${name}; its mirrored copies are queued for retirement over the next sync passes`
      : `Retired ${name}; its mirrored copies are queued for retirement once sync is on for this deployment`;
  if (access !== "namespace")
    return `Retired ${name}; its stored access mode decides whether imported copies are retired`;
  return `Retired ${name}; its documents stay`;
}

/** "40 documents" / "1000+ documents". */
export function probeCount(p: KnowledgeSourceProbe): string {
  return `${p.documents}${p.more ? "+" : ""} ${p.documents === 1 && !p.more ? "document" : "documents"}`;
}

/** The signed-in caller as one comparable string: a source view or dialog keyed by it
 *  resets, and a reply that lands under another caller is dropped. An ended session is
 *  the same caller, so open dialogs keep their input until the caller signs in again. */
export function actorScope(s: Pick<AppState, "identity" | "whoami">): string {
  return JSON.stringify([
    s.identity?.org,
    s.whoami?.org,
    s.whoami?.subject,
    s.whoami && wieldedRoles(s.whoami),
    s.whoami?.is_service_account,
  ]);
}

/** A row a source worker owns: the server pauses, resumes, refreshes and removes it and
 *  replaces a registration's selection, serves no other change of it and shows none of
 *  its details, and answers its kind as `mcp` whichever marker the row carries. */
export function isWorkerSource(s: Pick<KnowledgeSource, "kind">): boolean {
  return s.kind === "mcp";
}

/** The reader options a sentence of `readerOptionLines` words; it lists any other as sent. */
const WORDED_READER_OPTIONS = new Set(["markdown_alternate", "follow_redirects", "drop_leading_blockquote_prefix"]);

/** A reported option's value as `readerOptionLines` lists it: one level of values as its
 *  first value with the rest in parentheses, as the CLI prints it. */
function readerOptionValue(value: ReaderOptionLeaf | Record<string, ReaderOptionLeaf>): string {
  if (typeof value !== "object") return String(value);
  const [head = "", ...rest] = Object.values(value).map(String);
  return rest.length ? `${head} (${rest.join(", ")})` : head;
}

/** An assigned source's reader options as sentences: the sitemap's Markdown sources,
 *  redirects and leading note when its worker's profile sets them, then every other
 *  option the reader reported as `name: value`, as any reader may report its own. A
 *  worker whose reader reports them sends them with each sync, so a source no sync has
 *  reported them for says when they appear, and for which readers. */
export function readerOptionLines(options: ReaderOptions | null | undefined): string[] {
  if (!options) return ["Reader options: shown after the first sync, for a reader that reports them."];
  const lines: string[] = [];
  const alternate = options.markdown_alternate;
  if (alternate && typeof alternate === "object") {
    const suffix = `Markdown sources: by suffix (${String(alternate.suffix ?? "")})`;
    lines.push(
      alternate.mode === "llms_txt"
        ? `${suffix}, with the index ${String(alternate.index_path ?? "")} read.`
        : `${suffix}.`,
    );
  }
  if (options.follow_redirects === "same_origin") lines.push("Redirects: one hop on the same site.");
  if (options.drop_leading_blockquote_prefix === true) lines.push("Leading note removed.");
  const others = Object.entries(options).flatMap(([name, value]) =>
    WORDED_READER_OPTIONS.has(name) || value === null || value === false
      ? []
      : [`${name}: ${readerOptionValue(value)}`],
  );
  if (others.length) lines.push(`Other options: ${others.join(", ")}.`);
  return lines.length ? lines : ["Reader options: none set."];
}

/** A worker row an administrator assigned to a worker subject: the server names who syncs
 *  it and who manages it. The subject that assigned it edits, pauses, resumes and removes
 *  it. */
export function isAssignedSource(s: Pick<KnowledgeSource, "kind" | "worker_subject" | "managed_by">): boolean {
  return isWorkerSource(s) && !!s.worker_subject && !!s.managed_by;
}

/** The two kinds of worker source: a source worker's registration, which its owner reads,
 *  and a source assigned to a worker subject, which every reader of its place reads. */
export type WorkerKind = "registered" | "assigned";

/** A worker source's kind; null for any other source. */
export function workerKind(s: Pick<KnowledgeSource, "kind" | "worker_subject" | "managed_by">): WorkerKind | null {
  if (!isWorkerSource(s)) return null;
  return isAssignedSource(s) ? "assigned" : "registered";
}

/** Who looks at a source: what a worker source's row offers them, and whether the
 *  exclusion buttons of a source's details carry a reason. */
export interface SourceCaller {
  /** The signed-in subject. */
  subject: string | undefined;
  /** The place's administrator. */
  admin: boolean;
  /** Holds the writer role on the place. */
  writer: boolean;
  platformAdmin: boolean;
  /** The place takes no new source: only a removal is served there. */
  closed: boolean;
}

/** One item of a worker source's row menu. `reason`: why it cannot be used now. */
export interface SourceAction {
  action: "edit-assignment" | "edit-selection" | "pause" | "resume" | "sync" | "accept-absent" | "retire";
  reason?: string;
}

/** Why a request starts no turn on a source whose access the provider withdrew. */
const WITHDRAWN = "Access was withdrawn at the provider. Assign the source again to sync it.";

/** Why Sync now cannot be used on a worker source: its access was withdrawn, or it is
 *  paused, the first winning; undefined when it can. */
function syncRefusal(s: Pick<KnowledgeSource, "paused" | "managed_by" | "sync">, kind: WorkerKind): string | undefined {
  if (kind === "assigned" && s.sync.status === "revoked") return WITHDRAWN;
  if (s.paused !== true) return undefined;
  return kind === "assigned" ? `Paused by ${s.managed_by}` : "Paused";
}

/** Why a caller cannot accept the loss of the copies a held retirement keeps: the server
 *  takes it only from the subject that assigned the source and from a platform admin. */
export function acceptAbsentOnly(managedBy: string): string {
  return `Only ${managedBy}, who assigned this source, or a platform administrator can accept the loss.`;
}

/** The items a worker source's row offers this caller, in menu order; none for any other
 *  source, and for a caller with no standing on a source that holds no retirement. It
 *  decides only what to offer: the server authorizes each call and its refusal is shown.
 *  - A source worker's registration, to its owner holding the writer role or to the
 *    place's administrator: Pause or Resume, Sync now unless it reads live, Retire. To
 *    that owner alone, Edit selection first, when the entry carries the registration's
 *    id: the server answers it only where it replaces selections, and answers an
 *    administrator's replacement `denied`.
 *  - A source assigned to a worker subject: to the subject that assigned it, Edit
 *    assignment first with the admin role (the server refuses everyone else, a platform
 *    admin included), then Pause with the writer role and Resume with the admin role, as
 *    the server asks of each; Sync now to any writer; Retire to that subject or a platform
 *    admin. While it holds a retirement (`sync.absent_held` above 0), Accept the loss
 *    after Sync now, to every caller, a reader included: usable by that subject and a
 *    platform admin, unless the source is paused or its access withdrawn, and listed with
 *    who can accept for anyone else. A server that sends no count offers none.
 *  - Pause, Resume and a registration's Sync now need the entry's `paused`: a server that
 *    sends none does not serve them. A registration's also need its `worker` block: a
 *    worker row the server reads as neither kind carries none, and is only removed.
 *  - A closed place: Retire alone. */
export function sourceActions(
  s: Pick<KnowledgeSource, "kind" | "worker_subject" | "managed_by" | "owned_by_caller" | "paused" | "worker" | "sync">,
  caller: SourceCaller,
): SourceAction[] {
  const kind = workerKind(s);
  if (!kind) return [];
  const registrant = kind === "assigned" && !!caller.subject && s.managed_by === caller.subject;
  const retires =
    kind === "assigned"
      ? registrant || caller.platformAdmin
      : caller.admin || (s.owned_by_caller === true && caller.writer);
  const retire: SourceAction[] = retires ? [{ action: "retire" }] : [];
  if (caller.closed) return retire;
  const pauses =
    typeof s.paused === "boolean" &&
    (kind === "assigned" ? registrant && (s.paused ? caller.admin : caller.writer) : retires && !!s.worker);
  const syncs = kind === "assigned" ? caller.writer : pauses && s.worker?.mode !== "live";
  const edits = kind === "registered" && s.owned_by_caller === true && caller.writer && !!s.worker?.source_id;
  const reason = syncRefusal(s, kind);
  const held = kind === "assigned" && (s.sync.absent_held ?? 0) > 0;
  // The acceptance asks no role of the browser: the server admits who may retire the source.
  const acceptReason = registrant || caller.platformAdmin ? reason : acceptAbsentOnly(s.managed_by ?? "");
  return [
    ...(registrant && caller.admin ? [{ action: "edit-assignment" } as const] : []),
    ...(edits ? [{ action: "edit-selection" } as const] : []),
    ...(pauses ? [{ action: s.paused ? "resume" : "pause" } as const] : []),
    ...(syncs ? [{ action: "sync", ...(reason ? { reason } : {}) } as const] : []),
    ...(held ? [{ action: "accept-absent", ...(acceptReason ? { reason: acceptReason } : {}) } as const] : []),
    ...retire,
  ];
}

/** The row menu's item that accepts the loss of the copies a held retirement keeps. */
export const ACCEPT_ABSENT_LABEL = "Accept the loss…";
/** The button that sends the acceptance. */
export const ACCEPT_ABSENT_SUBMIT = "Accept and sync";
/** What follows a refusal that recorded nothing. */
export const NOTHING_CHANGED = "Nothing was changed.";
/** What the dialog says when the server that answered did not read `accept_absent`: it
 *  recorded a plain full request, which retires no held copy. */
export const ACCEPT_ABSENT_IGNORED =
  "This server is a release behind: it requested a full sync and did not accept the loss. Try again after the upgrade.";

/** The title of the dialog that accepts the loss: how many copies go. */
export function acceptAbsentTitle(sync: Pick<KnowledgeSourceSync, "absent_held">): string {
  return `Accept the loss of ${documentsWord(sync.absent_held ?? 0)}?`;
}

/** What accepting does, under the title: how many copies the source's last full listing
 *  no longer names, of how many when the server says, and what the full sync does to them. */
export function acceptAbsentDescription(
  name: string,
  sync: Pick<KnowledgeSourceSync, "absent_held" | "copies">,
): string {
  const held = sync.absent_held ?? 0;
  const copies = sync.copies ?? 0;
  const lost = copies > 0 ? `${held} of its ${copies} documents` : documentsWord(held);
  return `The last full listing of ${name} no longer names ${lost}. Accepting requests a full sync that retires every copy the source no longer lists. Retired copies leave search. If the source lists a document again, a later sync imports it again.`;
}

/** The toast after the server took the acceptance. The answer's `copies` word reads
 *  `kept`, which holds only until the turn runs, so it is not worded here. */
export function acceptAbsentRequested(name: string): string {
  return `Full sync requested for ${name}. Copies the source no longer lists are retired when it runs.`;
}

/** The label before the time a source's last full listing completed, in its details. */
export const LAST_FULL_LISTING = "Last full listing";

// A map, so a word that happens to name an object member has no sentence.
const COPIES_WORDS = new Map([
  ["kept", "Stored copies are kept."],
  ["retiring", "Its stored copies will be removed."],
  ["none", "Nothing is stored for this source."],
]);

/** What a call did to a worker source's stored copies, from the server's word alone:
 *  "" for an answer without one, so nothing is claimed that the server did not say, and a
 *  word this dashboard does not know as it was sent. `action`: the call was a pause,
 *  after which kept copies are not served. */
export function copiesWords(out: SourceCopies, action?: SourceAction["action"]): string {
  const word = out.copies ?? "";
  if (word === "expiring") {
    const at = (time: string | undefined) => listTimeTitle(time) || (time ?? "");
    return `Its copies are withheld after ${at(out.copies_withheld_at)} and deleted on ${at(out.copies_delete_at)} unless it is resumed and verified.`;
  }
  const words = COPIES_WORDS.get(word) ?? word;
  return word === "kept" && action === "pause" ? `${words} They are not served while it is paused.` : words;
}

/** What the server behind a worker account supports, as its panel shows it: the keys of
 *  the answer in the panel's order, each with its label and one sentence. A key that is
 *  not listed here has no row. */
export const CAPABILITY_ROWS = [
  {
    key: "listing",
    label: "Lists its resources",
    sentence: "Loom can show what this account can read, so you can pick from a list.",
  },
  { key: "search", label: "Search", sentence: "Loom can search this server for resources by words." },
  {
    key: "revisions",
    label: "Revisions",
    sentence: "A read names a revision. Without one, Loom tells a change by comparing content.",
  },
  {
    key: "subscriptions",
    label: "Change notices for a resource",
    sentence: "The server can tell Loom that a resource changed, so a refresh comes sooner.",
  },
  {
    key: "list_changes",
    label: "Change notices for the list",
    sentence: "The server can tell Loom that its list of resources changed.",
  },
  {
    key: "complete_enumeration",
    label: "A complete list",
    sentence: "Nothing in a list promises to be everything this account can read.",
  },
  {
    key: "removal_evidence",
    label: "Proof that a resource was removed",
    sentence:
      "The server gives no proof that a resource is gone. A stored copy is removed only when the server denies the read.",
  },
  {
    key: "document_permissions",
    label: "Per-document permissions",
    sentence: "Loom cannot read who may see a document on this server, so copies stay with their owner.",
  },
] as const;

export type CapabilityKey = (typeof CAPABILITY_ROWS)[number]["key"];

export interface CapabilityWord {
  text: string;
  tone: Extract<SyncTone, "ok" | "muted">;
}

// A map, so a word that happens to name an object member reads as not known.
const CAPABILITY_WORDS = new Map<unknown, CapabilityWord>([
  ["supported", { text: "Yes", tone: "ok" }],
  ["unsupported", { text: "No", tone: "muted" }],
]);

const NOT_KNOWN: CapabilityWord = { text: "Not known", tone: "muted" };

/** One capability's word and its tone. Whatever this dashboard cannot place (`unknown`, a
 *  later server's word, an absent key) reads "Not known", so nothing but `supported` is
 *  ever shown as support. */
export function capabilityWord(value: unknown): CapabilityWord {
  return CAPABILITY_WORDS.get(value) ?? NOT_KNOWN;
}

/** What a pause, a resume or a refresh of a worker source says when the server that
 *  answered refuses it with `SOURCE_WORKER_OWNED`: a replica that does not serve them yet. */
export const WORKER_CONTROL_UNSERVED =
  "Not changed: the server that answered does not pause or refresh worker sources yet. Try again.";

/** Whether the server withheld a source's private details from this caller: every source
 *  but a shared one holds at least one item, so one answered with none had them withheld. */
export function detailsHidden(s: Pick<KnowledgeSource, "credential_mode" | "items">): boolean {
  return s.credential_mode !== "shared" && !s.items?.length;
}

/** One document a source's exclusion list keeps out of it, as knowledge.source.inspect
 *  lists it. */
export interface KnowledgeSourceExclusion {
  /** The address of the copy that was excluded: what lets the document back in. */
  source_uri: string;
  /** The upstream's id of the document; the address for a source Loom reads itself. */
  document_id: string;
  /** The copy's title when it was excluded; "" when it had none. */
  title: string;
}

/** knowledge.source.exclude: the list's size after the call and the copies it retired. */
export interface KnowledgeSourceExcludeResult {
  name: string;
  /** How many documents the list holds now. */
  excluded: number;
  /** The addresses of the copies this call retired. */
  retired: string[];
  /** The request fields the server did not read: one a release behind names `reason` and
   *  `requester`. */
  ignored_args?: string[];
}

/** Whether a source keeps an exclusion list: one whose copies live in the namespace
 *  itself, assigned to a worker subject or added with a shared credential. A mirrored
 *  source and a source worker's registration have none. */
export function hasExclusionList(
  s: Pick<KnowledgeSource, "kind" | "worker_subject" | "managed_by" | "credential_mode" | "access">,
): boolean {
  if (isAssignedSource(s)) return true;
  return s.credential_mode === "shared" && s.access === "namespace" && !isWorkerSource(s);
}

/** Why this caller cannot change a source's exclusion list; null when they can. The
 *  server takes a change of an assigned source's list only from the subject that assigned
 *  it and from a platform admin, and of any other list from an administrator of the
 *  place. It decides only what to offer: the server authorizes the call. */
export function exclusionRefusal(
  s: Pick<KnowledgeSource, "kind" | "worker_subject" | "managed_by">,
  caller: SourceCaller,
  noun: PlaceNoun,
): string | null {
  if (isAssignedSource(s)) {
    if ((!!caller.subject && s.managed_by === caller.subject) || caller.platformAdmin) return null;
    return `Only ${s.managed_by}, who assigned this source, or a platform administrator can change what it excludes.`;
  }
  return caller.admin ? null : `Only an administrator of this ${noun} can change what its sources exclude.`;
}

/** What a source's row says of its exclusion list: "3 excluded"; "" for none and for a
 *  server that sends no count. */
export function excludedWords(n: number | null | undefined): string {
  return n && n > 0 ? `${n} excluded` : "";
}

const SOURCE_TAG = "source:";
/** The tag every copy a source stores carries beside the tag that names the source. */
const SOURCE_COPY_TAG = "source-kind:design_doc";

/** The source a document is a copy of, from its tags: the name after `source:` in the
 *  first tag that starts with it, only when the tags also say the document is a source's
 *  copy; "" for any other document. */
export function sourceOfTags(tags: readonly string[] | null | undefined): string {
  if (!tags?.includes(SOURCE_COPY_TAG)) return "";
  return tags.find((t) => t.startsWith(SOURCE_TAG))?.slice(SOURCE_TAG.length) ?? "";
}

/** The button on a listed document that excludes it, and the confirm's button. */
export const EXCLUDE = "Exclude";
/** The button on an excluded document that lets it back in, and the confirm's button. */
export const LET_BACK_IN = "Let back in";

/** The confirm before a document is excluded from its source. */
export function excludeConfirm(source: string, title: string) {
  return {
    title: `Exclude this document from ${source}?`,
    message: `${title} leaves search now and later syncs skip it. The source itself is not changed. You can let it back in from the source's details.`,
    confirmLabel: EXCLUDE,
    danger: true,
  };
}

/** The confirm before an excluded document is let back in. */
export function letInConfirm(source: string, title: string) {
  return {
    title: `Let ${title} back in?`,
    message: `Loom requests a full sync of ${source}. The document is imported again when it runs, if the source still lists it.`,
    confirmLabel: LET_BACK_IN,
  };
}

/** The server's word for an exclusion list it cannot decode. */
const EXCLUSIONS_UNREADABLE = "exclusions_unreadable";

/** Whether Loom cannot read a source's exclusion list: an assigned source says so by its
 *  blocked turn's reason, and a source Loom reads itself by its last turn's error. */
export function exclusionsUnreadable(sync: Pick<KnowledgeSourceSync, "reason" | "error">): boolean {
  return sync.reason === EXCLUSIONS_UNREADABLE || sync.error === EXCLUSIONS_UNREADABLE;
}

/** The heading of a source's exclusion list in its details. */
export const EXCLUDED_HEADING = "Excluded";
/** The exclusion list of a source that excludes nothing. */
export const NONE_EXCLUDED = "No document is excluded.";
/** In place of the empty line while the server cannot read the list. */
export const EXCLUSIONS_UNREADABLE_LINE =
  "Loom cannot read this source's exclusion list, so the source is not synced. Excluding one of its documents writes the list again.";
/** The Library row menu's item that excludes a source's document. */
export const EXCLUDE_FROM_SOURCE = "Exclude from its source…";
/** Where an assigned source's documents are listed, in its details. */
export const DOCUMENTS_IN_LIBRARY = "This source's documents are listed in Documents.";
/** The button under it that filters the Library to the source. */
export const SHOW_ITS_DOCUMENTS = "Show its documents";
/** What follows a refused exclusion that wrote nothing. */
export const NOTHING_EXCLUDED = "Nothing was excluded.";
/** Why no change of the list starts after the session ended. */
export const SIGN_IN_TO_EXCLUDE = "Sign in again to use this.";

/** The rows of an assigned source's details, in their order: who syncs it, the reader
 *  that worker runs, what it reads, how many documents it keeps at most, who assigned
 *  it, and the start of the address of each of its copies. */
export const ASSIGNED_ROWS = {
  worker: "Assigned to",
  reader: "Reader",
  reads: "Reads",
  limit: "Document limit",
  manager: "Assigned by",
  prefix: "Address prefix",
} as const;
/** The document limit of an assigned source that has none. */
export const NO_DOCUMENT_LIMIT = "None";

/** The accessible name of a listed document's Exclude button. */
export function excludeLabel(title: string): string {
  return `${EXCLUDE} ${title}`;
}

/** The accessible name of an excluded document's button; the visible words start it. */
export function letInLabel(title: string): string {
  return `${LET_BACK_IN}: ${title}`;
}

/** The toast after the server excluded a document; `unrecorded`: by a server a release
 *  behind, which records neither why nor who asked. */
export function excludedToast(title: string, unrecorded = false): string {
  const said = `Excluded ${title}. It left search.`;
  return unrecorded
    ? `${said} The server that answered is a release behind and did not record the reason or requester.`
    : said;
}

/** The toast after the server let a document back in. */
export function letInToast(source: string, title: string): string {
  return `${title} is let back in. A full sync of ${source} was requested.`;
}

/** The badge of an excluded document that Let back in restores. */
export const RESTORABLE_CHIP = "Restorable";
/** The badge of a document an exclusion rule deleted for good. */
export const DELETED_FOR_GOOD_CHIP = "Deleted for good";
/** An exclusion rule's badge in Excluded: "2 deleted for good", "nothing deleted yet". */
export function deletedForGoodCount(n: number): string {
  return n > 0 ? `${n} deleted for good` : "nothing deleted yet";
}
/** The button on an exclusion rule's row in Excluded: it opens the rule where it is removed. */
export const OPEN_THE_RULE = "Open the rule";
/** What a reader who is not an admin is told of a source's rules: "3 exclusion rules". */
export function ruleCountLine(n: number): string {
  return n === 1 ? "1 exclusion rule" : `${n} exclusion rules`;
}
/** A rule the server could not read, in its row. */
export const UNREADABLE_RULE = "A rule Loom couldn't read";

/** An exclusion rule in words, as the SDK's `loom sources rules list` says it
 *  (`cli_source_rules.rule_label`): "Title contains '[privileged]'", "Attended by
 *  ana@acme.com", "Meeting 84512345678 on Dec 20, 2026 (Europe/Berlin)"; a document rule's
 *  note, else its address. */
export function ruleLabel(rule: { kind: string; value: Record<string, string>; note?: string }): string {
  const v = rule.value ?? {};
  switch (rule.kind) {
    case "title_contains":
      return `Title contains '${v.text ?? ""}'`;
    case "participant":
      return `Attended by ${v.email ?? v.slack_user_id ?? v.speaker_name ?? ""}`;
    case "meeting":
      return `Meeting ${v.meeting_id ?? ""}`;
    case "occurrence":
      return `Meeting ${v.meeting_id ?? ""} on ${utcDate(v.date) || v.date || ""} (${v.timezone ?? ""})`;
    case "thread":
      return v.permalink ? `Thread ${v.permalink}` : `Thread ${v.channel_id ?? ""} ${v.thread_ts ?? ""}`;
    case "document":
      return rule.note || v.address || "One document";
    case "author":
      return v.non_human ? "Written by a bot or integration" : `Written by ${v.author_id ?? ""}`;
    case "label":
      return `Labelled '${v.label ?? ""}'`;
    case "container":
      return `In ${v.container_id ?? ""}`;
    case "path_prefix":
      return `Under ${v.path ?? ""}`;
    case "min_length":
      return `Shorter than ${v.chars ?? ""} characters`;
  }
  return UNREADABLE_RULE;
}

const STORE_STILL: Record<string, { it: string; that: string }> = {
  recording: { it: "Zoom still lists it (last 30 days)", that: "that Zoom still lists (last 30 days)" },
  gdrive: { it: "Drive still has it", that: "that Drive still has" },
  notion: { it: "Notion still has it", that: "that Notion still has" },
  linear: { it: "Linear still has it", that: "that Linear still has" },
  slack: { it: "Slack still has it", that: "that Slack still has" },
};

/** The store in a let-back-in or rule-removal sentence, as the SDK's CLI words it
 *  (`cli_source_rules.STORE_STILL`): "if Zoom still lists it (last 30 days)", "2 that Drive
 *  still has". */
export function storeStill(kind: string): { it: string; that: string } {
  return STORE_STILL[kind] ?? { it: "the store still has it", that: "that the store still has" };
}

/** The confirm before a document rule is removed: the document it deleted for good is read
 *  again if the store still has it. */
export function letBackInRuleConfirm(title: string, source: string, kind: string) {
  return {
    title: `Let '${title}' back in?`,
    message: `It was deleted for good. ${source} reads it again at its next sync if ${storeStill(kind).it}, and mines its decisions again if mining is on.`,
    confirmLabel: LET_BACK_IN,
  };
}

/** Exclude from its source…'s choices on a source that takes exclusion rules, and the
 *  group that holds them. */
export const EXCLUDE_CHOICES_LABEL = "How to exclude it";
export const RESTORABLE_CHOICE = "Keep a restorable copy for 89 days";
export const DELETE_FOR_GOOD = "Delete for good now";
/** The button that confirms Delete for good now. */
export const DELETE_FOR_GOOD_BUTTON = "Delete for good";
/** The choice of a Zoom transcript's meeting rule. */
export function neverReadSeries(meetingId: string): string {
  return `Never read this meeting series (meeting ${meetingId})`;
}
/** Why a copy a legal hold covers offers no restorable exclusion: excluding retires the
 *  copy, which the hold refuses, while a document rule's deletion waits for the hold. */
export const HELD_NOT_RESTORABLE =
  "It's on legal hold, so it can't be excluded now. Deleting for good waits until no hold covers it.";

/** A rule an add asked for that a stored rule already says, as its dry run names it. */
export function ruleAlreadySays(ruleId: string): string {
  return `Rule ${ruleId} already says this.`;
}

/** Delete for good now on a copy a stored document rule already deletes: the copy is still
 *  listed, so a legal hold keeps it. */
export function heldByRuleBody(ruleId: string): string {
  return `${ruleAlreadySays(ruleId)} It's on legal hold: Loom deletes it for good once no hold covers it.`;
}

/** The title of Exclude from its source… on a source that takes exclusion rules, and the
 *  line under it. */
export function excludeTitle(title: string, source: string): string {
  return `Exclude '${title}' from ${source}?`;
}
export function excludeDescription(source: string): string {
  return `${source} won't write it again.`;
}

/** While the series choice's dry run counts. */
export function countingSeries(meetingId: string): string {
  return `Counting the stored transcripts of meeting ${meetingId}`;
}

/** The toast after a document rule deleted its document. */
export function deletedForGoodToast(title: string, source: string): string {
  return `Excluded ${title} and deleted it for good. ${source} won't read it again.`;
}

/** The toast after a document rule was added on a document a legal hold keeps. */
export function heldDeletedToast(title: string): string {
  return `Excluded ${title}. It stays under its legal hold and is deleted for good when the hold is released.`;
}

/** The toast after a meeting rule was added from a transcript: when its stored
 *  transcripts are deleted, which the row's Cancel stops; `change` absent when it matched
 *  none. */
export function seriesRuleToast(source: string, meetingId: string, change: PendingChange | undefined): string {
  const never = `${source} never reads meeting ${meetingId} again.`;
  if (!change) return never;
  return `${never} Its ${typedCounts(change.by_type, change.documents)} will be deleted ${momentAhead(change.deletes_at)}. Until then, Cancel on the source's row stops it.`;
}

/** "2 decisions a person kept stay, marked 'Source gone'." */
function keptDecisions(n: number, exact: boolean): string {
  return `${exact ? "" : "At least "}${plural(n, "decision")} a person kept ${n === 1 ? "stays" : "stay"}, marked 'Source gone'.`;
}

/** The restorable choice: the copy leaves search and comes back with Let back in, and the
 *  decisions mined from it, once `knowledge.inspect` counted them (null: not yet, or the
 *  read failed). */
export function restorableChoiceBody(effects: { unfrozen: number; frozen: number } | null): string {
  const lines = ["It leaves search now, and you can let it back in from the source's details (Excluded)."];
  if (effects && effects.unfrozen > 0)
    lines.push(
      `${plural(effects.unfrozen, "decision")} mined from it will be retired. Restoring it within 14 days also brings ${effects.unfrozen === 1 ? "it" : "them"} back; after that, only the document comes back.`,
    );
  if (effects && effects.frozen > 0) lines.push(keptDecisions(effects.frozen, true));
  return lines.join(" ");
}

/** Delete for good now: what the document rule deletes at once, by its dry run. A meeting
 *  transcript is read again only with its meeting. */
export function deleteForGoodBody(would: WouldDelete, transcript: boolean): string {
  const atLeast = would.decisions_exact ? "" : "at least ";
  const mined =
    would.decisions_deleted > 0
      ? ` and ${atLeast}${plural(would.decisions_deleted, "decision")} mined only from it`
      : "";
  const lines = [
    `Loom deletes this ${transcript ? "transcript" : "document"}${mined} now, and never reads ${transcript ? "this meeting" : "it"} again. This cannot be undone.`,
  ];
  if (would.decisions_kept > 0) lines.push(keptDecisions(would.decisions_kept, would.decisions_exact));
  return lines.join(" ");
}

/** Delete for good now on a copy a legal hold covers: the rule applies now, the deletion
 *  when no hold covers the copy. `decisions`: those mined only from it, once counted. */
export function heldDeleteBody(source: string, transcript: boolean, decisions: number | null): string {
  const mined = decisions ? ` and ${plural(decisions, "decision")} mined only from it` : "";
  return `This ${transcript ? "transcript" : "document"} is under a legal hold. Loom keeps it until no hold covers it, then deletes it${mined}. ${source} never reads ${transcript ? "this meeting" : "it"} again from now.`;
}

/** "This transcript", "Its 12 stored transcripts, this one included,", "2 other stored
 *  transcripts": a count of a series' stored transcripts, with or without the one Exclude
 *  from its source… opened on. */
function seriesTranscripts(n: number, withThis: boolean): string {
  if (!withThis) return `${n} other stored ${n === 1 ? "transcript" : "transcripts"}`;
  return n === 1 ? "This transcript" : `Its ${n} stored transcripts, this one included,`;
}

/** Never read this meeting series: what the meeting rule's dry run counts. `thisHeld`: a
 *  legal hold covers the transcript the dialog opened on, so it waits with the held ones. */
export function seriesBody(meetingId: string, would: WouldDelete | null, thisHeld: boolean): string[] {
  const lines = [`Loom stops reading meeting ${meetingId} now: none of its meetings is downloaded again.`];
  if (!would) return lines;
  if (would.documents > 0) {
    const atLeast = would.decisions_exact ? "" : "at least ";
    const mined =
      would.decisions_deleted > 0
        ? ` and ${atLeast}${plural(would.decisions_deleted, "decision")} mined only from ${would.documents === 1 ? "it" : "them"}`
        : "";
    lines.push(
      `${seriesTranscripts(would.documents, !thisHeld)}${mined} will be deleted for good 1 hour after you confirm.`,
    );
  }
  if (would.decisions_kept > 0) lines.push(keptDecisions(would.decisions_kept, would.decisions_exact));
  const held = would.documents_on_hold ?? 0;
  if (held > 0)
    lines.push(
      `${seriesTranscripts(held, thisHeld)} ${held === 1 ? "is" : "are"} on legal hold and will be deleted when the hold is released.`,
    );
  return lines;
}

/** What a refused change of an exclusion list says, by what the server refused. */
export const EXCLUSION_REFUSALS = {
  behind: {
    exclude: "This server is a release behind and cannot exclude documents yet. Try again after the upgrade.",
    "let-in": "This server is a release behind and cannot let documents back in yet. Try again after the upgrade.",
  },
  notACopy: (source: string) => `This document is no longer a copy of ${source}.`,
  listFull: "The exclusion list is full. Let a document back in first.",
  registrant: (source: string) =>
    `Only the subject that assigned ${source}, or a platform administrator, can change what it excludes.`,
} as const;

/** What Add a source holds for a source assigned to a worker subject, as typed: numbers
 *  stay text until they are sent, and the documents and the container are held apart so
 *  a change of selection loses neither. The name is the form's own. */
export interface AssignmentDraft {
  workerSubject: string;
  reader: string;
  ref: string;
  generation: string;
  profileDigest: string;
  selection: "selected" | "listed";
  documents: string;
  container: string;
  changedSince: boolean;
  maxDocuments: string;
  paused: boolean;
  /** Who reads the copies: every reader of the namespace, or each copy's own list. */
  access: "namespace" | "mirrored";
  /** How long a mirrored copy's list is trusted, in `trustUnit`; "" for the default. */
  trust: string;
  trustUnit: "hours" | "minutes";
}

/** Seconds in words, as a whole number of hours, else of minutes. */
export function durationWords(seconds: number): string {
  const unit = (n: number, word: string) => `${n.toLocaleString("en-US")} ${word}${n === 1 ? "" : "s"}`;
  return seconds % 3600 === 0 ? unit(seconds / 3600, "hour") : unit(Math.round(seconds / 60), "minute");
}

/** An untyped assignment: documents named one by one, the server's default document
 *  limit, not paused, read by every reader of the namespace. */
export function emptyAssignmentDraft(): AssignmentDraft {
  return {
    workerSubject: "",
    reader: "",
    ref: "",
    generation: "",
    profileDigest: "",
    selection: "selected",
    documents: "",
    container: "",
    changedSince: false,
    maxDocuments: "2000",
    paused: false,
    access: "namespace",
    trust: "",
    trustUnit: "hours",
  };
}

/** The tail of a refusal that stored nothing. */
export const NOTHING_SAVED = "Nothing was saved.";

/** Add a source's third account: a source a worker subject reads through its host's
 *  connection. Its form, its review and what each answer says. */
export const ASSIGN_WORDS = {
  choice: "A worker subject's connection",
  hint: "A worker subject reads the documents through a connection its host holds and uploads copies. Loom holds no credential.",
  about:
    "Name the worker subject, its reader and what it reads. A review says who will read the copies before anything is saved.",
  beforeReviewing: "Before reviewing",
  withdrawn: (title: string) =>
    `Only an admin of ${title} assigns a source to a worker subject there: the account is now My connected account.`,
  workerSubject: "Worker subject",
  workerSubjectNote: "The subject of the agent that reads the source. It cannot be your own.",
  reader: "Reader",
  readerNote:
    "The reader the host uses for this connection, as the host names it. Its options are set in the worker's profile; a reader that reports them shows them on the source after its first sync.",
  host: "From the host",
  hostNote: "Copy these three values from the host that runs the worker. Loom refuses a turn whose values differ.",
  ref: "Connection reference",
  generation: "Generation",
  generationWrong: "The generation is a whole number from 1.",
  digest: "Profile digest",
  digestNote: "Enter 64 hexadecimal characters.",
  selection: "Selection",
  selected: "Documents named one by one",
  listed: "One container, listed on every pass",
  items: "Items",
  containerNote: "The id of the one container. Every reader of the namespace sees it.",
  changedSince: "Changed since",
  changedSinceNote: "Each pass asks the container only for what changed since the last pass.",
  paused: "Start paused",
  pausedNote: "Nothing is imported until the source is resumed from its row.",
  whoReads: "Who reads",
  everyone: "Everyone in this namespace",
  listedPeople: "Only the people each document's list names",
  needsFleet: "Needs every replica on this release",
  trust: "Trust each list for",
  trustUnit: "Unit",
  hours: "Hours",
  minutes: "Minutes",
  trustWrong: "Enter a whole number from 1, or leave it empty.",
  limitsLater: "Limits show when you review",
  limits: (floor: number, ceiling: number, fallback: number) =>
    `Between ${durationWords(floor)} and ${durationWords(ceiling)}, the cap a platform admin sets for this deployment; ${durationWords(fallback)} when left empty`,
  ofThePeople: (title: string) => `Of the people who can see ${title}:`,
  named: (count: number, listed: boolean) =>
    listed
      ? "1 container named."
      : count === 1
        ? "1 document named."
        : `${count.toLocaleString("en-US")} documents named.`,
  alreadyAssigned: (name: string) =>
    `A source named ${name} is already assigned here. Choose another name, or edit its assignment from its row.`,
  ruleUnstated:
    "This server did not say who can read the copies, so the source cannot be assigned yet. Review again in a moment.",
  audienceChanged: (title: string) => `Who can see ${title} changed since the review. ${NOTHING_SAVED} Review again.`,
  audienceUnread: (title: string) => `Who can see ${title} could not be read again. ${NOTHING_SAVED} Review again.`,
  assigned: (name: string, worker: string, paused: boolean) =>
    paused
      ? `Assigned ${name} to ${worker}. It is paused: resume it from its row to start importing.`
      : `Assigned ${name} to ${worker}. It imports at the worker's next turn.`,
  assignedMeanwhile: (name: string) => `${name} was assigned while you reviewed. This save changed that assignment.`,
  selfAssigned: `Assign the source to a subject other than your own. ${NOTHING_SAVED}`,
  replaced: `A source of this name was replaced while you edited. Review again. ${NOTHING_SAVED}`,
  retiring: `A source of this name is being retired. Try again when it is gone. ${NOTHING_SAVED}`,
  upgrading: `The server is upgrading and cannot take an assignment yet. Try again in a few minutes. ${NOTHING_SAVED}`,
  widens: (copies: number, grants: number, noun: PlaceNoun) =>
    `${copies.toLocaleString("en-US")} ${copies === 1 ? "copy becomes" : "copies become"} readable by every reader of this ${noun} (${grants.toLocaleString("en-US")} ${grants === 1 ? "grant" : "grants"}).`,
  narrows: "Copies stop being shown to every reader now; each document is sent again with its list.",
  reviewChanged: "What the change does has changed since its review. Check this review, then confirm again.",
} as const;

/** One value a source's documents hold aside (`knowledge.source.held`). */
export interface HeldItem {
  item_id: string;
  source_uri: string;
  title: string;
  kind: string;
  revision: number;
  chunk_idx: number;
  /** The text around the value: its placeholder, every other credential masked. */
  preview: string;
  held_at: string;
}

/** A `knowledge.source.held` answer: a list's page, or a release's or a purge's result. */
export interface HeldAnswer {
  items: HeldItem[];
  next_cursor: string;
  item_id: string;
  state: "" | "released" | "purged";
  /** The document was rewritten now; false: its next write applies the decision. */
  rewritten: boolean;
  revision: number;
}

/** The toast after a release or a purge. */
export function heldDoneWords(out: HeldAnswer): string {
  const done = out.state === "purged" ? "Purged" : "Released";
  return out.rewritten ? `${done} as revision ${out.revision}` : `${done}; the next write of this document applies it`;
}

/** The link of a source row's held values: "Held (N)", "Held (200+)" past a page. */
export function heldLinkText(n: number): string {
  return n > 200 ? "Held (200+)" : `Held (${n})`;
}
