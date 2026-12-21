// The speaker erasure client: where one person's words and items are across sources, and
// what an erasure of them would change. Imported by path, so it loads with the Erasures tab and
// not at boot. Types mirror `server/erasure/api/models_speaker.py`.
import { post } from "../api";
import { utcDay } from "../lib/format";

export type MatchBasis = "email" | "uid" | "slack_id" | "name_only";

export type UncheckedReason =
  | "no_participant_emails"
  | "no_participants_stored"
  | "slack_email_scope_missing"
  | "slack_unreachable"
  | "names_only"
  | "directory_unreadable"
  | "no_author_ids"
  | "edits_unattributed";

/** How a matched upstream id was found: stored beside an email, by the chat workspace's
 *  lookup of an email, or given. */
export type MatchStep = "email" | "slack_id" | "supplied";

/** What the person is to a document: a speaker of a meeting or chat, the author of a
 *  written item's body, a commenter on it, or a participant with no turn of their own. */
export type DocRole = "authored" | "commented" | "spoke" | "participant";

export type CodeRowKind = "change" | "review_comment" | "issue" | "read_back";

export interface SpeakerIdentifiers {
  emails: string[];
  slack_user_ids: string[];
  speaker_names: string[];
  /** KIND:ID accounts (github:octo); sent only when there is one. */
  upstream_ids?: string[];
  /** Slack member IDs the preview found from an email that are not this person's: they
   *  match no document, though one that stores the email beside them still matches by the
   *  email; sent only when there is one. */
  left_out_slack_user_ids?: string[];
}

/** namespace -> address -> what the field holds for that document. */
export type PerDocument<T> = Record<string, Record<string, T>>;

export interface SpeakerPreviewBody {
  /** Names, or `["*"]` alone for every namespace with meetings, chats or the person's change
   *  history (org admins). */
  namespaces: string[];
  identifiers: SpeakerIdentifiers;
  /** The speaker names to erase per document; `[]` leaves the document out, and a document
   *  not named erases every name matched in it. */
  selection?: PerDocument<string[]>;
  /** An earlier answer's `turn_sha256s`, which the answer's `changes` compare with. */
  earlier?: PerDocument<string[]>;
  earlier_revisions?: PerDocument<number>;
}

export interface SpeakerPreviewDocument {
  source_uri: string;
  title: string;
  item_time: string | null;
  item_type: string;
  source_name: string;
  revision: number;
  /** Every label matched. */
  matched_names: string[];
  /** The labels an erasure removes; `[]` when the document is left out. */
  selected_names: string[];
  match_basis: MatchBasis;
  turns: number;
  turn_sha256s: string[];
  participant_only: boolean;
  on_hold: boolean;
  hold_ids: string[];
  /** Restorable until erased; an erasure purges it whole. */
  deleted: boolean;
  deleted_at: string | null;
  /** Absent from an older server's answer: read as `spoke`. */
  role?: DocRole;
}

export interface SpeakerUnchecked {
  source_name: string;
  /** null where the source's documents are not counted (no_author_ids, directory_unreadable). */
  documents: number | null;
  reason: UncheckedReason;
  hint: string;
}

/** One of the person's upstream ids, in clear for the requester only; every stored record
 *  holds `id_sha256` instead. */
export interface SpeakerMatchedId {
  kind: string;
  id: string;
  id_sha256: string;
  step: MatchStep;
  /** A chat member id's speaker labels in the turns this preview lists. */
  display_names: string[];
  /** A chat member id's name as the chat source shows it now. */
  current_name: string;
  no_display_name: boolean;
}

/** A row of a repository's change history the person's login wrote. */
export interface SpeakerCodeRow {
  repository: string;
  number: number;
  row_kind: CodeRowKind;
  time: string | null;
}

/** The copies a namespace's per-item sources keep in a mirror, answered whether or not the
 *  person has items there; a person erasure erases the person's words there too unless its
 *  request leaves the mirror. */
export interface SpeakerMirrorLine {
  code: string;
  sources: string[];
  /** Of `sources`, those no longer at `mirrored` access, whose copies the switch is
   *  retiring; absent from an older server's answer. */
  retiring?: string[];
  /** The person's live documents there: for a platform admin only. */
  count: number | null;
}

export interface SpeakerResolved {
  email: string;
  /** The workspace whose lookup found them; "" for the IDs only a stored chat holds beside
   *  the email, which `matched_ids` also answers. */
  workspace: string;
  member_ids: string[];
}

export interface SpeakerNameSuggestion {
  label: string;
  sources: { name: string; items: number }[];
  sample_turn: string;
}

export interface SpeakerTitle {
  source_uri: string;
  title: string;
  matched_text: string;
  /** false for Slack: Slack owns the channel name. */
  can_retitle: boolean;
  decisions_citing: number;
}

export interface SpeakerQuotingDecision {
  memory_id: string;
  namespace: string;
  memory_key: string;
  outcome: string;
  frozen: boolean;
  frozen_by: string;
  source_uri: string;
}

export interface SpeakerNamingDecision {
  memory_id: string;
  namespace: string;
  outcome: string;
}

export interface SpeakerPreviewNamespace {
  namespace: string;
  documents: SpeakerPreviewDocument[];
  documents_more: number;
  unchecked: SpeakerUnchecked[];
  resolved: SpeakerResolved[];
  name_suggestions: SpeakerNameSuggestion[];
  titles_naming: SpeakerTitle[];
  held: { source_uri: string; hold_ids: string[] }[];
  decisions_quoting: SpeakerQuotingDecision[];
  decisions_naming: SpeakerNamingDecision[];
  /** Decisions quoting the person in namespaces the caller does not administer: counted only. */
  decisions_outside_scope: number;
  mentions: number;
  changes: string[];
  // The fields below are absent from an older server's answer during an upgrade.
  matched_ids?: SpeakerMatchedId[];
  /** Newest first; past 1,000 the rest are counted in `code_rows_more`. */
  code_rows?: SpeakerCodeRow[];
  code_rows_more?: number;
  mirrors?: SpeakerMirrorLine[];
}

export interface SpeakerPreview {
  namespaces: SpeakerPreviewNamespace[];
  /** The record of what the preview listed, which the server keeps for 90 days and the
   *  request names. */
  preview_id: string;
  preview_sha256: string;
  /** Nothing matched and something could not be checked: an unchecked line, a namespace
   *  left unsearched, or a mirror line whose count the caller may not see. */
  leads_with_unchecked: boolean;
  as_of: string;
  truncated: boolean;
  /** Left unsearched: past the deadline, past the 500 namespaces of `["*"]`, holding more
   *  chat member IDs stored beside the person's emails than one read answers a namespace,
   *  holding more documents waiting for delivery to ClickHouse than one read lists,
   *  holding a mirror past the 200 whose copies one preview counts, or
   *  whose chat member IDs would take the person's past the 20 an erasure request takes. */
  unchecked_namespaces: string[];
  /** Every form a text may name the person by, emails then ids then names; absent from an
   *  older server's answer during an upgrade. */
  search_forms?: string[];
}

/** The op's `client_timeout_s` of 60 s plus a margin for the network. */
export const SPEAKER_PREVIEW_MS = 90_000;

/** Preview one person's words and items. Writes the preview's record (hashes, no text) and
 *  an audit row with the identifiers hashed. */
export function speakerPreview(org: string, body: SpeakerPreviewBody, signal?: AbortSignal): Promise<SpeakerPreview> {
  return post("/v1/erasure.speaker_preview", { org, ...body }, signal);
}

/** What the admin chose against the answer on screen; none of it is in the preview's hash. */
export interface SpeakerErasureChoices {
  /** The identifiers the preview was asked with. */
  identifiers: SpeakerIdentifiers;
  /** `NS/ADDRESS` of the titles the erasure keeps; every other one it may rewrite is rewritten. */
  keepTitles: string[];
  includeNamingDecisions: boolean;
  retitleLater: boolean;
  /** The request's ticket id; never the person's name or email. */
  reference: string;
  requester: string;
  /** The removal request the erasure answers: it takes the request, and resolves it when it
   *  finishes. */
  reportId?: string;
  /** The mirror codes whose copies the erasure leaves; every other mirror line is included. */
  leaveMirrors?: string[];
}

/** The `erasure.request` body of a speaker erasure, without `org`. */
export interface ErasureRequestBody {
  scope_type: "speaker";
  scope_value: string;
  requester: string;
  preview_sha256: string;
  reference: string;
  report_id?: string;
}

/** A matched id of this kind is a chat member id the erasure keys. */
export const CHAT_KIND = "slack";

/** Why a preview that matched no identifier erases nothing, as the Python SDK's builder says it. */
export const NO_IDENTIFIER = "this preview names the person by no identifier an erasure takes";

function namesAnyone(ids: SpeakerIdentifiers): boolean {
  return (
    (ids.emails ?? []).length +
      (ids.slack_user_ids ?? []).length +
      (ids.speaker_names ?? []).length +
      (ids.upstream_ids ?? []).length >
    0
  );
}

/** Whether an erasure built from `answer` names the person by anything it takes: an email,
 *  a Slack member ID or a name given, or an id the answer matched. An upstream id given
 *  counts only where the answer matched it. */
export function erasable(answer: SpeakerPreview, ids: SpeakerIdentifiers): boolean {
  return (
    namesAnyone({ ...ids, upstream_ids: [] }) ||
    answer.namespaces.some(
      (b) => (b.matched_ids ?? []).length > 0 || (b.resolved ?? []).some((r) => r.member_ids.length > 0),
    )
  );
}

function added(values: string[], more: string[]): string[] {
  const out: string[] = [];
  for (const v of [...values, ...more]) if (!out.includes(v)) out.push(v);
  return out;
}

/** The request that erases what a speaker preview answered: the rules of the Python SDK's
 *  `speaker_request_from_preview`, kept equal by `speakerPreview.fixture.json`. The scope
 *  names the preview's record and the namespaces the answer checked; its selection holds
 *  only the edits, each listed document whose selected names are not all its matched
 *  names ([] leaves it out), so the body never grows with the person's documents; and a
 *  choice per title it may rewrite (a Slack channel's name is never sent). Each matched
 *  chat member id joins `slack_user_ids`, as it keyed every block the request names; one
 *  the preview left out is matched in no block. Each other matched id (a code-host login)
 *  joins `upstream_ids` as `KIND:ID`: the erasure strips the change-history rows it wrote
 *  and keeps it out of later syncs. Each mirror line is included (`mirrors`), its copies
 *  erased too, unless `leaveMirrors` names its code. Throws for a kept title or a left
 *  mirror the answer does not list, and for a preview that names no identifier. */
export function speakerRequestFromPreview(answer: SpeakerPreview, choices: SpeakerErasureChoices): ErasureRequestBody {
  const identifiers: SpeakerIdentifiers = {
    emails: added(choices.identifiers.emails ?? [], []),
    slack_user_ids: added(choices.identifiers.slack_user_ids ?? [], []),
    speaker_names: added(choices.identifiers.speaker_names ?? [], []),
  };
  const namespaces: string[] = [];
  const selection: PerDocument<string[]> = {};
  const titles: PerDocument<"keep" | "retitle"> = {};
  const listed = new Set<string>();
  const leave = choices.leaveMirrors ?? [];
  let upstream: string[] = [];
  const mirrors: Record<string, "include" | "leave"> = {};
  for (const block of answer.namespaces) {
    const ns = block.namespace;
    namespaces.push(ns);
    for (const r of block.resolved ?? []) {
      identifiers.slack_user_ids = added(identifiers.slack_user_ids, r.member_ids ?? []);
    }
    const matched = block.matched_ids ?? [];
    const chat = matched.filter((m) => m.kind === CHAT_KIND).map((m) => m.id);
    identifiers.slack_user_ids = added(identifiers.slack_user_ids, chat);
    upstream = added(
      upstream,
      matched.filter((m) => m.kind !== CHAT_KIND).map((m) => `${m.kind}:${m.id}`),
    );
    for (const line of block.mirrors ?? []) mirrors[line.code] = leave.includes(line.code) ? "leave" : "include";
    for (const d of block.documents ?? []) {
      const names = [...(d.selected_names ?? [])];
      const chosen = new Set(names);
      const matched = new Set(d.matched_names ?? []);
      const same = chosen.size === matched.size && [...chosen].every((n) => matched.has(n));
      if (!same) (selection[ns] ??= {})[d.source_uri] = names;
    }
    for (const t of block.titles_naming ?? []) {
      const token = `${ns}/${t.source_uri}`;
      listed.add(token);
      if (t.can_retitle) (titles[ns] ??= {})[t.source_uri] = choices.keepTitles.includes(token) ? "keep" : "retitle";
    }
  }
  for (const token of choices.keepTitles) {
    if (!listed.has(token)) throw new Error(`keep_titles names no title of this preview: ${token}`);
  }
  for (const code of leave) {
    if (!(code in mirrors)) throw new Error(`leave_mirrors names no mirror line of this preview: ${code}`);
  }
  if (upstream.length > 0) identifiers.upstream_ids = upstream;
  if (!namesAnyone(identifiers)) throw new Error(NO_IDENTIFIER);
  const codes = Object.keys(mirrors).sort();
  const scope = {
    preview_id: answer.preview_id ?? "",
    namespaces,
    identifiers,
    selection,
    titles,
    // Sorted by code, and only when there is one, as the Python SDK sends it.
    ...(codes.length > 0 ? { mirrors: Object.fromEntries(codes.map((c) => [c, mirrors[c]])) } : {}),
    include_naming_decisions: choices.includeNamingDecisions,
    retitle_later: choices.retitleLater,
  };
  return {
    scope_type: "speaker",
    scope_value: JSON.stringify(scope),
    requester: choices.requester,
    preview_sha256: answer.preview_sha256 ?? "",
    reference: choices.reference,
    // Only when one is named, as the Python SDK sends it.
    ...(choices.reportId ? { report_id: choices.reportId } : {}),
  };
}

export interface ErasureStarted {
  erasure_id: string;
  status: string;
}

/** Start the erasure a speaker preview answered; it runs on, and shows as in progress. */
export function requestSpeakerErasure(org: string, body: ErasureRequestBody): Promise<ErasureStarted> {
  return post("/v1/erasure.request", { org, ...body });
}

function count(n: number, one: string, many: string): string {
  return `${n.toLocaleString()} ${n === 1 ? one : many}`;
}

/** A speaker scope as a line reads it: how many identifiers name the person, since the
 *  record holds only their hashes. "a person (2 emails, 1 name)". */
export function speakerScopeText(scopeValue: string): string {
  try {
    const parsed = JSON.parse(scopeValue) as { identifiers?: Record<string, unknown> };
    return personText(parsed.identifiers ?? {});
  } catch {
    return "a person";
  }
}

/** How many identifiers of each kind name a person: "a person (1 email, 1 name)". */
export function personText(ids: Record<string, unknown>): string {
  const n = (k: string) => (typeof ids[k] === "number" ? (ids[k] as number) : 0);
  const parts = [
    n("emails") ? count(n("emails"), "email", "emails") : "",
    n("slack_user_ids") ? count(n("slack_user_ids"), "Slack ID", "Slack IDs") : "",
    n("upstream_ids") ? count(n("upstream_ids"), "account", "accounts") : "",
    n("speaker_names") ? count(n("speaker_names"), "name", "names") : "",
  ].filter(Boolean);
  return parts.length ? `a person (${parts.join(", ")})` : "a person";
}

/** The namespaces a speaker scope's summary names; none for one it cannot read. */
export function speakerScopeNamespaces(scopeValue: string): string[] {
  try {
    const parsed = JSON.parse(scopeValue) as { namespaces?: unknown };
    const names = Array.isArray(parsed.namespaces) ? (parsed.namespaces as unknown[]) : [];
    return names.filter((n): n is string => typeof n === "string");
  } catch {
    return [];
  }
}

/** A speaker erasure's counts in one line: "22 documents, 312 turns, 9 decisions". */
export function speakerCountsText(r: {
  documents_rewritten?: number | null;
  turns_removed?: number | null;
  decisions_purged?: number | null;
}): string {
  return [
    count(r.documents_rewritten ?? 0, "document", "documents"),
    count(r.turns_removed ?? 0, "turn", "turns"),
    count(r.decisions_purged ?? 0, "decision", "decisions"),
  ].join(", ");
}

/** What a words-kept-out entry kept out: "31 turns kept out of 4 documents since Dec 3,
 *  2026, last Dec 9, 2026", with "and 2 comments out of change history" after the
 *  documents when it kept change-history comments out. */
export function keptOutText(e: SuppressionEntry): string {
  const comments = e.comments_dropped
    ? ` and ${count(e.comments_dropped, "comment", "comments")} out of change history`
    : "";
  const kept = `${count(e.turns_dropped, "turn", "turns")} kept out of ${count(e.documents_dropped, "document", "documents")}${comments} since ${utcDay(e.created_at)}`;
  return e.last_dropped_at ? `${kept}, last ${utcDay(e.last_dropped_at)}` : kept;
}

/** One erased person's words kept out of a namespace's later syncs: `SuppressionEntryOut`.
 *  It names the person by counts only, never an identifier. */
export interface SuppressionEntry {
  entry_id: string;
  identifiers: {
    emails: number;
    slack_user_ids: number;
    speaker_names: number;
    upstream_ids?: number;
  };
  erasure_id: string;
  reference: string;
  created_at: string;
  /** The erasure's requester for a caller who may read that erasure; "" otherwise, and
   *  once its record is past 90 days. */
  requester: string;
  /** Each document counted once, at its largest drop. */
  turns_dropped: number;
  /** Change-history rows (a change's or an issue's own text, a review comment) written
   *  without their text; not in `documents_dropped`. */
  comments_dropped?: number;
  /** The documents it kept turns out of. */
  documents_dropped: number;
  last_dropped_at: string | null;
  retitle_later: boolean;
}

export interface SuppressionsPage {
  entries: SuppressionEntry[];
  next_cursor: string | null;
}

/** What `erasure.suppressions_remove` answers, and the dialog says before it runs. */
export const SUPPRESSION_RETURNS =
  "Documents already rewritten stay as they are. Later syncs of meetings and threads that Zoom, Google Drive or Slack still has, and new uploads, will include this person's turns again.";

/** A page of the words kept out in `namespace`, newest first; `personEmail` lists only
 *  that person's entry (the server matches the email's hash). */
export function listSuppressions(
  id: { org: string; namespace: string },
  opts: { limit?: number; cursor?: string | null; personEmail?: string; signal?: AbortSignal } = {},
): Promise<SuppressionsPage> {
  const body: Record<string, unknown> = {
    org: id.org,
    namespace: id.namespace,
    limit: opts.limit ?? 50,
  };
  if (opts.cursor) body["cursor"] = opts.cursor;
  if (opts.personEmail) body["person_email"] = opts.personEmail;
  return post("/v1/erasure.suppressions_list", body, opts.signal);
}

/** Let later syncs of `namespace` write this person's turns again; `confirm` is the entry id. */
export function removeSuppression(
  id: { org: string; namespace: string },
  entryId: string,
  confirm: string,
): Promise<{ removed: boolean; returns: string }> {
  return post("/v1/erasure.suppressions_remove", {
    org: id.org,
    namespace: id.namespace,
    entry_id: entryId,
    confirm,
  });
}
