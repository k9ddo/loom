// The `knowledge.source.*` client, imported from here rather than through the `api.ts`
// barrel (as `api/tasks.ts`): a re-export there adds bytes to the boot chunk, and only the
// repository card's Sources facet and its dialogs call these.
import { LONG_CALL_MS, post } from "../api";
import type { Identity, RequestOpts } from "../api";
import type {
  AccessRule,
  CapabilityKey,
  DependencyHold,
  EffectiveRetention,
  FailedCounts,
  FailureClass,
  HeldAnswer,
  KnowledgeSourceAddResult,
  KnowledgeSourceChannel,
  KnowledgeSourceCheckResult,
  KnowledgeSourceDetail,
  KnowledgeSourceExcludeResult,
  KnowledgeSourceKindOptions,
  KnowledgeSourceList,
  KnowledgeSourcePauseResult,
  KnowledgeSourceProbe,
  KnowledgeSourceRate,
  KnowledgeSourceRateBudget,
  KnowledgeSourceRemoveResult,
  RemovalAsk,
  RemovalReason,
  KnowledgeSourceRotateResult,
  KnowledgeSourceSyncNowResult,
  PendingChange,
  RuleOut,
  RulePreview,
  SourceForm,
  StoreCheck,
  UpstreamDisabled,
  WouldDelete,
} from "../lib/knowledgeSources";
import type { RuleInput } from "../lib/sourceRules";
import type { SourceLifecycle } from "../lib/sourceArchive";
import { sourceAddBody } from "../lib/knowledgeSources";

// Namespace-scoped requests; the server authorizes each source-management action.

type Ns = Pick<Identity, "org" | "namespace">;

export interface KnowledgeSourceParsedLink {
  link: string;
  kind: string;
  item: Record<string, unknown>;
  unreadable: string;
}

export interface KnowledgeSourceUpdateChanges {
  add_items?: Record<string, unknown>[];
  add_links?: string[];
  remove_items?: Record<string, unknown>[];
  remove_links?: string[];
  include?: string[];
  /** A shared source only: turn decision mining on or off. */
  mine_decisions?: boolean;
  /** A slack source adding channels or widening its backfill window: the person posted the
   *  notice in each channel. Without it the server checks the change and answers the notice
   *  and the channels to post it in, writing nothing. */
  members_notified?: boolean;
  /** A slack source: channels to read again from now, once public again or with the app
   *  back in them; needs `members_notified` as an added channel does. */
  read_again?: string[];
  /** A slack source: a new backfill window in days; a wider one needs `members_notified`,
   *  as its notice changes. */
  backfill_days?: number;
  /** A slack source: the followed channels whose notice the person posted, at most
   *  MAX_CONFIRM_CHANNELS, with `members_notified` and nothing else. */
  confirm_channels?: string[];
  /** With `confirm_channels`: the SHA-256 of the notice the person posted; a notice that
   *  changed since is refused `notice_changed`, with the new one. */
  expected_notice_sha256?: string;
  /** A recording source: whether citations carry the Zoom share link. Turning them on
   *  needs `confirm`; without it the server answers CONFIRM_REQUIRED with the transcripts
   *  that would carry one. */
  recording_links?: boolean;
  /** A slack source: the emoji name whose reaction on a thread's first message keeps the
   *  thread out; "" clears it. A new name needs `confirm`; without it the server answers
   *  CONFIRM_REQUIRED with the source's `documents`. */
  optout_reaction?: string;
  /** The source's name, confirming a change that exposes or removes content. */
  confirm?: string;
  /** A shared source of a native kind: the options to set; one not sent stays as stored. */
  kind_options?: KnowledgeSourceKindOptions;
  /** The card's archive date, YYYY-MM-DD; "" clears it. Sent apart from any other change. */
  archived_on?: string;
  /** The sources that replace it: a name in this place, or namespace/name; [] clears them. */
  preferred_sources?: string[];
  /** A namespace admin's declared upstream rate, sent with no other change (beside
   *  `paused` for a source assigned to a worker); {} clears it. */
  rate_budget?: Partial<KnowledgeSourceRateBudget>;
  /** A namespace admin's secret policy, sent with no other change but
   *  `secret_allow_patterns`: "" follows the deployment default. */
  secret_policy?: SecretPolicy;
  /** RE2 patterns of identifiers that look like credentials and are kept as written;
   *  [] clears them. Sent with no other change but `secret_policy`. */
  secret_allow_patterns?: string[];
}

/** What a source's document writes do with a credential-shaped value; "" follows the
 *  deployment default. */
export type SecretPolicy = "" | "redact" | "hold" | "refuse";

export interface KnowledgeSourceUpdateResult {
  name: string;
  items: Record<string, unknown>[];
  include: string[];
  config: Record<string, unknown>;
  added: Record<string, unknown>[];
  removed: Record<string, unknown>[];
  probe: KnowledgeSourceProbe;
  /** A slack source: its channels, its backfill window, its read floor and the notice to
   *  post. */
  channels?: KnowledgeSourceChannel[];
  backfill_days?: number | null;
  read_floor_days?: number | null;
  notice?: string;
  /** A recording source: its recording links as now in force. */
  recording_links?: boolean;
  /** A shared source of a native kind: its options and author-tagged types as stored. */
  kind_options?: KnowledgeSourceKindOptions | null;
  author_tag_types?: string[] | null;
  /** A confirmation: the channels whose reading it started. */
  confirmed?: string[];
  /** A card change: the card as stored, here only its archive. */
  card?: { lifecycle?: SourceLifecycle | null } | null;
  /** The request fields the server did not know. */
  ignored_args?: string[];
}

/** Resolve link types without accessing the provider or importing content. */
export function parseKnowledgeSourceLinks(
  id: Ns,
  links: string[],
  opts: RequestOpts = {},
): Promise<{ links: KnowledgeSourceParsedLink[] }> {
  return post("/v1/knowledge.source.parse_links", { org: id.org, namespace: id.namespace, links }, opts.signal);
}

export function updateKnowledgeSource(
  id: Ns,
  name: string,
  changes: KnowledgeSourceUpdateChanges,
  opts: RequestOpts = {},
): Promise<KnowledgeSourceUpdateResult> {
  return post("/v1/knowledge.source.update", { ...changes, org: id.org, namespace: id.namespace, name }, opts.signal);
}

/** Pause or resume a worker source: `paused` is the one change the request names, since
 *  the server refuses it beside any other. */
export function pauseSource(id: Ns, name: string, paused: boolean): Promise<KnowledgeSourcePauseResult> {
  return post("/v1/knowledge.source.update", { org: id.org, namespace: id.namespace, name, paused });
}

export async function listKnowledgeSources(id: Ns, opts: RequestOpts = {}): Promise<KnowledgeSourceList> {
  return post<KnowledgeSourceList>("/v1/knowledge.source.list", { org: id.org, namespace: id.namespace }, opts.signal);
}

/** One document source of an org as Health → Sources lists it (`knowledge.source.list_org`). */
export interface OrgSourceRow {
  namespace: string;
  name: string;
  kind: string;
  /** current · behind · not_syncing · paused · unknown, by the rule a read's coverage and the
   *  catalogue card use; a row that shows its `rate` also reads paused while that budget is
   *  paused. A later server may send another. */
  state: string;
  /** When its last sync turn ended; null before the first. */
  last_synced_at: string | null;
  /** The age its copies may reach before it reads as behind; null with none. */
  lag_bound_s: number | null;
  /** The last turn's error as the namespace's readers are shown it; "" for none. */
  detail: string;
  /** Its upstream budget, for an admin of the namespace; null for anyone else, when unread,
   *  and for a connected source. */
  rate: KnowledgeSourceRate | null;
  /** Whether the caller administers the row's namespace. */
  can_retry: boolean;
  /** Its failed items by class; null for a source a worker syncs, a mirrored source, and
   *  before a turn that read its waits; absent from an older server. */
  failed_counts?: FailedCounts | null;
  /** The last turn's status as the source's sync block shows it: ok, failed, rate_limited,
   *  upstream_disabled and the others; "" before any turn; absent from an older server. */
  status?: string;
  /** With `upstream_disabled`: the upstream's reason and what an admin does; null otherwise. */
  disabled?: UpstreamDisabled | null;
  /** The dependency holding the source's sync; null when none holds it. */
  dependency_hold?: DependencyHold | null;
}

/** One live registration with a leg in the last 24 hours or a breaker change in the last 7
 *  days, as Health → Sources lists it. */
export interface OrgLiveRow {
  namespace: string;
  name: string;
  engine: string;
  /** closed · open · half_open. */
  breaker: string;
  opened_at: string | null;
  /** Legs over the last 24 hours by outcome, "<state>" or "<state>:<reason>". */
  outcomes_24h: Record<string, number>;
  /** Live legs the org may run at once across the deployment; each process takes a share. */
  org_cap: number;
}

export interface OrgSourcePage {
  sources: OrgSourceRow[];
  live: OrgLiveRow[];
  /** The call that reads the next page; null on the last. */
  next: { op: string; arguments: Record<string, unknown> } | null;
  /** `<op>: <effect> (<reason>)` notes of what the answer left unread. */
  degraded?: string[];
}

/** A page of the org's document sources (`rows: "synced"`) or live registrations
 *  (`rows: "live"`), for an org admin; `cursor` is the last page's `next` cursor. */
export function listOrgSources(
  body: { org: string; rows: "synced" | "live"; page_size: number; cursor?: string },
  opts: RequestOpts = {},
): Promise<OrgSourcePage> {
  return post<OrgSourcePage>("/v1/knowledge.source.list_org", body, opts.signal);
}

/** A namespace's live registration, the fields Health → Sources reads. */
export interface LiveSourceEntry {
  name: string;
  engine: string;
}

/** The most live registrations one `live.source.list` call answers. */
export const LIVE_SOURCES_MAX = 1000;

/** A namespace's live registrations, the first `LIVE_SOURCES_MAX`. */
export function listLiveSources(id: Ns, opts: RequestOpts = {}): Promise<{ sources: LiveSourceEntry[] }> {
  return post("/v1/live.source.list", { org: id.org, namespace: id.namespace, limit: LIVE_SOURCES_MAX }, opts.signal);
}

export async function inspectKnowledgeSource(
  id: Ns,
  name: string,
  opts: RequestOpts = {},
): Promise<KnowledgeSourceDetail> {
  return post("/v1/knowledge.source.inspect", { org: id.org, namespace: id.namespace, name }, opts.signal);
}

/** Whether a person reads an item, and why, as reason codes only: the answer holds no title,
 *  text or count. */
export interface AccessExplanation {
  reads: boolean;
  codes: string[];
  ignored_args?: string[] | null;
}

/** Why `principal` (an email or a sign-in subject) can or cannot read `item` (its address as
 *  its source names it) in the place. */
export async function explainAccess(
  id: Ns,
  item: string,
  principal: string,
  opts: RequestOpts = {},
): Promise<AccessExplanation> {
  return post<AccessExplanation>(
    "/v1/knowledge.access.explain",
    { org: id.org, namespace: id.namespace, item, principal },
    opts.signal,
  );
}

/** `dryRun` probes the credential and stores nothing. */
export async function addKnowledgeSource(id: Ns, form: SourceForm, dryRun: boolean): Promise<KnowledgeSourceAddResult> {
  return post<KnowledgeSourceAddResult>("/v1/knowledge.source.add", sourceAddBody(id.org, id.namespace, form, dryRun));
}

/** Closing the Check dialog aborts the probe through `opts.signal`. */
export async function checkKnowledgeSource(
  id: Ns,
  name: string,
  opts: RequestOpts = {},
): Promise<KnowledgeSourceCheckResult> {
  return post<KnowledgeSourceCheckResult>(
    "/v1/knowledge.source.check",
    { org: id.org, namespace: id.namespace, name },
    opts.signal,
  );
}

export async function rotateKnowledgeSource(
  id: Ns,
  name: string,
  credential: string,
): Promise<KnowledgeSourceRotateResult> {
  return post<KnowledgeSourceRotateResult>("/v1/knowledge.source.rotate", {
    org: id.org,
    namespace: id.namespace,
    name,
    credential,
  });
}

/** Retires a source. `forGood`: its documents are removed for good too, which cannot be
 *  undone, recorded with why and who asked (an empty requester records the caller). */
export async function removeKnowledgeSource(
  id: Ns,
  name: string,
  confirm: string,
  forGood: RemovalAsk | null = null,
): Promise<KnowledgeSourceRemoveResult> {
  return post<KnowledgeSourceRemoveResult>("/v1/knowledge.source.remove", {
    org: id.org,
    namespace: id.namespace,
    name,
    confirm,
    ...(forGood ? { delete_documents: true, ...askedBody(forGood) } : {}),
  });
}

/** Records a sync request. `acceptAbsent`: the request also accepts the loss of the copies
 *  an assigned source's held retirement keeps, which takes a turn that lists every
 *  document, so `full` is sent true whatever it says. A server a release behind names
 *  `accept_absent` in the answer's `ignored_args` and records a plain full request.
 *  `retry`: the failure classes whose given-up items get one more try, sent without
 *  `full`, which the server refuses beside it. */
export async function syncKnowledgeSourceNow(
  id: Ns,
  name: string,
  full: boolean,
  acceptAbsent = false,
  retry?: FailureClass[],
): Promise<KnowledgeSourceSyncNowResult> {
  return post<KnowledgeSourceSyncNowResult>("/v1/knowledge.source.sync_now", {
    org: id.org,
    namespace: id.namespace,
    name,
    ...(retry?.length ? { retry } : acceptAbsent ? { full: true, accept_absent: true } : { full }),
  });
}

/** A partial update of a source's retention. A change that deletes stored documents sends
 *  a dry run first, then `confirm` (the source's name) with the dry run's
 *  `preview_sha256`; `cancel_pending` alone stops a pending change. */
export interface SetRetentionBody {
  retention_days?: number;
  retention_scope?: "discussions" | "all";
  /** A recording source: delete copies of transcripts Zoom deleted; on needs a done check. */
  follow_store?: boolean;
  /** A recording source: start a Zoom check, or answer the one running; sent alone. */
  start_store_check?: boolean;
  cancel_pending?: string;
  dry_run?: boolean;
  confirm?: string;
  preview_sha256?: string;
}

export interface SetRetentionResult {
  name: string;
  retention_days: number;
  retention_scope: string;
  effective_retention: EffectiveRetention | null;
  changed: boolean;
  would_delete: WouldDelete | null;
  pending_change: PendingChange | null;
  previous: { retention_days: number; retention_scope: string; follow_store?: boolean } | null;
  /** What a cancel kept, as a sentence. */
  restored: string;
  retention_unreadable: boolean;
  /** Absent from an older server. */
  follow_store?: boolean;
  store_check?: StoreCheck | null;
  ignored_args?: string[];
}

/** Sets, previews or cancels a source's retention (namespace admins). Not idempotent: a
 *  failed confirm may have opened its pending change. */
export function setSourceRetention(id: Ns, name: string, body: SetRetentionBody): Promise<SetRetentionResult> {
  return post("/v1/knowledge.source.set_retention", { ...body, org: id.org, namespace: id.namespace, name });
}

/** A change of a source's exclusion rules. A rule that deletes stored items, and any
 *  removal, sends a dry run first, then `confirm` (the source's name), with the dry run's
 *  `preview_sha256` for a rule that deletes; `cancel_pending` alone stops a rule's pending
 *  change, removing the rule. */
export interface SetRulesBody {
  add?: RuleInput[];
  remove?: string[];
  cancel_pending?: string;
  dry_run?: boolean;
  confirm?: string;
  preview_sha256?: string;
}

export interface SetRulesResult {
  name: string;
  /** The source's active rules after the call. */
  rules: RuleOut[];
  /** One per added rule, then one per removed rule. */
  previews: RulePreview[];
  /** A dry run's counts when an added rule deletes stored items; null otherwise. */
  would_delete: WouldDelete | null;
  /** Items a removed rule excluded that the store still lists, read again at the next sync. */
  returns_now: number;
  returns_now_exact: boolean;
  pending_changes: PendingChange[];
  /** What a removal or a cancel did, as a sentence. */
  removed: string;
  changed: boolean;
  ignored_args?: string[];
}

/** Adds, previews, removes or cancels a source's exclusion rules (namespace admins). Not
 *  idempotent: a failed confirm may have written its rule. */
export function setSourceRules(id: Ns, name: string, body: SetRulesBody): Promise<SetRulesResult> {
  return post("/v1/knowledge.source.set_rules", { ...body, org: id.org, namespace: id.namespace, name });
}

/** Lists a source's held values (`cursor`: the last answer's `next_cursor`), or
 *  releases or purges the one `item_id` names; `confirm` is the item id again, without
 *  which the server describes the item and changes nothing. Not idempotent. */
export function knowledgeSourceHeld(
  id: Ns,
  name: string,
  body: { action?: "list" | "release" | "purge"; item_id?: string; confirm?: string; cursor?: string },
  opts: RequestOpts = {},
): Promise<HeldAnswer> {
  return post<HeldAnswer>(
    "/v1/knowledge.source.held",
    { ...body, org: id.org, namespace: id.namespace, name },
    opts.signal,
  );
}

/** Changes a source's exclusion list: `add` excludes the documents at these addresses,
 *  retiring their copies, and `remove` lets excluded documents back in. Each address is a
 *  document's `source_uri`. Not idempotent: a failed call may have written the list. */
/** `asked`: why the documents are excluded and who asked, recorded in the audit log; an
 *  older server names them in `ignored_args`. */
export function excludeFromSource(
  id: Ns,
  name: string,
  change: { add?: string[]; remove?: string[] },
  asked: RemovalAsk | null = null,
): Promise<KnowledgeSourceExcludeResult> {
  return post<KnowledgeSourceExcludeResult>("/v1/knowledge.source.exclude", {
    org: id.org,
    namespace: id.namespace,
    name,
    add: change.add ?? [],
    remove: change.remove ?? [],
    ...(asked ? askedBody(asked) : {}),
  });
}

/** A worker source as its preview and its registration take it. `replaces`: the id of the
 *  caller's own source of this name whose selection the request replaces; every other
 *  field but `selection` is then that source's own. */
export interface WorkerSourceSetupBody {
  name: string;
  worker_id: string;
  profile_digest: string;
  connection_id: string;
  mode: "live" | "snapshot" | "selected_refresh";
  /** Seconds between refreshes of a `selected_refresh` source; null for another mode. */
  interval_seconds: number | null;
  team_access: boolean;
  /** The exact resources the source reads, in order. */
  selection: { type: "resource"; id: string }[];
  /** Left out by a first registration. */
  replaces?: string;
}

/** What a preview answers: with `ok`, what the source reads and keeps, the proof a
 *  registration sends back (`fingerprint`, `evidence`, usable until `expires_at`, Unix
 *  seconds) and what a replacement changes. Any other status carries nothing else. */
export interface WorkerSourcePreview {
  status: string;
  reader_policy?: string | null;
  stores_copy?: boolean | null;
  disclosure?: string | null;
  selected?: number | null;
  fingerprint?: string | null;
  evidence?: string | null;
  expires_at?: number | null;
  /** Resources the new selection adds, drops and shares with the held one. */
  adds?: number | null;
  removes?: number | null;
  keeps?: number | null;
  /** Whether each member who linked the source must link it again. */
  team_links_end?: boolean | null;
  /** Stored copies the new selection does not hold, which the next turn removes. */
  retiring?: number | null;
}

export interface WorkerSourceRegistered {
  status: string;
  source_id?: string | null;
  name?: string | null;
  /** What a replacement does to the stored copies: `retiring`, `kept` or `none`. */
  copies?: string | null;
  retiring?: number | null;
}

/** Check a worker source's selection through the caller's own account; nothing is
 *  written. The server proves access to each resource inside the call, which outlasts the
 *  default bound for a large selection, so the call takes the long one, and the caller's
 *  signal still cancels it. */
export function previewWorkerSource(
  id: Ns,
  setup: WorkerSourceSetupBody,
  opts: RequestOpts = {},
): Promise<WorkerSourcePreview> {
  const bound = AbortSignal.timeout(LONG_CALL_MS);
  return post(
    "/v1/knowledge.source.worker_preview",
    { org: id.org, namespace: id.namespace, ...setup },
    opts.signal ? AbortSignal.any([opts.signal, bound]) : bound,
  );
}

/** Register the worker source a preview showed, with that preview's proof. */
export function registerWorkerSource(
  id: Ns,
  setup: WorkerSourceSetupBody,
  fingerprint: string,
  evidence: string,
): Promise<WorkerSourceRegistered> {
  return post("/v1/knowledge.source.worker_register", {
    org: id.org,
    namespace: id.namespace,
    ...setup,
    fingerprint,
    evidence,
  });
}

/** A source's assignment to a worker subject, as the assignment and its preview take it:
 *  the whole assignment is sent each time, and the server changes the stored one to it. */
export interface SourceAssignment {
  name: string;
  worker_subject: string;
  reader: string;
  ref: string;
  generation: number;
  profile_digest: string;
  /** `selected`: the items are the documents; `listed`: the one item is a container. */
  selection: string;
  changed_since: boolean;
  items: { id: string }[];
  max_documents: number;
  paused: boolean;
  /** Who reads the copies: `namespace`, every reader of the namespace; `mirrored`, the
   *  readers each upload's access list names. Left out, a held source keeps its own;
   *  another switches it, and a switch to `namespace` needs `preview_sha256`. */
  access?: "namespace" | "mirrored";
  /** With `mirrored`: seconds a copy's list is trusted after the worker read it; left
   *  out, the deployment's default. */
  permission_lag_bound_s?: number;
  /** The `preview_sha256` of this assignment's preview: confirms a switch to
   *  `namespace`, which widens who reads the copies. */
  preview_sha256?: string;
}

/** What an assignment would do: whether it makes or changes the source, who reads the
 *  copies, whether a copy is stored, whether later matches are included and how many
 *  items it names. A mirrored plan also answers the deployment's limits on its bound,
 *  0 otherwise and from a server that does not send them. */
export interface AssignmentPreview {
  name: string;
  source_id: string;
  created: boolean;
  changed: boolean;
  access_rule: AccessRule;
  stores_copy: boolean;
  includes_later_matches: boolean;
  item_count: number;
  permission_lag_bound_min_s?: number;
  permission_lag_bound_max_s?: number;
  permission_lag_bound_default_s?: number;
  /** A switch of a held source's access: `narrow` (namespace to mirrored) or `widen`
   *  (mirrored to namespace), "" for none; then the copies the source holds now, of a
   *  mirrored source's those whose list is past its bound, and for a widening the live
   *  grants on the namespace and the `preview_sha256` that confirms it. Absent from an
   *  older server. */
  switch?: "" | "narrow" | "widen";
  copies?: number;
  access_stale?: number;
  readers?: number;
  preview_sha256?: string;
}

export interface AssignmentSaved {
  name: string;
  source_id: string;
  created: boolean;
  changed: boolean;
  /** How the call switched who reads the copies; "" for no switch. */
  switch?: "" | "narrow" | "widen";
}

/** Preview an assignment with the assignment's own checks; nothing is written. */
export function previewAssignment(
  id: Ns,
  assignment: SourceAssignment,
  opts: RequestOpts = {},
): Promise<AssignmentPreview> {
  return post(
    "/v1/knowledge.source.worker_assign_preview",
    { org: id.org, namespace: id.namespace, ...assignment },
    opts.signal,
  );
}

/** Whether every live process stores and checks a mirrored source's access lists
 *  (`ops.capabilities`' `access_lists`): until then no source is assigned as mirrored. */
export async function accessListsEnforced(signal?: AbortSignal): Promise<boolean> {
  const out = await post<{ access_lists?: string }>("/v1/ops.capabilities", {}, signal);
  return out.access_lists === "enforced";
}

/** Send a source's whole assignment; only the subject that assigned it is answered. */
export function assignSource(id: Ns, assignment: SourceAssignment): Promise<AssignmentSaved> {
  return post("/v1/knowledge.source.worker_assign", { org: id.org, namespace: id.namespace, ...assignment });
}

/** Position in a collection's ordered worker profile list: an answer's `next_page`. */
export interface WorkerProfileCursor {
  worker_id: string;
  profile_digest: string;
}

/** One approved worker profile with the caller's own account on it: ids only. */
export interface WorkerAccountChoice {
  worker_id: string;
  profile_digest: string;
  approved_modes: string[];
  approved_team_access: boolean;
  /** Who creates an account on the profile; a server that does not say reads as `operator`. */
  authorization?: "person" | "operator";
  account_linked: boolean;
  connection_id?: string | null;
  /** Exact decimal text; "0" when the caller has no account. */
  connection_generation: string;
}

export interface WorkerAccountsPage {
  status: "ok" | "denied" | "unavailable";
  profiles?: WorkerAccountChoice[];
  next_page?: WorkerProfileCursor | null;
}

export interface WorkerDisconnectResult {
  status: "ok" | "denied" | "overloaded" | "unavailable";
  credential?: "deleted" | "kept" | "pending" | "none";
}

/** The worker profiles a collection approves, with the caller's own account on each. */
export function listWorkerAccounts(
  org: string,
  namespace: string,
  page: { limit: number; after?: WorkerProfileCursor | null },
  opts: RequestOpts = {},
): Promise<WorkerAccountsPage> {
  const body = { org, namespace, limit: page.limit, ...(page.after ? { after: page.after } : {}) };
  return post("/v1/knowledge.source.worker_accounts", body, opts.signal);
}

/** Disconnect the caller's own accounts on one profile of a collection. */
export function disconnectWorkerAccount(
  org: string,
  namespace: string,
  workerId: string,
  profileDigest: string,
  opts: RequestOpts = {},
): Promise<WorkerDisconnectResult> {
  return post(
    "/v1/knowledge.source.worker_disconnect",
    { org, namespace, worker_id: workerId, profile_digest: profileDigest },
    opts.signal,
  );
}

/** What the server behind a worker account supports. With `ok`, a word for each key:
 *  `supported`, `unsupported` or `unknown`; any other status carries none. */
export type WorkerCapabilities = { status: string } & Partial<Record<CapabilityKey, string | null>>;

/** One worker account: its worker, its profile and the caller's own connection on it. */
export interface WorkerAccountIds {
  workerId: string;
  profileDigest: string;
  connectionId: string;
}

/** Ask the worker what the server behind the caller's own account supports. The answer is
 *  returned as sent and kept nowhere: each call asks the worker again. */
export function workerCapabilities(
  org: string,
  namespace: string,
  account: WorkerAccountIds,
  opts: RequestOpts = {},
): Promise<WorkerCapabilities> {
  return post(
    "/v1/knowledge.source.worker_capabilities",
    {
      org,
      namespace,
      worker_id: account.workerId,
      profile_digest: account.profileDigest,
      connection_id: account.connectionId,
    },
    opts.signal,
  );
}

/** One resource of a worker account: the exact id a selection names, and the server's
 *  title for it. */
export interface WorkerResource {
  id: string;
  title: string;
}

export type WorkerResourcesStatus =
  | "ok"
  | "denied"
  | "reconnect"
  | "unsupported"
  | "overloaded"
  | "timeout"
  | "unavailable";

/** One page of an account's resources. `next_cursor` reads the page after it, with the
 *  same query. `complete` says this page is the last the server offers and holds every row
 *  of it; without it the pages read may not be everything. Only `ok` carries rows. */
export interface WorkerResourcesPage {
  status: WorkerResourcesStatus;
  items: WorkerResource[];
  next_cursor?: string | null;
  complete?: boolean;
}

/** List the resources of the caller's own worker account, or search them with `query`.
 *  The answer is returned as sent and kept nowhere: each call asks the worker again. */
export function listWorkerResources(
  id: Ns,
  account: WorkerAccountIds,
  opts: { query?: string; cursor?: string | null; signal?: AbortSignal } = {},
): Promise<WorkerResourcesPage> {
  return post(
    "/v1/knowledge.source.worker_resources",
    {
      org: id.org,
      namespace: id.namespace,
      worker_id: account.workerId,
      profile_digest: account.profileDigest,
      connection_id: account.connectionId,
      query: opts.query ?? "",
      ...(opts.cursor ? { cursor: opts.cursor } : {}),
    },
    opts.signal,
  );
}

/** A removal's reason, and its requester only when one was typed. */
function askedBody(asked: RemovalAsk): { reason: RemovalReason; requester?: string } {
  const requester = asked.requester.trim();
  return requester ? { reason: asked.reason, requester } : { reason: asked.reason };
}
