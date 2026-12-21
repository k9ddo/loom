/**
 * A namespace's document sources: the shared folders, project document stores, page
 * stores' pages and meeting transcripts its documents are pulled from, each with its
 * last sync. Shown on a repository's card (for its docs namespace) and on the Library
 * (for the namespace in view): a reader sees them. An admin manages the shared-credential
 * sources, and a writer manages the sources they added from their own connected account.
 * An admin also assigns a source to a worker subject from Add a source; its row takes the
 * focus when the list read after the save holds it.
 * A worker source is paused, resumed, refreshed and retired from its row; the owner of a
 * registered one edits its selection there and opens what the server behind its account
 * supports, and the subject that assigned one edits its assignment there. An assigned
 * source that holds a retirement says so on its row, and the subject that assigned it or
 * a platform admin accepts the loss from the row's menu. A source that excludes documents
 * counts them on its row; its details list them, exclude a listed document and let an
 * excluded one back in. Where the server
 * answers a member's own worker accounts, the Library's open section shows "Worker
 * accounts"; whatever they answer, it says once how a connection the person started there
 * ended.
 * A source whose copies live in the place shows its retention and each confirmed change
 * that deletes documents when its hour has passed, which an admin stops from the row
 * (Cancel); a source whose sync stopped because Loom couldn't read its retention, its
 * legal holds or the words kept out after erasures says so, with the admin's remedy.
 * Read once when the card is opened (a folded card asks nothing) or the Library's place
 * view opens, the read deciding whether its button shows; the dialogs load on first
 * use. The counts are information only; the one thing a row waits for a person to confirm
 * is the loss a held retirement keeps back.
 */
import { lazy, Suspense, useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import {
  listKnowledgeSources,
  listWorkerAccounts,
  setSourceRetention,
  syncKnowledgeSourceNow,
  type WorkerAccountIds,
} from "../api/knowledgeSources";
import { setViewParam, urlParam, useStore } from "../lib/state";
import { useUrlParam } from "../lib/useUrlParam";
import { ExternalLink } from "../components/ui/ExternalLink";
import { ApiError } from "../lib/errors";
import { useAbortableEffect } from "../lib/hooks";
import {
  ACCEPT_ABSENT_LABEL,
  BLOCKED_ACTION,
  BLOCKED_LINE,
  absentHeldLine,
  absentHeldSourcesWords,
  accessCountsLine,
  actorScope,
  copiesExpired,
  copiesWithheld,
  copyCountsLine,
  detailsHidden,
  excludedWords,
  heldLinkText,
  isAssignedSource,
  isWorkerSource,
  canReadAgain,
  channelName,
  channelStatusWords,
  slackChannelsOf,
  slackErrorShown,
  slackFollowLine,
  slackRowLine,
  outsideBound,
  NO_CONTROLS_REASON,
  PRIVACY_AND_RETENTION,
  PROFILE_CHANGED,
  rateLimitLine,
  retentionLine,
  retentionSummary,
  takesControls,
  typedCounts,
  silentLine,
  sourceActions,
  SYNC_OFF,
  syncBadge,
  TIP_LINE_STATUSES,
  waitingNote,
  syncCounts,
  syncRequestWords,
  STORE_WORDS,
  startedStoreCheck,
  storeCheckRowLine,
  unconvertedDetail,
  withheldSourcesWords,
  workerKind,
  type KnowledgeSource,
  type PendingChange,
  type PlaceNoun,
  type SourceAction,
  type SourceCaller,
  type SyncTone,
} from "../lib/knowledgeSources";
import { NotAppliedError } from "../lib/notApplied";
import { isOpAbsent } from "../lib/opAbsent";
import { RULE_WORDS } from "../lib/sourceRules";
import { hasPlatformAdminClaim } from "../lib/role";
import { workerAccountWords, workerStatusWords } from "../lib/workerStatusWords";
import { PHONE_QUERY, useMedia } from "../lib/useMedia";
import { NameBadge } from "../components/AgentBadge";
import { ColumnValue } from "../components/ColumnValue";
import { LegalHoldBadge, orderedHolds } from "../components/LegalHoldBadge";
import type { LegalHold } from "../api/legalHolds";
import {
  holdLink,
  openHoldItems,
  placeHoldItems,
  useHoldFacts,
  usePlacement,
  waitingDeletions,
} from "../lib/legalHolds";
import { momentAhead } from "../lib/format";
import { Skeleton } from "../components/Skeleton";
import { IconButton } from "../components/IconButton";
import { BusyButton } from "../components/ui/BusyButton";
import { toast, toastError } from "../components/Toast";
import { ListTime, LoadingSkeleton, TipTarget } from "../components/ui";
import { Tip } from "../components/ui/Tooltip";
import { ListState } from "../components/ui/ListState";
import { RowMenu, type RowMenuItem } from "../components/ui/RowMenu";
import type { SourceDestinations } from "./SourceDestination";
import { SourcesTabs } from "./SourcesTabs";
import { sourceColumns } from "../lib/sourceColumns";
import { docsUrl } from "../lib/docsLinks";

const AddSourceDialog = lazy(() =>
  import("../flows/KnowledgeSourceDialog").then((m) => ({ default: m.AddSourceDialog })),
);
// The Library's add dialog, where the person picks the destination.
const AddSourceToDestination = lazy(() =>
  import("./SourceDestination").then((m) => ({ default: m.AddSourceToDestination })),
);
const CheckSourceDialog = lazy(() =>
  import("../flows/KnowledgeSourceDialog").then((m) => ({ default: m.CheckSourceDialog })),
);
const PlaceLegalHoldDialog = lazy(() =>
  import("../flows/PlaceLegalHoldDialog").then((m) => ({ default: m.PlaceLegalHoldDialog })),
);
const SyncNowDialog = lazy(() => import("../flows/KnowledgeSourceDialog").then((m) => ({ default: m.SyncNowDialog })));
const AcceptAbsentDialog = lazy(() =>
  import("../flows/KnowledgeSourceDialog").then((m) => ({ default: m.AcceptAbsentDialog })),
);
const RotateSourceDialog = lazy(() =>
  import("../flows/KnowledgeSourceDialog").then((m) => ({ default: m.RotateSourceDialog })),
);
const SourceDetailsDialog = lazy(() =>
  import("../flows/SourceDetailsDialog").then((m) => ({ default: m.SourceDetailsDialog })),
);
const EditSourceItemsDialog = lazy(() =>
  import("../flows/EditSourceItemsDialog").then((m) => ({ default: m.EditSourceItemsDialog })),
);
const SourcePushDialog = lazy(() => import("../flows/SourcePushDialog").then((m) => ({ default: m.SourcePushDialog })));
const RateBudgetDialog = lazy(() => import("../flows/RateBudgetDialog").then((m) => ({ default: m.RateBudgetDialog })));
const RetireSourceDialog = lazy(() =>
  import("../flows/KnowledgeSourceDialog").then((m) => ({ default: m.RetireSourceDialog })),
);
const PauseSourceDialog = lazy(() =>
  import("../flows/PauseSourceDialog").then((m) => ({ default: m.PauseSourceDialog })),
);
const StopDeletionDialog = lazy(() =>
  import("../flows/SourceRetentionDialogs").then((m) => ({ default: m.StopDeletionDialog })),
);
const SourceHeldPanel = lazy(() => import("./SourceHeldPanel").then((m) => ({ default: m.SourceHeldPanel })));
const SourcePrivacyDialog = lazy(() =>
  import("../flows/SourcePrivacyDialog").then((m) => ({ default: m.SourcePrivacyDialog })),
);
const WorkerAccountsDialog = lazy(() =>
  import("../flows/WorkerAccounts").then((m) => ({ default: m.WorkerAccountsDialog })),
);
const WorkerCapabilitiesDialog = lazy(() =>
  import("../flows/WorkerCapabilities").then((m) => ({ default: m.WorkerCapabilitiesDialog })),
);
const WorkerSourceEditDialog = lazy(() =>
  import("../flows/WorkerSourceEdit").then((m) => ({ default: m.WorkerSourceEditDialog })),
);
const AssignedSourceEditDialog = lazy(() =>
  import("../flows/AssignedSourceEdit").then((m) => ({ default: m.AssignedSourceEditDialog })),
);

/** How a returned connection ended, said once. A live region announces a change to its
 *  text, not the text it mounts with: it mounts empty and takes its text once it is on the
 *  page, which is when its key leaves the address. */
function Said({ text }: { text: string }) {
  const [on, setOn] = useState(false);
  useEffect(() => {
    setOn(true);
    setViewParam("worker_account", null);
  }, []);
  return (
    <p role="status" className="text-sm">
      {on ? text : ""}
    </p>
  );
}

const TONE_STATE: Record<SyncTone, BadgeState> = { ok: "success", warn: "warning", danger: "danger", muted: "neutral" };

/** The Library's Sources toggle, by its `data-focus-key`: its press keeps the focus on it. */
export const SOURCES_TOGGLE_FOCUS = "sources-toggle";

type State =
  | { kind: "loading" }
  | {
      kind: "ready";
      sources: KnowledgeSource[];
      enabled: boolean;
      accepts: boolean;
      selfService: boolean;
      /** How many sources are silent or lost their copies this week, in words; "" for none. */
      copyCounts: string;
      /** How many sources have withheld copies, in words; "" for none. */
      withheld: string;
      /** How many sources hold a retirement, in words; "" for none. */
      held: string;
    }
  | { kind: "absent" }
  | { kind: "refused" }
  | { kind: "error"; error: unknown };

// `edit` edits a native source's items; `edit-selection` a registered worker source's
// selection; `edit-assignment` an assigned source's documents and document limit;
// `accept-absent` accepts the loss of the copies an assigned source's held retirement keeps;
// `stop-deletion` stops a pending change and `privacy` opens Privacy and retention…, which
// also saves retention settings or exclusion rules Loom couldn't read again; `rate` sets a
// source's declared upstream rate.
type Verb =
  | "rate"
  | "check"
  | "sync"
  | "accept-absent"
  | "rotate"
  | "retire"
  | "push"
  | "edit"
  | "edit-selection"
  | "edit-assignment"
  | "pause"
  | "resume"
  | "hold"
  | "stop-deletion"
  | "privacy"
  | "held";

function SourceRow({
  s,
  namespace,
  items,
  holdFacts,
  admin,
  idle,
  onOpen,
  onMenu,
  onStopDeletion,
  onSaveRetention,
  onSaveRules,
  onCheckAgain,
  onCheckStore,
  onHeld,
}: {
  s: KnowledgeSource;
  namespace: string;
  items: RowMenuItem[];
  /** The page's read of the namespace's holds, for the badge's tooltip. */
  holdFacts: ReadonlyMap<string, LegalHold>;
  /** The caller is the namespace's admin: they stop a pending deletion and act on a
   *  source whose sync stopped because Loom couldn't read what governs it. */
  admin: boolean;
  /** No other change runs on the page: the row's actions may start. */
  idle: boolean;
  onOpen: () => void;
  /** The row's menu opens. */
  onMenu?: () => void;
  onStopDeletion: (change: PendingChange) => void;
  onSaveRetention: () => void;
  /** Opens Privacy and retention… at its exclusion rules. */
  onSaveRules: () => void;
  onCheckAgain: () => void;
  /** Starts a Zoom check of a recording source again. */
  onCheckStore: () => void;
  /** Opens the source's held values. */
  onHeld: () => void;
}) {
  // The server shows a connected source's sync state only to its verified owner, a
  // crawl source's only to a current operator, an assigned source's to every reader of
  // its namespace, and a source worker's registration's to its owner and the place's
  // administrators. It names a connected source's owner to the place's administrators.
  const worker = isWorkerSource(s);
  const assigned = isAssignedSource(s);
  // A registration's turn, as the server answered it to this caller; null when it did not.
  const turn = typeof s.worker?.status === "string" ? s.worker : null;
  // Its copies are stored and no read serves them: how many, since when, and when they go.
  const withheld = assigned ? copiesWithheld(s.sync, s.created_at) : "";
  const badge = syncBadge(s.sync, s.credential_mode, s.max_documents, withheld);
  // Its last full listing dropped more copies than one turn may retire: they stay in
  // search until someone accepts the loss.
  const held = assigned ? absentHeldLine(s.sync) : "";
  // What an assigned source waits for, in words: its badge alone would hide the remedy.
  // The withheld line and the held line are shown below whatever the badge says.
  const waits =
    assigned && (badge.tone === "warn" || badge.tone === "danger") && badge.tip !== withheld && badge.tip !== held
      ? badge.tip
      : "";
  const expired = assigned ? copiesExpired(s.sync, s.created_at) : "";
  // Its copies are still served: the line says for how long nobody verified them. The
  // withheld line says the same and more.
  const silent = assigned && !withheld ? silentLine(s.sync, s.created_at) : "";
  // Its own rhythm is slower than a copy bound: every copy goes between two turns.
  const outside = assigned ? outsideBound(s.sync) : "";
  const privateSync = detailsHidden(s) || worker;
  const counts = syncCounts(s.sync);
  const reasons = unconvertedDetail(s.sync.unconverted_reasons);
  // How many documents its exclusion list keeps out, for every reader; its details list
  // them to the place's administrator and to whoever may change the list.
  const excluded = excludedWords(s.excluded);
  // When a rate-limited source's next request goes out. A Slack source: the first channel
  // it stopped reading, and a warning once it follows Slack's deletions and edits more
  // than 26 hours late. The follow times themselves are in its details.
  const limit = privateSync ? "" : rateLimitLine(s.sync);
  const slack = s.kind === "slack" && !privateSync;
  const stoppedChannels = slack ? slackChannelsOf(s).filter((c) => c.status !== "ok") : [];
  const channelLine = stoppedChannels.length
    ? `${channelStatusWords(stoppedChannels[0].status, channelName(stoppedChannels[0]))}${stoppedChannels.length > 1 ? ` +${stoppedChannels.length - 1} more` : ""}`
    : "";
  const follow = slack ? slackFollowLine(s.sync) : null;
  const waiting = waitingNote(s);
  // A native row whose status names its remedy shows the badge's tip, never the raw error,
  // which is a code or the upstream's words.
  const tipLine = !assigned && !privateSync && TIP_LINE_STATUSES.has(s.sync.status) ? badge.tip : "";
  const errorShown =
    !tipLine &&
    !!s.sync.error &&
    s.sync.status !== "ok" &&
    (s.kind !== "slack" || slackErrorShown(s.sync, stoppedChannels));
  // Its retention, each confirmed change that deletes documents once its hour has passed
  // (an admin stops one from here), and the documents in scope that have no date.
  // With none and no deletion pending, what keeps its documents, on a source whose copies
  // live in the namespace.
  const changes = s.pending_changes ?? [];
  const daysLine = retentionLine(s);
  const retention = daysLine || retentionSummary(s);
  const undated = daysLine ? (s.retention_unknown_time ?? 0) : 0;
  // Its sync stopped because Loom couldn't read what governs its documents.
  const reason = s.sync.status === "blocked" ? (s.sync.reason ?? "") : "";
  const stopped = BLOCKED_ACTION.get(reason);
  // Answered to a namespace admin alone: the deletions of its documents that wait on holds,
  // and a recording source's Zoom check, with what to do next.
  const deferred = waitingDeletions(s.deferred_deletions, s.kind);
  const storeLine = admin && s.kind === "recording" ? storeCheckRowLine(s.store_check, s.follow_store === true) : null;
  // Answered to a namespace admin alone, for an assigned source: copies withheld for a
  // stale access list, documents not stored without one, and those the worker kept back.
  const access = assigned ? accessCountsLine(s) : "";
  return (
    <li className="flex items-start gap-2 text-sm min-w-0" data-source={s.name}>
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-center gap-x-2 gap-y-0.5">
          {/* The name opens the source's details: its settings and the documents it wrote. */}
          <Link component="button" size="sm" className="font-mono" onClick={onOpen}>
            {s.name}
          </Link>
          {s.kind === "slack" && <span className="text-xs text-text-muted">{slackRowLine(s)}</span>}
          {/* Channels the follow item found that wait for their notice, apart from the
              sync badge, which keeps its status. */}
          {waiting && <Badge text={waiting} state="warning" size="sm" />}
          {/* Every reader of the place is answered whether a worker source is paused. */}
          {s.paused === true && <Badge text="Paused" state="neutral" size="sm" />}
          {/* Some copies may hold what the earlier field profile let leave until a full pass. */}
          {assigned && s.sync.profile_changed === true && <Badge text={PROFILE_CHANGED} state="info" size="sm" />}
          {/* Answered to a namespace admin alone: a link to the hold that names it, opened
              by keyboard from the row menu. */}
          {s.on_hold && s.hold_ids?.length ? (
            <LegalHoldBadge holdIds={s.hold_ids} namespace={namespace} facts={holdFacts} inRow />
          ) : null}
          {assigned && (
            // Who syncs it, and the subject that assigned it, which alone edits, pauses and
            // retires it, here, from the API or from the CLI.
            <span className="flex flex-wrap items-center gap-x-1 text-xs text-text-muted">
              Synced by <NameBadge name={s.worker_subject ?? ""} quiet />. Managed by{" "}
              <NameBadge name={s.managed_by ?? ""} quiet />.
            </span>
          )}
          {assigned ? (
            <TipTarget tip={badge.tip}>
              <Badge text={badge.text} state={TONE_STATE[badge.tone]} size="sm" />
            </TipTarget>
          ) : privateSync && !worker && !s.owned_by_caller && s.owner_subject ? (
            // An administrator of the place is told whom to ask: only the owner reconnects it.
            <span className="flex flex-wrap items-center gap-x-1 text-xs text-text-muted">
              Connected by <NameBadge name={s.owner_subject} quiet />, who sees its sync state. Ask them to reconnect it
              if results are missing.
            </span>
          ) : turn ? (
            <>
              {/* A registration read live takes no turn: it has no status to word until one is recorded. */}
              {(turn.status || turn.mode !== "live") && (
                <span className="text-xs text-text-muted">{workerStatusWords(turn.status ?? "")}</span>
              )}
              {turn.last_synced_at && (
                <span className="text-xs text-text-muted">
                  synced <ListTime time={turn.last_synced_at} quiet />
                </span>
              )}
              {turn.requested_at && (
                <span className="text-xs text-text-muted">
                  refresh requested <ListTime time={turn.requested_at} quiet />
                </span>
              )}
              {/* A turn read a resource before its interval because its server said it had changed. */}
              {turn.hinted_at && (
                <span className="text-xs text-text-muted">
                  refreshed early after a change notice <ListTime time={turn.hinted_at} quiet />
                </span>
              )}
            </>
          ) : privateSync ? (
            <span className="text-xs text-text-muted">
              {worker
                ? "Sync state is not shown for worker sources"
                : s.owned_by_caller
                  ? "Your access to this source could not be verified"
                  : "Sync state is not available to you"}
            </span>
          ) : (
            <TipTarget tip={badge.tip}>
              <Badge text={badge.text} state={TONE_STATE[badge.tone]} size="sm" />
            </TipTarget>
          )}
          {s.sync.last_synced_at && (
            <span className="text-xs text-text-muted">
              synced <ListTime time={s.sync.last_synced_at} quiet />
            </span>
          )}
          {s.sync.requested_at && (
            <span className="text-xs text-text-muted">
              sync requested <ListTime time={s.sync.requested_at} quiet />
            </span>
          )}
          {excluded && <span className="text-xs text-text-muted">{excluded}</span>}
          {/* An admin's link to the values its documents hold aside; a mirrored source,
              whose count is not answered, opens them from its row menu. */}
          {admin && (s.sync.held_now ?? 0) > 0 && (
            <Link component="button" type="button" size="sm" disabled={!idle} onClick={onHeld}>
              {heldLinkText(s.sync.held_now ?? 0)}
            </Link>
          )}
        </div>
        {/* The list's columns after the name and the state above, one line that wraps; an
            admin's add the Rate column, whose tip names the budget's limit. */}
        <dl className="flex flex-wrap gap-x-3 gap-y-0.5 text-xs">
          {sourceColumns(s, admin)
            .filter((c) => c.key !== "name" && c.key !== "state")
            .map((c) => (
              <div key={c.key} className="flex min-w-0 gap-1">
                <dt className="text-text-muted">{c.label}</dt>
                <dd className="min-w-0 break-words">
                  <ColumnValue value={c} />
                </dd>
              </div>
            ))}
        </dl>
        {counts && (
          <div className="text-xs text-text-muted tabular-nums">
            {reasons ? (
              <TipTarget tip={`Not converted: ${reasons}`} underline>
                {counts}
              </TipTarget>
            ) : (
              counts
            )}
          </div>
        )}
        {access && (
          <div className="text-xs text-text-muted tabular-nums break-words" data-testid="access-counts">
            {access}
            {(s.access_stale ?? 0) > 0 && (
              <>
                {" · "}
                <ExternalLink href={docsUrl("operations/alerts.md", "loomaccessliststale")} size="sm">
                  What to do
                </ExternalLink>
              </>
            )}
          </div>
        )}
        {(retention || changes.length > 0) && (
          <div className="text-xs text-text-muted break-words">
            {retention}
            {changes.map((c, i) => (
              <span key={c.id}>
                {retention || i > 0 ? " · " : ""}
                {typedCounts(c.by_type, c.documents)} will be deleted {momentAhead(c.deletes_at)}
                {admin && (
                  <>
                    {" · "}
                    <Link
                      component="button"
                      type="button"
                      size="sm"
                      disabled={!idle}
                      aria-label={`Cancel the deletion of ${typedCounts(c.by_type, c.documents)} from ${s.name}`}
                      onClick={() => onStopDeletion(c)}
                    >
                      Cancel
                    </Link>
                  </>
                )}
              </span>
            ))}
          </div>
        )}
        {undated > 0 && (
          <div className="text-xs text-text-muted">
            {undated} {undated === 1 ? "document has" : "documents have"} no date and {undated === 1 ? "is" : "are"}{" "}
            kept.
          </div>
        )}
        {stopped && (
          <div className="text-xs text-text-muted break-words">
            {BLOCKED_LINE[reason]}
            {admin && (
              <>
                {" "}
                <Link
                  component="button"
                  type="button"
                  size="sm"
                  disabled={!idle}
                  onClick={stopped === "retention" ? onSaveRetention : stopped === "rules" ? onSaveRules : onCheckAgain}
                >
                  {stopped === "retention"
                    ? "Save the retention settings again"
                    : stopped === "rules"
                      ? RULE_WORDS.saveAgain
                      : "Check again"}
                </Link>
              </>
            )}
          </div>
        )}
        {storeLine && (
          <div className="text-xs text-text-muted break-words">
            {storeLine.text}
            {storeLine.action && (
              <>
                {" "}
                <Link
                  component="button"
                  type="button"
                  size="sm"
                  disabled={!idle}
                  onClick={storeLine.action === "review" ? onSaveRetention : onCheckStore}
                >
                  {storeLine.action === "review" ? STORE_WORDS.review : STORE_WORDS.checkAgain}
                </Link>
              </>
            )}
          </div>
        )}
        {deferred.total > 0 && (
          <div className="text-xs text-text-muted">
            <TipTarget tip={deferred.byCause} underline>
              {deferred.total} {deferred.total === 1 ? "deletion" : "deletions"} deferred by legal holds
            </TipTarget>
          </div>
        )}
        {waits && <div className="text-xs text-text-muted break-words">{waits}</div>}
        {tipLine && <div className="text-xs text-text-muted break-words">{tipLine}</div>}
        {held && <div className="text-xs text-text-muted break-words">{held}</div>}
        {expired && <div className="text-xs text-text-muted break-words">{expired}</div>}
        {withheld && <div className="text-xs text-text-muted break-words">{withheld}</div>}
        {outside && <div className="text-xs text-text-muted break-words">{outside}</div>}
        {silent && <div className="text-xs text-text-muted break-words">{silent}</div>}
        {channelLine && <div className="text-xs text-text-muted break-words">{channelLine}</div>}
        {limit && <div className="text-xs text-text-muted break-words">{limit}</div>}
        {follow?.behind && <div className="text-xs text-warn break-words">{follow.text}</div>}
        {errorShown && <div className="text-xs text-text-muted break-words">{s.sync.error}</div>}
      </div>
      {items.length > 0 && <RowMenu name={s.name} items={items} onOpen={onMenu} />}
    </li>
  );
}

/** The place a list belongs to: what the add dialog's title names, and what the copy calls it. */
export type SourcesPlace = { label: string; noun: PlaceNoun };

interface SourcesListProps {
  org: string;
  /** The namespace the sources live in. */
  namespace: string;
  place: SourcesPlace;
  /** The caller is the namespace's admin: they add and manage shared-credential sources. */
  manageable: boolean;
  /** The caller may add a source from their own connected account and manage the ones they own. */
  connectedManageable?: boolean;
  /** Another change on the page is running: Add waits for it. */
  busy?: boolean;
  /** Render as the Library's own section under this heading: a button named for it, in
   *  the header's actions, that opens the section in `panel`, so the closed list takes no
   *  room above the rows. It shows only once the list has answered; an empty place its
   *  caller cannot add to shows it only once their worker accounts answered, or for a
   *  returned connection's sentence. */
  section?: string;
  /** Where the open section goes (below the page header). */
  panel?: HTMLElement | null;
  /** The Library's collections: the add dialog then lets the person pick where the copies
   *  go, this place first. Without it (a repository's card) the place is fixed. */
  destinations?: SourceDestinations;
  /** Lists one source's documents on the page that holds this list: an assigned source's
   *  details then offer it. Without it (a repository's card) they do not. */
  onShowDocuments?: (source: string) => void;
  /** A change of a source's exclusion list landed: a page that lists the place's
   *  documents reads them again. */
  onExclusionsChanged?: () => void;
}

export function SourcesList(props: SourcesListProps) {
  const scope = useStore(actorScope);
  const { section } = props;
  // How a connection of the person's own account ended, which the page the authorization
  // server returns to puts in the Library's address: said once. The key leaves when the
  // sentence is on the page (`Said`), so a list that is still loading, or hidden after a
  // failed read, keeps it for a reload; a word with no sentence leaves at once. Held here:
  // the list below starts again when the caller's role arrives.
  const [returned, setReturned] = useState("");
  useEffect(() => {
    const word = section ? urlParam("worker_account") : null;
    if (word === null) return;
    const sentence = workerAccountWords(word);
    if (!sentence) setViewParam("worker_account", null);
    setReturned(sentence);
  }, [section]);
  return (
    <ScopedSourcesList
      key={JSON.stringify([props.org, props.namespace, props.manageable, props.connectedManageable, scope])}
      {...props}
      returned={returned}
    />
  );
}

function ScopedSourcesList({
  org,
  namespace,
  place,
  manageable,
  connectedManageable = false,
  busy = false,
  section,
  panel,
  destinations,
  onShowDocuments,
  onExclusionsChanged,
  returned,
}: SourcesListProps & { returned: string }) {
  const whoami = useStore((s) => s.whoami);
  const navigate = useStore((s) => s.navigate);
  const subject = whoami?.subject;
  const canAdd = manageable || connectedManageable;
  const [state, setState] = useState<State>({ kind: "loading" });
  const headingId = useId();
  const panelId = useId();
  // The Library's panel is open while its address says so (`?sources=open`): the toggle, the
  // rail's Document sources, a reload, a copied link and Back all show the same. Read on
  // every render; a repository card's list has no section and ignores the key.
  const sourcesParam = useUrlParam("sources");
  const open = !!section && sourcesParam === "open";
  const phone = useMedia(PHONE_QUERY);
  const listFocus = useRef<HTMLElement>(null);
  const [nonce, setNonce] = useState(0);
  const [reading, setReading] = useState(true);
  const [reloadingItems, setReloadingItems] = useState(false);
  // Set whenever an item editor closes: Edit items waits for a read that succeeds, so it
  // never opens on items the server may no longer hold.
  const [itemsStale, setItemsStale] = useState(false);
  const [adding, setAdding] = useState(false);
  // `change` is the pending change a `stop-deletion` stops; `rules` opens `privacy` at the
  // source's exclusion rules.
  const [acting, setActing] = useState<{
    verb: Verb;
    source: KnowledgeSource;
    change?: PendingChange;
    rules?: boolean;
  } | null>(null);
  // A review found that this server knows no assignment preview: Edit assignment is not
  // offered again while the section stays mounted. No call says it before the first review.
  const [previewUnserved, setPreviewUnserved] = useState(false);
  // An ended session keeps open dialogs and their input; no new action starts until sign-in.
  const expired = useStore((s) => s.sessionExpired);
  const blocked = busy || reloadingItems || expired;
  // Each pick sets a new object, so picking the note's source again moves the focus again.
  const [connection, setConnection] = useState<{ kind: string } | null>(null);
  const connectionKind = connection?.kind ?? null;
  const connectionNote = useRef<HTMLDivElement>(null);
  // The note appears at the list's end, away from the menu that opened it: its link takes
  // focus so a keyboard or screen-reader user lands on what appeared.
  useEffect(() => {
    if (connection) requestAnimationFrame(() => connectionNote.current?.querySelector("a")?.focus());
  }, [connection]);
  // Details is a read: any reader may open it. `channels`: opened from "Read a channel
  // again…", with the focus on the Channels heading.
  const [details, setDetails] = useState<string | null>(null);
  const [detailsChannels, setDetailsChannels] = useState(false);
  // The person's own worker accounts, in the Library's section: the entry shows once the
  // server answered `ok` to a one-row read, whatever the caller may add here, since the
  // server decides who may hold an account. A refusal, a deployment with no source worker,
  // a server without the op and a failed read all hide it without a message.
  const [accountsEntry, setAccountsEntry] = useState(false);
  const [accountsOpen, setAccountsOpen] = useState(false);
  // The account of a registered worker source whose server's capabilities are open.
  const [supports, setSupports] = useState<WorkerAccountIds | null>(null);
  const id = { org, namespace };
  // The name of an assignment Add a source saved here, until the next list read lands.
  const assignedName = useRef<string | null>(null);
  const rows = useRef<HTMLUListElement>(null);
  const reload = () => {
    // A fresh read shows the source's current state, so the connection hint has done its job.
    setConnection(null);
    setReading(true);
    setNonce((n) => n + 1);
  };

  // Signing in again after an ended session reads the list again, so a read the session's
  // end refused does not leave the section hidden.
  useAbortableEffect(
    async (signal, live) => {
      if (expired) {
        // A read the session's end cut short clears its busy marks; sign-in reads again.
        setReading(false);
        setReloadingItems(false);
        return;
      }
      setReading(true);
      try {
        const r = await listKnowledgeSources(id, { signal });
        if (!live()) return;
        setItemsStale(false);
        setState({
          kind: "ready",
          sources: r.sources,
          enabled: r.enabled,
          accepts: r.accepts_sources !== false,
          selfService: r.self_service !== false,
          copyCounts: copyCountsLine(r.copy_counts),
          withheld: withheldSourcesWords(r.copy_counts),
          held: absentHeldSourcesWords(r.sources),
        });
      } catch (e) {
        if (!live()) return;
        // No row to move the focus to: a later read is not the one an assignment waited for.
        assignedName.current = null;
        if (isOpAbsent(e)) setState({ kind: "absent" });
        else if (e instanceof ApiError && e.status === 403) setState({ kind: "refused" });
        // An ended session keeps the list it showed; the read after sign-in replaces it.
        else if (e instanceof ApiError && e.status === 401)
          setState((prior) => (prior.kind === "ready" ? prior : { kind: "error", error: e }));
        else setState({ kind: "error", error: e });
      } finally {
        if (live()) {
          setReading(false);
          setReloadingItems(false);
        }
      }
    },
    [org, namespace, nonce, expired],
  );

  // A place that takes no new source refuses a sync and a rotation: Check and Retire remain.
  const closed = state.kind === "ready" && !state.accepts;
  // Who looks at the list: what a worker source's row offers, and which exclusion buttons
  // of a source's details carry a reason.
  const caller: SourceCaller = {
    subject,
    admin: manageable,
    writer: manageable || connectedManageable,
    platformAdmin: hasPlatformAdminClaim(whoami),
    closed,
  };
  // Whether a namespace admin may place a legal hold here: read as a menu first opens.
  const { placement, ask: askPlacement } = usePlacement({ org, namespace }, manageable);
  // The facts behind the held sources' badges: one read of the namespace's holds.
  const holdFacts = useHoldFacts(
    org,
    state.kind === "ready" && state.sources.some((s) => s.on_hold) ? [namespace] : [],
  );
  const menu = (s: KnowledgeSource): RowMenuItem[] => {
    const connected = s.credential_mode === "connected";
    const owned = !!subject && connected && s.owned_by_caller === true;
    const act = (verb: Verb) => () => setActing({ verb, source: s });
    const check: RowMenuItem = { label: "Check", icon: "check", onSelect: act("check") };
    const sync: RowMenuItem = { label: "Sync now", icon: "refresh", onSelect: act("sync") };
    const rotate: RowMenuItem = { label: "Rotate credential", icon: "key", onSelect: act("rotate") };
    const retire: RowMenuItem = { label: "Retire", icon: "trash", danger: true, onSelect: act("retire") };
    // A namespace admin's, on every source: a source whose copies live elsewhere takes no
    // retention, and the item says so.
    const privacy: RowMenuItem = {
      label: PRIVACY_AND_RETENTION,
      icon: "lock",
      onSelect: act("privacy"),
      reason: takesControls(s) ? null : NO_CONTROLS_REASON,
    };
    // A namespace admin's, on a source Loom reads with its own client, and on a connected
    // source its owner's alone; an assigned source's rate is in Edit assignment.
    const rate: RowMenuItem = { label: "Rate…", icon: "speed", onSelect: act("rate") };
    // A mirrored source's list answers no held count, so its row has no Held link: an
    // admin opens its held values here, before Privacy and retention….
    const held: RowMenuItem = { label: "Held values…", icon: "lock", onSelect: act("held") };
    const withPrivacy = (items: RowMenuItem[]): RowMenuItem[] => {
      const at = items.findIndex((item) => item.label === retire.label);
      const added = s.access === "mirrored" ? [held, privacy] : [privacy];
      return manageable && at >= 0 ? [...items.slice(0, at), ...added, ...items.slice(at)] : items;
    };
    // An ended session gives every item a reason, which keeps each focusable; otherwise
    // another change on the page, or the read after an item editor closes, disables them.
    const disable = (items: RowMenuItem[]) =>
      items.map((item) => ({
        ...item,
        disabled: busy || reloadingItems,
        reason: item.reason ?? (expired ? "Sign in again to use this." : null),
      }));
    // A worker source is paused, resumed, refreshed and retired, a registered one's
    // selection is edited by its owner and an assigned one's assignment by the subject that
    // assigned it, and the loss of the copies an assigned one's held retirement keeps is
    // accepted; nothing else of it is changed here. `sourceActions` says which of them
    // this caller is offered.
    if (isWorkerSource(s)) {
      const item: Record<SourceAction["action"], RowMenuItem> = {
        "edit-assignment": { label: "Edit assignment", icon: "pencil", onSelect: act("edit-assignment") },
        "edit-selection": { label: "Edit selection", icon: "pencil", onSelect: act("edit-selection") },
        pause: { label: "Pause", icon: "pause", onSelect: act("pause") },
        resume: { label: "Resume", icon: "play", onSelect: act("resume") },
        sync,
        "accept-absent": { label: ACCEPT_ABSENT_LABEL, icon: "warning", danger: true, onSelect: act("accept-absent") },
        retire,
      };
      const offered = sourceActions(s, caller);
      const shown = offered.filter(({ action }) => action !== "edit-assignment" || !previewUnserved);
      const items: RowMenuItem[] = shown.map(({ action, reason }) => ({ ...item[action], reason }));
      // What the server behind a registration's account supports: a read, not an action on
      // the source, so `sourceActions` does not list it. The entry carries the connection
      // only for its owner, and an assigned source reads through no account of the caller's.
      const account = isAssignedSource(s) ? null : s.worker;
      if (account?.worker_id && account.profile_digest && account.connection_id) {
        const ids = {
          workerId: account.worker_id,
          profileDigest: account.profile_digest,
          connectionId: account.connection_id,
        };
        // Before Retire, which stays last.
        const last = shown.findIndex(({ action }) => action === "retire");
        items.splice(last < 0 ? items.length : last, 0, {
          label: "What this server supports",
          icon: "info-in-circle",
          onSelect: () => setSupports(ids),
        });
      }
      return disable(withPrivacy(items));
    }
    // The namespace's admin may check, sync or retire another person's connected source; only
    // its owner edits its items, sets its rate or manages its connection.
    if (connected && !(connectedManageable && owned))
      return manageable ? disable(withPrivacy(closed ? [check, retire] : [check, sync, retire])) : [];
    // Apart from a connected source, the dashboard acts only on a shared source its
    // namespace reads. A crawl source's ops need an org admin and options the dashboard
    // does not edit, and it takes no declared rate, since its fetches follow its crawl
    // options; a mode or access a later build wrote is not served. So only Retire remains.
    const served = s.credential_mode === "shared" && s.access === "namespace";
    const opensHold = s.on_hold
      ? openHoldItems(orderedHolds(s.hold_ids ?? []), (id) =>
          navigate("admin:legal_holds", holdLink({ hold_id: id, namespace })),
        )
      : [];
    if (!connected) {
      if (!manageable) return [];
      if (!served) return disable(withPrivacy([...opensHold, retire]));
    }
    // With self-service off the deployment refuses a rotation too; a sync still runs.
    const rotates = state.kind === "ready" && state.selfService && served;
    // A hold names a source this build serves; its admin places it from here.
    const hold = [...(served ? placeHoldItems(manageable, placement, act("hold")) : []), ...opensHold];
    const items = closed
      ? [check, ...hold, retire]
      : [check, sync, ...(rotates ? [rotate] : []), ...(manageable ? [rate] : []), ...hold, retire];
    // Editing items needs the source's details, which the server may withhold from an owner
    // whose account standing it cannot confirm; check, sync, retire and the connection stay.
    if (!closed && !detailsHidden(s) && ["gdrive", "notion", "linear", "slack"].includes(s.kind))
      items.splice(1, 0, {
        label: "Edit items",
        icon: "pencil",
        onSelect: act("edit"),
        reason: expired
          ? "Sign in again to edit items."
          : itemsStale && reading
            ? "Loading the current items."
            : itemsStale
              ? "Refresh sources to load the current items."
              : null,
      });
    if (!closed && owned)
      items.splice(items.indexOf(sync), 0, {
        label: "Manage connection",
        icon: "connect",
        onSelect: () => setConnection({ kind: s.kind }),
      });
    // Push notifications serve only a shared-credential source read by the whole namespace.
    if (!closed && served && ["gdrive", "notion", "linear"].includes(s.kind)) {
      items.splice(items.indexOf(sync) + 1, 0, { label: "Push notifications", icon: "refresh", onSelect: act("push") });
    }
    // A Slack channel that became private or shared, or that the app left, is read again
    // from its row in the source's details.
    if (!closed && served && s.kind === "slack" && slackChannelsOf(s).some((c) => canReadAgain(c.status)))
      items.splice(items.indexOf(retire), 0, {
        label: "Read a channel again…",
        icon: "refresh",
        onSelect: () => {
          setDetailsChannels(true);
          setDetails(s.name);
        },
      });
    return disable(withPrivacy(items));
  };
  const close = (v: boolean) => {
    if (!v) setActing(null);
  };
  // A source added to this place. Its first sync waits for the sync worker's pass; where
  // everyone who can see the place reads the copies (`shared`), a request starts the turn
  // sooner, so the toast offers one. With sync off nothing runs, and the list says so. One
  // stored without a field the form sent (`complete` false) gets no toast: the dialog says
  // what it lacks.
  const added = (name: string, shared: boolean, complete: boolean) => {
    reload();
    if (!complete) return;
    const syncs = state.kind === "ready" && state.enabled;
    const requestSync = () => {
      syncKnowledgeSourceNow(id, name, false).then(
        (out) => {
          toast(syncRequestWords(out), "ok");
          reload();
        },
        (e: unknown) => toastError(`Couldn't request a sync of ${name}`, e),
      );
    };
    toast(
      syncs ? `Added ${name}. The first sync runs at the next scheduled pass.` : `Added ${name}`,
      "ok",
      syncs && shared ? { action: { label: "Sync now", run: requestSync } } : {},
    );
  };

  // A recording source's Zoom check that failed or went stale: another one starts.
  const checkStore = (name: string) => {
    setSourceRetention(id, name, { start_store_check: true })
      .then(startedStoreCheck)
      .then(
        () => {
          toast(`Loom is checking Zoom for ${name}. The row shows when the check is done.`, "ok");
          reload();
        },
        (e: unknown) =>
          e instanceof NotAppliedError
            ? toast(e.message, "info")
            : toastError(`Couldn't start the Zoom check of ${name}`, e),
      );
  };

  // A source whose sync stopped because Loom couldn't read its legal holds or the words
  // kept out after erasures: a sync request checks again at the next turn.
  const checkAgain = (name: string) => {
    syncKnowledgeSourceNow(id, name, false).then(
      (out) => {
        toast(syncRequestWords(out), "ok");
        reload();
      },
      (e: unknown) => toastError(`Couldn't request a sync of ${name}`, e),
    );
  };

  // A source assigned to a worker subject from Add a source. One saved to another place
  // leaves this list alone. Here the list is read again, also when the save's answer was
  // lost, and an answered save's row takes the focus once that read lists it.
  const assigned = (name: string, to: { namespace: string; title: string } | undefined, answered: boolean) => {
    if (to && to.namespace !== namespace) return;
    reload();
    if (answered) assignedName.current = name;
  };
  // `state` is set anew by each read that lands. The dialog's close returns the focus to
  // Add a source in a timeout as it unmounts: queued the same way, the row's focus lands
  // after it. A row the read does not list leaves the focus where it is.
  useEffect(() => {
    const name = assignedName.current;
    if (name === null) return;
    assignedName.current = null;
    const timer = setTimeout(() => {
      const row = [...(rows.current?.querySelectorAll<HTMLElement>("li[data-source]") ?? [])].find(
        (li) => li.dataset.source === name,
      );
      row?.querySelector("button")?.focus();
    }, 0);
    return () => clearTimeout(timer);
  }, [state]);

  // The Library's toggle hides while its list loads, on an empty place that takes no
  // source or that this caller cannot add to, and from a non-admin when the list failed.
  // An empty place keeps it once the caller's worker accounts answered: an account is
  // connected before the place's first worker source exists. It shows too while it has a
  // returned connection's end to say, whatever the accounts answer. An open panel always
  // shows, with the list's own loading, empty and failed states.
  const empty = state.kind === "ready" && state.sources.length === 0;
  const closedAndEmpty = empty && (!state.accepts || !state.selfService);
  const nothingForReader = empty && !canAdd;
  const loading = state.kind === "loading";
  const failedForReader = state.kind !== "ready" && !loading && !canAdd;
  const nothingToShow = (closedAndEmpty || nothingForReader) && !accountsEntry && !returned;
  const toggleHidden = nothingToShow || loading || failedForReader;
  const hidden = !!section && !open && toggleHidden;
  // Asked once, when the Library's section is open and its list is read: a Library load
  // with the section closed reads nothing more, a repository card's list (no section) never
  // asks, and a link that opens the section (`?sources=open`) reads the accounts of an
  // empty place too. An ended session asks nothing; signing in again asks, so a section
  // opened in between is not left without its entry.
  const drawn = state.kind === "ready" && !!section && open;
  const probed = useRef(false);
  useAbortableEffect(
    async (signal, live) => {
      if (!drawn || probed.current || expired) return;
      try {
        const out = await listWorkerAccounts(org, namespace, { limit: 1 }, { signal });
        if (!live()) return;
        probed.current = true;
        setAccountsEntry(out.status === "ok");
      } catch {
        /* the entry stays hidden */
      }
    },
    [org, namespace, drawn, expired],
  );
  if (hidden) return null;
  const list = (
    <section ref={listFocus} aria-label={`Document sources · ${place.label}`} tabIndex={-1} className="space-y-1.5">
      {returned && <Said text={returned} />}
      {state.kind === "loading" && (
        <LoadingSkeleton label={`Loading the ${place.noun}'s document sources`}>
          <Skeleton className="h-4 w-1/2" />
        </LoadingSkeleton>
      )}
      {state.kind === "absent" && (
        <p className="text-xs text-text-muted">Document sources are not available on this deployment yet.</p>
      )}
      {state.kind === "refused" && (
        <p className="text-xs text-text-muted">Join the {place.noun} to see where its documents come from.</p>
      )}
      {state.kind === "error" && (
        <ListState kind="error" things="document sources" error={state.error} onRetry={reload} />
      )}
      {state.kind === "ready" && !state.enabled && <p className="text-xs text-text-muted">{SYNC_OFF}</p>}
      {state.kind === "ready" && !state.accepts && (
        <p className="text-xs text-text-muted">
          This {place.noun} takes no new document sources
          {manageable && state.sources.length > 0 ? "; retire these when they are no longer needed." : "."}
        </p>
      )}
      {state.kind === "ready" && state.accepts && !state.selfService && (
        <p className="text-xs text-text-muted">Adding document sources is turned off on this deployment.</p>
      )}
      {state.kind === "ready" && state.accepts && state.selfService && state.sources.length === 0 && (
        <p className="text-xs text-text-muted">
          No document sources.{" "}
          {canAdd
            ? `Add a source and Loom keeps the ${place.noun}'s documents in step with it.`
            : `The ${place.noun}'s writers and admins add them.`}
        </p>
      )}
      {state.kind === "ready" && state.copyCounts && <p className="text-xs text-text-muted">{state.copyCounts}</p>}
      {state.kind === "ready" && state.sources.length > 0 && (
        <ul
          ref={rows}
          className="space-y-1.5"
          aria-label="Document sources"
          aria-busy={reading || reloadingItems || undefined}
        >
          {state.sources.map((s) => (
            <SourceRow
              key={s.name}
              s={s}
              namespace={namespace}
              items={menu(s)}
              holdFacts={holdFacts}
              admin={manageable}
              idle={!blocked}
              onOpen={() => {
                setDetailsChannels(false);
                setDetails(s.name);
              }}
              onMenu={askPlacement}
              onStopDeletion={(change) => setActing({ verb: "stop-deletion", source: s, change })}
              onSaveRetention={() => setActing({ verb: "privacy", source: s })}
              onSaveRules={() => setActing({ verb: "privacy", source: s, rules: true })}
              onCheckAgain={() => checkAgain(s.name)}
              onCheckStore={() => checkStore(s.name)}
              onHeld={() => setActing({ verb: "held", source: s })}
            />
          ))}
        </ul>
      )}
      {state.kind === "ready" && ((canAdd && state.accepts && state.selfService) || accountsEntry) && (
        <div className="flex flex-wrap items-center gap-2">
          {canAdd && state.accepts && state.selfService && (
            <Button type="empty" htmlType="button" iconLeft="plus" disabled={blocked} onClick={() => setAdding(true)}>
              Add a source
            </Button>
          )}
          {accountsEntry && (
            <Button type="empty" htmlType="button" disabled={expired} onClick={() => setAccountsOpen(true)}>
              Worker accounts
            </Button>
          )}
        </div>
      )}
      {accountsOpen && (
        <Suspense fallback={null}>
          <WorkerAccountsDialog
            org={org}
            namespace={namespace}
            // Where this section offers Add a source, a connected account offers it too.
            canAdd={state.kind === "ready" && canAdd && state.accepts && state.selfService}
            onAdded={reload}
            onClose={() => setAccountsOpen(false)}
          />
        </Suspense>
      )}
      {supports && (
        <Suspense fallback={null}>
          <WorkerCapabilitiesDialog org={org} namespace={namespace} {...supports} onClose={() => setSupports(null)} />
        </Suspense>
      )}
      {details && (
        <Suspense fallback={null}>
          <SourceDetailsDialog
            org={org}
            namespace={namespace}
            name={details}
            noun={place.noun}
            caller={caller}
            holdFacts={holdFacts}
            // The row is read again for its count, and the page that lists the place's
            // documents is told: an exclusion retired a copy it may show.
            onChanged={() => {
              reload();
              onExclusionsChanged?.();
            }}
            onShowDocuments={onShowDocuments}
            focusChannels={detailsChannels}
            siblings={state.kind === "ready" ? state.sources.map((s) => s.name) : []}
            onClose={() => setDetails(null)}
          />
        </Suspense>
      )}
      {adding && destinations && (
        <Suspense fallback={null}>
          <AddSourceToDestination
            org={org}
            opened={{ namespace, label: place.label, noun: place.noun }}
            admin={manageable}
            destinations={destinations}
            onOpenChange={(v) => {
              if (!v) setAdding(false);
            }}
            onAdded={(name, to, shared, complete) => {
              if (to.namespace === namespace) {
                added(name, shared, complete);
                return;
              }
              // It landed elsewhere: the list in view holds nothing new to read, and Open
              // is the toast's one action. Sync now is on the source's row there. One stored
              // without a field keeps Open in a toast that is no success.
              toast(`Added ${name} to ${to.title}`, complete ? "ok" : "info", {
                action: { label: "Open", run: () => destinations.onOpenPlace(to.namespace) },
              });
            }}
            onAssigned={assigned}
          />
        </Suspense>
      )}
      {adding && !destinations && (
        <Suspense fallback={null}>
          <AddSourceDialog
            open
            org={org}
            namespace={namespace}
            label={place.label}
            noun={place.noun}
            allowShared={manageable}
            onOpenChange={(v) => {
              if (!v) setAdding(false);
            }}
            onAdded={(name, _to, shared, complete) => added(name, shared, complete)}
            onAssigned={assigned}
          />
        </Suspense>
      )}
      {connectionKind && (
        <div ref={connectionNote} className="text-sm">
          <ExternalLink href={`/settings/connected-accounts?kind=${connectionKind}`}>
            Manage your connection
          </ExternalLink>{" "}
          Reconnecting replaces your connection and retires the sources that use it, with their imported copies: add
          them again afterwards.
        </div>
      )}
      {state.kind === "ready" && (
        <BusyButton type="secondary" htmlType="button" busy={reading} disabled={blocked} onClick={reload}>
          Refresh sources
        </BusyButton>
      )}
      {acting && (
        <Suspense fallback={null}>
          {acting.verb === "edit" && (
            <EditSourceItemsDialog
              org={org}
              namespace={namespace}
              source={acting.source}
              canManage={acting.source.credential_mode === "connected" ? connectedManageable : manageable}
              onCloseAutoFocus={(event) => {
                event.preventDefault();
                listFocus.current?.focus();
              }}
              onClose={() => {
                setActing(null);
                setReloadingItems(true);
                setItemsStale(true);
                reload();
              }}
              onUpdated={() => {
                toast(`Updated ${acting.source.name}`, "ok");
              }}
            />
          )}
          {acting.verb === "hold" && (
            <PlaceLegalHoldDialog
              org={org}
              namespace={namespace}
              from={{ kind: "source", value: acting.source.name, title: acting.source.name }}
              onClose={() => setActing(null)}
              onPlaced={(placed) => {
                setActing(null);
                toast(`${acting.source.name} is on legal hold ${placed.hold_id}`, "ok", {
                  action: {
                    label: "Open the hold",
                    run: () => navigate("admin:legal_holds", holdLink(placed)),
                  },
                });
                reload();
              }}
            />
          )}
          {acting.verb === "stop-deletion" && acting.change && (
            <StopDeletionDialog
              org={org}
              namespace={namespace}
              name={acting.source.name}
              change={acting.change}
              onClose={() => setActing(null)}
              onDone={reload}
            />
          )}
          {acting.verb === "held" && (
            <SourceHeldPanel
              org={org}
              namespace={namespace}
              name={acting.source.name}
              onClose={() => setActing(null)}
              onChanged={reload}
            />
          )}
          {acting.verb === "privacy" && (
            <SourcePrivacyDialog
              org={org}
              namespace={namespace}
              source={acting.source}
              openAt={acting.rules ? { rule: "" } : undefined}
              onChanged={reload}
              onClose={() => setActing(null)}
            />
          )}
          {acting.verb === "rate" && (
            <RateBudgetDialog
              open
              org={org}
              namespace={namespace}
              name={acting.source.name}
              onOpenChange={close}
              onSaved={() => {
                toast(`Saved the declared rate of ${acting.source.name}`, "ok");
                reload();
              }}
            />
          )}
          {acting.verb === "push" && (
            <SourcePushDialog
              org={org}
              namespace={namespace}
              name={acting.source.name}
              kind={acting.source.kind}
              onClose={() => setActing(null)}
            />
          )}
          {acting.verb === "check" && (
            <CheckSourceDialog
              open
              org={org}
              namespace={namespace}
              name={acting.source.name}
              connected={acting.source.credential_mode === "connected"}
              kind={acting.source.kind}
              onOpenChange={close}
            />
          )}
          {acting.verb === "sync" && (
            <SyncNowDialog
              open
              org={org}
              namespace={namespace}
              name={acting.source.name}
              worker={workerKind(acting.source)}
              onOpenChange={close}
              onRequested={reload}
            />
          )}
          {acting.verb === "accept-absent" && (
            <AcceptAbsentDialog
              open
              org={org}
              namespace={namespace}
              source={acting.source}
              onOpenChange={close}
              onRequested={reload}
            />
          )}
          {acting.verb === "edit-selection" && (
            <WorkerSourceEditDialog
              open
              org={org}
              namespace={namespace}
              name={acting.source.name}
              noun={place.noun}
              onOpenChange={close}
              onSaved={reload}
            />
          )}
          {acting.verb === "edit-assignment" && (
            <AssignedSourceEditDialog
              open
              org={org}
              namespace={namespace}
              name={acting.source.name}
              noun={place.noun}
              onOpenChange={close}
              onSaved={reload}
              onUnserved={() => setPreviewUnserved(true)}
            />
          )}
          {(acting.verb === "pause" || acting.verb === "resume") && (
            <PauseSourceDialog
              open
              org={org}
              namespace={namespace}
              source={acting.source}
              paused={acting.verb === "pause"}
              onOpenChange={close}
              onDone={reload}
            />
          )}
          {acting.verb === "rotate" && (
            <RotateSourceDialog
              open
              org={org}
              namespace={namespace}
              name={acting.source.name}
              kind={acting.source.kind}
              onOpenChange={close}
              onRotated={() => {
                toast(`Replaced the credential of ${acting.source.name}`, "ok");
                reload();
              }}
            />
          )}
          {acting.verb === "retire" && (
            <RetireSourceDialog
              open
              org={org}
              namespace={namespace}
              name={acting.source.name}
              enabled={state.kind === "ready" && state.enabled}
              access={acting.source.access}
              worker={workerKind(acting.source)}
              documentsOnHold={acting.source.documents_on_hold}
              retentionDays={acting.source.retention_days ?? 0}
              pendingChanges={acting.source.pending_changes ?? []}
              onOpenChange={close}
              onRetired={reload}
            />
          )}
        </Suspense>
      )}
    </section>
  );
  if (!section) return list;
  const count = state.kind === "ready" ? state.sources.length : 0;
  const name = count > 0 ? `${section} (${count})` : section;
  // A navigation, not a patch of the address, so the rail's current entry follows it and
  // Back closes a panel it opened. The focus stays on the toggle, and the arrival says what
  // opened or closed in place of the page's title.
  const toggle = {
    "aria-expanded": open,
    "aria-controls": panelId,
    "data-focus-key": SOURCES_TOGGLE_FOCUS,
    onClick: () =>
      useStore.getState().navigate("knowledge", {
        changes: open ? { sources: null, sources_tab: null } : { sources: "open" },
        arriveFocus: SOURCES_TOGGLE_FOCUS,
        note: open ? "Document sources closed" : "Document sources",
      }),
  };
  // The list this toggle was shown for already says whether a source's copies are
  // withheld and whether one holds a retirement: the mark costs no request.
  const marks = state.kind === "ready" ? [state.withheld, state.held].filter(Boolean).join(", ") : "";
  const label = marks ? `${name}: ${marks}` : name;
  return (
    <>
      {/* A disclosure toggle; its icon alone, with a tooltip, on a phone, where the header
          has no room for another label. */}
      {toggleHidden ? null : phone ? (
        <IconButton icon={marks ? "warning" : "connect"} label={label} {...toggle} />
      ) : (
        <Tip content={label} disabled={!marks} describes={false}>
          <Button
            type="empty"
            htmlType="button"
            iconLeft={marks ? "warning" : undefined}
            iconRight={open ? "chevron-up" : "chevron-down"}
            aria-label={marks ? label : undefined}
            {...toggle}
          >
            {name}
          </Button>
        </Tip>
      )}
      {open &&
        panel &&
        createPortal(
          <section id={panelId} aria-labelledby={headingId} className="mb-6">
            <h2 id={headingId} className="mb-2 text-sm font-semibold text-text">
              {section}
            </h2>
            <SourcesTabs list={list} />
          </section>,
          panel,
        )}
    </>
  );
}
