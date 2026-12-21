import { lazy, Suspense, useEffect, useId, useMemo, useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Icon, type IconName } from "@clickhouse/click-ui/Icon";
import { Link } from "@clickhouse/click-ui/Link";
import { Table } from "@clickhouse/click-ui/Table";
import { Tabs } from "@clickhouse/click-ui/Tabs";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import {
  acceptResolverSuggestions,
  type ResolverAcceptItem,
  type ResolverAcceptResult,
  listConflicts,
  resolveConflict,
  listAllowlist,
  removeAllowlist,
  listLearnings,
  reviewLearning,
  listAutoResolved,
  listUnsuperseded,
  auditInstant,
  restoreMemory,
  isSingleUser,
  openConflicts,
  autoResolveReasonText,
  type AutoResolvedRow,
  type ConflictRow,
  type ConflictBacklog,
  type ConflictSourceCounts,
  type AllowlistRow,
  type ResolveDecision,
  type LearningEntry,
  type LearningStatus,
  proposeRevision,
  type RevisionSuggestion,
  listAuditLog,
  parseAuditSubject,
  type AuditEntry,
  storedToken,
  countReview,
  type ReviewCounts,
} from "../../api";
import { curatorStatus, type CuratorDraft } from "../../api/curator";
import { settles, type KindCount, type ReviewWork } from "../../api/reviewWork";
import { countSuggestions, SUGGESTION_KIND } from "../../api/suggestionCount";
import { CuratorPanel } from "./Curator";
import {
  ACCEPTED_AND_RESOLVED,
  CuratorDraftPanel,
  DRAFT_NEEDS_PERSON,
  DRAFT_NOT_READ,
  REWRITTEN_AND_RESOLVED,
  RewrittenFact,
  useFactResolves,
  type FactResolve,
} from "./CuratorDraftReview";
import { DuplicatesPanel } from "./Duplicates";
import { ProposalsPanel } from "./Proposals";
import { restateNoteOf, restateOf, useRestates } from "./restates";
import {
  readReviewCounts,
  reviewDecided,
  STEWARDSHIP_ITEM_KEYS,
  setViewParam,
  urlParam,
  useIdentity,
  useStore,
} from "../../lib/state";
import { useUrlParam } from "../../lib/useUrlParam";
import { Panel } from "../../components/ui/Panel";
import { LoadingSkeleton, PageHeader, SectionHeading, TabTrigger, Unavailable } from "../../components/ui";
import { Skeleton, TableSkeleton } from "../../components/Skeleton";
import { ListState } from "../../components/ui/ListState";
import { ListTime } from "../../components/ui/ListTime";
import { ListToolbar } from "../../components/ui/ListToolbar";
import { BusyButton } from "../../components/ui/BusyButton";
import { ScopeBadge } from "../../components/ScopeBadge";
import { toast, toastError } from "../../components/Toast";
import { confirmAction } from "../../components/ConfirmDialog";
import { fmtInt, formatValue, truncate, SENSITIVE_READ_BY_KEY } from "../../lib/format";
import { useAbortableEffect } from "../../lib/hooks";
import { useNamespaceRoleRead, type NamespaceRole } from "../../lib/namespaceRole";
import { callReason, type GatedNamespaceOp } from "../../lib/callReason";
import { useOpReason } from "../../lib/useOpReason";
import { GatedIconButton } from "../../components/ui/GatedIconButton";
import { canCall } from "../../lib/canCall";
import { forgetShared, readAfterDecision, shared } from "../../lib/sharedReads";
import { listReviewQueue } from "../../api/reviewQueue";
import { memoryReadLimits } from "../../lib/readScope";
import { useRowNav } from "../../lib/useRowNav";
import {
  acceptAdds,
  deleteAdds,
  LOADING as UPSTREAM_LOADING,
  restingNow,
  restOnThis,
  TAB as UPSTREAM_TAB,
} from "../../lib/upstream";
import { useRestingOn } from "../../lib/useRestingOn";
import { useMemoryById } from "../../lib/useMemoryById";
import { PageContainer } from "../../layout/PageContainer";
import { docsText } from "../../lib/docsText";
import { learningSource } from "../../lib/learningWords";

// The Meetings and chat tab's code loads when the tab first opens, with its rows' quotes and
// review actions.
/** The namespace's conflict counts (`countReview`), once per 25 s for every asker: the
 *  Conflicts tab reads them, and reads them again after each decision. `fresh` counts
 *  now instead of answering from the replica's cache, and drops the answer held; an asker
 *  that does not ask fresh takes the newest answer held, fresh or not. */
function sharedReviewCount(id: { org: string; namespace: string }, fresh = false): Promise<ReviewCounts> {
  const key = `review_count:${id.org}/${id.namespace}`;
  if (fresh) forgetShared(key);
  return shared(key, 25_000, () => countReview({ org: id.org, namespace: id.namespace }, { fresh }));
}

/** The namespace's pending suggestions (`countSuggestions`), which the page's worklist
 *  read leaves out (`REVIEW_KINDS`), once per 25 s for every asker; null when the worklist
 *  did not count them. Its key starts as the worklist's does, so the decision that forgets
 *  those counts (`invalidateReviewWork`) forgets it too, and the first count after it is
 *  fresh, as theirs is. */
function sharedSuggestionCount(id: { org: string; namespace: string }): Promise<number | null> {
  const key = `review_work:suggestions:${id.org}/${id.namespace}`;
  return shared(key, 25_000, () => readAfterDecision(key, (fresh) => countSuggestions(id, fresh)));
}

const DiscussionReviewTab = lazy(() => import("./DiscussionReview").then((m) => ({ default: m.DiscussionReviewTab })));
// The Stewardship tab's code loads when the tab first opens: in the page's chunk its words
// and its client would be one more file the boot chunk names for every page load.
const StewardshipPanel = lazy(() => import("./Stewardship").then((m) => ({ default: m.StewardshipPanel })));
// The Skills tab's code loads the same way, with the Skills page's client it lists through.
const SkillDraftsPanel = lazy(() => import("./SkillDrafts").then((m) => ({ default: m.SkillDraftsPanel })));
// The Document drafts tab's code loads the same way, with its client.
const DocumentDraftsPanel = lazy(() => import("./DocumentDrafts").then((m) => ({ default: m.DocumentDraftsPanel })));
// The Schema checks tab's code loads the same way, with the list's client.
const SchemaChecksPanel = lazy(() => import("./SchemaChecks").then((m) => ({ default: m.SchemaChecksPanel })));
// The Reports tab's code loads the same way, with its client and the report dialog.
const ReportsPanel = lazy(() => import("./Reports").then((m) => ({ default: m.ReportsPanel })));
// The Definitions tab's code loads the same way, with the client the memory drawer shares.
const DefinitionsPanel = lazy(() => import("./Definitions").then((m) => ({ default: m.DefinitionsPanel })));
// The Corrections tab's code loads the same way, with its client and the correction's view.
const CorrectionsPanel = lazy(() => import("./Corrections").then((m) => ({ default: m.CorrectionsPanel })));
// The Upstream changes tab's code loads the same way, with its client and Compare.
const UpstreamChangesPanel = lazy(() =>
  import("./UpstreamChangesTab").then((m) => ({ default: m.UpstreamChangesPanel })),
);

// The Suggestions tab's code loads the same way, with its client.
const SuggestionsPanel = lazy(() => import("./SuggestionsTab").then((m) => ({ default: m.SuggestionsPanel })));
// The Other tab's code loads the same way, with the worklist card's sections it shows.
const OtherDecisionsPanel = lazy(() => import("./OtherDecisions").then((m) => ({ default: m.OtherDecisionsPanel })));

/**
 * Review queue — what waits for a person in a namespace, in two groups.
 *
 * To decide: a tab per queue, with its count, shown while something waits in it, while it is
 * open, or when the address asks for it. The counts are the namespace.worklist counts
 * (`sharedReviewWork`) the sidebar's badge sums, and the pending suggestions, a worklist
 * count of their own (`sharedSuggestionCount`), since those counts and the badge leave them
 * out. A queue whose kinds the caller's role is not shown is left out, and one
 * the role reads but does not settle says who does.
 *   - Conflicts:   pairs of memories that disagree on a value
 *   - Proposals:   facts on trial, accepted or rejected by hand
 *   - Suggestions: the kinds and links Loom suggested from coding sessions, accepted or
 *                  rejected by a writer
 *   - Skills:      the skill drafts that wait, each opened on its skill's page, where it is
 *                  decided
 *   - Document drafts: agents' edits of the namespace's documents held under Agent drafts,
 *                  each opened in the Library, where it is published or rejected
 *   - Duplicates:  memories stored as a duplicate of another, the documents that hold the same
 *                  content, and the repairs
 *   - Definitions: the names whose definitions differ, then the shared definitions, each with
 *                  whether it is governed
 *   - Reports:     the problem reports filed about the namespace's knowledge
 *   - Corrections: the recorded investigations of doubtful shared knowledge, each opened in
 *                  place of the list with its stages, evidence and cost
 *   - Upstream changes: the memories that rest on a memory that changed, one group per
 *                  changed upstream, each settled by edge
 *   - Meetings and chat: the meeting and Slack decisions no person confirmed yet, newest
 *                  meeting first, and those marked wrong
 *   - Learnings:   the candidates the seeders proposed for promotion, with the curator's
 *                  drafted answers
 *   - Other:       what else waits for a decision, by kind, each row opening where it is
 *                  settled
 *
 * Browse: what a person reads, each tab there for a role that reads it.
 *   - Auto-resolved: memories Loom retired on its own (`memory.auto_supersede`), each
 *                  with an Undo (`memory.restore`)
 *   - Exceptions:  pairs an admin said may coexist, of conflicting memories or of definitions
 *   - Stewardship: who answers for each shared memory, and what keeps a steward from acting
 *   - Schema checks: every schema check attached in the namespace, by state, each opened
 *                  on its document or its memory
 *   - Curator:     the proposal queue in counts, the facts to look at again, the startup
 *                  budget and the pins (admin only)
 */

type QueueTab =
  | "conflicts"
  | "meetings_chat"
  | "learnings"
  | "auto"
  | "exceptions"
  | "proposals"
  | "suggestions"
  | "skills"
  | "document_drafts"
  | "duplicates"
  | "definitions"
  | "stewardship"
  | "schema_checks"
  | "reports"
  | "curator"
  | "corrections"
  | "upstream"
  | "other";
// One name per tab, for its trigger and the document title.
const QUEUE_TABS: Record<QueueTab, string> = {
  conflicts: "Conflicts",
  meetings_chat: "Meetings and chat",
  learnings: "Learnings",
  auto: "Auto-resolved",
  exceptions: "Exceptions",
  proposals: "Proposals",
  suggestions: "Suggestions",
  skills: "Skills",
  document_drafts: docsText("ui.review.tab"),
  duplicates: "Duplicates",
  definitions: "Definitions",
  stewardship: "Stewardship",
  schema_checks: "Schema checks",
  reports: "Reports",
  curator: "Curator",
  corrections: "Corrections",
  upstream: UPSTREAM_TAB,
  other: "Other",
};

/** The worklist kinds with no tab of their own, which the Other tab lists. */
export const OTHER_KINDS = [
  "user_contradicted",
  "evidence_changed",
  "stale_section",
  "stale_term",
  "stale_verification",
  "review",
  "suite_draft",
  "channel_pending_notice",
  "question",
];

/** The worklist's counts with the pending suggestions', which its read leaves out
 *  (`REVIEW_KINDS`); a writer decides those. Null until both are read; a suggestions count
 *  that could not be read is not known. */
function withSuggestions(work: ReviewWork | "failed" | undefined, n: number | null | undefined): Work {
  if (work === undefined) return null;
  if (work === "failed" || n === null) return work;
  return n === undefined
    ? null
    : { ...work, counts: { ...work.counts, [SUGGESTION_KIND]: { n, capped: false, settleRole: "writer" } } };
}

/** The To decide tabs in order, each with the worklist kinds it lists. `own`: the op with
 *  which a caller below the settling role may still decide some of them (a writer its own
 *  session memories, an opener its correction, a participant a meeting's decisions). */
const DECIDE: readonly { tab: QueueTab; kinds: readonly string[]; icon: IconName; own?: GatedNamespaceOp }[] = [
  { tab: "conflicts", kinds: ["conflict"], icon: "warning" },
  { tab: "proposals", kinds: ["proposal"], icon: "question", own: "memory.proposal_decide" },
  { tab: "suggestions", kinds: [SUGGESTION_KIND], icon: "share-network" },
  { tab: "skills", kinds: ["skill_draft"], icon: "puzzle-piece" },
  { tab: "document_drafts", kinds: ["document_draft"], icon: "document" },
  { tab: "duplicates", kinds: ["duplicate"], icon: "copy" },
  { tab: "definitions", kinds: ["definition_dispute"], icon: "book" },
  { tab: "reports", kinds: ["report"], icon: "flag" },
  { tab: "corrections", kinds: ["correction"], icon: "pencil", own: "knowledge.corrections.cancel" },
  { tab: "upstream", kinds: ["upstream_changed"], icon: "tree-structure" },
  { tab: "meetings_chat", kinds: ["discussion_decision"], icon: "chat", own: "decision.review" },
  { tab: "learnings", kinds: ["learning", "curator_draft"], icon: "sparkle" },
  { tab: "other", kinds: OTHER_KINDS, icon: "list-bulleted" },
];
/** The To decide tabs that hold more than what waits (the Duplicates tab's repairs and merges,
 *  the Definitions list, the Reports history, the Corrections history, the decisions marked
 *  wrong): with nothing waiting they are under Browse, with no count. Meetings and chat is
 *  there once a decision is marked wrong, or while it is open. */
const ALSO_BROWSED: readonly QueueTab[] = ["duplicates", "definitions", "reports", "corrections", "meetings_chat"];
/** The Browse tabs in order. */
const BROWSE: readonly { tab: QueueTab; icon: IconName }[] = [
  { tab: "auto", icon: "flash" },
  { tab: "exceptions", icon: "line-in-circle" },
  { tab: "stewardship", icon: "user" },
  { tab: "schema_checks", icon: "database" },
  { tab: "curator", icon: "light-bulb" },
];
const GROUPS = [
  { value: "decide", label: "To decide" },
  { value: "browse", label: "Browse" },
];

/** The worklist's answer for the page: null until it is read, `failed` when it could not be. */
type Work = ReviewWork | "failed" | null;

/** What a To decide tab holds by `work`: `hidden` when the caller's role is shown none of
 *  its kinds, `unknown` when a count of them is not known, or is a floor of 0 (a read cut
 *  short before it found any), else its count and whether that is a floor; null until the
 *  answer is read. */
export function tabWork(work: Work, kinds: readonly string[]): "hidden" | "unknown" | KindCount | null {
  if (work === null) return null;
  if (work === "failed") return "unknown";
  const shown = kinds.filter((k) => !work.hidden.includes(k));
  if (shown.length === 0) return "hidden";
  if (shown.some((k) => !work.counts[k])) return "unknown";
  const counted = shown.map((k) => work.counts[k]);
  const n = counted.reduce((sum, k) => sum + k.n, 0);
  const capped = counted.some((k) => k.capped);
  return n === 0 && capped ? "unknown" : { n, capped, settleRole: "" };
}

/** Whether a To decide tab's count says something waits in it. */
const waits = (w: ReturnType<typeof tabWork> | undefined): w is KindCount =>
  w !== null && typeof w === "object" && w.n > 0;

/** Who decides a tab's kinds, for a role that reads them and settles none; null otherwise.
 *  Where the role still decides some of them (`own`), it names who decides the rest. */
export function whoDecides(
  work: Work,
  kinds: readonly string[],
  role: NamespaceRole | null,
  namespace: string,
  own = false,
) {
  if (work === null || work === "failed" || role === null) return null;
  const roles = kinds.flatMap((k) => (work.counts[k]?.settleRole ? [work.counts[k].settleRole] : []));
  if (roles.length === 0 || roles.some((r) => settles(role, r))) return null;
  return `${roles.includes("writer") ? "A writer" : "An admin"} of ${namespace} decides ${own ? "the rest" : "these"}.`;
}

function isQueueTab(v: string | null): v is QueueTab {
  return v !== null && Object.hasOwn(QUEUE_TABS, v);
}

/** The tab the address asks for: its `tab`, else Corrections when it names a `correction`,
 *  else Proposals when it names a proposal's `key`; null when it asks for none. */
function readTab(): QueueTab | null {
  const tab = urlParam("tab");
  if (isQueueTab(tab)) return tab;
  if (urlParam("correction") !== null) return "corrections";
  return urlParam("key") === null ? null : "proposals";
}

export function ReviewQueue() {
  const identity = useIdentity();
  const scopeKey = `${identity.org}/${identity.namespace}`;
  const whoami = useStore((s) => s.whoami);
  const queueRole = useNamespaceRoleRead(identity.namespace);
  const { role } = queueRole;
  const roleKnown = !!whoami && !queueRole.loading;
  // The worklist's counts: the namespace's latest answer, whoever read it (this page, or
  // the sidebar's badge, which draws the same one), read again after each decision.
  const decisions = useStore((s) => s.reviewDecisions);
  const held = useStore((s) => s.reviewWork[scopeKey]);
  // A token narrowed below the namespace is refused the worklist, as the sidebar's badge
  // knows: it is not asked, nor are the suggestions counted, and every tab shows with no
  // count. The suggestions' panel reads within the token's scope.
  const wholeNamespace = !memoryReadLimits(storedToken(), whoami).readScope;
  // The pending suggestions: the namespace counted, and its count, null when it could not be
  // read. Read again with each worklist answer (`held`), so the count moves with the other
  // tabs' on the sidebar's five-minute read as after a decision; the 25 s share keeps the
  // page load and a decision to one count each.
  const [suggested, setSuggested] = useState<{ scope: string; n: number | null } | null>(null);
  useAbortableEffect(
    (_signal, live) => {
      if (!wholeNamespace) return;
      const scope = `${identity.org}/${identity.namespace}`;
      sharedSuggestionCount(identity).then(
        (n) => live() && setSuggested({ scope, n }),
        () => live() && setSuggested({ scope, n: null }),
      );
    },
    [identity.org, identity.namespace, decisions, wholeNamespace, held],
  );
  const suggestedHere = suggested?.scope === scopeKey ? suggested.n : undefined;
  const work: Work = useMemo(
    () => (wholeNamespace ? withSuggestions(held, suggestedHere) : "failed"),
    [wholeNamespace, held, suggestedHere],
  );
  // The namespace whose counts this visit read: the tab the page opens on is picked from
  // them, not from an answer held from an earlier visit.
  const [readFor, setReadFor] = useState<string | null>(null);
  // What the live region last said: the open tab moved to the other group.
  const [moved, setMoved] = useState("");
  useAbortableEffect(
    (_signal, live) => {
      if (!wholeNamespace) return;
      const settled = () => live() && setReadFor(scopeKey);
      readReviewCounts({ org: identity.org, namespace: identity.namespace }).then(settled, settled);
    },
    [identity.org, identity.namespace, decisions, wholeNamespace],
  );
  // The tab lists retirements and reads their Undo records (audit.list): shown to a role
  // known to reach both. A role known not to sees it only when the address asks for it.
  const autoReadable = canCall("memory.auto_retirements", role, whoami) && canCall("audit.list", role, whoami);
  const autoReason =
    callReason("memory.auto_retirements", queueRole, whoami, identity.namespace) ??
    callReason("audit.list", queueRole, whoami, identity.namespace);
  const curatorReason = callReason("curator.status", queueRole, whoami, identity.namespace);
  // Panels that cannot be read say what they need when the address asks for them.
  const duplicatesReason =
    callReason("memory.dedup_list", queueRole, whoami, identity.namespace) ??
    callReason("knowledge.dedup_list", queueRole, whoami, identity.namespace);
  const proposalsReason = callReason("memory.proposals", queueRole, whoami, identity.namespace);
  // One below admin sees what the shared list needs, and the list is not read; the panel
  // reads the names whose definitions differ for a viewer and up.
  const definitionsReason = callReason("memory.definitions.list", queueRole, whoami, identity.namespace);
  // What the role reads of each queue the page knows a gate for: a queue whose count is not
  // known is offered only to a role not known to be refused it, and one that holds more
  // than what waits is under Browse for a role that reads it.
  const reads: Partial<Record<QueueTab, boolean>> = {
    proposals: proposalsReason === null,
    suggestions: callReason("memory.suggestions", queueRole, whoami, identity.namespace) === null,
    duplicates: duplicatesReason === null,
    definitions:
      definitionsReason === null ||
      callReason("memory.definitions.disputes", queueRole, whoami, identity.namespace) === null,
    reports: callReason("knowledge.reports.list", queueRole, whoami, identity.namespace) === null,
    corrections: callReason("knowledge.corrections.list", queueRole, whoami, identity.namespace) === null,
    meetings_chat: callReason("decision.review_queue", queueRole, whoami, identity.namespace) === null,
  };
  // The name the Definitions tab's differing names are filtered to (`?term=`). Clearing it
  // rewrites the address in place, which draws nothing: the count draws the page again.
  const term = useUrlParam("term");
  const [, setTermCleared] = useState(0);
  // The resolve an acceptance sends for the report its draft answers, and the notices of
  // the reports one did not close. Held here, so a notice outlives the Learnings tab, which
  // its own link to the report leaves.
  const resolves = useFactResolves(identity.org, identity.namespace);
  // The tab picked or asked for by the address (`?tab=`), so a link, a reload and Back
  // reopen it. With none, the page opens the first To decide tab that holds something once
  // the counts are read (`choose`), and null says nothing waits.
  const [tab, setTab] = useState<QueueTab | null>(readTab);
  const [choose, setChoose] = useState(() => readTab() === null);
  // A link or browser history can change the tab without remounting the page. An address
  // that asks for none leaves the tab as it is.
  const navSeq = useStore((s) => s.navSeq);
  useEffect(() => {
    const sync = () => {
      // Settings owns `tab` too, and a navigation carries it between the two pages.
      if (urlParam("tab") !== null && !isQueueTab(urlParam("tab"))) setViewParam("tab", null);
      const next = readTab();
      if (!next) return;
      // An address that names a tab while the first count is read keeps it.
      setChoose(false);
      // A tab opened for a `correction` alone is written, so it outlives that correction.
      if (next === "corrections" && urlParam("tab") === null) setViewParam("tab", next);
      setTab(next);
    };
    sync();
    window.addEventListener("popstate", sync);
    return () => window.removeEventListener("popstate", sync);
  }, [navSeq]);
  // A namespace switch starts over: the previous namespace's tab, and the filters that go
  // with their tabs, do not outlive it. The open tab stays while the new counts are read,
  // so its panel moves to the new namespace in place. The mount keeps the tab the address
  // asked for.
  const tabScope = useRef(scopeKey);
  const [autoOpened, setAutoOpened] = useState(false);
  const [keptOpen, setKeptOpen] = useState<string | null>(null);
  useEffect(() => {
    if (tabScope.current === scopeKey) return;
    tabScope.current = scopeKey;
    setChoose(true);
    setReadFor(null);
    setMoved("");
    setAutoOpened(false);
    for (const key of ["tab", "check_state", "upstream"]) setViewParam(key, null);
  }, [scopeKey]);

  // Whether a decision was marked wrong, which Meetings and chat lists: read once nothing
  // waits in it, for a role that reads it, and again after a review made on that tab, the
  // one decision that marks or reopens one.
  const meetings = tabWork(work, ["discussion_decision"]);
  const meetingsIdle = roleKnown && reads.meetings_chat === true && typeof meetings === "object" && meetings?.n === 0;
  const [marked, setMarked] = useState<{ scope: string; any: boolean } | null>(null);
  const [meetingsReviews, setMeetingsReviews] = useState(0);
  useAbortableEffect(
    (signal, live) => {
      if (!meetingsIdle) return;
      listReviewQueue(identity, { markedWrong: true, limit: 1 }, { signal })
        .then((p) => live() && setMarked({ scope: scopeKey, any: p.total > 0 }))
        .catch(() => live() && setMarked({ scope: scopeKey, any: false }));
    },
    [identity.org, identity.namespace, meetingsIdle, meetingsReviews],
  );
  // A To decide tab shows while something of it waits, or while its count is not known to
  // a role not known to be refused it.
  const offered = (d: (typeof DECIDE)[number]) => {
    const w = tabWork(work, d.kinds);
    return w === "unknown" ? !(roleKnown && reads[d.tab] === false) : waits(w);
  };
  // A queue that holds more than what waits is under Browse while nothing of it waits, and
  // while the counts are read, for a role that reads it.
  const browses = (t: QueueTab) =>
    ALSO_BROWSED.includes(t) &&
    roleKnown &&
    reads[t] === true &&
    (t !== "meetings_chat" || t === tab || (marked?.scope === scopeKey && marked.any));
  // The tab that is open stays, so the last decision in it does not take it away: under To
  // decide, unless Browse holds it and nothing waited in it while it was open (`keptOpen`).
  const decide = DECIDE.map((d) => ({ ...d, work: tabWork(work, d.kinds) })).filter(
    (d) => offered(d) || (d.tab === tab && (!browses(d.tab) || keptOpen === `${scopeKey}/${d.tab}`)),
  );
  const browse = [
    ...BROWSE.filter(
      (b) =>
        b.tab === tab ||
        (b.tab === "auto" ? autoReadable : b.tab === "curator" ? roleKnown && curatorReason === null : true),
    ),
    ...DECIDE.filter((d) => browses(d.tab) && !decide.some((x) => x.tab === d.tab)),
  ];
  // The tab a page opens on: the first where something is counted, else the first whose
  // count is not known (a count cut short before it found any is not known), so a
  // namespace switch does not keep the previous namespace's tab. It waits for the role, so
  // a queue whose count is not known is not opened for a role refused it.
  const first = (DECIDE.find((d) => waits(tabWork(work, d.kinds))) ?? DECIDE.find(offered))?.tab ?? null;
  const counted = !wholeNamespace || readFor === scopeKey;
  useEffect(() => {
    if (!choose || work === null || !counted || queueRole.loading) return;
    setChoose(false);
    setTab(first);
  }, [choose, work, counted, first, queueRole.loading]);
  const group =
    tab !== null && browse.some((b) => b.tab === tab) && !decide.some((d) => d.tab === tab) ? "browse" : "decide";
  // The open tab moving to the other group, as a decision or a later count moves it, is
  // said; where this visit's first count places it is not a move.
  const placed = useRef<{ tab: QueueTab | null; group: string; counted: boolean } | null>(null);
  const openWaits = waits(decide.find((d) => d.tab === tab)?.work);
  // Marks the open tab as one something waited in (`keptOpen`, read by `decide` above).
  useEffect(() => {
    const open = `${scopeKey}/${tab}`;
    if (tab !== null && openWaits) setKeptOpen(open);
    else if (keptOpen !== open) setKeptOpen(null);
  }, [tab, scopeKey, openWaits, keptOpen]);
  useEffect(() => {
    const was = placed.current;
    const settled = !choose && counted;
    placed.current = { tab, group, counted: settled };
    if (!settled || !was?.counted || tab === null || was.tab !== tab || was.group === group) return;
    setMoved(
      group === "browse"
        ? `Nothing waits in ${QUEUE_TABS[tab]}: it is under Browse.`
        : `${QUEUE_TABS[tab]} ${openWaits ? "has" : "may have"} something to decide: it is under To decide.`,
    );
  }, [tab, group, choose, counted, openWaits]);
  useEffect(() => {
    if (tab === "auto") setAutoOpened(true);
  }, [tab]);
  // The open tab is scrolled into the strip's view, so an address that asks for the last
  // tab shows it.
  const strip = useRef<HTMLDivElement>(null);
  useEffect(() => {
    strip.current
      ?.querySelector<HTMLElement>('[role="tab"][data-state="active"]')
      ?.scrollIntoView?.({ block: "nearest", inline: "nearest" });
  }, [tab, group]);

  // Meetings and chat picked under Browse, where nothing waits in it, opens on the decisions
  // marked wrong; opened any other way, on those that wait.
  const [markedFirst, setMarkedFirst] = useState(false);
  const pick = (t: QueueTab | null) => {
    setChoose(false);
    setTab(t);
    setMarkedFirst(t === "meetings_chat" && group === "browse");
    // Every pick is written: a reload keeps it.
    setViewParam("tab", t);
    // An item's key belongs to the two tabs that read it: Proposals opens the pending
    // proposal under it and Reports lists the reports about it. On Meetings and chat the key
    // names one decision, so it moves with no other tab.
    if (tab === "meetings_chat" || (t !== "proposals" && t !== "reports")) setViewParam("key", null);
    // The meeting or conversation the Meetings and chat tab is filtered to belongs to it.
    if (t !== "meetings_chat") setViewParam("source_uri", null);
    if (t !== "reports") setViewParam("report", null);
    // The item a link marked on the Stewardship tab: a later return marks nothing.
    if (t !== "stewardship") for (const key of STEWARDSHIP_ITEM_KEYS) setViewParam(key, null);
    // A review candidate belongs to the Learnings tab, which opens its review.
    if (t !== "learnings") setViewParam("candidate", null);
    // A correction, and the report the corrections are filtered to, belong to the
    // Corrections tab.
    if (t !== "corrections") for (const key of ["correction", "for_report"]) setViewParam(key, null);
    // The name the differing definitions are filtered to belongs to Definitions.
    if (t !== "definitions") setViewParam("term", null);
    // The states the checks are filtered to belong to Schema checks.
    if (t !== "schema_checks") setViewParam("check_state", null);
    // The upstream shown alone belongs to Upstream changes.
    if (t !== "upstream") setViewParam("upstream", null);
  };
  const decides = tab ? DECIDE.find((d) => d.tab === tab && d.tab !== "other") : undefined;
  const decidesOwn =
    decides?.own !== undefined && callReason(decides.own, queueRole, whoami, identity.namespace) === null;
  const decider = decides ? whoDecides(work, decides.kinds, role, identity.namespace, decidesOwn) : null;
  // The line under the tabs describes the open panel.
  const deciderId = useId();
  const describedBy = decider ? deciderId : undefined;

  return (
    <PageContainer>
      <PageHeader
        title="Review queue"
        tab={tab ? QUEUE_TABS[tab] : undefined}
        description="Decide what waits for a person in this namespace, and browse what Loom resolved, who answers for each shared memory and the schema checks."
      >
        <ScopeBadge kind="namespace" value={identity.namespace} />
      </PageHeader>
      <div className="mb-4">
        <ButtonGroup
          aria-label="Review queue"
          options={GROUPS}
          selected={group}
          onClick={(v) => {
            if (v !== group) pick(v === "browse" ? (browse[0]?.tab ?? "stewardship") : first);
          }}
        />
        <p className="sr-only" aria-live="polite">
          {moved}
        </p>
      </div>
      {tab === null ? (
        choose || work === null ? (
          <TableSkeleton label="Loading the review queue" />
        ) : (
          <p className="m-0 text-sm text-text-muted" role="status">
            Nothing waits for a decision in {identity.namespace}.
          </p>
        )
      ) : (
        <Tabs value={tab} onValueChange={(t) => pick(t as QueueTab)}>
          <div ref={strip}>
            <Tabs.TriggersList className="mb-5" aria-label={group === "browse" ? "Browse" : "To decide"}>
              {group === "decide"
                ? decide.map((d) => (
                    <TabTrigger key={d.tab} value={d.tab} icon={d.icon}>
                      {QUEUE_TABS[d.tab]}
                      {waits(d.work) && (
                        <span className="tabular-nums">
                          {fmtInt(d.work.n)}
                          {d.work.capped ? "+" : ""}
                        </span>
                      )}
                    </TabTrigger>
                  ))
                : browse.map((b) => (
                    <TabTrigger key={b.tab} value={b.tab} icon={b.icon}>
                      {QUEUE_TABS[b.tab]}
                    </TabTrigger>
                  ))}
            </Tabs.TriggersList>
          </div>
          {decider && (
            <p id={deciderId} className="mt-0 mb-4 text-sm text-text-muted">
              {decider}
            </p>
          )}
          <Tabs.Content value="conflicts" aria-describedby={describedBy}>
            <ConflictsPanel />
          </Tabs.Content>
          <Tabs.Content value="meetings_chat" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's decisions are a new panel. */}
            <Suspense fallback={<TableSkeleton label="Loading decisions" />}>
              <DiscussionReviewTab
                key={scopeKey}
                marked={markedFirst}
                onReviewed={() => {
                  reviewDecided();
                  setMeetingsReviews((n) => n + 1);
                }}
              />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="learnings" aria-describedby={describedBy}>
            <LearningsPanel resolves={resolves} onDecided={reviewDecided} />
          </Tabs.Content>
          {autoReason && (
            <Tabs.Content value="auto">
              <p className="m-0 text-sm text-text-muted">{autoReason}</p>
            </Tabs.Content>
          )}
          {!autoReason && autoOpened && (
            // Kept mounted once opened, so its loaded pages and Undo outcomes survive a tab
            // switch; a namespace switch drops it.
            <Tabs.Content value="auto" forceMount className="data-[state=inactive]:hidden">
              {/* Keyed by namespace: another namespace's rows are a new panel. */}
              <AutoResolvedPanel key={scopeKey} />
            </Tabs.Content>
          )}
          <Tabs.Content value="exceptions">
            <AllowlistPanel />
          </Tabs.Content>
          <Tabs.Content value="proposals" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's proposals are a new panel. */}
            {proposalsReason ? (
              <p className="m-0 text-sm text-text-muted">{proposalsReason}</p>
            ) : (
              <ProposalsPanel key={scopeKey} />
            )}
          </Tabs.Content>
          <Tabs.Content value="suggestions" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's suggestions are a new panel. It reads
                each time the tab opens. */}
            <Suspense fallback={<TableSkeleton label="Loading suggestions" />}>
              <SuggestionsPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="skills" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's drafts are a new panel. The panel lists
                for a role that decides on a draft, and tells any other what it needs. It
                reads each time the tab opens. */}
            <Suspense fallback={<TableSkeleton label="Loading skill drafts" />}>
              <SkillDraftsPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="document_drafts" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's drafts are a new panel. The panel reads
                for a writer, and tells any other what it needs. It reads each time the tab
                opens. */}
            <Suspense fallback={<TableSkeleton label="Loading document drafts" />}>
              <DocumentDraftsPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="duplicates" aria-describedby={describedBy}>
            {duplicatesReason ? (
              <p className="m-0 text-sm text-text-muted">{duplicatesReason}</p>
            ) : (
              <DuplicatesPanel onDecided={reviewDecided} />
            )}
          </Tabs.Content>
          <Tabs.Content value="definitions" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's definitions are a new panel. Always
                mounted while the tab is open: the panel shows the reason itself. */}
            <Suspense fallback={<TableSkeleton label="Loading definitions" />}>
              <DefinitionsPanel
                key={scopeKey}
                listReason={definitionsReason}
                onDecided={reviewDecided}
                term={term}
                onClearTerm={() => {
                  setViewParam("term", null);
                  setTermCleared((n) => n + 1);
                }}
              />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="stewardship">
            {/* Keyed by namespace: another namespace's stewards are a new panel. It reads each
                time the tab opens. */}
            <Suspense fallback={<TableSkeleton label="Loading stewardship" />}>
              <StewardshipPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="schema_checks">
            {/* Keyed by namespace: another namespace's checks are a new panel. It reads each
                time the tab opens. */}
            <Suspense fallback={<TableSkeleton label="Loading schema checks" />}>
              <SchemaChecksPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="reports" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's reports are a new panel. The panel reads
                for a role that reaches the list, and tells any other what it needs. */}
            <Suspense fallback={<TableSkeleton label="Loading reports" />}>
              <ReportsPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="curator">
            {/* Keyed by namespace: another namespace's findings are a new panel. It reads each
                time the tab opens, and tells a role that cannot read the report what it needs. */}
            <CuratorPanel key={scopeKey} />
          </Tabs.Content>
          <Tabs.Content value="corrections" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's corrections are a new panel. The panel
                reads for a role that reaches the list, and tells any other what it needs. */}
            <Suspense fallback={<TableSkeleton label="Loading corrections" />}>
              <CorrectionsPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="upstream" aria-describedby={describedBy}>
            {/* Keyed by namespace: another namespace's notes are a new panel. It reads each
                time the tab opens. */}
            <Suspense fallback={<TableSkeleton label={UPSTREAM_LOADING} />}>
              <UpstreamChangesPanel key={scopeKey} />
            </Suspense>
          </Tabs.Content>
          <Tabs.Content value="other">
            {/* Keyed by namespace: another namespace's kinds are a new panel. */}
            <Suspense fallback={<TableSkeleton label="Loading what else waits" />}>
              <OtherDecisionsPanel key={scopeKey} kinds={OTHER_KINDS} />
            </Suspense>
          </Tabs.Content>
        </Tabs>
      )}
    </PageContainer>
  );
}

// ─── Conflicts panel ───────────────────────────────────────────────────

const CONFLICT_PAGE = 50;
// Why a restater whose `conflict_with` the read scope cut offers no decision.
const CUT_PEER_REASON =
  "It names a memory outside your read scope, which a decision may change. Decide it with a token that reads the whole namespace.";

/** One conflict on the page: a row, and `peer`, the loaded row it names that names it back. */
interface QueuedConflict {
  key: string;
  row: ConflictRow;
  peer?: ConflictRow;
}

/** The conflicts the loaded rows hold, as a person counts them and the server's
 *  `open_conflicts` does: two rows that name each other are one, at the one listed first; a
 *  row that several rows name back is one with each; a row no loaded row names back is one
 *  on its own. */
function conflictsOf(rows: ConflictRow[]): QueuedConflict[] {
  const at = new Map(rows.map((r, i) => [r.memory_id, i]));
  return rows.flatMap((row, i) => {
    const back = [...new Set(row.conflict_with)].flatMap((id) => {
      const j = at.get(id) ?? i;
      return j !== i && rows[j].conflict_with.includes(row.memory_id) ? [j] : [];
    });
    if (back.length === 0) return [{ key: row.memory_id, row }];
    return back.filter((j) => j > i).map((j) => ({ key: `${row.memory_id}/${rows[j].memory_id}`, row, peer: rows[j] }));
  });
}

/** Where the selection at `i` of `before` sits in `after`: the same conflict, else the next
 *  line from `i` on that is still listed, or else keeps one of its memories (a line whose key
 *  changed when a partner loaded or left), else the last line. */
function follow(before: QueuedConflict[], after: QueuedConflict[], i: number): number {
  const same = after.findIndex((q) => q.key === before[i]?.key);
  if (same >= 0) return same;
  const ids = (q: QueuedConflict) => [q.row.memory_id, ...(q.peer ? [q.peer.memory_id] : [])];
  for (const q of before.slice(i)) {
    const kept = after.findIndex((a) => a.key === q.key);
    const next = kept >= 0 ? kept : after.findIndex((a) => ids(a).some((id) => ids(q).includes(id)));
    if (next >= 0) return next;
  }
  return Math.max(after.length - 1, 0);
}

function ConflictsPanel() {
  const identity = useIdentity();
  // Each decision stays in view for a role that cannot resolve, with what it needs.
  const resolveReason = useOpReason("conflicts.resolve", identity.namespace);
  const [rows, setRows] = useState<ConflictRow[] | null>(null);
  // The next older page (conflicts.list is keyed by version), and how many the namespace
  // holds in all.
  const [next, setNext] = useState<number | null>(null);
  const [total, setTotal] = useState<number | null>(null);
  // The line whose two memories trade sides, so either can be side A: the one decided.
  const [swapped, setSwapped] = useState<string | null>(null);
  // Side B's key as its card read it by id, for a peer the queue does not list.
  const [peerRead, setPeerRead] = useState<{ id: string; key: string } | null>(null);
  const [backlog, setBacklog] = useState<ConflictBacklog | null>(null);
  const [resolverEvents, setResolverEvents] = useState<AuditEntry[]>([]);
  const [resolverCursor, setResolverCursor] = useState<string | null>(null);
  const [loadingResolver, setLoadingResolver] = useState(false);
  // The resolver's judgements are read when asked for: a page of audit rows is no read for every visit.
  const [suggestionsAsked, setSuggestionsAsked] = useState(false);
  const [suggestionPage, setSuggestionPage] = useState(0);
  const [bulkSelected, setBulkSelected] = useState<Set<string>>(new Set());
  const [bulkResults, setBulkResults] = useState<ResolverAcceptResult[] | null>(null);
  // Pairs a bulk accept left stale or failed: sent again they answer the same, so they
  // leave the suggestions until the queue reloads.
  const [unsettled, setUnsettled] = useState<Set<string>>(new Set());
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [index, setIndex] = useState(0);
  const [reason, setReason] = useState("");
  const [busy, setBusy] = useState(false);
  // Bumped by Retry, and when a decision empties the loaded rows while more wait past
  // them: the refetch runs through the namespace-keyed effect, so a reply that lands after
  // a namespace switch is dropped.
  const [reload, setReload] = useState(0);
  // The rows flagged for restating a value another row replaced: read with the queue.
  const restates = useRestates(identity.org, identity.namespace, reload);
  const rowsOnlyReload = useRef<number | null>(null);
  const resolverGeneration = useRef(0);
  const resolverLive = useRef<() => boolean>(() => false);
  const resolverCursorNow = useRef<string | null>(null);
  const resolverLoadingNow = useRef(false);
  const reloadNow = useRef(reload);
  reloadNow.current = reload;
  // The reload keeps what is on screen until it answers; another namespace starts over,
  // during render, so the old queue (and its decision buttons) never paints under it. The
  // count and the cursor are the queue's too: none of them carries over.
  const queueKey = `${identity.org}/${identity.namespace}`;
  const [queueFor, setQueueFor] = useState(queueKey);
  // The visit to this namespace a decision or a Load more was made in, for an answer that
  // lands after: it changes nothing here, its busy flags included. A count, not the name:
  // a switch away and back is another visit.
  const visit = useRef(0);
  if (queueFor !== queueKey) {
    rowsOnlyReload.current = null;
    visit.current += 1;
    setQueueFor(queueKey);
    setRows(null);
    setTotal(null);
    setBacklog(null);
    setNext(null);
    setError(null);
    setBulkResults(null);
    // A decision or a Load more still out was the old queue's: its controls are free here.
    setBusy(false);
    setLoadingMore(false);
    setLoadingResolver(false);
  }
  // The last page removes Load more, which held the focus: it goes to the first conflict
  // that page added, else the last one in the queue (a page can add none: its rows can pair
  // with rows on hand).
  const queueBox = useRef<HTMLDivElement>(null);
  // The queue's keys are one tab stop, as every row list (lib/useRowNav).
  const queueNav = useRowNav({ enabled: (rows?.length ?? 0) > 0 });
  const focusAdded = useRef<number | null>(null);
  // Conflicts decided here, by id and the version decided, whichever visit: no read (a
  // re-read on a return, a Load more) offers that version again, even one the server
  // answered before the decision was visible. A later version is a new conflict (a write
  // flagged it again) and is offered.
  const decidedAt = useRef(new Map<string, number>());
  const undecided = (c: ConflictRow) => c.version > (decidedAt.current.get(c.memory_id) ?? -1);
  // Each read out (the queue's, a Load more) collects the ids a decision takes meanwhile,
  // for its own answer: a page the server read before the resolve wrote still lists them,
  // at versions the resolve answer does not name.
  const readsOut = useRef(new Set<Set<string>>());
  // The count is read fresh (no replica's cache) and a resolve answers the namespace's
  // count after its writes, which the queue takes as is; a count read still out then is
  // older, and its answer is dropped. After a resolve that answers no count, each count read
  // out collects the conflicts decisions take meanwhile instead and subtracts them from its
  // answer.
  const countsOut = useRef(new Set<{ taken: number; stale: boolean }>());
  const countRefresh = useRef(0);
  // The namespace on screen as of the latest render, for a resolve's count.
  const queueNow = useRef(queueKey);
  queueNow.current = queueKey;
  // The rows on screen as of the latest render, for an answer from another visit.
  const rowsNow = useRef(rows);
  rowsNow.current = rows;

  useAbortableEffect(
    (signal, live) => {
      resolverGeneration.current += 1;
      resolverLive.current = live;
      resolverCursorNow.current = null;
      resolverLoadingNow.current = false;
      setLoadingResolver(false);
      focusAdded.current = null;
      setError(null);
      setResolverEvents([]);
      setResolverCursor(null);
      setSuggestionsAsked(false);
      setSuggestionPage(0);
      setBulkSelected(new Set());
      setUnsettled(new Set());
      const goneHere = new Set<string>();
      readsOut.current.add(goneHere);
      listConflicts({ org: identity.org, namespace: identity.namespace }, { limit: CONFLICT_PAGE, signal })
        .then((r) => {
          if (live()) {
            setRows(r.rows.filter((c) => undecided(c) && !goneHere.has(c.memory_id)));
            setNext(r.next_before_version);
            setIndex(0);
            setReason("");
          }
        })
        .catch((e) => {
          if (live()) setError(e);
        })
        .finally(() => readsOut.current.delete(goneHere));
      if (rowsOnlyReload.current === reload) return;
      const countHere = { taken: 0, stale: false };
      countsOut.current.add(countHere);
      // Shared with the sidebar's badge, which takes this count instead of asking again.
      sharedReviewCount({ org: identity.org, namespace: identity.namespace }, true)
        .then((r) => {
          if (!live()) return;
          if (!countHere.stale) setTotal(Math.max((openConflicts(r) ?? 0) - countHere.taken, 0));
          if (!countHere.stale && countHere.taken === 0) setBacklog(r.backlog ?? null);
        })
        .catch(() => {
          if (live() && !countHere.stale && countHere.taken === 0) setTotal(null);
        })
        .finally(() => countsOut.current.delete(countHere));
    },
    [identity.org, identity.namespace, reload],
  );

  // A decision that empties the loaded queue while more wait past it reads the queue again.
  const decided = useRef(false);
  useEffect(() => {
    if (!decided.current || rows === null) return;
    decided.current = false;
    if (rows.length === 0 && next !== null) {
      rowsOnlyReload.current = reload + 1;
      setReload(reload + 1);
    }
  }, [rows, next, reload]);

  const bulkOutcome = bulkResults && (
    <div role="status" className="mt-3 text-sm">
      {bulkResults.map((r) => `${r.memory_id.slice(0, 8)}: ${r.status}${r.reason ? ` (${r.reason})` : ""}`).join(" · ")}
    </div>
  );

  /** Takes the rows in `gone` off every list; answers how many conflicts left the page. */
  const removeResolvedRows = (gone: Set<string>) => {
    for (const out of readsOut.current) for (const id of gone) out.add(id);
    const shown = rowsNow.current ?? [];
    for (const c of shown) if (gone.has(c.memory_id)) decidedAt.current.set(c.memory_id, c.version);
    const before = conflictsOf(shown);
    const after = conflictsOf(shown.filter((c) => !gone.has(c.memory_id)));
    setRows((prev) => prev && prev.filter((c) => !gone.has(c.memory_id)));
    // Keep the selected conflict if it survives, else the next one that keeps a memory, or
    // clamp to the previous one when the removal reached the end.
    setIndex((i) => follow(before, after, i));
    return before.length - after.length;
  };

  const refreshCounts = (myVisit: number, myQueue: string, refreshTotal: boolean) => {
    const request = ++countRefresh.current;
    const countHere = { taken: 0, stale: false };
    countsOut.current.add(countHere);
    const fresh = sharedReviewCount({ org: identity.org, namespace: identity.namespace }, true);
    // The sidebar badge counts fresh after a decision.
    reviewDecided();
    fresh
      .then((r) => {
        if (visit.current !== myVisit || queueNow.current !== myQueue || request !== countRefresh.current) return;
        if (refreshTotal && !countHere.stale) setTotal(Math.max((openConflicts(r) ?? 0) - countHere.taken, 0));
        if (!countHere.stale && countHere.taken === 0) setBacklog(r.backlog ?? null);
      })
      .catch(() => {
        if (visit.current === myVisit && queueNow.current === myQueue && request === countRefresh.current)
          setBacklog(null);
      })
      .finally(() => countsOut.current.delete(countHere));
  };

  useEffect(() => {
    const at = focusAdded.current;
    if (at === null || loadingMore) return;
    focusAdded.current = null;
    if (next !== null || document.activeElement !== document.body) return;
    const keys = queueBox.current?.querySelectorAll<HTMLElement>("tbody button") ?? [];
    (keys[at] ?? keys[keys.length - 1])?.focus();
  });

  // The next older page joins the queue; the decision in progress stays where it is.
  const loadMore = async () => {
    if (next === null || !rows) return;
    const myVisit = visit.current;
    const goneHere = new Set<string>();
    readsOut.current.add(goneHere);
    setLoadingMore(true);
    try {
      const r = await listConflicts(
        { org: identity.org, namespace: identity.namespace },
        { limit: CONFLICT_PAGE, before_version: next },
      );
      if (visit.current !== myVisit) return;
      // Against the rows as they are now: a conflict decided while this read was out stays gone.
      const added = r.rows.filter((c) => !goneHere.has(c.memory_id) && undecided(c));
      const joined = (prev: ConflictRow[]) => {
        const have = new Set(prev.map((c) => c.memory_id));
        return [...prev, ...added.filter((c) => !have.has(c.memory_id))];
      };
      setRows((prev) => prev && joined(prev));
      // A new row can pair with one listed earlier, adding a line above the selected one:
      // the selection follows its conflict.
      const shown = rowsNow.current ?? [];
      const before = conflictsOf(shown);
      const after = conflictsOf(joined(shown));
      const had = new Set(before.map((q) => q.key));
      focusAdded.current = after.findIndex((q) => !had.has(q.key));
      setIndex((i) => follow(before, after, i));
      setNext(r.next_before_version);
    } catch (e) {
      toastError("Couldn't load more conflicts", e, { read: true });
    } finally {
      readsOut.current.delete(goneHere);
      if (visit.current === myVisit) setLoadingMore(false);
    }
  };

  if (error) {
    return (
      <>
        <BacklogSummary backlog={backlog} />
        {bulkOutcome}
        <ListState kind="error" things="conflicts" error={error} onRetry={() => setReload((n) => n + 1)} />
      </>
    );
  }
  // Emptied with more past it: the reload is reading them, so the queue is loading, not empty.
  if (rows === null || (rows.length === 0 && next !== null))
    return (
      <>
        <BacklogSummary backlog={backlog} />
        {bulkOutcome}
        <QueueTable conflicts={[]} current={null} onPick={() => {}} loading />
      </>
    );
  if (rows.length === 0) {
    return (
      <>
        <BacklogSummary backlog={backlog} />
        {bulkOutcome}
        <ListState
          kind="empty"
          icon="secure"
          title="No conflicts"
          description="A conflict is two memories that say nearly the same thing with different values, such as “the user lives in Paris” and “the user lives in Berlin”. Their keys can differ: deploy.region and deploy.primary_region can conflict. None right now means no two memories here are flagged against each other."
        />
      </>
    );
  }

  // One conflict per pair (`conflictsOf`); the cursor walks them. A guard: it can outrun
  // them only between two batched updates.
  const queued = conflictsOf(rows);
  const at = Math.min(index, queued.length - 1);
  const picked = queued[at];
  const flip = picked.peer !== undefined && swapped === picked.key;
  const current = flip && picked.peer ? picked.peer : picked.row;
  const other = flip ? picked.row : picked.peer;
  // A decision is about this memory: it settles every conflict the memory is in, so the
  // other lines that hold it go with it.
  const alsoWith = queued
    .filter((q) => q !== picked && [q.row, q.peer].includes(current))
    .map((q) => (q.row === current ? q.peer : q.row)?.memory_key ?? "");

  const byId = new Map(rows.map((r) => [r.memory_id, r]));
  const suggestions = new Map<
    string,
    ResolverAcceptItem & {
      key: string;
      target: ConflictRow;
      peer: ConflictRow;
      confidence: number;
    }
  >();
  // The audit cursor orders equal timestamps for pagination only. Defer its last
  // timestamp until the next page, where a second judgement can disqualify the pair.
  const incompleteTimestamp = resolverCursor ? resolverEvents.at(-1)?.ts : undefined;
  const firstByPair = new Map<string, { ts: string; hash: string }>();
  for (const event of resolverEvents) {
    if (!event.row_hash) continue;
    const subject = parseAuditSubject(event.subject);
    const memoryId = String(subject.memory_id || "");
    const judgedSha = String(subject.content_sha256 || "");
    const pairs = Array.isArray(subject.pairs) ? subject.pairs : [];
    for (const raw of pairs) {
      if (!raw || typeof raw !== "object") continue;
      const p = raw as Record<string, unknown>;
      const peerId = String(p.peer_id || "");
      const pairKey = [memoryId, peerId].sort().join("/");
      const first = firstByPair.get(pairKey);
      if (first) {
        if (first.ts === event.ts && first.hash !== event.row_hash) suggestions.delete(pairKey);
        continue;
      }
      firstByPair.set(pairKey, { ts: event.ts, hash: event.row_hash });
      if (event.ts === incompleteTimestamp) continue;
      const target = byId.get(memoryId);
      const peer = byId.get(peerId);
      const confidence = Number(p.confidence);
      if (
        !target ||
        !peer ||
        unsettled.has(pairKey) ||
        target.pinned ||
        peer.pinned ||
        target.sensitivity === "high" ||
        peer.sensitivity === "high" ||
        !target.conflict_with.includes(peerId) ||
        !peer.conflict_with.includes(memoryId) ||
        p.action !== "flag" ||
        // A flag the resolver chose over a retirement (the peer's standing) is a person's call.
        Boolean(p.reason) ||
        p.verdict !== "update" ||
        p.same_entity !== true ||
        p.same_attribute !== true ||
        judgedSha !== target.content_sha256 ||
        p.memory_sha256 !== target.content_sha256 ||
        p.peer_sha256 !== peer.content_sha256 ||
        !Number.isFinite(confidence)
      )
        continue;
      const key = `${memoryId}/${peerId}/${event.row_hash}`;
      suggestions.set(pairKey, {
        key,
        target,
        peer,
        confidence,
        memory_id: memoryId,
        peer_id: peerId,
        memory_sha256: target.content_sha256,
        peer_sha256: peer.content_sha256,
      });
    }
  }
  const uniqueSuggestions = [...suggestions.values()];
  const visiblePage = Math.min(suggestionPage, Math.max(0, Math.ceil(uniqueSuggestions.length / 100) - 1));
  const selectableSuggestions = uniqueSuggestions.slice(visiblePage * 100, (visiblePage + 1) * 100);
  // The rows the ticked suggestions retire (each `peer_id`): what rests on them is read while
  // they are ticked, so the confirm can say it.
  const retiredKeys = selectableSuggestions.filter((s) => bulkSelected.has(s.key)).map((s) => s.peer.memory_key);

  const loadSuggestions = async () => {
    const older = suggestionsAsked;
    if (resolverLoadingNow.current || (older && (!resolverCursor || resolverCursorNow.current !== resolverCursor)))
      return;
    const myVisit = visit.current;
    const myQueue = queueKey;
    const myReload = reload;
    const myGeneration = resolverGeneration.current;
    const myCursor = older ? resolverCursor : null;
    const current = () =>
      resolverLive.current() &&
      resolverGeneration.current === myGeneration &&
      reloadNow.current === myReload &&
      resolverCursorNow.current === myCursor &&
      visit.current === myVisit &&
      queueNow.current === myQueue;
    resolverLoadingNow.current = true;
    setLoadingResolver(true);
    try {
      const page = await listAuditLog(
        { org: identity.org, namespace: identity.namespace },
        {
          limit: 500,
          event_type: "memory.conflict_resolver",
          fields: ["ts", "event_type", "actor", "subject", "request_id", "row_hash"],
          ...(myCursor ? { cursor: myCursor } : {}),
        },
      );
      if (!current()) return;
      setSuggestionsAsked(true);
      setResolverEvents((events) => [...events, ...page.rows]);
      resolverCursorNow.current = page.next_cursor ?? null;
      setResolverCursor(page.next_cursor ?? null);
    } catch (e) {
      if (current()) toastError(older ? "Couldn't load older suggestions" : "Couldn't load resolver suggestions", e);
    } finally {
      if (
        resolverLive.current() &&
        resolverGeneration.current === myGeneration &&
        reloadNow.current === myReload &&
        visit.current === myVisit &&
        queueNow.current === myQueue
      ) {
        resolverLoadingNow.current = false;
        setLoadingResolver(false);
      }
    }
  };

  const acceptSelected = async () => {
    if (resolveReason || busy) return;
    const myVisit = visit.current;
    const myQueue = queueKey;
    const myOrg = identity.org;
    const myNamespace = identity.namespace;
    const items = selectableSuggestions.filter((s) => bulkSelected.has(s.key));
    if (!items.length) return;
    const acceptResting = restingNow(identity, retiredKeys);
    const yes = await confirmAction({
      title: `Accept ${items.length} resolver suggestion${items.length === 1 ? "" : "s"}?`,
      message: `Each pair is accepted only while both memories are the revisions shown here. Changed or protected conflicts stay in the queue.${
        acceptResting ? ` ${acceptAdds(acceptResting.n, acceptResting.atLeast)}` : ""
      }`,
      confirmLabel: "Accept suggestions",
    });
    if (!yes || visit.current !== myVisit || queueNow.current !== myQueue) return;
    setBusy(true);
    try {
      const result = await acceptResolverSuggestions(
        { org: myOrg, namespace: myNamespace },
        items.map(({ key: _key, target: _target, peer: _peer, confidence: _confidence, ...item }) => item),
      );
      if (visit.current !== myVisit || queueNow.current !== myQueue) return;
      setBulkResults(result.results);
      setBulkSelected(new Set());
      const left = result.results.filter((r) => r.status !== "resolved");
      if (left.length)
        setUnsettled((keys) => new Set([...keys, ...left.map((r) => [r.memory_id, r.peer_id].sort().join("/"))]));
      toast(
        `${result.resolved} accepted · ${result.stale} stale · ${result.failed} failed`,
        result.resolved ? "ok" : "error",
      );
      if (result.resolved) {
        setBacklog(null);
        const accepted = result.results.filter((r) => r.status === "resolved");
        const gone = new Set(accepted.map((r) => r.peer_id));
        const settledPeers = new Map<string, Set<string>>();
        for (const { memory_id, peer_id } of accepted) {
          const peers = settledPeers.get(memory_id) ?? new Set<string>();
          peers.add(peer_id);
          settledPeers.set(memory_id, peers);
        }
        for (const [memory_id, peers] of settledPeers) {
          const winner = rowsNow.current?.find((row) => row.memory_id === memory_id);
          if (winner && !winner.conflict_with?.some((peer) => !peers.has(peer))) gone.add(memory_id);
        }
        if (gone.has(current.memory_id)) setReason("");
        const dropped = removeResolvedRows(gone);
        setRows(
          (currentRows) =>
            currentRows?.map((row) => {
              const peers = settledPeers.get(row.memory_id);
              return peers ? { ...row, conflict_with: row.conflict_with.filter((peer) => !peers.has(peer)) } : row;
            }) ?? null,
        );
        if (dropped > 0) decided.current = true;
        setTotal((total) => (total === null ? total : Math.max(total - dropped, 0)));
        // A count already in flight may have observed either side of this write. Discard
        // every older answer and let the fresh read below become authoritative.
        for (const out of countsOut.current) out.stale = true;
        refreshCounts(myVisit, myQueue, true);
      }
    } catch (e) {
      if (visit.current !== myVisit || queueNow.current !== myQueue) return;
      toastError("Couldn't accept resolver suggestions", e);
    } finally {
      if (visit.current === myVisit && queueNow.current === myQueue) setBusy(false);
    }
  };

  // A row whose one open conflict is that it restates a replaced value is decided against
  // the row that replaced it, which the resolve leaves as it is. One with another open
  // conflict keeps the generic decisions, with the restatement as a note, and side B is
  // that other conflict, which the resolve writes: a loaded peer that names the row back,
  // else the first it names that is not the replacing row. `conflict_with` also keeps
  // the settled and retired peers, often first. A note row whose `conflict_with` the read
  // scope cut, with no loaded peer naming it back, shows no side B: the open conflict may
  // be the cut peer, which a decision would write unseen, so none is offered here.
  // A conflict of two rows that name each other is decided against the other row of its pair.
  const restate = restateOf(current, restates, rows);
  const note = restate ? null : restateNoteOf(current, restates);
  const open =
    other?.memory_id ??
    (note
      ? current.conflict_with?.find((id) =>
          rows.some((p) => p.memory_id === id && p.conflict_with.includes(current.memory_id)),
        )
      : undefined);
  const cut = note !== null && !open && current.conflict_with_hidden === true;
  const peerId =
    restate?.successorId ??
    open ??
    (cut ? undefined : (current.conflict_with?.find((id) => id !== note?.successorId) ?? current.conflict_with?.[0]));
  const decideReason = resolveReason ?? (cut ? CUT_PEER_REASON : null);
  // The server's count is cached for a minute; it is never less than the conflicts on hand.
  const held = total === null ? null : Math.max(total, queued.length);

  // Side B by key, for the delete's confirm and a decision's notice, as its card names it:
  // the value that replaced a restated one, else the peer the queue lists or the card read
  // by id. None for a peer the card could not read.
  const peerKey =
    restate?.successorKey ??
    rows.find((r) => r.memory_id === peerId)?.memory_key ??
    (peerRead !== null && peerRead.id === peerId ? peerRead.key : undefined);

  const decide = async (decision: ResolveDecision) => {
    if (decideReason) return;
    const myVisit = visit.current;
    const myQueue = queueKey;
    // A contract deletes side A: it asks first, as every delete of a memory does.
    if (decision === "contract") {
      const resting = restingNow(identity, [current.memory_key]);
      const yes = await confirmAction({
        title: `Delete ${current.memory_key}?`,
        // A peer keeps A in its conflict list: a restore brings A back conflicted while a
        // peer then in conflict names it, else active (`_standing` in memory.restore).
        message: `${peerKey ? `${peerKey} stays. ` : ""}Memories → Recently deleted can restore ${current.memory_key} for 14 days. It comes back active, unless a memory then in conflict still names it.${resting ? ` ${deleteAdds(resting.n)}` : ""}`,
        confirmLabel: "Delete",
        danger: true,
      });
      if (!yes || visit.current !== myVisit || queueNow.current !== myQueue) return;
    }
    setBusy(true);
    try {
      const res = await resolveConflict(
        { org: identity.org, namespace: identity.namespace },
        current.memory_id,
        decision,
        reason.trim() ? { reason: reason.trim() } : {},
      );
      // Nothing was resolved (the row is gone or out of scope): the queue is read again
      // rather than dropping a row on a claim.
      if (!res.resolved) {
        toast("That conflict could not be resolved; it may have changed. The queue was read again.", "error");
        if (visit.current === myVisit) setReload((n) => n + 1);
        return;
      }
      const sameVisit = visit.current === myVisit && queueNow.current === myQueue;
      if (sameVisit) {
        setBacklog(null);
        setReason("");
      }
      toast(decidedLine(decision, current.memory_key, peerKey, res.affected_memory_ids.length - 1), "ok");
      // The decided row and the peers the resolve wrote (affected_memory_ids: superseded,
      // tombstoned or made active) leave every list, on any visit; ids are org-wide, so no
      // other queue loses a row. Each is remembered at the version on screen, so a later
      // re-flag shows.
      const gone = new Set([current.memory_id, ...res.affected_memory_ids]);
      decidedAt.current.set(current.memory_id, current.version);
      // An emptied page with more past it reads the queue again (the decided flag).
      decided.current = true;
      const dropped = removeResolvedRows(gone);
      const counted = openConflicts(res);
      if (counted !== null && queueNow.current === myQueue) {
        // The resolve's own count, made after its writes, for the namespace on screen.
        for (const out of countsOut.current) out.stale = true;
        setTotal(counted);
      } else if (counted === null) {
        // A resolve whose count failed: the conflicts taken off the screen come off the count
        // as it is now (another answer may have changed it meanwhile); a peer on a page not
        // loaded comes off at the next count read. On this visit the decided conflict was on
        // screen even if an earlier answer took it off.
        const taken = sameVisit ? Math.max(dropped, 1) : dropped;
        setTotal((t) => (t === null ? t : Math.max(t - taken, 0)));
        for (const out of countsOut.current) out.taken += taken;
      }
      // Another visit: the reason is not this decision's. An emptied page with more past
      // it reads the queue again (the decided flag).
      if (!sameVisit) return;
      refreshCounts(myVisit, myQueue, false);
    } catch (e) {
      toastError("Couldn't resolve the conflict", e);
    } finally {
      if (visit.current === myVisit) setBusy(false);
    }
  };

  return (
    <div>
      <div className="mb-3 text-sm text-text-muted tabular">
        Conflict {at + 1} of {(held ?? queued.length).toLocaleString()} · resolve in order
      </div>
      <BacklogSummary backlog={backlog} />
      {!suggestionsAsked && (
        <div className="mb-4">
          <Button type="secondary" htmlType="button" disabled={loadingResolver} onClick={() => void loadSuggestions()}>
            {loadingResolver ? "Loading suggestions…" : "Show resolver suggestions"}
          </Button>
        </div>
      )}
      {suggestionsAsked && uniqueSuggestions.length === 0 && (
        <p role="status" className="m-0 mb-4 text-sm text-text-muted">
          {resolverCursor
            ? "The resolver's newest judgements hold no suggestion for these conflicts."
            : "The resolver has no suggestion for these conflicts."}
        </p>
      )}
      {selectableSuggestions.length > 0 && (
        <Panel className="mb-4">
          <CountResting keys={retiredKeys} />
          <SectionHeading label="Resolver update suggestions" />
          <p className="m-0 mb-3 text-sm text-text-muted">
            Only current, flagged update judgements with matching memory revisions are selectable.
          </p>
          <div className="mb-3 flex flex-wrap items-center gap-2">
            <Button
              type="secondary"
              htmlType="button"
              onClick={() => setBulkSelected(new Set(selectableSuggestions.map((s) => s.key)))}
              disabled={busy || !!resolveReason}
            >
              Select this page
            </Button>
            <Button
              type="empty"
              htmlType="button"
              onClick={() => setBulkSelected(new Set())}
              disabled={busy || bulkSelected.size === 0}
            >
              Clear selection
            </Button>
            <span className="text-sm text-text-muted">{bulkSelected.size} selected</span>
            <BusyButton
              type="primary"
              htmlType="button"
              busy={busy}
              disabled={bulkSelected.size === 0 || !!resolveReason}
              onClick={() => void acceptSelected()}
            >
              Accept selected
            </BusyButton>
          </div>
          <ul className="m-0 list-none space-y-3 p-0">
            {selectableSuggestions.map((s) => (
              <li key={s.key} className="border-t border-border-subtle pt-3">
                <label className="flex items-start gap-2">
                  <input
                    type="checkbox"
                    checked={bulkSelected.has(s.key)}
                    disabled={busy || !!resolveReason}
                    onChange={(e) =>
                      setBulkSelected((prev) => {
                        const next = new Set(prev);
                        if (e.target.checked) next.add(s.key);
                        else next.delete(s.key);
                        return next;
                      })
                    }
                  />
                  <span className="min-w-0">
                    <strong>{s.target.memory_key}</strong> ← <strong>{s.peer.memory_key}</strong>
                    <span className="ml-2 text-text-muted">update · {(s.confidence * 100).toFixed(1)}%</span>
                    <span className="ml-2 text-text-muted">
                      {s.target.capture_origin || "unknown"} → {s.peer.capture_origin || "unknown"}
                    </span>
                    <span className="mt-1 block text-xs text-text-muted">
                      {truncate(formatValue(s.target.value), 220)} ← {truncate(formatValue(s.peer.value), 220)}
                    </span>
                  </span>
                </label>
              </li>
            ))}
          </ul>
          <div className="mt-3 flex gap-2">
            <Button
              type="secondary"
              htmlType="button"
              disabled={visiblePage === 0 || busy}
              onClick={() => {
                setSuggestionPage(visiblePage - 1);
                setBulkSelected(new Set());
              }}
            >
              Previous suggestions
            </Button>
            <Button
              type="secondary"
              htmlType="button"
              disabled={(visiblePage + 1) * 100 >= uniqueSuggestions.length || busy}
              onClick={() => {
                setSuggestionPage(visiblePage + 1);
                setBulkSelected(new Set());
              }}
            >
              Next suggestions
            </Button>
          </div>
        </Panel>
      )}
      {resolverCursor && (
        <Button type="secondary" htmlType="button" disabled={loadingResolver} onClick={() => void loadSuggestions()}>
          {loadingResolver ? "Loading suggestions…" : "Load older suggestions"}
        </Button>
      )}
      {bulkOutcome}
      <Panel>
        {restate && (
          <p className="m-0 mb-3 text-sm">
            This memory restates the replaced value of <strong>{restate.successorKey}</strong>.
          </p>
        )}
        {note && (
          <p className="m-0 mb-3 text-sm">
            This memory also restates the replaced value of <strong>{note.successorKey}</strong>.{" "}
            {cut ? "It names a memory outside your read scope." : "Deciding it here clears that flag too."}
          </p>
        )}
        {alsoWith.length > 0 && (
          <p className="m-0 mb-3 text-sm">
            A decision here settles this memory's conflicts with {alsoWith.join(", ")} too.
          </p>
        )}
        <div className="grid grid-cols-1 md:grid-cols-2 gap-3 mb-4">
          <Side
            label="A · this memory"
            memKey={current.memory_key}
            value={current.value}
            pinned={current.pinned}
            writtenAt={current.created_at}
            sensitive={current.sensitivity === "high"}
          />
          <PeerSide
            rows={rows}
            peerId={peerId}
            onRead={setPeerRead}
            label={
              restate ? "B · the value that replaced it" : cut ? "B · a memory outside your read scope" : undefined
            }
          />
        </div>
        {picked.peer && (
          <Button
            type="secondary"
            htmlType="button"
            className="mb-4"
            onClick={() => setSwapped(flip ? null : picked.key)}
          >
            Swap A and B
          </Button>
        )}
        <TextAreaField
          label="Reason for the decision"
          value={reason}
          onChange={(value) => setReason(value)}
          // Like the buttons, held while a decision is out: its answer moves on from here.
          disabled={busy}
          placeholder="Optional — recorded in the audit trail"
          rows={3}
        />
        {/* conflicts.propose_revision reads no high row, so a sensitive conflict gets none; a
            restatement is kept or removed, not revised. */}
        {current.sensitivity !== "high" && !restate && (
          <RevisionHint key={current.memory_id} memoryId={current.memory_id} />
        )}
        <div className="mt-4 flex items-center justify-end gap-2 flex-wrap">
          <Button
            type="empty"
            htmlType="button"
            iconLeft="slide-in"
            onClick={() => {
              setReason("");
              setIndex((i) => Math.min(queued.length - 1, i + 1));
            }}
            disabled={busy || at >= queued.length - 1}
          >
            Skip
          </Button>
          {restate ? (
            // No revise: with no peer flagged against A it would only clear the flag, which
            // allow does and also keeps the pair from being flagged again.
            <>
              <Unavailable reason={decideReason}>
                <Button type="secondary" htmlType="button" onClick={() => decide("allow")} disabled={busy}>
                  Both still hold
                </Button>
              </Unavailable>
              <Unavailable reason={decideReason}>
                <Button
                  type="primary"
                  htmlType="button"
                  iconLeft="cross"
                  onClick={() => decide("contract")}
                  disabled={busy}
                >
                  Remove this restatement
                </Button>
              </Unavailable>
            </>
          ) : (
            <>
              <Unavailable reason={decideReason}>
                <Button type="secondary" htmlType="button" onClick={() => decide("allow")} disabled={busy}>
                  Allow both
                </Button>
              </Unavailable>
              <Unavailable reason={decideReason}>
                <Button
                  type="secondary"
                  htmlType="button"
                  iconLeft="cross"
                  onClick={() => decide("contract")}
                  disabled={busy}
                >
                  Drop A
                </Button>
              </Unavailable>
              <Unavailable reason={decideReason}>
                <Button
                  type="primary"
                  htmlType="button"
                  iconLeft="check"
                  onClick={() => decide("revise")}
                  disabled={busy}
                >
                  Keep A
                </Button>
              </Unavailable>
            </>
          )}
        </div>
      </Panel>

      <SectionHeading
        label="Queue"
        level={2}
        className="mt-6"
        caption={held === null ? `${queued.length} loaded` : `${queued.length} of ${held} loaded`}
      />
      <div ref={queueBox}>
        <div ref={queueNav}>
          <QueueTable
            conflicts={queued}
            current={picked.key}
            onPick={(i) => {
              if (i !== at) setReason("");
              setIndex(i);
            }}
            busy={loadingMore}
            picking={!busy}
          />
        </div>
      </div>
      {next !== null && (
        <BusyButton
          type="secondary"
          htmlType="button"
          fillWidth
          className="mt-3"
          busy={loadingMore}
          onClick={() => void loadMore()}
        >
          Load more
        </BusyButton>
      )}
    </div>
  );
}

/** One resolver state's memories by where they came from. A server one build behind sends no
 *  `agent_written` and counts those memories as unknown, so the line leaves that part out. */
function sourcesLine(c: ConflictSourceCounts): string {
  return [
    `${fmtInt(c.plugin_captured)} captured in coding sessions`,
    `${fmtInt(c.caller_written)} written by a person`,
    ...(c.agent_written === undefined ? [] : [`${fmtInt(c.agent_written)} written by an agent or service`]),
    `${fmtInt(c.unknown)} from an unknown source`,
  ].join(" · ");
}

/** The memories in conflict by where they stand with the resolver and where they came from;
 *  nothing while every count is zero. */
function BacklogSummary({ backlog }: { backlog: ConflictBacklog | null }) {
  if (!backlog) return null;
  const states = [
    ["Waiting for the resolver", backlog.pending_judgement],
    ["Judged by the resolver, still open", backlog.resolver_judged],
    ["Flagged by similarity alone", backlog.cosine_only],
  ] as const;
  if (states.every(([, c]) => c.plugin_captured + c.caller_written + (c.agent_written ?? 0) + c.unknown === 0))
    return null;
  return (
    <Panel className="mb-4">
      <h2 className="m-0 mb-2 text-base">Memories in conflict, by where they stand</h2>
      <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
        {states.map(([label, counts]) => (
          <section key={label} aria-label={label}>
            <h3 className="m-0 text-sm">{label}</h3>
            <p className="m-0 text-sm text-text-muted tabular">{sourcesLine(counts)}</p>
          </section>
        ))}
      </div>
      <p className="m-0 mt-2 text-xs text-text-muted">
        These count memories, not conflicts: a memory can be in more than one conflict.
      </p>
    </Panel>
  );
}

/** What a decision did, for its notice: memory A by key, B by key when known, and `others`,
 *  how many memories besides A the resolve wrote. */
export function decidedLine(decision: ResolveDecision, a: string, b: string | undefined, others: number): string {
  const rest = others > 1 ? `${others} memories` : (b ?? "the other memory");
  if (decision === "revise") return others === 0 ? `Kept ${a}` : `Kept ${a}; ${rest} retired`;
  if (decision === "contract") return `Deleted ${a}; ${rest} ${others > 1 ? "stay" : "stays"}`;
  return others > 1 ? `${a} and ${rest} stand` : `${a} and ${rest} both stand`;
}

/** A suggestion in the words of the buttons above it; every suggestion is about A, the
 *  conflict on screen. */
const SUGGESTION_LABEL: Record<RevisionSuggestion["decision"], string> = {
  revise: "Keep A",
  contract: "Drop A",
  allow: "Allow both",
};

/** conflicts.propose_revision, read when asked: which decision fits the conflict, over
 *  every peer. It changes nothing. */
function RevisionHint({ memoryId }: { memoryId: string }) {
  const identity = useIdentity();
  // null until asked; `gone` when the conflict is no longer open.
  const [hint, setHint] = useState<RevisionSuggestion[] | "gone" | null>(null);
  const [busy, setBusy] = useState(false);
  const region = useRef<HTMLDivElement>(null);
  const ask = async () => {
    setBusy(true);
    try {
      const r = await proposeRevision({ org: identity.org, namespace: identity.namespace }, memoryId);
      setHint(r.found ? r.suggestions : "gone");
      // The link that had focus is gone; the answer takes it.
      region.current?.focus();
    } catch (e) {
      toastError("Couldn't read a suggestion", e, { read: true });
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className="mt-3 text-sm">
      {hint === null && (
        <Link component="button" size="sm" onClick={() => void ask()} disabled={busy}>
          Suggest a decision
        </Link>
      )}
      {/* Mounted empty, so the answer is announced when it fills in. */}
      <div ref={region} role="status" tabIndex={-1} className="outline-none">
        {hint === "gone" && "This conflict is no longer open."}
        {Array.isArray(hint) && hint.length === 0 && "No suggestion for this conflict."}
        {Array.isArray(hint) &&
          hint.map((s) => (
            <p key={s.decision}>
              <strong>{SUGGESTION_LABEL[s.decision]}</strong>: {s.rationale}
            </p>
          ))}
      </div>
    </div>
  );
}

/** The conflicts on hand, one row each, named by the keys of their memories; the one being
 *  decided is the active row, and a key opens that conflict. The first read is the table's
 *  header over a skeleton. */
function QueueTable({
  conflicts,
  current,
  onPick,
  loading = false,
  busy = false,
  picking = true,
}: {
  conflicts: QueuedConflict[];
  current: string | null;
  onPick: (index: number) => void;
  loading?: boolean;
  busy?: boolean;
  /** Off while a decision is out: its answer picks the next conflict. */
  picking?: boolean;
}) {
  return (
    <Table
      aria-label="Conflicts"
      aria-busy={loading || busy || undefined}
      noDataMessage={loading ? <TableSkeleton label="Loading conflicts" /> : undefined}
      size="sm"
      headers={[{ label: "Key" }, { label: "Pinned", width: "90px" }, { label: "Written", width: "120px" }]}
      rows={conflicts.map(({ key, row: c, peer }, i) => ({
        id: key,
        isActive: key === current,
        items: [
          {
            label: (
              <Link
                component="button"
                type="button"
                data-row-open=""
                size="sm"
                weight="mono"
                className="min-w-0 max-w-full truncate text-left"
                aria-current={key === current || undefined}
                aria-disabled={!picking || undefined}
                onClick={() => picking && onPick(i)}
              >
                {peer ? `${c.memory_key} and ${peer.memory_key}` : c.memory_key}
              </Link>
            ),
          },
          { label: c.pinned || peer?.pinned ? "Pinned" : <span className="text-text-muted">—</span> },
          { label: <ListTime time={c.created_at} quiet className="text-text-muted" /> },
        ],
      }))}
    />
  );
}

// ─── Learnings panel ───────────────────────────────────────────────────

// One read of learnings: a list as long as this may hold more.
const LEARNINGS_READ = 50;
const LEARNING_STATUSES: readonly LearningStatus[] = ["pending", "promoted", "rejected"];
// A rewritten draft is listed with the rejected ones: its own text was not accepted.
const STATUS_LABEL: Record<LearningStatus, string> = {
  pending: "Pending",
  promoted: "Promoted",
  rejected: "Rejected or rewritten",
};

const plural = (n: number, one: string) => `${n} ${n === 1 ? one : `${one}s`}`;

// A rule a bot stated about itself in conversations (`assistant_turn`).
const isAgentRule = (r: LearningEntry) => r.source_kind === "assistant_turn";

// What filed a candidate, in words.
const sourceLabel = (r: LearningEntry) => learningSource(r.source_kind);

// Who a promoted rule applies to: its agent, or the namespace when it names none.
const agentLabel = (r: LearningEntry) =>
  r.agent && r.agent !== "-" ? `agent ${r.agent}` : "every agent in this namespace";

// What promoting does: a named bot's reads serve the rule, and so do reads under
// agent * and knowledge.search, which are not filtered by agent.
const promoteNote = (r: LearningEntry) =>
  r.agent && r.agent !== "-"
    ? `Promote publishes this rule to the namespace's knowledge for ${r.agent}, for every user; reads across every agent and knowledge searches also find it.`
    : "Promote publishes this rule to the namespace's knowledge for every agent and every user.";

// A bot's rule is backed by distinct users, its sessions and writers beside them
// (one token can send many user_ids); every other candidate by its supporters. A
// server a release behind sends no supporter_sessions, so its rows show the stored
// supporter count.
function supportLabel(r: LearningEntry): string {
  if (isAgentRule(r) && r.supporter_sessions !== undefined) {
    const support = `${plural(r.supporter_count, "user")}, ${plural(r.supporter_sessions, "session")}`;
    return r.supporter_writers === undefined ? support : `${support}, ${plural(r.supporter_writers, "writer")}`;
  }
  return plural(r.supporter_count, "supporter");
}

const isDefinitionDraft = (r: LearningEntry) => r.source_kind === "query_history" || r.source_kind === "knowledge_gap";

// An answer the curator drafted from a shared document: only an admin lists one.
const isCuratorDraft = (r: LearningEntry) => r.source_kind === "curator_draft";

function DefinitionDraftValue({ value }: { value: unknown }) {
  const [expanded, setExpanded] = useState(false);
  const text = formatValue(value);
  return (
    <div className="mb-2">
      <div className="text-sm text-text whitespace-pre-wrap break-words">{expanded ? text : truncate(text, 240)}</div>
      <Button type="empty" htmlType="button" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
        {expanded ? "Hide full definition" : "Review full definition"}
      </Button>
    </div>
  );
}

function LearningsPanel({
  resolves,
  onDecided,
}: {
  /** The page's resolves: `send` for an accepted draft's report, and the notices drawn here. */
  resolves: ReturnType<typeof useFactResolves>;
  /** Hears of each decision, which the page's counts read again. */
  onDecided: () => void;
}) {
  const identity = useIdentity();
  const reviewReason = useOpReason("learnings.review", identity.namespace);
  const [status, setStatus] = useState<LearningStatus>("pending");
  const [rows, setRows] = useState<LearningEntry[] | null>(null);
  const [reason, setReason] = useState<Record<string, string>>({});
  const [reload, setReload] = useState(0);
  // What the curator's report holds of each pending draft in the list: the question it
  // answers and the passage it quotes. A draft the report does not hold, from a server
  // without the section or a read that failed, stays an ordinary candidate.
  const statusReason = useOpReason("curator.status", identity.namespace);
  const whoami = useStore((s) => s.whoami);
  const [drafts, setDrafts] = useState<Map<string, CuratorDraft>>(new Map());
  // The draft whose review is open: the one the address names, until another is opened.
  const [opened, setOpened] = useState<string | null>(() => urlParam("candidate"));
  const draftIds = status === "pending" ? (rows ?? []).filter(isCuratorDraft).map((r) => r.candidate_id) : [];
  const draftKey = draftIds.join(",");
  // Accept stays in view for a caller who is no person, with the server's reason. The single
  // user of a server only this machine reaches is the person, with no token.
  const isPerson =
    whoami?.authenticated === false ? isSingleUser() : !!whoami?.subject && whoami.is_service_account === false;
  const personReason = isPerson ? null : DRAFT_NEEDS_PERSON;
  // A reload after a decision keeps the list on screen, marked busy; another namespace or
  // status is another list, so it starts from the skeleton.
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<unknown>(null);
  // Another namespace or status starts from the skeleton, during render, so the old list
  // (and its Promote / Reject buttons) never paints under it.
  const listKey = `${identity.org}/${identity.namespace}/${status}`;
  const [listFor, setListFor] = useState(listKey);
  if (listFor !== listKey) {
    setListFor(listKey);
    setRows(null);
    setError(null);
  }

  useAbortableEffect(
    (signal, live) => {
      setRefreshing(true);
      setError(null);
      listLearnings({ org: identity.org, namespace: identity.namespace }, status, LEARNINGS_READ, { signal })
        .then((r) => {
          if (live()) setRows(r.rows || []);
        })
        .catch((e) => {
          if (live()) setError(e);
        })
        .finally(() => {
          if (live()) setRefreshing(false);
        });
    },
    [identity.org, identity.namespace, status, reload],
  );

  useAbortableEffect(
    (signal, live) => {
      // What is held stays on screen while the report is read again: the rows of a list
      // read again after a decision keep their reviews.
      if (!draftKey || statusReason) {
        setDrafts(new Map());
        return;
      }
      curatorStatus(
        { org: identity.org, namespace: identity.namespace },
        { limit: 1, sections: ["drafts"], candidateIds: draftKey.split(","), signal },
      )
        .then((r) => {
          if (live()) setDrafts(new Map((r.drafts?.items ?? []).map((d) => [d.candidate_id, d])));
        })
        // Without the report the drafts are listed as ordinary candidates.
        .catch(() => {
          if (live()) setDrafts(new Map());
        });
    },
    [identity.org, identity.namespace, draftKey, statusReason, reload],
  );

  // A draft's review opens and closes in its row, and the address names the open one. Closing
  // one whose evidence was read for other text reads the list and the report again.
  const toggle = (r: LearningEntry) => {
    const closing = opened === r.candidate_id;
    setOpened(closing ? null : r.candidate_id);
    setViewParam("candidate", closing ? null : r.candidate_id);
    if (closing && drafts.get(r.candidate_id)?.content_sha256 !== r.content_sha256) setReload((n) => n + 1);
  };

  // `resolve`: the report an accepted or rewritten draft answers, resolved with the fact in a
  // second call once the review is written. The report is the one the reviewed draft names,
  // so an answer of the review that names none still resolves it. `value`: the text of a
  // rewrite. Answers whether the decision was written.
  const decide = async (
    id: string,
    decision: "promote" | "reject" | "rewrite",
    approvedSha256?: string,
    resolve?: FactResolve,
    value?: string,
  ) => {
    if (reviewReason) return false;
    try {
      const scope = { org: identity.org, namespace: identity.namespace };
      // A rewrite stores no reason of the reviewer's: the closed draft names the fact.
      if (decision === "rewrite") await reviewLearning(scope, id, decision, "", approvedSha256, value);
      // The hash goes only with a draft's acceptance: it names the text the reviewer read.
      else if (approvedSha256) await reviewLearning(scope, id, decision, reason[id] || "", approvedSha256);
      else await reviewLearning(scope, id, decision, reason[id] || "");
    } catch (e) {
      toastError("Failed", e);
      return false;
    }
    const rewritten = decision === "rewrite";
    // The decision stands whatever the resolve answers: a resolve that fails is a notice.
    if (!resolve) toast(rewritten ? "Rewritten" : decision === "promote" ? "Promoted" : "Rejected", "ok");
    else if (await resolves.send({ ...resolve, rewritten }))
      toast(rewritten ? REWRITTEN_AND_RESOLVED : ACCEPTED_AND_RESOLVED, "ok");
    setReload((n) => n + 1);
    onDecided();
    return true;
  };

  return (
    <div>
      {resolves.notices}
      <ListToolbar
        label="Learning status"
        search={false}
        // A full read may not be every learning: it says it holds the newest.
        count={
          !error && rows !== null
            ? `${rows.length >= LEARNINGS_READ ? "the newest " : ""}${rows.length} ${rows.length === 1 ? "learning" : "learnings"}`
            : undefined
        }
      >
        <ButtonGroup
          aria-label="Learning status"
          options={LEARNING_STATUSES.map((s) => ({ value: s, label: STATUS_LABEL[s] }))}
          selected={status}
          onClick={(value) => {
            const next = LEARNING_STATUSES.find((s) => s === value);
            if (next) setStatus(next);
          }}
        />
      </ListToolbar>
      {!!error && <ListState kind="error" things="learnings" error={error} onRetry={() => setReload((n) => n + 1)} />}
      {!error && rows === null && (
        <LoadingSkeleton label="Loading learnings">
          <Skeleton className="h-40 w-full" />
        </LoadingSkeleton>
      )}
      {!error && rows !== null && rows.length === 0 && (
        <ListState
          kind="empty"
          icon="sparkle"
          title={`No ${status} learnings`}
          description="A learning is a candidate waiting for a person's decision: a fact several writers back, a fact seen in conversations, or a rule a bot stated about itself (when the deployment files those). Nothing is promoted without a review."
        />
      )}
      {!error && rows !== null && rows.length > 0 && (
        <div className="space-y-2" aria-busy={refreshing || undefined}>
          {rows.map((r) => {
            const draft = status === "pending" ? drafts.get(r.candidate_id) : undefined;
            if (draft)
              return (
                <CuratorDraftPanel
                  key={r.candidate_id}
                  entry={r}
                  draft={draft}
                  open={opened === r.candidate_id}
                  onToggle={() => toggle(r)}
                  reason={reason[r.candidate_id] || ""}
                  onReason={(value) => setReason((m) => ({ ...m, [r.candidate_id]: value }))}
                  reviewReason={reviewReason}
                  personReason={personReason}
                  onDecide={(decision, report, value) =>
                    decide(
                      r.candidate_id,
                      decision,
                      decision === "reject" ? undefined : r.content_sha256,
                      report && { ...report, key: r.memory_key, agent: r.agent ?? "" },
                      value,
                    )
                  }
                />
              );
            return (
              <Panel key={r.candidate_id}>
                <div className="flex flex-wrap items-center justify-between gap-3 mb-2">
                  <span className="min-w-0 break-all font-mono text-sm text-text-muted">{r.memory_key}</span>
                  <span className="text-xs text-text-muted tabular">
                    {supportLabel(r)} · conf {(r.confidence_avg ?? 0).toFixed(2)} ·{" "}
                    <ListTime time={r.proposed_at} quiet />
                  </span>
                </div>
                <div className="text-xs text-text-muted mb-2">
                  {sourceLabel(r)}
                  {isAgentRule(r) && r.agent !== undefined && <> · {agentLabel(r)}</>}
                </div>
                {isAgentRule(r) && (r.proposed_value === null || r.proposed_value === "") ? (
                  // A user erasure took the rule's last supporter: only the decision is kept.
                  <div className="text-sm text-text-muted mb-2">
                    Rule removed by a user erasure; the decision stands.
                  </div>
                ) : isDefinitionDraft(r) ? (
                  <DefinitionDraftValue value={r.proposed_value} />
                ) : (
                  <div className="text-sm text-text mb-2">{truncate(formatValue(r.proposed_value), 240)}</div>
                )}
                {/* A bot rule's rationale quotes the user turn, then what the assistant said, one per line. */}
                {r.rationale && (
                  <div className="text-sm text-text-muted mb-2 italic whitespace-pre-line">{r.rationale}</div>
                )}
                {status === "pending" && (
                  <>
                    {isAgentRule(r) && r.agent !== undefined && (
                      <div className="text-sm text-text-muted mb-2">{promoteNote(r)}</div>
                    )}
                    {isDefinitionDraft(r) && (
                      <div className="text-sm text-text-muted mb-2">
                        Promote publishes this entire definition, including all evidence, to everyone who can read this
                        namespace.
                      </div>
                    )}
                    <TextAreaField
                      label="Reason for the decision"
                      value={reason[r.candidate_id] || ""}
                      onChange={(value) => setReason((m) => ({ ...m, [r.candidate_id]: value }))}
                      placeholder="Optional — recorded in the audit trail"
                      rows={2}
                    />
                    <div className="mt-2 flex items-center justify-end gap-2">
                      <Unavailable reason={reviewReason}>
                        <Button
                          type="secondary"
                          htmlType="button"
                          iconLeft="cross"
                          onClick={() => decide(r.candidate_id, "reject")}
                        >
                          Reject
                        </Button>
                      </Unavailable>
                      {/* A draft is accepted by the hash of the text read in its review. */}
                      <Unavailable reason={reviewReason ?? (isCuratorDraft(r) ? DRAFT_NOT_READ : null)}>
                        <Button
                          type="secondary"
                          htmlType="button"
                          iconLeft="check"
                          onClick={() => decide(r.candidate_id, "promote")}
                        >
                          Promote
                        </Button>
                      </Unavailable>
                    </div>
                  </>
                )}
                {status !== "pending" && (
                  <div className="mt-1 text-sm text-text-muted">
                    {/* What was decided: a rewritten draft is listed with the rejected ones. */}
                    {r.decision === "rewritten" ? "Rewritten" : status === "promoted" ? "Promoted" : "Rejected"}
                    {r.decided_at && (
                      <>
                        {" "}
                        <ListTime time={r.decided_at} quiet />
                      </>
                    )}
                    {r.decided_by && <> by {r.decided_by}</>}
                    {r.decision === "rewritten" && r.memory_id && <RewrittenFact memoryId={r.memory_id} />}
                  </div>
                )}
              </Panel>
            );
          })}
        </div>
      )}
    </div>
  );
}

// ─── Auto-resolved panel ───────────────────────────────────────────────

/** What became of a row after the Undo: restored, or `memory.restore` found it no longer
 *  retired behind that memory (restored, deleted or retired behind another since). */
type UndoOutcome = "restored" | "gone";

// One retirement record: a memory retired twice shows up once per record.
const entryKey = (r: AutoResolvedRow) => `${r.memory_id}@${r.ts}>${r.superseded_by}`;

/** The earlier of two audit times; "" is none yet. */
const earlierTime = (a: string, b: string): string => (a === "" || auditInstant(b) < auditInstant(a) ? b : a);

/** Newest restore per id across two reads. */
function mergeUndone(a: Map<string, string>, b: Map<string, string>): Map<string, string> {
  const out = new Map(a);
  for (const [id, ts] of b) {
    const prev = out.get(id);
    if (!prev || auditInstant(ts) > auditInstant(prev)) out.set(id, ts);
  }
  return out;
}

function AutoResolvedPanel() {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  // Undo stays in view for a role that cannot restore, with the role it needs.
  const restoreReason = callReason("memory.restore", roleRead, whoami, identity.namespace);
  const [rows, setRows] = useState<AutoResolvedRow[] | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  // The tab showed because a row exists, so a failed read must not look like an empty list.
  const [loadError, setLoadError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  const [loadingMore, setLoadingMore] = useState(false);
  // Restores read so far (memory_id -> newest restore), and how far back that read
  // reaches: a row older than `undoneSince` is not known yet and offers no Undo.
  const [undone, setUndone] = useState<Map<string, string>>(new Map());
  const [undoneSince, setUndoneSince] = useState<string | null>(null);
  const [outcome, setOutcome] = useState<Map<string, UndoOutcome>>(new Map());
  const [busy, setBusy] = useState<Set<string>>(new Set());
  // What the live region last said: one region for the panel, so rows changing are quiet.
  const [announcement, setAnnouncement] = useState("");
  // The panel is keyed by namespace, so a reply that lands after it goes is dropped.
  const mounted = useRef(true);
  const loadingRef = useRef(false);
  // The last page removes Load more, which held the focus: it goes to the first Undo that
  // page added, else the last one in the list.
  const listBox = useRef<HTMLDivElement>(null);
  const focusAdded = useRef<number | null>(null);
  const oldest = (rows ?? []).map((r) => r.ts).reduce(earlierTime, "");

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);

  useAbortableEffect(
    (signal, live) => {
      setLoadError(null);
      listAutoResolved({ org: identity.org, namespace: identity.namespace }, { signal })
        .then((r) => {
          if (!live()) return;
          setRows(r.rows || []);
          setCursor(r.next_cursor);
        })
        .catch((e) => {
          if (live()) setLoadError(e);
        });
    },
    [identity.org, identity.namespace, reload],
  );

  useAbortableEffect(
    (signal, live) => {
      if (!oldest) return;
      // Re-reads from the oldest row on show up to now (audit.list has no upper bound);
      // capped at UNSUPERSEDED_MAX_PAGES, and what is known stays on screen meanwhile.
      listUnsuperseded({ org: identity.org, namespace: identity.namespace }, { since: oldest, signal })
        .then((m) => {
          if (!live()) return;
          setUndone((prev) => mergeUndone(prev, m));
          setUndoneSince(oldest);
        })
        .catch(() => {
          // Unknown: offer Undo. A row an Undo restored answers restored; one changed since
          // answers restored=false.
          if (live()) setUndoneSince(oldest);
        });
    },
    [identity.org, identity.namespace, oldest],
  );

  // A row retired again after an undo is retired, so the undo must be the later event, and
  // the row must no longer be retired behind that memory: an Undo record whose restore
  // failed names a row still retired. With the row's state unknown, Undo is offered: a
  // repeat Undo of a restored row answers restored.
  const undoneBefore = (r: AutoResolvedRow) => {
    const at = undone.get(r.memory_id);
    const stillRetired =
      r.current == null || (r.current.status === "superseded" && r.current.superseded_by === r.superseded_by);
    return at != null && auditInstant(at) >= auditInstant(r.ts) && !stillRetired;
  };
  const known = (r: AutoResolvedRow) => undoneSince != null && auditInstant(r.ts) >= auditInstant(undoneSince);

  useEffect(() => {
    const at = focusAdded.current;
    if (at === null || loadingMore) return;
    focusAdded.current = null;
    if (cursor !== null || document.activeElement !== document.body) return;
    const added = listBox.current?.querySelectorAll<HTMLElement>("tbody tr") ?? [];
    for (const tr of [...added].slice(at)) {
      const button = tr.querySelector<HTMLElement>("button");
      if (button) return button.focus();
    }
    [...(listBox.current?.querySelectorAll<HTMLElement>("tbody button") ?? [])].at(-1)?.focus();
  });

  const loadMore = async () => {
    if (!cursor || loadingRef.current) return;
    loadingRef.current = true;
    focusAdded.current = rows?.length ?? 0;
    setLoadingMore(true);
    try {
      const page = await listAutoResolved({ org: identity.org, namespace: identity.namespace }, { cursor });
      if (!mounted.current) return;
      setRows((rs) => [...(rs ?? []), ...page.rows]);
      setCursor(page.next_cursor);
    } catch (e) {
      if (mounted.current) toastError("Couldn't load more", e, { read: true });
    } finally {
      loadingRef.current = false;
      if (mounted.current) setLoadingMore(false);
    }
  };

  const setBusyFor = (id: string, on: boolean) =>
    setBusy((s) => {
      const next = new Set(s);
      if (on) next.add(id);
      else next.delete(id);
      return next;
    });

  const undo = async (r: AutoResolvedRow) => {
    const k = entryKey(r);
    if (busy.has(k)) return;
    setBusyFor(k, true);
    try {
      const out = await restoreMemory(
        { org: identity.org, namespace: identity.namespace, agent: r.agent },
        r.memory_key,
        { user_id: r.user_id, session_id: r.session_id, if_superseded_by: r.superseded_by },
      );
      if (!mounted.current) return;
      setOutcome((m) => new Map(m).set(k, out.restored ? "restored" : "gone"));
      const said = out.restored ? `Restored ${r.memory_key}` : `${r.memory_key} changed since; nothing undone`;
      // A screen reader repeats nothing when the text does not change: a trailing non-breaking
      // space makes a second Undo of the same key read again.
      setAnnouncement((prev) => (prev === said ? `${said}\u00a0` : said));
      if (out.restored) toast("Restored", "ok");
    } catch (e) {
      if (mounted.current) toastError("Failed", e);
    } finally {
      setBusyFor(k, false);
    }
  };

  const status = (r: AutoResolvedRow) => {
    const o = outcome.get(entryKey(r));
    if (o === "gone") {
      return <span className="text-sm text-text-muted">Changed since</span>;
    }
    if (o === "restored" || undoneBefore(r)) {
      return (
        <span className="inline-flex items-center gap-1 text-sm text-success">
          <Icon name="check" size="sm" aria-hidden="true" /> Restored
        </span>
      );
    }
    // Without the row it retired behind, an Undo could only be an unguarded restore.
    if (!r.superseded_by) return null;
    if (!known(r)) {
      return <span className="text-sm text-text-muted">Checking…</span>;
    }
    return (
      <Unavailable reason={restoreReason}>
        <Button
          type="secondary"
          htmlType="button"
          iconLeft="history"
          onClick={() => undo(r)}
          disabled={busy.has(entryKey(r))}
          aria-label={`Undo retirement of ${r.memory_key}`}
        >
          Undo
        </Button>
      </Unavailable>
    );
  };

  if (loadError != null) {
    return (
      <ListState kind="error" things="retired memories" error={loadError} onRetry={() => setReload((n) => n + 1)} />
    );
  }
  if (rows !== null && rows.length === 0 && !cursor) {
    return (
      <ListState
        kind="empty"
        icon="secure"
        title="Nothing retired automatically"
        description="Memories Loom retires on its own in the last 30 days show here, each with an Undo."
      />
    );
  }
  return (
    <div>
      <p className="text-sm text-text-muted mb-3 max-w-2xl">
        Memories Loom retired on its own in the last 30 days. They no longer come back in recall, but history keeps
        them. Undo brings one back.
      </p>
      <p className="sr-only" aria-live="polite">
        {announcement}
      </p>
      {/* The first read is the table's header over a skeleton. */}
      <div ref={listBox}>
        <Table
          aria-label="Auto-resolved memories"
          aria-busy={rows === null || loadingMore || undefined}
          noDataMessage={rows === null ? <TableSkeleton label="Loading retired memories" /> : undefined}
          size="sm"
          headers={[
            { label: "Key" },
            { label: "Why" },
            { label: "Behind" },
            { label: "Retired", width: "120px" },
            { label: <span className="sr-only">Undo</span>, width: "140px" },
          ]}
          rows={(rows ?? []).map((r) => ({
            id: entryKey(r),
            items: [
              { label: <span className="block min-w-0 truncate font-mono text-xs">{r.memory_key}</span> },
              {
                label: (
                  <span className="text-sm">
                    {autoResolveReasonText(r.reason) ?? "Retired automatically"}
                    {r.unconfirmed ? <span className="text-text-muted"> · may not have taken effect</span> : null}
                  </span>
                ),
              },
              {
                label: (
                  <span className="block min-w-0 truncate font-mono text-xs">
                    {r.superseded_by_key || r.superseded_by || "—"}
                  </span>
                ),
              },
              { label: <ListTime time={r.ts} quiet className="text-text-muted" /> },
              { label: status(r) },
            ],
          }))}
        />
      </div>
      {cursor ? (
        <BusyButton
          type="secondary"
          htmlType="button"
          fillWidth
          className="mt-3"
          busy={loadingMore}
          onClick={() => void loadMore()}
        >
          Load more
        </BusyButton>
      ) : (
        rows !== null && <p className="mt-3 text-sm text-text-muted">Nothing older within 30 days.</p>
      )}
    </div>
  );
}

// ─── Exceptions (allowlist) panel ──────────────────────────────────────

function AllowlistPanel() {
  const identity = useIdentity();
  const removeReason = useOpReason("conflicts.allowlist_remove", identity.namespace);
  const [rows, setRows] = useState<AllowlistRow[] | null>(null);
  const [reload, setReload] = useState(0);
  // A reload after a removal keeps the list on screen, marked busy; another namespace
  // starts from the skeleton.
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<unknown>(null);
  // Another namespace starts from the skeleton, during render, so the old pairs (and
  // their Remove buttons) never paint under it.
  const listKey = `${identity.org}/${identity.namespace}`;
  const [listFor, setListFor] = useState(listKey);
  if (listFor !== listKey) {
    setListFor(listKey);
    setRows(null);
    setError(null);
  }

  useAbortableEffect(
    (signal, live) => {
      setRefreshing(true);
      setError(null);
      listAllowlist({ org: identity.org, namespace: identity.namespace }, { signal })
        .then((r) => {
          if (live()) setRows(r.rows || []);
        })
        .catch((e) => {
          if (live()) setError(e);
        })
        .finally(() => {
          if (live()) setRefreshing(false);
        });
    },
    [identity.org, identity.namespace, reload],
  );

  const remove = async (a: string, b: string) => {
    if (removeReason) return;
    if (
      !(await confirmAction({
        title: "Remove this exception?",
        message:
          "Two memories are flagged as a conflict again on their next write. Two definitions need review again at once.",
        confirmLabel: "Remove",
        danger: true,
      }))
    )
      return;
    try {
      await removeAllowlist({ org: identity.org, namespace: identity.namespace }, a, b);
      toast("Removed", "ok");
      setReload((n) => n + 1);
    } catch (e) {
      toastError("Failed", e);
    }
  };

  if (error) {
    return <ListState kind="error" things="allowed exceptions" error={error} onRetry={() => setReload((n) => n + 1)} />;
  }
  if (rows !== null && rows.length === 0) {
    return (
      <ListState
        kind="empty"
        icon="line-in-circle"
        title="No allowed exceptions"
        description="Pairs of memories or of definitions that an admin said may coexist. A pair is added by Allow both, on a conflict or on a name whose two definitions differ."
      />
    );
  }
  // The first read is the table's header over a skeleton; a reload keeps the rows, marked busy.
  return (
    <div data-testid="allowlist" aria-busy={refreshing || undefined}>
      <Table
        aria-label="Allowed exceptions"
        aria-busy={rows === null || undefined}
        noDataMessage={rows === null ? <TableSkeleton label="Loading allowed exceptions" /> : undefined}
        size="sm"
        headers={[
          { label: "Pair" },
          { label: "Applies to", width: "220px" },
          { label: "Allowed by", width: "180px" },
          { label: "When", width: "110px" },
          { label: "Reason" },
          { label: <span className="sr-only">Remove</span>, width: "56px" },
        ]}
        rows={(rows ?? []).map((r) => ({
          id: `${r.memory_key_a}-${r.memory_key_b}`,
          items: [
            {
              label: (
                <span className="flex min-w-0 items-center gap-2 font-mono text-xs">
                  <span className="truncate">{r.memory_key_a}</span>
                  <Icon name="resize-arrows-horizontal" size="xs" aria-hidden="true" className="shrink-0" />
                  <span className="sr-only"> and </span>
                  <span className="truncate">{r.memory_key_b}</span>
                </span>
              ),
            },
            {
              label: <span className="text-xs">{r.bound ? "Only the text it was allowed for" : "Any text"}</span>,
            },
            { label: <span className="text-xs">{r.allowed_by}</span> },
            { label: <ListTime time={r.allowed_at} quiet className="text-xs text-text-muted" /> },
            {
              label: r.reason ? (
                <span className="text-xs">{r.reason}</span>
              ) : (
                <span className="text-text-muted">—</span>
              ),
            },
            {
              label: (
                <GatedIconButton
                  icon="cross"
                  type="danger"
                  size="sm"
                  label={`Remove exception ${r.memory_key_a} and ${r.memory_key_b}`}
                  reason={removeReason}
                  onClick={() => remove(r.memory_key_a, r.memory_key_b)}
                />
              ),
            },
          ],
        }))}
      />
      {rows !== null && (
        <p className="mt-2 text-xs text-text-muted">
          An exception for any text stays until it is removed. Removing an exception makes the next write of either
          memory be checked again.
        </p>
      )}
    </div>
  );
}

/** Reads what rests on `keys` while shown, for a confirm that says it (`restingNow`). */
function CountResting({ keys }: { keys: string[] }) {
  useRestingOn(useIdentity(), keys);
  return null;
}

/** The peer a conflict names by id: its own key and value, from the queue when the peer
 *  is conflicted there too, else read by id, which `onRead` is told. Until then (or when
 *  the id reads nothing) the card names the peer by its id only. */
function PeerSide({
  rows,
  peerId,
  onRead,
  label = "B · conflicting peer",
}: {
  rows: ConflictRow[];
  peerId?: string;
  onRead: (peer: { id: string; key: string }) => void;
  label?: string;
}) {
  const identity = useIdentity();
  const listed = peerId ? rows.find((r) => r.memory_id === peerId) : undefined;
  const read = useMemoryById(identity.org, listed ? undefined : peerId).row;
  useEffect(() => {
    if (peerId && read) onRead({ id: peerId, key: read.memory_key });
  }, [peerId, read, onRead]);
  const peer = listed ?? read;
  if (!peer) {
    return <Side label={label} memKey="—" value={null} peerId={peerId} />;
  }
  return (
    <Side
      label={label}
      memKey={peer.memory_key}
      value={peer.value}
      pinned={peer.pinned}
      writtenAt={peer.created_at}
      // A high peer's value is read by key in Memories, as side A's is.
      sensitive={peer.sensitivity === "high"}
    />
  );
}

function Side({
  label,
  memKey,
  value,
  pinned,
  writtenAt,
  peerId,
  sensitive,
}: {
  label: string;
  memKey: string;
  value: unknown;
  pinned?: boolean;
  /** When the memory was first written (`created_at`). */
  writtenAt?: string | null;
  peerId?: string;
  sensitive?: boolean;
}) {
  // How many memories rest on this side, in view before a decision retires it.
  const resting = useRestingOn(useIdentity(), memKey === "—" ? [] : [memKey]);
  return (
    <Panel tone="surface-2" padding="sm">
      <div className="text-xs text-text-muted mb-1.5">{label}</div>
      <div className="font-mono text-xs text-text mb-2 truncate">{memKey}</div>
      <div className="text-sm text-text mb-2 leading-snug min-h-10">
        {sensitive ? (
          <span className="text-text-muted">{SENSITIVE_READ_BY_KEY}</span>
        ) : value == null ? (
          peerId && (
            <span className="text-text-muted">
              Peer: <span className="font-mono">{peerId.slice(0, 12)}…</span>
            </span>
          )
        ) : (
          truncate(formatValue(value), 200)
        )}
      </div>
      <div className="flex items-center gap-2 text-xs text-text-muted tabular">
        {pinned && <span>Pinned</span>}
        {writtenAt && (
          <span>
            Written <ListTime time={writtenAt} quiet />
          </span>
        )}
      </div>
      {resting && <div className="mt-1.5 text-xs text-text-muted">{restOnThis(resting.n)}</div>}
    </Panel>
  );
}
