import { useEffect, useId, useRef, useState, useSyncExternalStore } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Icon, type IconName } from "@clickhouse/click-ui/Icon";
import { IconButton } from "../components/IconButton";
import { Tip } from "../components/ui/Tooltip";
import {
  loadHref,
  loadPath,
  readReviewCounts,
  urlParam,
  useStore,
  viewHref,
  type AdminBadges,
  type View,
} from "../lib/state";
import { countNewAgents, storedToken, type MyNamespaceEntry, type WhoAmI } from "../api";
import { memoryReadLimits } from "../lib/readScope";
import { reviewBadge, reviewBadgeLabel, settles } from "../api/reviewWork";
import { runsBadgeLabel } from "../api/runsNeedYou";
import { readSession, useAfterPaint, writeSession } from "../lib/afterPaint";
import { sharedBudgetStatus, sharedHealth, sharedUpstreamProbe } from "../lib/sharedReads";
import { administersOrg, canAdministerOrgs, hasPlatformAdminClaim, isNamespaceAdmin } from "../lib/role";
import { useNamespaceRoleRead, type NamespaceRoleRead } from "../lib/namespaceRole";
import { canCall } from "../lib/canCall";
import { DOCS_URL } from "../lib/docsLinks";
import { isMemoryNamespace } from "../lib/namespace";
import { LoomBrand } from "./LoomBrand";
import { useRunsBadge } from "./useRunsBadge";

// How long a remembered badge answer is shown before the idle refresh replaces it — one
// poll interval.
const BADGE_SESSION_TTL_MS = 60_000;
// The new-clients count on Usage, the Review queue's count and the upstream edges probe,
// read every fifth minute tick
const AGENTS_EVERY_N_TICKS = 5;

export interface NavItem {
  id: View;
  /** Unique among the rail's items; `id` when absent. Two items may open one view. */
  key?: string;
  /** The address keys this item opens with (`navigate(id, { query })`). */
  query?: Record<string, string>;
  /** Changes to its view's keys this item opens with (`navigate(id, { changes })`, a null
   *  drops the key); the view's other keys are kept. */
  changes?: Record<string, null>;
  label: string;
  icon: IconName;
  /** What the page is scoped by — the namespace picked in the header, the whole org
   *  (Repositories, Tasks), or the whole deployment (Deployment settings). Read out in the
   *  item's tooltip so a namespace switch never surprises. */
  scope?: "namespace" | "org" | "deployment";
  /** The tooltip's scope read-out, where the scope alone does not say it. */
  hint?: string;
  badge?: number;
  // Tone steers the dot's color so a warning (over-cap) reads
  // differently from a neutral count (review queue). Number >= 999
  // collapses to a dot rather than a numeric label.
  badgeTone?: "default" | "warn";
  /** The badge's accessible name, where the count alone does not say what it counts. */
  badgeLabel?: string;
}

// The phone's More dialog uses the same destinations so route labels stay in sync.
interface NavGroup {
  label: string;
  items: NavItem[];
}

export const RAIL_GROUPS: NavGroup[] = [
  {
    label: "Context",
    items: [
      { id: "memories", label: "Memories", icon: "clock", scope: "namespace" },
      // Every role reads review work, so the page is a rail entry; `railGroups` lists it by role.
      { id: "admin:review_queue", label: "Review queue", icon: "flash", scope: "namespace" },
      {
        id: "knowledge",
        label: "Documents",
        icon: "document",
        scope: "namespace",
        hint: "in the namespace picked above, or a collection you read",
        // Opened over the Sources panel, it closes the panel and keeps the place in view.
        changes: { sources: null, sources_tab: null },
      },
      {
        id: "skills",
        label: "Skills",
        icon: "puzzle-piece",
        scope: "namespace",
        hint: "in the namespace picked above and the others you read",
      },
      { id: "profile", label: "Profile", icon: "cards", scope: "namespace" },
    ],
  },
  {
    label: "Agent activity",
    items: [
      { id: "sessions", label: "Conversations", icon: "chat", scope: "namespace" },
      {
        id: "runs",
        label: "Runs",
        icon: "list-numbered",
        scope: "namespace",
        hint: "your runs in every namespace you read; History lists the namespace picked above",
      },
      { id: "tasks", label: "Tasks", icon: "email", scope: "org" },
      // Flow (route id "sharing"): where the caller's own memories go, across the namespaces
      // they hold a grant on, from a read every signed-in caller may make.
      {
        id: "sharing",
        label: "Flow",
        icon: "share-network",
        scope: "namespace",
        hint: "across the namespaces you hold a grant on; Tool activity lists the namespace picked above",
      },
    ],
  },
  {
    label: "Sources",
    items: [
      { id: "code", label: "Repositories", icon: "code", scope: "org" },
      // The Library with its Sources panel open, for the namespace picked above.
      {
        id: "knowledge",
        key: "document-sources",
        label: "Document sources",
        icon: "connect",
        scope: "namespace",
        query: { sources: "open" },
      },
    ],
  },
];
export const MAIN: NavItem[] = RAIL_GROUPS.flatMap((g) => g.items);

/** Whether the Library's Sources panel is open, by the address. */
const sourcesPanelOpen = () => urlParam("sources") === "open";

/** Back and Forward, for `useSyncExternalStore`. */
function onPopstate(redraw: () => void): () => void {
  window.addEventListener("popstate", redraw);
  return () => window.removeEventListener("popstate", redraw);
}

/** Whether `item` is the page in view. Documents and Document sources both open the
 *  Library: Document sources while its Sources panel is open (`?sources=open`), Documents
 *  otherwise. Memories stands for its section's other routes too. */
export function railActive(item: NavItem, view: View | null, sourcesOpen: boolean): boolean {
  if (item.id === "memories") return view === "memories" || view === "recall" || view === "copy-rules";
  return view === item.id && (view !== "knowledge" || !!item.query === sourcesOpen);
}

/** The address `item` opens, for a new tab and a copied link: with its query and the
 *  namespace when it has one. */
export function railHref(item: NavItem): string {
  return item.query ? loadHref(item.id, item.query) : loadPath(item.id);
}

/** Opens `item`'s page: with its query when it has one, else with its changes applied
 *  and the rest of its view's keys kept. */
export function openRailItem(item: NavItem): void {
  useStore.getState().navigate(item.id, item.query ? { query: item.query } : { changes: item.changes });
}

export const SETTINGS_ITEM: NavItem = { id: "setup", label: "Settings", icon: "gear", scope: "namespace" };

/** How the rail lists Review queue: not at all, as an entry, or as an entry with its count. */
export type ReviewEntry = "hidden" | "listed" | "counted";

/** Review queue's place in the rail for a caller. A namespace that holds no memory has no
 *  entry, and neither has a role still being read, so the rail never shows an entry it then
 *  takes away. A known role reads the count. A role that settled unknown (the membership
 *  read failed, or it holds no active grant here) keeps the entry, so the page stays
 *  reachable, and reads no count: an unknown role makes no request. */
export function reviewEntry(
  whoami: WhoAmI | null,
  read: NamespaceRoleRead,
  namespace: string,
  mine: MyNamespaceEntry[] | null,
): ReviewEntry {
  if (!whoami || read.loading || !isMemoryNamespace(namespace, mine)) return "hidden";
  return read.role ? "counted" : "listed";
}

/** The rail's groups for a caller: `RAIL_GROUPS` with Review queue left out, listed, or
 *  listed with its badge. The badge counts the decisions waiting that the caller's role
 *  settles (`reviewBadge`), the sum of those Review queue tabs' counts, and its name says so;
 *  a count that is not known shows none. Runs
 *  counts the viewer's runs that need them (`runsNeedYou`). The sidebar and the phone's More
 *  sheet both list these. */
export function railGroups(
  entry: ReviewEntry,
  badges: AdminBadges | null,
  runsNeedYou: number | null = null,
): NavGroup[] {
  if (entry === "listed" && !runsNeedYou) return RAIL_GROUPS;
  return RAIL_GROUPS.map((g) => ({
    label: g.label,
    items: g.items.flatMap((item): NavItem[] => {
      if (item.id === "runs" && runsNeedYou)
        return [{ ...item, badge: runsNeedYou, badgeLabel: runsBadgeLabel(runsNeedYou) }];
      if (item.id !== "admin:review_queue" || entry === "listed") return [item];
      if (entry === "hidden") return [];
      // Open conflicts the role decides warn; otherwise the entry keeps its icon.
      const review = badges?.review ?? 0;
      return [
        {
          ...item,
          icon: badges?.conflicts ? "warning" : item.icon,
          badge: review,
          badgeLabel: reviewBadgeLabel(review),
        },
      ];
    }),
  }));
}

/** A rail entry that leaves the dashboard: its page opens in a new tab. */
export type NavLink = Omit<NavItem, "id"> & { href: string };
export const DOCS_LINK: NavLink = { label: "Documentation", icon: "book", href: DOCS_URL };

// Admin drawer items.
//
// Badges are layered on at render time by `adminItems` so the
// labels can come straight from the const while count / warning
// state stays reactive.
// The drawer reads as two workflows — Rules (what Loom refuses, keeps or must not break)
// and Observe (see what happened) — then Access and Deployment for the operators.
// ADMIN_GROUPS is the rendering order; ADMIN_BASE stays the flat list adminItems and the
// tests read.
export const ADMIN_GROUPS: NavGroup[] = [
  {
    label: "Rules",
    items: [
      // Guardrails: the org's extraction rules and model-call switch, listed for an org admin
      // alone. A namespace's never-save patterns are on Settings › Memory.
      { id: "admin:guardrails", label: "Guardrails", icon: "line-in-circle", scope: "namespace" },
      // Policies: history rules over what an agent may do next — forbid / require an action
      // based on the caller's own recent trace. Listed while the deployment checks them.
      { id: "admin:policies", label: "Policies", icon: "secure", scope: "namespace" },
      // The documents a namespace admin preserves for a matter, and the erasures that skip them.
      { id: "admin:legal_holds", label: "Holds and erasures", icon: "lock", scope: "namespace" },
      // Regression suites: the cases a change to the namespace's memory keys and document
      // addresses must not break. The entry opens the picked namespace's suites, and
      // `adminItems` lists it for a memory namespace alone. A shared collection's suites
      // open from the collection's menu in the Library.
      { id: "admin:suites", label: "Regression suites", icon: "double-check", scope: "namespace" },
    ],
  },
  {
    label: "Observe",
    items: [
      { id: "admin:health", label: "Health", icon: "activity", scope: "namespace" },
      { id: "admin:activity", label: "Audit log", icon: "history", scope: "namespace" },
      // Spend, the daily cap, and on its Clients tab the AI clients that write to Loom.
      { id: "admin:usage", label: "Usage", icon: "dollar", scope: "namespace" },
    ],
  },
];
export const ADMIN_BASE: NavItem[] = ADMIN_GROUPS.flatMap((g) => g.items);

/** A view that lives in the admin drawer: the `admin:` ids. The drawer opens on a deep
 *  link to any of them. Review queue keeps its `admin:` id and address and is a rail entry. */
export function isDrawerView(v: View): boolean {
  return v.startsWith("admin:") && v !== "admin:review_queue";
}

// Operator-only items — shown only when the caller's JWT carries
// PLATFORM_ADMIN / ORG_ADMIN. The Users view is the most-load-bearing
// of these (you can't manage who has access without seeing the list).
export const ADMIN_OPERATOR_ONLY: NavItem[] = [{ id: "admin:users", label: "Users", icon: "users", scope: "org" }];
// The deployment's orgs: the org ops serve a platform admin with auth on alone.
const ORGS_ITEM: NavItem = { id: "admin:orgs", label: "Orgs", icon: "building", scope: "deployment" };
/** Platform-admin-only items: the deployment's orgs; its own settings, which apply to every
 *  org and which `/v1/admin/settings.*` serves to a platform admin alone; its instance
 *  transfers, which move whole orgs; and its stores and moves (`deployment.status`). */
export const ADMIN_PLATFORM_ONLY: NavItem[] = [
  ORGS_ITEM,
  { id: "admin:settings", label: "Deployment settings", icon: "settings", scope: "deployment" },
  { id: "admin:transfers", label: "Instance transfers", icon: "share-network", scope: "deployment" },
  { id: "admin:deployment", label: "Stores and moves", icon: "database", scope: "deployment" },
];
/** The drawer's Access group: the operator entries shown to platform / org admins. */
const ACCESS_GROUP: NavGroup = { label: "Access", items: ADMIN_OPERATOR_ONLY };
const DEPLOYMENT_GROUP: NavGroup = { label: "Deployment", items: ADMIN_PLATFORM_ONLY };

/** The operator entries the caller's claims open: Users for an org or platform admin,
 *  the Deployment pages for a platform admin, Orgs only with auth on. */
export function operatorItems(whoami: WhoAmI | null): NavItem[] {
  const platform = ADMIN_PLATFORM_ONLY.filter((i) => i !== ORGS_ITEM || canAdministerOrgs(whoami));
  return [...(administersOrg(whoami) ? ADMIN_OPERATOR_ONLY : []), ...(hasPlatformAdminClaim(whoami) ? platform : [])];
}

/** The drawer items a caller may see, in their groups — Users in the Access group only for
 *  platform / org admins, the Deployment group only for platform admins. */
export function groupAdminItems(visible: NavItem[]): NavGroup[] {
  const byId = new Map(visible.map((i) => [i.id, i] as const));
  const out: NavGroup[] = [];
  for (const g of [...ADMIN_GROUPS, ACCESS_GROUP, DEPLOYMENT_GROUP]) {
    const items = g.items.map((i) => byId.get(i.id)).filter((i): i is NavItem => !!i);
    if (items.length > 0) out.push({ label: g.label, items });
  }
  return out;
}

/** The Usage badge's name: the clients new in the last 24 hours. */
export function newClientsLabel(n: number): string {
  return `${n} ${n === 1 ? "client" : "clients"} new in the last 24 hours`;
}

/** The Admin entries a caller sees, in the drawer's order, with their badges. None unless
 *  the caller admins the namespace (an admin grant from list_mine, or an admin claim), so a
 *  viewer never sees an entry with a 403 behind it. Guardrails holds the org's rules and is
 *  listed for an org admin; Policies is listed while the deployment checks rules
 *  (`policiesOn`, from `/v1/health`). The operator entries follow the caller's claims. The
 *  sidebar and the phone's More sheet both list these. */
export function adminItems(
  whoami: WhoAmI | null,
  mine: MyNamespaceEntry[] | null,
  namespace: string,
  badges: AdminBadges | null,
  policiesOn = false,
): NavItem[] {
  if (!isNamespaceAdmin(whoami, mine, namespace)) return [];
  const memory = isMemoryNamespace(namespace, mine);
  const orgAdmin = administersOrg(whoami);
  return (
    [...ADMIN_BASE, ...operatorItems(whoami)]
      // A suite covers memory keys and document addresses, and the entry opens the picked
      // namespace's: a code index or a tracker namespace has no entry for it.
      .filter((item) => memory || item.id !== "admin:suites")
      .filter((item) => orgAdmin || item.id !== "admin:guardrails")
      .filter((item) => policiesOn || item.id !== "admin:policies")
      .map((item): NavItem => {
        if (item.id !== "admin:usage") return item;
        // Over cap is a warning dot; otherwise the count of the clients new in the last 24 h.
        if (badges?.overCap) return { ...item, badge: 999, badgeTone: "warn" };
        if (badges?.newAgents)
          return { ...item, badge: badges.newAgents, badgeLabel: newClientsLabel(badges.newAgents) };
        return item;
      })
  );
}

/** Whether a `/v1/health` answer says the deployment checks history policies: `shadow` or
 *  `enforce`. An answer without the key (an older server) or no answer reads as off. */
export function policiesChecked(health: Record<string, unknown> | null): boolean {
  return health?.policy_mode === "shadow" || health?.policy_mode === "enforce";
}

export function Sidebar() {
  const view = useStore((s) => s.view);
  // The page in view, none on the page that says no page is at the address.
  const current = useStore((s) => (s.pageMissing ? null : s.view));
  const setView = useStore((s) => s.setView);
  const identity = useStore((s) => s.identity);
  const collapsed = useStore((s) => s.sidebarCollapsed);
  const toggleSidebar = useStore((s) => s.toggleSidebar);
  // Which of the Library's two entries is current, read again on every navigation and on
  // Back and Forward: useUrlParam's subscription, written out, since importing that module
  // here adds 0.4 kB to the index chunk.
  useStore((s) => s.navSeq);
  const sourcesOpen = useSyncExternalStore(onPopstate, sourcesPanelOpen);
  const [adminOpen, setAdminOpen] = useState(isDrawerView(view));
  const adminDrawerId = useId();
  useEffect(() => {
    if (isDrawerView(view)) setAdminOpen(true);
  }, [view]);
  // Lean notification surface: badge admin items that have actionable state right now. The
  // answer is kept in the store, where the phone's More sheet reads it too.
  const badges = useStore((s) => s.adminBadges);
  // A Review queue decision reads the badges again for the namespace shown now, and drops
  // an answer still in flight from before it.
  const decisions = useStore((s) => s.reviewDecisions);
  const decisionsCounted = useRef(decisions);
  const agentsTick = useRef(0);

  const whoami = useStore((s) => s.whoami);
  const myNamespaces = useStore((s) => s.myNamespaces);
  // The drawer may stay fail-open (a transient list_mine failure must not hide an admin's
  // controls, and deep links still resolve), but the polls need a POSITIVE signal: a role
  // known from a claim or an active grant on this namespace. `isNamespaceAdmin` is true
  // when list_mine failed ("unknown"), and a token-only principal on a jwt-only namespace
  // has no user row, so its list_mine is empty or fails; polling on "unknown" would fire
  // namespace.worklist and cost.budget_status into AUTH_INSUFFICIENT. Unknown does not
  // poll.
  const namespaceHere = identity?.namespace ?? "";
  const roleRead = useNamespaceRoleRead(namespaceHere);
  const roleHere = roleRead.role;
  // The badges count the Review queue, the budget and the agents of the memory plane; a
  // code index or a tracker namespace has none, so no role is polled for them there.
  const review = reviewEntry(whoami, roleRead, namespaceHere, roleRead.rows);
  const pollsBadges = review === "counted";
  // The worklist, agents and health require the whole namespace.
  const { readScope } = memoryReadLimits(storedToken(), whoami);
  const wholeNamespace = !readScope;

  // How many of the viewer's runs need them, across the namespaces they read.
  useRunsBadge();
  const runsNeedYou = useStore((s) => s.runsNeedYou);
  const rail = railGroups(review, badges, runsNeedYou);
  const policiesOn = useStore((s) => s.policiesOn);
  const visibleAdmin = adminItems(whoami, myNamespaces, namespaceHere, badges, policiesOn);
  // Read the badges on identity change and on a minute's tick: the Review queue's count on
  // the fifth tick and after a decision, the budget every tick, the agents on the fifth.
  // All are fail-quiet — a missing backend op just leaves its badge hidden. Only for a
  // known role on this namespace: a token-only principal would draw AUTH_INSUFFICIENT 403s
  // on every page load. A writer reads the review count alone, and a viewer nothing; the
  // other reads badge the drawer, which an admin alone sees. Each call passes `canCall` so
  // the rule lives in one place. The reads leave AFTER the page's first paint, on idle — a
  // badge number is not what the person is waiting for — and the last answer is
  // remembered for the session, so a full reload shows the badges at once from it and
  // refreshes them behind. The key is this shape's own (the Review queue's part a count of
  // what the role settles), so a bundle that stores another shape reads none of it.
  const badgeKey = identity ? `admin-badges:${identity.org}/${identity.namespace}` : "";
  // A badge belongs to one namespace: on a switch, show the new namespace's remembered
  // answer or nothing — never the previous namespace's numbers — and make its first read
  // ask agents.connected, so no tick carries the old count into the new cache key.
  useEffect(() => {
    agentsTick.current = 0;
    useStore.setState({
      adminBadges: wholeNamespace && badgeKey ? readSession<AdminBadges>(badgeKey, BADGE_SESSION_TTL_MS) : null,
    });
  }, [badgeKey, wholeNamespace]);
  // The Review queue's count draws the namespace's latest answer, whoever read it (this
  // poll or the page): the page's tabs draw the same one. A failed read hides it.
  const reviewWork = useStore((s) => (identity ? s.reviewWork[`${identity.org}/${identity.namespace}`] : undefined));
  useEffect(() => {
    if (reviewWork === undefined || !wholeNamespace) return;
    const conflict = reviewWork === "failed" ? undefined : reviewWork.counts.conflict;
    const counted = {
      review: reviewWork === "failed" ? null : reviewBadge(reviewWork, roleHere),
      conflicts: !!conflict && conflict.n > 0 && settles(roleHere, conflict.settleRole),
    };
    useStore.setState((s) => ({ adminBadges: { overCap: false, newAgents: 0, ...s.adminBadges, ...counted } }));
    const shown = useStore.getState().adminBadges;
    if (shown) writeSession(badgeKey, shown);
  }, [reviewWork, roleHere, badgeKey, wholeNamespace]);
  useAfterPaint(() => {
    if (!identity || !pollsBadges) return;
    let cancelled = false;
    const fetch_ = async () => {
      const tasks: Promise<void>[] = [];
      const next: AdminBadges = { overCap: false, newAgents: 0 };
      let counted = false;
      // The first read after a decision counts again, where a minute's poll takes what is held.
      const fresh = decisionsCounted.current !== decisions;
      // The Review queue's count: one worklist answer that counts every kind, kept in the
      // store, where the page's tabs read it too. It costs a read of each kind, so it is asked on the fifth
      // tick, and at once after a decision made in the Review queue. A role that settles no
      // kind (a viewer) counts none and asks nothing: a writer settles the fewest kinds, such
      // as its own session memories (`memory.proposal_decide`). A token narrowed below the
      // namespace is refused the worklist and shows no count.
      const settlesAny = canCall("memory.proposal_decide", roleHere, whoami);
      if (wholeNamespace && settlesAny && (fresh || agentsTick.current % AGENTS_EVERY_N_TICKS === 0)) {
        tasks.push(
          readReviewCounts({ org: identity.org, namespace: identity.namespace }).then(
            () => {
              counted = true;
            },
            () => {},
          ),
        );
      }
      // The reads below are an admin's, as its drawer is: a viewer's token reaches them
      // too, and a viewer has no entry that would show their answers.
      const drawer = roleHere === "admin";
      if (drawer && canCall("cost.budget_status", roleHere, whoami)) {
        tasks.push(
          sharedBudgetStatus({ org: identity.org, namespace: identity.namespace })
            .then((s) => {
              next.overCap = !!s.over_cap;
            })
            .catch(() => {
              /* hide */
            }),
        );
      }
      // The deployment's policy mode, which lists Policies in the drawer, read apart from
      // the badges, which do not wait on it. The shared answer is kept a minute, which the
      // poll outlives, so it costs one /v1/health a minute per visible admin tab. It runs
      // only where this poll does, on a memory namespace: a code or tracker namespace keeps
      // the sign-in read until a reload. No answer keeps the mode as it was.
      if (drawer) {
        void sharedHealth()
          .then((h) => {
            if (h && !cancelled) useStore.setState({ policiesOn: policiesChecked(h) });
          })
          .catch(() => {
            /* keep */
          });
      }
      // The new-clients count is a number that changes a few times a day. It asks the server
      // for the count (one aggregate, no rows) and only every fifth tick — five minutes —
      // where every other badge keeps the minute. 16,528 row listings in seven days for
      // it.
      if (
        drawer &&
        wholeNamespace &&
        canCall("agents.connected", roleHere, whoami) &&
        agentsTick.current % AGENTS_EVERY_N_TICKS === 0
      ) {
        tasks.push(
          // namespace in the body: a scoped token is refused without one
          countNewAgents({ org: identity.org, namespace: identity.namespace, window_hours: 24 })
            .then((count) => {
              next.newAgents = count;
            })
            .catch(() => {
              /* hide */
            }),
        );
      } else {
        next.newAgents = useStore.getState().adminBadges?.newAgents ?? 0;
      }
      // Whether the namespace holds a watched edge (`knownUpstreamEdges`), which spares the
      // counts of what rests on a memory where it holds none, on the agents badge's ticks.
      if (
        wholeNamespace &&
        canCall("memory.health", roleHere, whoami) &&
        agentsTick.current % AGENTS_EVERY_N_TICKS === 0
      ) {
        tasks.push(
          sharedUpstreamProbe({ org: identity.org, namespace: identity.namespace }).then(
            () => {},
            () => {},
          ),
        );
      }
      agentsTick.current += 1;
      // One answer once every read settles: a failed read hides its badge.
      await Promise.allSettled(tasks);
      if (cancelled) return;
      // Counted once a count is read: a read cut off by a re-run or refused leaves the next one fresh.
      if (counted) decisionsCounted.current = decisions;
      // The Review queue's part is the store's latest answer, drawn above.
      const held = useStore.getState().adminBadges;
      const shown = { ...next, review: held?.review, conflicts: held?.conflicts };
      useStore.setState({ adminBadges: shown });
      if (wholeNamespace) writeSession(badgeKey, shown);
    };
    void fetch_();
    // 60 s and only while the tab is visible (hidden tabs read nothing).
    let missed = false;
    const tick = (): void => {
      if (document.hidden) {
        missed = true;
        return;
      }
      void fetch_();
    };
    const onVisible = (): void => {
      if (!document.hidden && missed) {
        missed = false;
        void fetch_();
      }
    };
    const id = setInterval(tick, 60_000);
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      cancelled = true;
      clearInterval(id);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [identity, pollsBadges, roleHere, whoami, badgeKey, decisions, wholeNamespace]);

  return (
    <aside
      className={`hidden md:flex shrink-0 border-r border-border flex-col ${collapsed ? "w-[60px]" : "w-[244px]"}`}
    >
      {/* Brand + collapse — brand is an anchor: cmd-click opens Memories in a new tab. The
          toggle is one button in both states, so it keeps the focus when pressed. */}
      <div
        className={`workspace-rail-brand flex items-center justify-between ${collapsed ? "flex-col gap-2 px-2 py-3" : "min-h-14 px-4"}`}
      >
        <a
          href={viewHref("memories")}
          onClick={(e) => {
            if (e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
            e.preventDefault();
            setView("memories");
          }}
          className="rounded-sm no-underline hover:no-underline"
          aria-label="Loom — go to Memories"
        >
          <LoomBrand compact={collapsed} />
        </a>
        <IconButton
          icon={collapsed ? "slide-in" : "slide-out"}
          size="sm"
          label={collapsed ? "Expand sidebar" : "Collapse sidebar"}
          aria-expanded={!collapsed}
          onClick={toggleSidebar}
        />
      </div>

      {/* Main nav — anchors so cmd-click opens in a new tab. Padded, not margined, so the
          scroll box leaves room for the first and last items' focus ring. */}
      <nav className="flex-1 px-3 pt-3 pb-2 overflow-y-auto" aria-label="Sections">
        {rail.map((g, gi) => (
          <div
            key={g.label}
            className={`${NAV_LIST} ${gi === 0 ? "" : collapsed ? "pt-2 mt-2 border-t border-border" : "pt-4"}`}
          >
            {!collapsed && <GroupLabel>{g.label}</GroupLabel>}
            {g.items.map((item) => (
              <NavBtn
                key={item.key ?? item.id}
                item={item}
                active={railActive(item, current, sourcesOpen)}
                collapsed={collapsed}
                onActivate={() => openRailItem(item)}
              />
            ))}
          </div>
        ))}

        {!collapsed && visibleAdmin.length > 0 && (
          <div className="pt-4">
            <button
              type="button"
              onClick={() => setAdminOpen((v) => !v)}
              className={`${NAV_ITEM} w-full justify-between`}
              aria-expanded={adminOpen}
              aria-controls={adminOpen ? adminDrawerId : undefined}
            >
              <span className={`flex items-center ${NAV_GAP}`}>
                <span className={NAV_ICON}>
                  <Icon name="secure" size="sm" aria-hidden="true" />
                </span>
                Admin
              </span>
              <Icon
                name="chevron-down"
                size="sm"
                aria-hidden="true"
                className={`transition-transform ${adminOpen ? "rotate-180" : ""}`}
              />
            </button>

            {adminOpen && (
              <div id={adminDrawerId} className="ml-1 pl-3 border-l border-border mt-0.5">
                {groupAdminItems(visibleAdmin).map((g, gi) => (
                  <div key={g.label} className={`${NAV_LIST} ${gi > 0 ? "pt-2" : ""}`}>
                    <GroupLabel>{g.label}</GroupLabel>
                    {g.items.map((item) => (
                      <NavBtn
                        key={item.id}
                        item={item}
                        active={current === item.id}
                        collapsed={false}
                        onActivate={() => setView(item.id)}
                      />
                    ))}
                  </div>
                ))}
              </div>
            )}
          </div>
        )}

        {/* Collapsed rail: admin items get a thin separator + icons so
            they don't disappear when the user collapses the sidebar.
            No dropdown — every icon is one click, tooltip on hover. */}
        {collapsed && visibleAdmin.length > 0 && (
          <div className={`pt-3 mt-2 border-t border-border ${NAV_LIST}`}>
            {visibleAdmin.map((item) => (
              <NavBtn
                key={item.id}
                item={item}
                active={current === item.id}
                collapsed={true}
                onActivate={() => setView(item.id)}
              />
            ))}
          </div>
        )}
      </nav>

      <nav aria-label="Workspace" className={`border-t border-border ${NAV_LIST} ${collapsed ? "p-2" : "p-3"}`}>
        <NavBtn item={DOCS_LINK} collapsed={collapsed} />
        <NavBtn
          item={SETTINGS_ITEM}
          active={current === "setup" || current === "connected-accounts"}
          collapsed={collapsed}
          onActivate={() => setView("setup")}
        />
      </nav>
    </aside>
  );
}

// Click UI's SidebarNavigationItem renders a div with onClick (no href, no cmd-click), so
// the rail keeps its anchors and draws them with that component's own variables: 400
// 14 px, 4.5 / 12 / 16 px padding, a 16 px muted icon 12 px from the label, 4 px corners,
// the hover and selected fills. Click UI gives the item no focus ring; Loom's is added.
const NAV_LIST = "flex flex-col gap-(--click-sidebar-navigation-item-global-gap)";
const NAV_GAP = "gap-(--click-sidebar-navigation-item-default-space-gap)";
const NAV_ITEM = [
  "workspace-nav-item relative flex items-center min-w-0 rounded-(--click-sidebar-navigation-item-radii-all)",
  "min-h-9 py-(--click-sidebar-navigation-item-default-space-y) px-3 pointer-coarse:min-h-11",
  NAV_GAP,
  "[font:var(--click-sidebar-navigation-item-typography-default)]",
  "no-underline hover:no-underline",
].join(" ");
const NAV_ICON = "inline-flex shrink-0 text-(--click-sidebar-main-navigation-item-color-icon-default)";
const NAV_TITLE =
  "pl-3 pb-1 select-none [font:var(--click-sidebar-navigation-title-typography-default)] text-text-muted";

function GroupLabel({ children }: { children: string }) {
  return <div className={NAV_TITLE}>{children}</div>;
}

/** The scope read-out for an item's tooltip / title. */
export function scopeHint(item: NavItem | NavLink): string {
  if (item.hint) return item.hint;
  if (item.scope === "org") return "across every namespace";
  if (item.scope === "deployment") return "for every org on this Loom";
  if (item.scope === "namespace") return "in the namespace picked above";
  return "";
}

/** A view's rail entry, or with `href` one that leaves the dashboard in a new tab. */
function NavBtn({
  item,
  active = false,
  onActivate,
  collapsed,
}: {
  item: NavItem | NavLink;
  active?: boolean;
  onActivate?: () => void;
  collapsed: boolean;
}) {
  const hint = scopeHint(item);
  const hintId = useId();
  const external = "href" in item;
  // Anchor (not button) so cmd/ctrl-click opens the view in a new tab,
  // middle-click works, and "Copy link" gives a usable URL.
  const anchor = (
    <a
      href={external ? item.href : railHref(item)}
      target={external ? "_blank" : undefined}
      rel={external ? "noreferrer" : undefined}
      onClick={(e) => {
        if (external || e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
        e.preventDefault();
        onActivate?.();
      }}
      className={`${NAV_ITEM} ${collapsed ? "justify-center px-2!" : "justify-between"}`}
      aria-label={collapsed ? `${collapsedName(item)}${external ? " (opens in a new tab)" : ""}` : undefined}
      aria-current={active ? "page" : undefined}
      aria-describedby={hint ? hintId : undefined}
    >
      {/* The scope hint is the link's description, not part of its name. */}
      {hint && (
        <span id={hintId} hidden>
          {hint}
        </span>
      )}
      <span className={`flex items-center min-w-0 ${NAV_GAP}`}>
        <span className={NAV_ICON}>
          <Icon name={item.icon} size="sm" aria-hidden="true" />
        </span>
        {!collapsed && (
          <span className="truncate">
            {item.label}
            {external && (
              <>
                {" "}
                <span className="sr-only">(opens in a new tab)</span>
              </>
            )}
          </span>
        )}
      </span>
      {external && !collapsed && <Icon name="popout" size="xs" aria-hidden="true" className={NAV_ICON} />}
      {item.badge != null && item.badge > 0 && (
        <NavBadge count={item.badge} tone={item.badgeTone ?? "default"} collapsed={collapsed} label={item.badgeLabel} />
      )}
    </a>
  );
  // Collapsed, the tip says the item's name; expanded, where the label shows, what a named
  // badge counts. Either is already the link's name, so neither describes it.
  const named = !!item.badge && !!item.badgeLabel;
  return (
    <Tip
      content={collapsed ? collapsedName(item) : item.badgeLabel}
      side="right"
      disabled={!collapsed && !named}
      describes={false}
    >
      {anchor}
    </Tip>
  );
}

/** A collapsed item's name: its label, and its badge's count or name, which the name would
 *  otherwise hide. */
function collapsedName(item: NavItem | NavLink): string {
  if (!item.badge) return item.label;
  if (item.badgeLabel) return `${item.label}, ${item.badgeLabel}`;
  return item.badge >= 999 ? `${item.label}, attention required` : `${item.label}, ${item.badge}`;
}

/** A nav entry's count (Click UI's small solid badge), or a dot at 999+ for "attention".
 *  With `label`, the count is an image of that name ("2 runs need you"). */
export function NavBadge({
  count,
  tone,
  collapsed,
  label,
}: {
  count: number;
  tone: "default" | "warn";
  collapsed: boolean;
  label?: string;
}) {
  const pin = collapsed ? "absolute -top-0.5 -right-0.5" : "";
  if (count >= 999) {
    return (
      <span
        role="img"
        aria-label="Attention required"
        className={`shrink-0 w-2 h-2 rounded-full ${tone === "warn" ? "bg-warn" : "bg-accent"} ${pin}`}
      />
    );
  }
  const badge = (
    <Badge
      text={String(count)}
      type="solid"
      size="sm"
      state={tone === "warn" ? "warning" : "neutral"}
      className={label ? "tabular" : `shrink-0 tabular ${pin}`}
    />
  );
  if (!label) return badge;
  return (
    <span role="img" aria-label={label} className={`inline-flex shrink-0 ${pin}`}>
      {badge}
    </span>
  );
}
