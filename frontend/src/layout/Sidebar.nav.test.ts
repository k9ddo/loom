import { describe, expect, it } from "vitest";
import type { MyNamespaceEntry } from "../api";
import {
  ADMIN_BASE,
  ADMIN_GROUPS,
  MAIN,
  RAIL_GROUPS,
  SETTINGS_ITEM,
  adminItems,
  groupAdminItems,
  isDrawerView,
  operatorItems,
  policiesChecked,
  railGroups,
  reviewEntry,
  scopeHint,
} from "./Sidebar";
import { mobileMoreItems } from "./MobileMore";
import type { NamespaceRole, NamespaceRoleRead } from "../lib/namespaceRole";
import { ALL_VIEWS, viewHref, type AdminBadges } from "../lib/state";
import { must } from "../test/must";

const admin = { authenticated: true, subject: "op@example.com", org: "dev", roles: ["PLATFORM_ADMIN"] };
const writer = { authenticated: true, subject: "w@example.com", org: "dev", roles: ["WRITER"] };
const NS = "team-a";
const row = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: NS,
  role,
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

// Fails if Flow is an admin's page again: it shows the caller's own namespaces and
// agents, from a read every signed-in caller may make.
describe("Flow in the rail", () => {
  const viewer = { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] };
  it("is an Agent activity entry, under the same label and id, and not in the drawer", () => {
    const activity = must(
      RAIL_GROUPS.find((g) => g.label === "Agent activity"),
      "the Agent activity group",
    );
    expect(activity.items.find((m) => m.id === "sharing")).toMatchObject({ label: "Flow", scope: "namespace" });
    expect(ADMIN_BASE.map((m) => m.id)).not.toContain("sharing");
    expect(isDrawerView("sharing")).toBe(false);
  });

  it("is in the phone sheet's Agent activity group for every role", () => {
    for (const [who, role] of [
      [viewer, "viewer"],
      [writer, "writer"],
      [admin, "admin"],
    ] as const) {
      const groups = mobileMoreItems(who, [row(role)], NS, null, "counted");
      const activity = groups.find((g) => g.group === "Agent activity");
      expect(
        activity?.items.map((i) => i.id),
        role,
      ).toContain("sharing");
      const elsewhere = groups.filter((g) => g.group !== "Agent activity").flatMap((g) => g.items.map((i) => i.id));
      expect(elsewhere, role).not.toContain("sharing");
    }
  });
});

describe("the rail reads as groups", () => {
  it("groups destinations by context, activity and sources", () => {
    expect(RAIL_GROUPS.map((g) => g.label)).toEqual(["Context", "Agent activity", "Sources"]);
    expect(RAIL_GROUPS[0].items.map((i) => i.id)).toEqual([
      "memories",
      "admin:review_queue",
      "knowledge",
      "skills",
      "profile",
    ]);
    expect(RAIL_GROUPS[1].items.map((i) => i.id)).toEqual(["sessions", "runs", "tasks", "sharing"]);
    expect(RAIL_GROUPS[2].items.map((i) => i.label)).toEqual(["Repositories", "Document sources"]);
    expect(SETTINGS_ITEM).toMatchObject({ id: "setup", label: "Settings" });
  });

  // Fails when two entries share a React key: Documents and Document sources open one view.
  it("keys every entry apart", () => {
    const keys = MAIN.map((m) => m.key ?? m.id);
    expect(new Set(keys).size).toBe(keys.length);
  });

  it("Recall, Copy rules, Namespaces in your org and Graph are not rail destinations but stay resolvable views", () => {
    const rail = MAIN.map((m) => m.id);
    for (const v of ["recall", "copy-rules", "browse", "graph"] as const) {
      expect(rail, v).not.toContain(v);
      expect(ALL_VIEWS, v).toContain(v);
    }
  });

  it("every rail item says what scopes it", () => {
    for (const m of [...MAIN, SETTINGS_ITEM]) expect(scopeHint(m), m.id).not.toBe("");
    const tasks = must(
      MAIN.find((m) => m.id === "tasks"),
      "tasks nav item",
    );
    const memories = must(
      MAIN.find((m) => m.id === "memories"),
      "memories nav item",
    );
    expect(scopeHint(tasks)).toMatch(/every namespace/);
    expect(scopeHint(memories)).toMatch(/picked above/);
  });

  it("the phone sheet inherits the groups and closes with Settings", () => {
    for (const role of ["writer", "viewer"] as const) {
      const groups = mobileMoreItems(writer, [row(role)], NS, null, "counted").map((g) => g.group);
      expect(groups, role).toEqual(["Context", "Agent activity", "Sources", "Workspace"]);
    }
    const forAdmin = mobileMoreItems(admin, [row("admin")], NS, null, "counted").map((g) => g.group);
    expect(forAdmin).toEqual([
      "Context",
      "Agent activity",
      "Sources",
      "Rules",
      "Observe",
      "Access",
      "Deployment",
      "Workspace",
    ]);
  });
});

describe("the admin drawer reads as workflows", () => {
  it("is Rules / Observe", () => {
    expect(ADMIN_GROUPS.map((g) => g.label)).toEqual(["Rules", "Observe"]);
    expect(ADMIN_GROUPS[0].items.map((i) => i.id)).toEqual([
      "admin:guardrails",
      "admin:policies",
      "admin:legal_holds",
      "admin:suites",
    ]);
    expect(ADMIN_GROUPS[1].items.map((i) => i.id)).toEqual(["admin:health", "admin:activity", "admin:usage"]);
  });

  it("groups what the caller may see; Access holds Users only when visible", () => {
    const groups = groupAdminItems(ADMIN_BASE);
    expect(groups.map((g) => g.label)).toEqual(["Rules", "Observe"]);
    const withUsers = groupAdminItems([...ADMIN_BASE, { id: "admin:users", label: "Users", icon: ADMIN_BASE[0].icon }]);
    expect(withUsers.map((g) => g.label)).toEqual(["Rules", "Observe", "Access"]);
    expect(withUsers[2].items.map((i) => i.id)).toEqual(["admin:users"]);
    expect(groupAdminItems([])).toEqual([]);
  });

  // Fails if holds and erasures are two places again, or the page keeps a label that names
  // half of it.
  it("lists legal holds and erasures as one page", () => {
    expect(ADMIN_BASE.find((i) => i.id === "admin:legal_holds")?.label).toBe("Holds and erasures");
  });
});

const rules = (who: typeof admin, mine: MyNamespaceEntry[], policiesOn = false) =>
  groupAdminItems(adminItems(who, mine, NS, null, policiesOn))
    .find((g) => g.label === "Rules")
    ?.items.map((i) => i.id);

// Fails if Policies is listed while the deployment checks no rule, or hidden while it does.
describe("Policies in the admin drawer", () => {
  it("is listed only while the deployment checks rules", () => {
    expect(rules(admin, [row("admin")], false)).not.toContain("admin:policies");
    expect(rules(admin, [row("admin")], true)).toContain("admin:policies");
    expect(isDrawerView("admin:policies")).toBe(true);
  });

  it("reads the deployment's mode from the health answer; a missing key or no answer is off", () => {
    expect(policiesChecked({ policy_mode: "shadow" })).toBe(true);
    expect(policiesChecked({ policy_mode: "enforce" })).toBe(true);
    expect(policiesChecked({ policy_mode: "off" })).toBe(false);
    expect(policiesChecked({})).toBe(false);
    expect(policiesChecked(null)).toBe(false);
  });

  it("follows the phone sheet too", () => {
    const ids = (on: boolean) =>
      mobileMoreItems(admin, [row("admin")], NS, null, "counted", on).flatMap((g) => g.items.map((i) => i.id));
    expect(ids(false)).not.toContain("admin:policies");
    expect(ids(true)).toContain("admin:policies");
  });
});

// Fails if a namespace admin keeps a Guardrails entry that holds nothing they can use: the
// namespace's never-save patterns are on Settings › Memory, and the page keeps the org's rules.
describe("Guardrails in the admin drawer", () => {
  it("is listed for an org admin alone", () => {
    expect(rules(admin, [row("admin")])).toContain("admin:guardrails");
    expect(rules(writer, [row("admin")])).not.toContain("admin:guardrails");
  });
});

// Fails if Agents keeps an entry of its own: its clients are a tab of Usage, which carries
// the count of the clients new in the last 24 hours when no cap is reached.
describe("Agents folded into Usage", () => {
  const usage = (b: Partial<AdminBadges>) =>
    adminItems(admin, [row("admin")], NS, { overCap: false, newAgents: 0, ...b }).find((i) => i.id === "admin:usage");

  it("has no view or entry of its own", () => {
    expect(ALL_VIEWS as string[]).not.toContain("admin:agents");
    expect(ADMIN_BASE.map((i) => i.label)).not.toContain("Agents");
  });

  it("badges Usage with the new clients, and the over-cap warning above them", () => {
    expect(usage({ newAgents: 2 })).toMatchObject({ badge: 2, badgeLabel: "2 clients new in the last 24 hours" });
    expect(usage({ newAgents: 1 })?.badgeLabel).toBe("1 client new in the last 24 hours");
    expect(usage({ newAgents: 2, overCap: true })).toMatchObject({ badge: 999, badgeTone: "warn" });
    expect(usage({})?.badge).toBeUndefined();
  });
});

// Fails if Regression suites leaves the Rules group, is listed on a namespace that holds
// no memory (its suites cover memory keys), or is shown to a role below admin.
describe("Regression suites in the admin drawer", () => {
  it("closes the Rules group for an admin of a memory namespace", () => {
    expect(rules(writer, [row("admin")])).toEqual(["admin:legal_holds", "admin:suites"]);
    expect(ADMIN_BASE.find((i) => i.id === "admin:suites")).toMatchObject({
      label: "Regression suites",
      scope: "namespace",
    });
    expect(isDrawerView("admin:suites")).toBe(true);
  });

  it("is not listed on a code index or a tracker namespace, nor below admin", () => {
    for (const kind of ["code", "qa"] as const)
      expect(rules(writer, [{ ...row("admin"), kind }])).toEqual(["admin:legal_holds"]);
    expect(adminItems(writer, [row("writer")], NS, null)).toEqual([]);
  });
});

describe("Review queue in the rail", () => {
  const viewer = { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] };
  const read = (role: NamespaceRole | null, rows: MyNamespaceEntry[] | null, loading = false): NamespaceRoleRead => ({
    role,
    loading,
    rows,
  });
  const badges = (over: Partial<AdminBadges>): AdminBadges => ({
    overCap: false,
    newAgents: 0,
    ...over,
  });
  const entryOf = (groups: ReturnType<typeof railGroups>) =>
    groups.flatMap((g) => g.items).find((i) => i.id === "admin:review_queue");

  it("a viewer of a memory namespace sees Review queue in the rail", () => {
    for (const role of ["viewer", "writer", "admin"] as const)
      expect(reviewEntry(viewer, read(role, [row(role)]), NS, [row(role)]), role).toBe("counted");
    // An admin claim reads admin with no membership row.
    expect(reviewEntry(admin, read("admin", null), NS, null)).toBe("counted");
    const groups = railGroups("counted", null);
    expect(groups.map((g) => g.label)).toEqual(["Context", "Agent activity", "Sources"]);
    expect(groups[0].items.map((i) => i.id).slice(0, 2)).toEqual(["memories", "admin:review_queue"]);
    expect(entryOf(groups)).toMatchObject({ label: "Review queue", scope: "namespace" });
  });

  it("a role still loading shows no entry", () => {
    expect(reviewEntry(null, read(null, null), NS, null)).toBe("hidden");
    expect(reviewEntry(viewer, read(null, null, true), NS, null)).toBe("hidden");
    const groups = railGroups("hidden", badges({ review: 2 }));
    expect(entryOf(groups)).toBeUndefined();
    expect(groups[0].items.map((i) => i.id)).toEqual(["memories", "knowledge", "skills", "profile"]);
  });

  it("a role that could not be read shows the entry with no badge", () => {
    // A failed membership read, and a read that holds no grant on the namespace.
    expect(reviewEntry(viewer, read(null, null), NS, null)).toBe("listed");
    expect(reviewEntry(viewer, read(null, []), NS, [])).toBe("listed");
    const entry = entryOf(railGroups("listed", badges({ review: 7, conflicts: true })));
    expect(entry).toMatchObject({ label: "Review queue", icon: "flash" });
    expect(entry?.badge).toBeUndefined();
  });

  it("a code or tracker namespace has no entry", () => {
    for (const kind of ["code", "qa"] as const) {
      const rows = [{ ...row("admin"), kind }];
      expect(reviewEntry(viewer, read("admin", rows), NS, rows), kind).toBe("hidden");
    }
    expect(reviewEntry(viewer, read(null, null), "", null)).toBe("hidden");
  });

  it("the Admin drawer lists no Review queue", () => {
    const items = adminItems(admin, [row("admin")], NS, badges({ review: 3 }));
    expect(items.map((i) => i.id)).not.toContain("admin:review_queue");
    expect(groupAdminItems(items).flatMap((g) => g.items.map((i) => i.id))).not.toContain("admin:review_queue");
    expect(ADMIN_BASE.map((i) => i.id)).not.toContain("admin:review_queue");
  });

  it("opening Review queue does not open the Admin drawer", () => {
    expect(isDrawerView("admin:review_queue")).toBe(false);
    const others = ALL_VIEWS.filter((v) => v.startsWith("admin:") && v !== "admin:review_queue");
    expect(others.length).toBeGreaterThan(0);
    for (const v of others) expect(isDrawerView(v), v).toBe(true);
  });

  it("the entry opens the page with no tab", () => {
    const entry = must(entryOf(railGroups("counted", badges({ review: 2 }))), "the Review queue entry");
    expect(viewHref(entry.id)).toBe("/admin/review_queue");
    expect(entry).not.toHaveProperty("query");
  });

  it("the badge is the count the role decides, and warns while conflicts it decides wait", () => {
    const counted = (b: AdminBadges | null) => must(entryOf(railGroups("counted", b)), "the Review queue entry");
    expect(counted(badges({ review: 5, conflicts: true }))).toMatchObject({ badge: 5, icon: "warning" });
    expect(counted(badges({ review: 2, conflicts: false }))).toMatchObject({ badge: 2, icon: "flash" });
    // A count that is not known shows none.
    expect(counted(badges({ review: null }))).toMatchObject({ badge: 0, icon: "flash" });
    expect(counted(null)).toMatchObject({ badge: 0, icon: "flash" });
  });
});

describe("operator entries", () => {
  const who = (roles: string[]) => ({ authenticated: true, roles }) as never;
  it("open Users to an org admin and the Deployment pages to a platform admin alone", () => {
    expect(operatorItems(who(["org_admin"])).map((i) => i.id)).toEqual(["admin:users"]);
    expect(operatorItems(who(["platform_admin"])).map((i) => i.id)).toEqual([
      "admin:users",
      "admin:orgs",
      "admin:settings",
      "admin:transfers",
      "admin:deployment",
    ]);
    expect(operatorItems(who(["admin"]))).toEqual([]);
  });
  it("leave out Orgs with auth off, where the server refuses the org ops", () => {
    const off = { authenticated: false } as never;
    expect(operatorItems(off).map((i) => i.id)).toEqual([
      "admin:users",
      "admin:settings",
      "admin:transfers",
      "admin:deployment",
    ]);
    expect(isDrawerView("admin:orgs")).toBe(true);
  });
  it("file Deployment settings under Deployment, for every org", () => {
    const groups = groupAdminItems(operatorItems(who(["platform_admin"])));
    expect(groups.map((g) => g.label)).toEqual(["Access", "Deployment"]);
    expect(scopeHint(must(groups[1]?.items[1], "the settings entry"))).toBe("for every org on this Loom");
    expect(isDrawerView("admin:settings")).toBe(true);
  });
});
