import { describe, expect, it } from "vitest";
import type { MyNamespaceEntry, WhoAmI } from "../api";
import { PAGE_OP_MIN_ROLE, ROLE_LOADING, callReason, codeMember, manageLine, needsLine, roleGap } from "./callReason";
import { OP_MIN_ROLE } from "./canCall";
import { roleOnNamespace } from "./namespaceRole";
import { generatedOpsText } from "../test/opNames";

const LIMITS = "its own role, and any grant it acts within there, limit it.";

const row = (role: MyNamespaceEntry["role"], status: MyNamespaceEntry["status"] = "active"): MyNamespaceEntry => ({
  namespace: "team",
  role,
  status,
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});
const token = (roles: string[], namespaces: string[]): WhoAmI => ({
  authenticated: true,
  subject: "u@example.com",
  org: "dev",
  roles,
  namespaces,
});
const SERVER = "The server decides this token's access to team; it does not show here.";

describe("roleGap", () => {
  it("says why a role is not known yet", () => {
    const who = token(["WRITER"], ["team"]);
    expect(roleGap({ role: null, loading: true, rows: null }, who, "team")).toBe(ROLE_LOADING);
    expect(roleGap({ role: null, loading: false, rows: null }, who, "team")).toBe(
      "Couldn't check your access to team.",
    );
    expect(roleGap({ role: null, loading: false, rows: [row("writer", "pending")] }, who, "team")).toBe(
      "Your request to join team is waiting for an admin.",
    );
    expect(roleGap({ role: null, loading: false, rows: [] }, token(["WRITER"], ["*"]), "team")).toBe(SERVER);
    // A `*` token that also names the namespace and has no row: its claim there is capped.
    expect(roleGap({ role: null, loading: false, rows: [] }, token(["WRITER"], ["*", "team"]), "team")).toBeNull();
    expect(
      callReason("memory.pin", { role: null, loading: false, rows: [] }, token(["WRITER"], ["*", "team"]), "team"),
    ).toBe("Needs writer on team. An admin of it can grant that.");
    // A read list with no row and no `*` claim is no grant: nothing to explain.
    expect(roleGap({ role: null, loading: false, rows: [] }, who, "team")).toBeNull();
  });
});

describe("callReason", () => {
  it("names the role a known role lacks", () => {
    expect(
      callReason("memory.pin", { role: "viewer", loading: false, rows: [row("viewer")] }, token(["USER"], []), "team"),
    ).toBe("Needs writer on team. An admin of it can grant that.");
  });

  it("leaves it to the server for a token scoped per namespace with no direct grant row there", () => {
    const scoped = token([], ["team"]);
    // No row, a claim-only row or an inherited one: no role the client can see.
    expect(callReason("memory.pin", { role: null, loading: false, rows: [] }, scoped, "team")).toBe(SERVER);
    expect(callReason("memory.pin", { role: null, loading: false, rows: [row("jwt")] }, scoped, "team")).toBe(SERVER);
    expect(
      callReason(
        "memory.pin",
        { role: "viewer", loading: false, rows: [{ ...row("viewer"), inherited: true }] },
        scoped,
        "team",
      ),
    ).toBe(SERVER);
    // A direct grant row caps the scoped token's own role (claim_cap, _scoped_role): it is the most.
    expect(callReason("memory.pin", { role: "viewer", loading: false, rows: [row("viewer")] }, scoped, "team")).toBe(
      "Needs writer on team. An admin of it can grant that.",
    );
    // The same with a flat role: the row is all there is.
    expect(
      callReason("memory.pin", { role: null, loading: false, rows: [] }, token(["USER"], ["team"]), "team"),
    ).toMatch(/^Needs writer/);
  });

  it("tells a scoped or delegated token the role it acts as, limited by its own role and the grant", () => {
    // The person admins team and notes; the token was minted admin on gated, viewer on team.
    const scoped: WhoAmI = { ...token([], ["gated", "team"]), ns_roles: { gated: "admin", team: "viewer" } };
    const rows: MyNamespaceEntry[] = [
      { ...row("jwt"), namespace: "gated", token_role: "admin" },
      { ...row("admin"), token_role: "viewer" },
      { ...row("admin"), namespace: "notes" },
    ];
    const read = (ns: string) => ({ role: roleOnNamespace(scoped, rows, ns), loading: false, rows });
    expect(callReason("memory.pin", read("gated"), scoped, "gated")).toBeNull();
    expect(callReason("memory.pin", read("team"), scoped, "team")).toBe(
      `Needs writer on team. This token acts as viewer there: ${LIMITS}`,
    );
    expect(needsLine("memory.pin", read("team"), scoped, "team")).toBe(
      `Needs writer on team. This token acts as viewer there: ${LIMITS}`,
    );
    // A row without token_role (outside the map, or from a replica that does not answer it).
    expect(callReason("memory.pin", read("notes"), scoped, "notes")).toBe(
      "The server decides this token's access to notes; it does not show here.",
    );
    expect(needsLine("memory.pin", read("notes"), scoped, "notes")).toBeNull();
    expect(manageLine(scoped, true, false, "team", "viewer")).toBe(
      `Needs admin on team. This token acts as viewer there: ${LIMITS}`,
    );
    expect(manageLine(scoped, true, false, "notes", undefined)).toBe(
      "The server decides this token's access to notes; it does not show here.",
    );
    expect(manageLine(scoped, true, true, "acme/app @ main", "writer")).toBe(
      `Needs maintainer on acme/app @ main. This token acts as writer there: ${LIMITS}`,
    );
    // A delegated `*` token's role there is list_mine's token_role, not its flat claim.
    const star: WhoAmI = { ...token(["WRITER"], ["*"]), delegated: true };
    const capped = [{ ...row("viewer"), token_role: "viewer" as const }];
    expect(
      callReason(
        "memory.pin",
        { role: roleOnNamespace(star, capped, "team"), loading: false, rows: capped },
        star,
        "team",
      ),
    ).toBe(`Needs writer on team. This token acts as viewer there: ${LIMITS}`);
    // A delegated token's row outside its claim.
    const delegated: WhoAmI = { ...token(["WRITER"], ["team"]), delegated: true };
    const outside = [{ ...row("admin"), namespace: "notes" }];
    const role = roleOnNamespace(delegated, outside, "notes");
    expect(callReason("memory.pin", { role, loading: false, rows: outside }, delegated, "notes")).toBe(
      "The server decides this token's access to notes; it does not show here.",
    );
  });

  it("leaves it to the server when a `*` claim's flat role reaches the op over a lower grant row", () => {
    const read = { role: "viewer" as const, loading: false, rows: [row("viewer")] };
    expect(callReason("memory.pin", read, token(["WRITER"], ["*"]), "team")).toBe(SERVER);
    // A flat role below the op, or a token that names the namespace, keeps "Needs".
    expect(callReason("memory.pin", read, token(["VIEWER"], ["*"]), "team")).toMatch(/^Needs writer/);
    expect(callReason("memory.pin", read, token(["WRITER"], ["*", "team"]), "team")).toMatch(/^Needs writer/);
    expect(callReason("memory.unpin", read, token(["WRITER"], ["*"]), "team")).toMatch(/^Needs admin/);
    // A `platform_admin` the token does not wield counts as `writer`, which the `*` claim carries.
    const held = { ...token(["PLATFORM_ADMIN"], ["*"]), wielded_roles: ["WRITER"] };
    expect(callReason("memory.pin", read, held, "team")).toBe(SERVER);
    expect(needsLine("memory.pin", read, held, "team")).toBeNull();
    expect(callReason("memory.unpin", read, held, "team")).toMatch(/^Needs admin/);
  });

  // Fails when the register asks a reader for more than the read needs, or offers a writer
  // the assignment the server keeps for an admin.
  it("lets a viewer read stewardship and tells a writer that assigning needs an admin", () => {
    const who = token(["USER"], []);
    const viewer = { role: "viewer" as const, loading: false, rows: [row("viewer")] };
    const writer = { role: "writer" as const, loading: false, rows: [row("writer")] };
    expect(callReason("stewardship.list", viewer, who, "team")).toBeNull();
    expect(callReason("stewardship.get", viewer, who, "team")).toBeNull();
    // A review is a writer's: a viewer is told so, a writer is not held back.
    expect(callReason("stewardship.review", viewer, who, "team")).toBe(
      "Needs writer on team. An admin of it can grant that.",
    );
    expect(callReason("stewardship.review", writer, who, "team")).toBeNull();
    expect(callReason("stewardship.assign", writer, who, "team")).toBe(
      "Needs admin on team. An admin of it can grant that.",
    );
    expect(
      callReason("stewardship.assign", { role: "admin", loading: false, rows: [row("admin")] }, who, "team"),
    ).toBeNull();
  });

  // Fails when a viewer is refused the list of what feeds the namespace, or is offered a
  // save or a delete the server keeps for a writer.
  it("lets a viewer read copy rules and tells them a save and a delete need a writer", () => {
    const who = token(["USER"], []);
    const viewer = { role: "viewer" as const, loading: false, rows: [row("viewer")] };
    const writer = { role: "writer" as const, loading: false, rows: [row("writer")] };
    const needs = "Needs writer on team. An admin of it can grant that.";
    expect(callReason("memory.copy_rule.list", viewer, who, "team")).toBeNull();
    expect(callReason("memory.copy_rule.set", viewer, who, "team")).toBe(needs);
    expect(callReason("memory.copy_rule.delete", viewer, who, "team")).toBe(needs);
    expect(callReason("memory.copy_rule.set", writer, who, "team")).toBeNull();
    expect(callReason("memory.copy_rule.delete", writer, who, "team")).toBeNull();
    // A role that is not read yet says so, and offers no write meanwhile.
    expect(callReason("memory.copy_rule.set", { role: null, loading: true, rows: null }, who, "team")).toBe(
      ROLE_LOADING,
    );
  });
});

describe("needsLine", () => {
  it("names the role only when it is known to fall short", () => {
    const viewer = { role: "viewer" as const, loading: false, rows: [row("viewer")] };
    expect(needsLine("knowledge.delete", viewer, token(["USER"], []), "team")).toBe(
      "Needs writer on team. An admin of it can grant that.",
    );
    // A `*` writer claim is never capped by a grant row: the server decides.
    expect(needsLine("knowledge.delete", viewer, token(["WRITER"], ["*"]), "team")).toBeNull();
    // Not known yet, or allowed: no line.
    expect(
      needsLine("knowledge.delete", { role: null, loading: true, rows: null }, token(["USER"], []), "team"),
    ).toBeNull();
    expect(
      needsLine(
        "knowledge.delete",
        { role: "writer", loading: false, rows: [row("writer")] },
        token(["USER"], []),
        "team",
      ),
    ).toBeNull();
  });
});

describe("PAGE_OP_MIN_ROLE", () => {
  it("carries every op a view reads when it opens", () => {
    for (const op of [
      "memory.get",
      "memory.bulk_get",
      "memory.history",
      "memory.related",
      "memory.lineage",
      "memory.provenance",
      "memory.search_trace_log",
      "conversation.threads",
      "conversation.list",
      "conversation.set_logging",
      "namespace.get",
      "namespace.taxonomy",
      "knowledge.list",
      "knowledge.catalog",
      "facts.list",
      "run.list",
      "run.get",
      "grants.list",
      "learnings.list",
      "policy.decisions",
      "consolidations.list",
      "conflicts.allowlist_list",
    ]) {
      expect(PAGE_OP_MIN_ROLE, `${op} missing`).toHaveProperty(op);
    }
  });

  // Fails when the Served revisions section gates its listing or its Compare button on a
  // role this table does not hold; the registry check below holds each to the server's.
  it("carries the Served revisions section's two reads", () => {
    expect(PAGE_OP_MIN_ROLE["run.revision_runs"]).toBe("viewer");
    expect(PAGE_OP_MIN_ROLE["run.compare_revisions"]).toBe("viewer");
  });

  // Fails when a source's Explain access offers its call to a role below the registry's.
  it("carries Explain access's call at namespace admin", () => {
    expect(PAGE_OP_MIN_ROLE["knowledge.access.explain"]).toBe("admin");
  });

  // An op in both maps would have two roles to keep in step, and `callReason` reads this one.
  it("holds no op that canCall.ts's table holds", () => {
    expect(Object.keys(PAGE_OP_MIN_ROLE).filter((op) => op in OP_MIN_ROLE)).toEqual([]);
  });

  // The page ops' roles, mirrored from the registry the transport gates on, as canCall.ts's are.
  it("every entry matches sdk/typescript/src/generated/ops.ts", async () => {
    const text = await generatedOpsText();
    if (text === null) return; // a frontend-only checkout has no SDK tree
    for (const [op, min] of Object.entries(PAGE_OP_MIN_ROLE)) {
      const m = new RegExp(`\\{ name: "${op.replace(".", "\\.")}",[^\\n]*? role: "([a-z_]+)"`).exec(text);
      expect(m?.[1], `${op} minimum role drifted from the registry`).toBe(min);
    }
  });
});

describe("codeMember", () => {
  it("counts a live grant on a code namespace, never a claim-only or pending row", () => {
    const code = (role: MyNamespaceEntry["role"], status: MyNamespaceEntry["status"] = "active") => ({
      ...row(role, status),
      kind: "code" as const,
    });
    const read = (r: MyNamespaceEntry) => ({ role: null, loading: false, rows: [r] });
    expect(codeMember(read(code("viewer")), "team")).toBe(true);
    expect(codeMember(read(code("jwt")), "team")).toBe(false);
    expect(codeMember(read(code("viewer", "pending")), "team")).toBe(false);
    expect(codeMember(read(row("viewer")), "team")).toBe(false);
  });
});
