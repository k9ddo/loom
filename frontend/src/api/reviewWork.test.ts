import { afterEach, describe, expect, it, vi } from "vitest";
import { repositoryText } from "../test/opNames";
import { KINDS_PER_READ, readReviewWork, REVIEW_KINDS, reviewBadge } from "./reviewWork";

afterEach(() => vi.unstubAllGlobals());

type Named = { kind: string } & Record<string, unknown>;
interface Body {
  kinds?: Named[];
  not_listed?: Named[];
  unknown_kinds?: string[];
}

/** Answers each worklist call as the server does: with the part of `body` about the kinds
 *  that call names. */
function answer(body: Body) {
  const fetchMock = vi.fn(async (_url: string, init: RequestInit) => {
    const named = new Set<string>(JSON.parse(String(init.body)).kinds);
    const part: Body = {
      kinds: body.kinds?.filter((k) => named.has(k.kind)),
      not_listed: body.not_listed?.filter((k) => named.has(k.kind)),
      unknown_kinds: body.unknown_kinds?.filter((k) => named.has(k)),
    };
    return new Response(JSON.stringify(part), { status: 200 });
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

/** The body of each call `fetchMock` was given. */
const sent = (fetchMock: ReturnType<typeof answer>) =>
  fetchMock.mock.calls.map(([, init]) => JSON.parse(String(init.body)));

/** How many kinds one namespace.worklist call may name, from the server's wire model; this
 *  build's bound in a checkout without the server. */
async function serverKindsBound(): Promise<number> {
  const models = await repositoryText("server", "identity/api/models_worklist.py");
  if (models === null) return KINDS_PER_READ;
  const bound = /^\s+kinds: .*Field\(default=None, max_length=(\d+)\)$/m.exec(models)?.[1];
  if (bound === undefined) throw new Error("no bound on `kinds` in NamespaceWorklistInput");
  return Number(bound);
}

describe("readReviewWork", () => {
  // Fails if the read lists rows, leaves a queue's kind out, counts conflicted rows where
  // the server counts conflicts or changed rows where it counts changed upstreams, or takes
  // a kind the role is not shown, or one a server a release behind does not know, as
  // nothing waiting.
  it("counts every kind once, by decision, and says which are not known", async () => {
    const fetchMock = answer({
      kinds: [
        { kind: "conflict", total: 6, groups_total: null, open_conflicts: 3, settle_role: "admin" },
        { kind: "upstream_changed", total: 5, groups_total: 2, open_conflicts: null, settle_role: "writer" },
        { kind: "document_draft", total: 2, capped: true, settle_role: "writer" },
      ],
      not_listed: [
        { kind: "report", cause: "role" },
        { kind: "discussion_decision", cause: "unavailable" },
      ],
      unknown_kinds: ["duplicate"],
    });
    const work = await readReviewWork({ org: "acme", namespace: "team" });
    for (const body of sent(fetchMock))
      expect(body).toMatchObject({ org: "acme", namespace: "team", count_only: true });
    expect(sent(fetchMock).flatMap((b) => b.kinds)).toEqual(REVIEW_KINDS);
    expect(work).toEqual({
      counts: {
        conflict: { n: 3, capped: false, settleRole: "admin" },
        upstream_changed: { n: 2, capped: false, settleRole: "writer" },
        document_draft: { n: 2, capped: true, settleRole: "writer" },
      },
      hidden: ["report"],
      unknown: ["discussion_decision", "duplicate"],
    });
  });

  // Fails if the read stops asking for the Slack channels waiting for their notice, or an
  // admin's badge leaves them out.
  it("counts the channels waiting for their notice into an admin's badge", async () => {
    const fetchMock = answer({
      kinds: [
        { kind: "proposal", total: 1, settle_role: "writer" },
        { kind: "channel_pending_notice", total: 2, settle_role: "admin" },
      ],
    });
    const work = await readReviewWork({ org: "acme", namespace: "team" });
    expect(sent(fetchMock).flatMap((b) => b.kinds)).toContain("channel_pending_notice");
    expect(reviewBadge(work, "admin")).toBe(3);
    expect(reviewBadge(work, "writer")).toBe(1);
  });

  // Fails if a call names more kinds than the server takes: it refuses the whole call, and
  // the badge and every tab count go with it. A replica a release behind holds the bound too.
  it("names no more kinds in one call than the server takes, and merges the calls' answers", async () => {
    const bound = await serverKindsBound();
    expect(KINDS_PER_READ).toBeLessThanOrEqual(bound);
    const fetchMock = answer({
      kinds: [
        { kind: "conflict", total: 1, settle_role: "admin" },
        { kind: "correction", total: 2, settle_role: "writer" },
      ],
      not_listed: [{ kind: "stale_term", cause: "role" }],
      unknown_kinds: ["question"],
    });
    const work = await readReviewWork({ org: "acme", namespace: "team" }, { fresh: true });
    const bodies = sent(fetchMock);
    expect(bodies.length).toBeGreaterThan(1);
    for (const body of bodies) {
      expect(body.kinds.length).toBeLessThanOrEqual(bound);
      expect(body.fresh).toBe(true);
    }
    expect(bodies.flatMap((b) => b.kinds)).toEqual(REVIEW_KINDS);
    expect(work).toEqual({
      counts: {
        conflict: { n: 1, capped: false, settleRole: "admin" },
        correction: { n: 2, capped: false, settleRole: "writer" },
      },
      hidden: ["stale_term"],
      unknown: ["question"],
    });
  });

  // Fails if a server a release behind, which sends no `open_conflicts`, counts no conflict.
  it("counts conflicted rows from a server that does not count conflicts", async () => {
    answer({ kinds: [{ kind: "conflict", total: 6, settle_role: "admin" }] });
    const work = await readReviewWork({ org: "acme", namespace: "team" });
    expect(work.counts.conflict).toEqual({ n: 6, capped: false, settleRole: "admin" });
  });
});

describe("reviewBadge", () => {
  const work = {
    counts: {
      conflict: { n: 3, capped: false, settleRole: "admin" },
      document_draft: { n: 2, capped: false, settleRole: "writer" },
      later: { n: 5, capped: false, settleRole: "steward" },
    },
    hidden: [],
    unknown: [],
  };
  // Fails if a role counts decisions it cannot make, or a settling role this build does not
  // know is counted for anyone.
  it("counts the decisions the role makes", () => {
    expect(reviewBadge(work, "admin")).toBe(5);
    expect(reviewBadge(work, "writer")).toBe(2);
    expect(reviewBadge(work, "viewer")).toBe(0);
    expect(reviewBadge(work, null)).toBe(0);
  });
});
