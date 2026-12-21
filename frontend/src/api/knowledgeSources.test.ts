import { afterEach, describe, expect, it, vi } from "vitest";
import {
  excludeFromSource,
  listLiveSources,
  LIVE_SOURCES_MAX,
  setSourceRules,
  syncKnowledgeSourceNow,
} from "./knowledgeSources";

const SCOPE = { org: "acme", namespace: "docs" };

afterEach(() => {
  vi.unstubAllGlobals();
});

describe("the sync request client", () => {
  // Fails when an acceptance is sent without the full listing it needs or under a name the
  // server does not read, or when a plain request carries the key and accepts a loss
  // nobody confirmed.
  it("accepting sends full and accept_absent, and a plain request names no accept_absent", async () => {
    const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) => Response.json({}));
    vi.stubGlobal("fetch", fetchMock);
    await syncKnowledgeSourceNow(SCOPE, "notes", false);
    await syncKnowledgeSourceNow(SCOPE, "notes", true);
    await syncKnowledgeSourceNow(SCOPE, "notes", true, true);
    // An acceptance always lists every document, whatever `full` says.
    await syncKnowledgeSourceNow(SCOPE, "notes", false, true);
    expect(
      fetchMock.mock.calls.map(([url, init]) => {
        const { consumer: _every, ...body } = JSON.parse(String(init?.body));
        return [url.split("/v1/")[1], body];
      }),
    ).toEqual([
      ["knowledge.source.sync_now", { ...SCOPE, name: "notes", full: false }],
      ["knowledge.source.sync_now", { ...SCOPE, name: "notes", full: true }],
      ["knowledge.source.sync_now", { ...SCOPE, name: "notes", full: true, accept_absent: true }],
      ["knowledge.source.sync_now", { ...SCOPE, name: "notes", full: true, accept_absent: true }],
    ]);
  });

  // Fails when a retry request carries `full`, which the server refuses beside `retry`.
  it("a retry request sends its classes and no full", async () => {
    const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) => Response.json({}));
    vi.stubGlobal("fetch", fetchMock);
    await syncKnowledgeSourceNow(SCOPE, "notes", false, false, ["dependency"]);
    await syncKnowledgeSourceNow(SCOPE, "notes", false, false, []);
    const { consumer: _every, ...body } = JSON.parse(String(fetchMock.mock.calls[0][1]?.body));
    expect(body).toEqual({ ...SCOPE, name: "notes", retry: ["dependency"] });
    expect(JSON.parse(String(fetchMock.mock.calls[1][1]?.body))).toMatchObject({ full: false });
  });
});

describe("the exclusion client", () => {
  // Fails when an exclusion is sent under `remove` or a document is let back in under
  // `add`, when either list is left out of the body, or when the call names another op.
  it("excluding sends the address in add and an empty remove, and letting back in the reverse", async () => {
    const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) =>
      Response.json({ name: "notes", excluded: 1, retired: [] }),
    );
    vi.stubGlobal("fetch", fetchMock);
    await excludeFromSource(SCOPE, "notes", { add: ["drive/a.md"] });
    await excludeFromSource(SCOPE, "notes", { remove: ["drive/a.md"] });
    expect(
      fetchMock.mock.calls.map(([url, init]) => {
        const { consumer: _every, ...body } = JSON.parse(String(init?.body));
        return [url.split("/v1/")[1], body];
      }),
    ).toEqual([
      ["knowledge.source.exclude", { ...SCOPE, name: "notes", add: ["drive/a.md"], remove: [] }],
      ["knowledge.source.exclude", { ...SCOPE, name: "notes", add: [], remove: ["drive/a.md"] }],
    ]);
  });
});

describe("the exclusion rules client", () => {
  // Fails when a rule change is posted to another op, or the source's place and name are
  // left out of the body beside the change.
  it("setSourceRules posts the change to knowledge.source.set_rules with the source's place", async () => {
    const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) =>
      Response.json({ name: "notes", changed: false }),
    );
    vi.stubGlobal("fetch", fetchMock);
    const add = [{ kind: "title_contains" as const, value: { text: "[privileged]" } }];
    await setSourceRules(SCOPE, "notes", { add, dry_run: true });
    await setSourceRules(SCOPE, "notes", { cancel_pending: "pc_31" });
    expect(
      fetchMock.mock.calls.map(([url, init]) => {
        const { consumer: _every, ...body } = JSON.parse(String(init?.body));
        return [url.split("/v1/")[1], body];
      }),
    ).toEqual([
      ["knowledge.source.set_rules", { ...SCOPE, name: "notes", add, dry_run: true }],
      ["knowledge.source.set_rules", { ...SCOPE, name: "notes", cancel_pending: "pc_31" }],
    ]);
  });
});

describe("the live source list client", () => {
  // Fails when the list asks for the op's default page, which drops a namespace's sources
  // past the 50th.
  it("asks live.source.list for its most rows", async () => {
    const fetchMock = vi.fn(async (_url: string, _init?: RequestInit) => Response.json({ sources: [] }));
    vi.stubGlobal("fetch", fetchMock);
    await listLiveSources(SCOPE);
    const [[url, init]] = fetchMock.mock.calls;
    const { consumer: _every, ...body } = JSON.parse(String(init?.body));
    expect([url.split("/v1/")[1], body]).toEqual(["live.source.list", { ...SCOPE, limit: LIVE_SOURCES_MAX }]);
    expect(LIVE_SOURCES_MAX).toBe(1000);
  });
});
