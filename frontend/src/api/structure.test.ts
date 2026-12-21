import { afterEach, describe, expect, it, vi } from "vitest";

// The request bodies Settings → Structure sends, against the server's input models.
const post = vi.hoisted(() => vi.fn());
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), post }));
import {
  RELATION_DEFAULTS,
  confirmOntology,
  listOntology,
  listOntologyNames,
  listRecordSchemas,
  queryRecords,
  recordConflicts,
  refFiles,
  refSymbols,
  registerOntologyTerm,
} from "./structure";
import type { OntologyEntry } from "./structure";
import { NotAppliedError } from "../lib/notApplied";
import { ApiError } from "../lib/errors";

const id = { org: "acme", namespace: "team" };

afterEach(() => {
  vi.clearAllMocks();
  vi.useRealTimers();
});

/** A confirmation's 503 while a check holds the term's repository. */
const busy = () =>
  new ApiError({
    status: 503,
    code: "OVERLOADED",
    message: "Not confirmed: a check of acme/app is running; try again in 10 seconds.",
    detail: { reason: "repository_busy", retry_after_s: 10, repo: "acme/app" },
  });

describe("structure client", () => {
  it("lists every term at every status in the server's order, the fields an older server leaves out at their defaults", async () => {
    post.mockResolvedValueOnce({
      entries: [
        { kind: "entity_type", name: "Customer", status: "accepted", description: "", cardinality: "" },
        { kind: "relation_verb", name: "backport_of", status: "tombstoned", description: "", cardinality: "" },
        { kind: "relation_verb", name: "works_at", status: "pending", description: "", cardinality: "one" },
      ],
    });
    const entries = await listOntology(id);
    expect(post).toHaveBeenCalledWith("/v1/namespace.list_ontology", { ...id, status: null }, undefined);
    expect(entries.map((e) => [e.name, e.status])).toEqual([
      ["Customer", "accepted"],
      ["backport_of", "tombstoned"],
      ["works_at", "pending"],
    ]);
    expect(entries[0]).toMatchObject({
      usage_notes: "",
      code_refs: [],
      code_refs_hidden: 0,
      code_refs_unread: false,
      transitive: false,
      rejected: false,
    });
  });

  // Fails if a degraded listing reads as whole: a ref edit would then drop the refs it hid.
  it("marks a term whose refs a degraded listing hid, and only that one, in both reads", async () => {
    const listed = [
      { kind: "entity_type", name: "Customer", status: "accepted", code_refs_hidden: 2 },
      { kind: "entity_type", name: "Invoice", status: "accepted", code_refs_hidden: 0 },
    ];
    const degraded = ["identity: repo_registry_unread (the repository registry did not read)"];
    post.mockResolvedValueOnce({ entries: listed, degraded });
    expect((await listOntology(id)).map((e) => e.code_refs_unread)).toEqual([true, false]);
    post.mockResolvedValueOnce({ entries: listed });
    expect((await listOntology(id)).map((e) => e.code_refs_unread)).toEqual([false, false]);
    // The create dialog's folded match opens for editing too ("Open {term}").
    post.mockResolvedValueOnce({ entries: listed, degraded });
    expect((await listOntologyNames(id, ["customers"])).map((e) => e.code_refs_unread)).toEqual([true, false]);
  });

  // Fails if a server that ignores `names` (which answers every term) is read as names held.
  it("checks names with the server's fold and refuses an answer that ignored the names", async () => {
    post.mockResolvedValueOnce({ entries: [{ kind: "entity_type", name: "Customer", status: "accepted" }] });
    expect((await listOntologyNames(id, ["customers"])).map((e) => e.name)).toEqual(["Customer"]);
    expect(post).toHaveBeenCalledWith(
      "/v1/namespace.list_ontology",
      { ...id, status: null, names: ["customers"] },
      undefined,
    );
    post.mockResolvedValueOnce({ entries: [], ignored_args: ["names"] });
    await expect(listOntologyNames(id, ["customers"])).rejects.toBeInstanceOf(NotAppliedError);
  });

  const listed: OntologyEntry = {
    kind: "relation_verb",
    name: "works_at",
    description: "employer",
    cardinality: "one",
    status: "pending",
    created_by: "agent",
    updated_at: "2000-01-01 00:00:00",
    usage_notes: "",
    code_refs: [],
    code_refs_declared: [],
    code_refs_hidden: 0,
    code_refs_unread: false,
    transitive: false,
    rejected: false,
  };

  // Fails if a save sends no status (the server stores that as accepted) or sends the
  // fields only the list returns.
  it("sends a term's stored description, cardinality and status and only the fields that change", async () => {
    post.mockResolvedValue({ registered: true });
    await registerOntologyTerm(id, listed, { usage_notes: "Read the employer from HR." });
    await registerOntologyTerm(id, listed, { status: "accepted" });
    expect(post.mock.calls.map((c) => c[1])).toEqual([
      {
        ...id,
        kind: "relation_verb",
        name: "works_at",
        description: "employer",
        cardinality: "one",
        status: "pending",
        usage_notes: "Read the employer from HR.",
      },
      {
        ...id,
        kind: "relation_verb",
        name: "works_at",
        description: "employer",
        cardinality: "one",
        status: "accepted",
      },
    ]);
  });

  it("sends a relation's fields when they change", async () => {
    post.mockResolvedValueOnce({ registered: true });
    await registerOntologyTerm(id, { ...listed, name: "fixes" }, { ...RELATION_DEFAULTS, inverse: "fixed_by" });
    expect(post.mock.calls[0][1]).toEqual({
      ...id,
      kind: "relation_verb",
      name: "fixes",
      description: "employer",
      cardinality: "one",
      status: "pending",
      ...RELATION_DEFAULTS,
      inverse: "fixed_by",
    });
  });

  // Fails if a server that stored the term without its usage notes and code refs is shown
  // as a save.
  it("names the fields a server ignored as not applied", async () => {
    post.mockResolvedValueOnce({ registered: true, ignored_args: ["usage_notes", "code_refs"] });
    await expect(registerOntologyTerm(id, listed, { usage_notes: "x", code_refs: ["repo:1:a.py"] })).rejects.toThrow(
      "Not applied by this server: Usage notes and Code refs. Try again after the upgrade.",
    );
  });

  it("reads code ref suggestions from the code index, each symbol once", async () => {
    post.mockResolvedValueOnce({ files: [{ path: "src/a.py" }] });
    // An overloaded method, or a property's getter and setter, is one outline row each.
    post.mockResolvedValueOnce({
      entries: [
        { qualified_name: "Billing.run" },
        { qualified_name: "Billing.total" },
        { qualified_name: "Billing.run" },
      ],
    });
    expect(await refFiles("acme", "code-ns", "src/")).toEqual(["src/a.py"]);
    expect(await refSymbols("acme", "code-ns", "src/a.py")).toEqual(["Billing.run", "Billing.total"]);
    expect(post.mock.calls.map((c) => [c[0], c[1]])).toEqual([
      ["/v1/code.files", { org: "acme", namespace: "code-ns", path_prefix: "src/", limit: 20 }],
      ["/v1/code.outline", { org: "acme", namespace: "code-ns", path: "src/a.py" }],
    ]);
  });

  it("lists proposed schemas and bounds the record reads", async () => {
    post.mockResolvedValue({ schemas: [], rows: [], truncated: false });
    await listRecordSchemas(id);
    await queryRecords(id, "invoice");
    await recordConflicts(id, "invoice");
    expect(post.mock.calls.map((c) => [c[0], c[1]])).toEqual([
      ["/v1/memory_schema.list", { ...id, include_proposed: true, limit: 500 }],
      ["/v1/memory.record.query", { ...id, schema_name: "invoice", limit: 100 }],
      ["/v1/memory.record.conflicts", { ...id, schema_name: "invoice", limit: 100 }],
    ]);
  });

  // Fails if a time chosen in the control is left out of the query, which then reads
  // today's records, or if a query of now sends an empty time field.
  it("sends the two times of a record query only when they are chosen", async () => {
    post.mockResolvedValue({ rows: [], truncated: false });
    await queryRecords(id, "invoice", { known_as_of: "2030-01-01T09:00:00Z", as_of: "2029-06-01" });
    await queryRecords(id, "invoice", { known_as_of: null, as_of: null });
    expect(post.mock.calls.map((c) => c[1])).toEqual([
      { ...id, schema_name: "invoice", limit: 100, known_as_of: "2030-01-01T09:00:00Z", as_of: "2029-06-01" },
      { ...id, schema_name: "invoice", limit: 100 },
    ]);
  });

  it("confirms a term at the commits read, with its note", async () => {
    const answer = { confirmed: true, commits: ["3f2a9c1e0b7d55"], cleared: 1, refs: [] };
    post.mockResolvedValueOnce(answer);
    const term = { kind: "entity_type", name: "Customer" } as const;
    expect(await confirmOntology(id, term, ["3f2a9c1e0b7d"], "still the paying account")).toEqual(answer);
    expect(post).toHaveBeenCalledExactlyOnceWith("/v1/namespace.confirm_ontology", {
      ...id,
      kind: "entity_type",
      name: "Customer",
      seen_commits: ["3f2a9c1e0b7d"],
      note: "still the paying account",
    });
  });

  // Fails if a busy answer is shown at once (a check holds a repository for a few seconds
  // at a time), sent again before its wait, or sent again more than once, or if the caller
  // is not told when the wait starts and when the second request goes.
  it("sends a confirmation a check held once more after the wait it names, and throws a second busy answer", async () => {
    vi.useFakeTimers();
    const onBusy = vi.fn();
    const onRetry = vi.fn(() => expect(post).toHaveBeenCalledTimes(1));
    const term = { kind: "entity_type", name: "Customer" } as const;
    post.mockRejectedValueOnce(busy()).mockResolvedValueOnce({ confirmed: true, commits: [], cleared: 1, refs: [] });
    const once = confirmOntology(id, term, ["3f2a9c1e0b7d"], "", { onBusy, onRetry });
    await vi.advanceTimersByTimeAsync(9_000);
    expect(onBusy).toHaveBeenCalledOnce();
    expect(onRetry).not.toHaveBeenCalled();
    expect(post).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1_000);
    await expect(once).resolves.toMatchObject({ confirmed: true });
    expect(onRetry).toHaveBeenCalledOnce();
    expect(post).toHaveBeenCalledTimes(2);

    post.mockReset();
    post.mockRejectedValueOnce(busy()).mockRejectedValueOnce(busy());
    const twice = expect(confirmOntology(id, term, ["3f2a9c1e0b7d"], "")).rejects.toMatchObject({ status: 503 });
    await vi.advanceTimersByTimeAsync(10_000);
    await twice;
    expect(post).toHaveBeenCalledTimes(2);

    post.mockReset();
    post.mockRejectedValueOnce(new ApiError({ status: 409, detail: { reason: "ontology_ref_missing" } }));
    await expect(confirmOntology(id, term, ["3f2a9c1e0b7d"], "")).rejects.toMatchObject({ status: 409 });
    expect(post).toHaveBeenCalledTimes(1);
  });

  // Fails if a person who backs out during the wait has the term confirmed anyway.
  it("sends nothing more once its signal ends the wait", async () => {
    vi.useFakeTimers();
    const onRetry = vi.fn();
    const stop = new AbortController();
    post.mockRejectedValueOnce(busy());
    const term = { kind: "entity_type", name: "Customer" } as const;
    const stopped = expect(
      confirmOntology(id, term, ["3f2a9c1e0b7d"], "", { onRetry, signal: stop.signal }),
    ).rejects.toMatchObject({ name: "AbortError" });
    await vi.advanceTimersByTimeAsync(4_000);
    stop.abort();
    await stopped;
    await vi.advanceTimersByTimeAsync(10_000);
    expect(onRetry).not.toHaveBeenCalled();
    expect(post).toHaveBeenCalledTimes(1);
  });
});
