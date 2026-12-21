import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../api/structure";
import type { MyNamespaceEntry, WhoAmI } from "../api";
import type { OntologyEntry, OntologyRef } from "../api/structure";
import { urlParam, useStore } from "../lib/state";
import { arriveAt } from "../lib/place";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { NO_STATED_DATE, RECORDED } from "../lib/pastTimeWords";
import { must } from "../test/must";
import { StructureTab } from "./StructureTab";

const listMine = vi.hoisted(() => vi.fn());
// The card's read stays in flight: what it was asked is what is checked.
const tuneNamespace = vi.hoisted(() => vi.fn((..._args: unknown[]) => new Promise(() => {})));
/** A listed term with every field at its default. */
const term = vi.hoisted(
  () =>
    (kind: OntologyEntry["kind"], name: string, extra: Partial<OntologyEntry> = {}): OntologyEntry => ({
      kind,
      name,
      status: "accepted",
      description: "",
      cardinality: "",
      created_by: "ana@acme.com",
      updated_at: "2026-11-02T10:00:00Z",
      aliases: [],
      usage_notes: "",
      code_refs: [],
      code_refs_declared: [],
      code_refs_hidden: 0,
      code_refs_unread: false,
      transitive: false,
      rejected: false,
      ...extra,
    }),
);
vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  listMine: (org: string) => listMine(org),
  tuneNamespace: (...args: unknown[]) => tuneNamespace(...args),
}));
vi.mock("../lib/sharedReads", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../lib/sharedReads")>()),
  sharedCodeRepos: vi.fn(async () => []),
}));
vi.mock("../components/ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true) }));
vi.mock("../lib/assistantDock", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../lib/assistantDock")>()),
  openAssistantSoon: vi.fn(),
}));
import { openAssistantSoon, useDock } from "../lib/assistantDock";
import { useChat } from "./assistant/chatStore";
import type { Turn } from "./assistant/conversations";
import { confirmAction } from "../components/ConfirmDialog";
import { toast, toastError } from "../components/Toast";
import { ApiError } from "../lib/errors";
vi.mock("../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));
vi.mock("../api/structure", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api/structure")>();
  return {
    ...actual,
    listRecordSchemas: vi.fn(async () => ({
      schemas: [
        {
          schema_id: "s1",
          name: "invoice",
          description: "",
          status: "active",
          fields: [{ name: "number", type: "string", required: true, identity: true }],
        },
        { schema_id: "s2", name: "lead", description: "", status: "proposed", fields: [] },
      ],
    })),
    registerRecordSchema: vi.fn(async () => ({ name: "ticket", status: "active" })),
    decideRecordSchema: vi.fn(async () => ({ status: "active", updated: true })),
    queryRecords: vi.fn(async () => ({
      truncated: false,
      rows: [
        {
          record_id: "r1",
          memory_key: "inv-1",
          record: { number: "A-1" },
          status: "active",
          valid_at: null,
          valid_to: null,
        },
      ],
    })),
    recordHistory: vi.fn(async () => ({ rows: [] })),
    recordConflicts: vi.fn(async () => ({ rows: [] })),
    getProfileSchema: vi.fn(async () => ({ found: false, json_schema: {}, updated_by: "", updated_at: null })),
    setProfileSchema: vi.fn(async () => ({ found: true, json_schema: {}, updated_by: "a", updated_at: null })),
    clearProfileSchema: vi.fn(async () => ({
      found: true,
      json_schema: { type: "object" },
      updated_by: "a",
      updated_at: null,
    })),
    listOntology: vi.fn(async () => [
      term("relation_verb", "works_at", { status: "pending", description: "employer", cardinality: "one" }),
    ]),
    listOntologyNames: vi.fn(async () => []),
    registerOntologyTerm: vi.fn(async () => ({ registered: true })),
    confirmOntology: vi.fn(),
    listCategories: vi.fn(async () => [{ category_id: "c1", name: "Billing", description: "", item_count: 4 }]),
    registerCategory: vi.fn(async () => ({ category_id: "c2", embedded: true })),
  };
});

const scope = { org: "acme", namespace: "team" };
function signIn(role: MyNamespaceEntry["role"]) {
  const whoami: WhoAmI = { authenticated: true, subject: "a@x", org: "acme", roles: ["writer"], namespaces: ["team"] };
  useStore.setState({
    whoami,
    myNamespaces: [{ namespace: "team", role, status: "active" } as MyNamespaceEntry],
    identity: { ...scope, agent: "loom-ui" },
  });
}

beforeEach(() => resetNamespaceRoleCache());
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  useStore.setState({ whoami: null, myNamespaces: null, identity: null });
  useChat.setState({ id: null, namespace: null, turns: [] });
  useDock.setState({ working: false });
  window.history.replaceState(null, "", "/");
});

describe("StructureTab", () => {
  it("shows a viewer the schemas, records, ontology and categories, each change unavailable with the role it needs", async () => {
    signIn("viewer");
    render(<StructureTab />);
    expect(await screen.findByText("invoice")).toBeInTheDocument();
    expect(screen.getByText("Billing")).toBeInTheDocument();
    expect(screen.getByText("works_at")).toBeInTheDocument();
    // A term's description shows under its name.
    expect(screen.getByText("employer")).toBeInTheDocument();
    const admin = "Needs admin on team. An admin of it can grant that.";
    const writer = "Needs writer on team. An admin of it can grant that.";
    for (const [name, reason] of [
      ["New schema", admin],
      ["Approve", admin],
      ["Reject", admin],
      ["Save schema", admin],
      ["Accept works_at", admin],
      ["Edit works_at", admin],
      ["Add term", admin],
      ["Draft from code", admin],
      ["Add category", writer],
    ]) {
      const control = await screen.findByRole("button", { name });
      expect(control).toHaveAttribute("aria-disabled", "true");
      expect(control).toHaveAccessibleDescription(reason);
    }
    // A pending term's Reject is in its row's menu, unavailable with the same reason.
    await userEvent.click(screen.getByRole("button", { name: "Actions for works_at" }));
    const reject = await screen.findByRole("menuitem", { name: "Reject" });
    expect(reject).toHaveAttribute("aria-disabled", "true");
    expect(reject).toHaveAccessibleDescription(admin);
    await userEvent.keyboard("{Escape}");
    // The forms are for whoever can register.
    expect(screen.queryByLabelText("Name")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Approve" }));
    await userEvent.click(screen.getByRole("button", { name: "New schema" }));
    expect(api.decideRecordSchema).not.toHaveBeenCalled();
    expect(screen.queryByRole("dialog", { name: /schema/i })).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Records" }));
    const dialog = await screen.findByRole("dialog", { name: "Records of invoice" });
    expect(await within(dialog).findByText("A-1")).toBeInTheDocument();
  });

  it("says why a role not known yet is missing, in place of the role a change needs", async () => {
    const reasonOf = async () =>
      (await screen.findByRole("button", { name: "New schema" })).getAttribute("aria-describedby");
    const describedBy = async (text: string) =>
      waitFor(async () => expect(document.getElementById((await reasonOf()) ?? "")).toHaveTextContent(text));

    // A request to join, waiting.
    signIn("viewer");
    useStore.setState({ myNamespaces: [{ namespace: "team", role: "viewer", status: "pending" } as MyNamespaceEntry] });
    render(<StructureTab />);
    await describedBy("Your request to join team is waiting for an admin.");
    cleanup();

    // list_mine still being read.
    resetNamespaceRoleCache();
    listMine.mockReturnValueOnce(new Promise(() => {}));
    useStore.setState({ myNamespaces: null });
    render(<StructureTab />);
    await describedBy("Your role on this namespace is still loading.");
    cleanup();

    // list_mine could not be read.
    resetNamespaceRoleCache();
    listMine.mockRejectedValueOnce(new Error("down"));
    render(<StructureTab />);
    await describedBy("Couldn't check your access to team.");
    expect(screen.getByRole("button", { name: "New schema" })).toHaveAttribute("aria-disabled", "true");
  });

  it("lets an admin approve a proposed schema, accept a pending term and register a schema", async () => {
    signIn("admin");
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Approve" }));
    await waitFor(() =>
      expect(api.decideRecordSchema).toHaveBeenCalledWith(expect.objectContaining(scope), "lead", "approve"),
    );
    await userEvent.click(screen.getByRole("button", { name: "Accept works_at" }));
    await waitFor(() =>
      // Accepting sends its description and cardinality back, so they are kept.
      expect(api.registerOntologyTerm).toHaveBeenCalledWith(
        expect.objectContaining(scope),
        expect.objectContaining({
          kind: "relation_verb",
          name: "works_at",
          description: "employer",
          cardinality: "one",
        }),
        { status: "accepted" },
      ),
    );
    expect(toast).toHaveBeenCalledWith("Accepted works_at.", "ok");
    await userEvent.click(screen.getByRole("button", { name: "New schema" }));
    const dialog = await screen.findByRole("dialog", { name: "New record schema" });
    await userEvent.type(within(dialog).getByLabelText("Name"), "ticket");
    await userEvent.type(within(dialog).getByLabelText("Field 1"), "id");
    await userEvent.click(within(dialog).getByRole("checkbox", { name: "Identity" }));
    await userEvent.click(within(dialog).getByRole("button", { name: "Register" }));
    await waitFor(() =>
      expect(api.registerRecordSchema).toHaveBeenCalledWith(expect.objectContaining(scope), "ticket", "", [
        { name: "id", type: "string", required: false, identity: true },
      ]),
    );
  });

  it("saves a profile schema only as valid JSON", async () => {
    signIn("admin");
    render(<StructureTab />);
    const field = await screen.findByLabelText("JSON Schema");
    await userEvent.type(field, "{{not json");
    expect(screen.getByText("Not valid JSON")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Save schema" })).toBeDisabled();
    await userEvent.clear(field);
    const valid = { type: "object", properties: { timezone: { type: "string", description: "IANA zone" } } };
    await userEvent.click(field);
    await userEvent.paste(JSON.stringify(valid));
    await userEvent.click(screen.getByRole("button", { name: "Save schema" }));
    await waitFor(() => expect(api.setProfileSchema).toHaveBeenCalledWith(expect.objectContaining(scope), valid));
  });

  it("says an empty section's next step to whoever can take it, and only its emptiness to a viewer", async () => {
    // Once per render below: the other tests read the listed rows.
    for (let i = 0; i < 2; i++) {
      vi.mocked(api.listRecordSchemas).mockResolvedValueOnce({ schemas: [] });
      vi.mocked(api.listOntology).mockResolvedValueOnce([]);
      vi.mocked(api.listCategories).mockResolvedValueOnce([]);
    }
    signIn("admin");
    render(<StructureTab />);
    expect(await screen.findByText("No record schema yet. Add one with New schema.")).toBeInTheDocument();
    expect(
      await screen.findByText(
        "No term yet. Add a term, or use Draft from code to start from your code's domain types.",
      ),
    ).toBeInTheDocument();
    expect(await screen.findByText("No category yet. Add one below.")).toBeInTheDocument();
    cleanup();
    resetNamespaceRoleCache();
    signIn("viewer");
    render(<StructureTab />);
    expect(await screen.findByText("No record schema yet.")).toBeInTheDocument();
    expect(await screen.findByText("No term yet.")).toBeInTheDocument();
    expect(await screen.findByText("No category yet.")).toBeInTheDocument();
  });

  it("opens the Assistant on a tune card of code drafts alone, in a conversation about this namespace", async () => {
    signIn("admin");
    // A conversation about another namespace gives way to a new one, kept in History.
    const turn: Turn = { id: "t1", question: "q", answer: "a", state: "done", at: 0 };
    useChat.setState({ id: "c-other", namespace: "other", turns: [turn] });
    render(<StructureTab />);
    const button = await screen.findByRole("button", { name: "Draft from code" });
    await waitFor(() => expect(button).not.toHaveAttribute("aria-disabled"));
    await userEvent.click(button);
    await waitFor(() => expect(openAssistantSoon).toHaveBeenCalledTimes(1));
    const chat = useChat.getState();
    expect(chat.id).not.toBe("c-other");
    expect(chat.namespace).toBe("team");
    expect(chat.turns).toHaveLength(1);
    expect(chat.turns[0].question).toBe("Which terms does this namespace's code define?");
    expect(chat.turns[0].card).toMatchObject({ op: "namespace.tune", args: { sources: ["code"] }, busy: true });
    expect(tuneNamespace).toHaveBeenCalledTimes(1);
    expect(tuneNamespace.mock.calls[0][1]).toMatchObject({ sources: ["code"] });

    // While an answer comes in no card can join the conversation: the button says so.
    useDock.setState({ working: true });
    await waitFor(() => expect(button).toHaveAttribute("aria-disabled", "true"));
    expect(button).toHaveAccessibleDescription("An answer is still coming in.");
    await userEvent.click(button);
    expect(tuneNamespace).toHaveBeenCalledTimes(1);
  });

  it("lets a writer add a category", async () => {
    signIn("writer");
    render(<StructureTab />);
    await userEvent.type(await screen.findByLabelText("Name"), "Legal");
    await userEvent.click(screen.getByRole("button", { name: "Add category" }));
    await waitFor(() =>
      expect(api.registerCategory).toHaveBeenCalledWith(expect.objectContaining(scope), "Legal", "", "absent"),
    );
  });

  it("says a category of the name was registered and reads the list again", async () => {
    signIn("writer");
    vi.mocked(api.registerCategory).mockRejectedValueOnce(
      new ApiError({ status: 409, code: "PRECONDITION_FAILED", message: "category 'Legal' is already registered" }),
    );
    render(<StructureTab />);
    const name = await screen.findByLabelText("Name", { selector: "#category-name" });
    await userEvent.type(name, "Legal");
    await userEvent.type(screen.getByLabelText("Description", { selector: "#category-description" }), "contracts");
    await waitFor(() => expect(api.listCategories).toHaveBeenCalledTimes(1));
    await userEvent.click(screen.getByRole("button", { name: "Add category" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith("A category of this name was registered since this list was read.", "info"),
    );
    expect(toastError).not.toHaveBeenCalled();
    await waitFor(() => expect(api.listCategories).toHaveBeenCalledTimes(2));
    // What was typed is kept.
    expect(name).toHaveValue("Legal");
    expect(screen.getByLabelText("Description", { selector: "#category-description" })).toHaveValue("contracts");
  });

  it("says an older server did not check", async () => {
    signIn("writer");
    vi.mocked(api.registerCategory).mockResolvedValueOnce({
      category_id: "c3",
      embedded: true,
      ignored_args: ["if_match_sha256"],
    });
    render(<StructureTab />);
    await userEvent.type(await screen.findByLabelText("Name", { selector: "#category-name" }), "Legal");
    await userEvent.click(screen.getByRole("button", { name: "Add category" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        "Saved. The server that answered is older and did not check for an existing category.",
        "info",
      ),
    );
  });

  it("says a category already registered with the same description", async () => {
    signIn("writer");
    vi.mocked(api.registerCategory).mockResolvedValueOnce({ category_id: "c3", embedded: true, written: false });
    render(<StructureTab />);
    await userEvent.type(await screen.findByLabelText("Name", { selector: "#category-name" }), "Legal");
    await waitFor(() => expect(api.listCategories).toHaveBeenCalledTimes(1));
    await userEvent.click(screen.getByRole("button", { name: "Add category" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Already registered with this description: Legal", "info"));
    await waitFor(() => expect(api.listCategories).toHaveBeenCalledTimes(2));
  });

  it("opens the prior record a disagreement superseded", async () => {
    signIn("viewer");
    vi.mocked(api.recordConflicts).mockResolvedValueOnce({
      truncated: false,
      rows: [
        {
          memory_key: "inv/A-1",
          field_name: "amount",
          prior_value: 10,
          incoming_value: 12,
          prior_record_id: "r-old",
          incoming_record_id: "r-new",
          detected_at: null,
        },
      ],
    });
    vi.mocked(api.recordHistory).mockResolvedValueOnce({
      rows: [
        {
          record_id: "r-old",
          memory_key: "inv/A-1",
          record: { amount: 10 },
          status: "superseded",
          valid_at: null,
          valid_to: null,
        },
      ],
    });
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    await userEvent.click(await screen.findByRole("button", { name: "Prior record of inv/A-1" }));
    await waitFor(() =>
      expect(api.recordHistory).toHaveBeenCalledWith(expect.objectContaining(scope), "r-old", expect.anything()),
    );
    expect(await screen.findByText(/superseded · \{"amount":10\}/)).toBeInTheDocument();
  });

  it("holds Approve while it runs", async () => {
    signIn("admin");
    vi.mocked(api.decideRecordSchema).mockImplementationOnce(() => new Promise(() => {}));
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Approve" }));
    expect(screen.getByRole("button", { name: "Approve" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Reject" })).toBeDisabled();
  });

  it("does not register a listed category again, since that would blank its description", async () => {
    signIn("writer");
    render(<StructureTab />);
    await userEvent.type(await screen.findByLabelText("Name", { selector: "#category-name" }), "Billing");
    expect(screen.getAllByText("Already listed").length).toBeGreaterThan(0);
    expect(screen.getByRole("button", { name: "Add category" })).toBeDisabled();
  });

  it("warns before a new schema replaces one of the same name, and drops a field row", async () => {
    signIn("admin");
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "New schema" }));
    const dialog = await screen.findByRole("dialog", { name: "New record schema" });
    await userEvent.type(within(dialog).getByLabelText("Name"), "invoice");
    expect(within(dialog).getByText("invoice exists: registering replaces its fields.")).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole("button", { name: "Add a field" }));
    expect(within(dialog).getByLabelText("Field 2")).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole("button", { name: "Remove field 2" }));
    expect(within(dialog).queryByLabelText("Field 2")).toBeNull();
  });

  it("asks before replacing a profile schema that exists, and refuses JSON that is not an object", async () => {
    signIn("admin");
    vi.mocked(api.getProfileSchema).mockResolvedValueOnce({
      found: true,
      json_schema: { type: "object", properties: {} },
      updated_by: "a",
      updated_at: null,
    });
    render(<StructureTab />);
    const field = await screen.findByLabelText("JSON Schema");
    await userEvent.clear(field);
    await userEvent.click(field);
    await userEvent.paste("[]");
    expect(screen.getByText("Must be a JSON object")).toBeInTheDocument();
    await userEvent.clear(field);
    await userEvent.click(field);
    await userEvent.paste('{"type": "object", "properties": {"a": {"type": "string", "description": "x"}}}');
    await userEvent.click(screen.getByRole("button", { name: "Save schema" }));
    await waitFor(() =>
      expect(confirmAction).toHaveBeenCalledWith(expect.objectContaining({ title: "Replace the profile schema?" })),
    );
  });

  it("holds the other prior records while one is read", async () => {
    signIn("viewer");
    const conflict = (key: string, prior: string) => ({
      memory_key: key,
      field_name: "amount",
      prior_value: 1,
      incoming_value: 2,
      prior_record_id: prior,
      incoming_record_id: `${prior}-new`,
      detected_at: null,
    });
    vi.mocked(api.recordConflicts).mockResolvedValueOnce({
      truncated: false,
      rows: [conflict("inv/A-1", "r-a"), conflict("inv/B-2", "r-b")],
    });
    vi.mocked(api.recordHistory).mockImplementationOnce(() => new Promise(() => {}));
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    await userEvent.click(await screen.findByRole("button", { name: "Prior record of inv/A-1" }));
    expect(screen.getByRole("button", { name: "Prior record of inv/B-2" })).toBeDisabled();
  });

  it("keeps the records when the disagreements fail, with a Retry of their own", async () => {
    signIn("viewer");
    vi.mocked(api.recordConflicts).mockRejectedValueOnce(new Error("down"));
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    const dialog = await screen.findByRole("dialog", { name: "Records of invoice" });
    expect(await within(dialog).findByText("A-1")).toBeInTheDocument();
    vi.mocked(api.recordConflicts).mockResolvedValueOnce({
      truncated: false,
      rows: [
        {
          memory_key: "inv/A-1",
          field_name: "amount",
          prior_value: 1,
          incoming_value: 2,
          prior_record_id: "r-a",
          incoming_record_id: "r-a2",
          detected_at: null,
        },
      ],
    });
    await userEvent.click(await within(dialog).findByRole("button", { name: "Retry" }));
    expect(await within(dialog).findByText("inv/A-1")).toBeInTheDocument();
    expect(within(dialog).getByText("A-1")).toBeInTheDocument();
  });

  it("lists records by key in the schema's field order, then keys an older field set left", async () => {
    signIn("viewer");
    vi.mocked(api.queryRecords).mockResolvedValueOnce({
      truncated: false,
      rows: [
        {
          record_id: "r1",
          memory_key: "inv/1",
          record: { legacy: "x", number: "A-1" },
          status: "active",
          valid_at: null,
          valid_to: null,
        },
      ],
    });
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    const table = await screen.findByRole("table", { name: "Records of invoice" });
    const headers = within(table)
      .getAllByRole("columnheader")
      .map((h) => h.textContent);
    expect(headers).toEqual(["Key", "number", "legacy"]);
    expect(within(table).getByText("inv/1")).toBeInTheDocument();
  });

  it("aborts the prior record's read when the dialog closes", async () => {
    signIn("viewer");
    vi.mocked(api.recordConflicts).mockResolvedValueOnce({
      truncated: false,
      rows: [
        {
          memory_key: "inv/A-1",
          field_name: "amount",
          prior_value: 1,
          incoming_value: 2,
          prior_record_id: "r-a",
          incoming_record_id: "r-a2",
          detected_at: null,
        },
      ],
    });
    let signal: AbortSignal | undefined;
    vi.mocked(api.recordHistory).mockImplementationOnce((_id, _record, opts) => {
      signal = opts?.signal;
      return new Promise(() => {});
    });
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    const dialog = await screen.findByRole("dialog", { name: "Records of invoice" });
    await userEvent.click(await within(dialog).findByRole("button", { name: "Prior record of inv/A-1" }));
    await userEvent.keyboard("{Escape}");
    await waitFor(() => expect(signal?.aborted).toBe(true));
  });

  it("says when a category was stored but not embedded", async () => {
    signIn("writer");
    vi.mocked(api.registerCategory).mockResolvedValueOnce({ category_id: "c3", embedded: false });
    render(<StructureTab />);
    await userEvent.type(await screen.findByLabelText("Name", { selector: "#category-name" }), "Legal");
    await userEvent.click(screen.getByRole("button", { name: "Add category" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        "Added Legal, but category search cannot find it: it could not be indexed",
        "info",
      ),
    );
  });

  it("shows a saved profile schema at once, and an empty panel once one is removed", async () => {
    signIn("admin");
    const saved = { type: "object", properties: { tz: { type: "string", description: "zone" } } };
    vi.mocked(api.getProfileSchema).mockResolvedValueOnce({
      found: true,
      json_schema: { type: "object", properties: {} },
      updated_by: "a",
      updated_at: null,
    });
    vi.mocked(api.setProfileSchema).mockResolvedValueOnce({
      found: true,
      json_schema: saved,
      updated_by: "b",
      updated_at: null,
    });
    render(<StructureTab />);
    const field = await screen.findByLabelText("JSON Schema");
    await userEvent.clear(field);
    await userEvent.click(field);
    await userEvent.paste(JSON.stringify(saved));
    await userEvent.click(screen.getByRole("button", { name: "Save schema" }));
    await waitFor(() => expect(screen.getByText(/Set by b/)).toBeInTheDocument());
    expect((field as HTMLTextAreaElement).value).toBe(JSON.stringify(saved, null, 2));
    expect(api.getProfileSchema).toHaveBeenCalledTimes(1);
    await userEvent.click(screen.getByRole("button", { name: "Remove" }));
    await waitFor(() => expect(screen.queryByRole("button", { name: "Remove" })).toBeNull());
    expect(api.clearProfileSchema).toHaveBeenCalledWith(expect.objectContaining(scope));
    expect(api.getProfileSchema).toHaveBeenCalledTimes(1);
    expect((field as HTMLTextAreaElement).value).toBe("");
    expect(screen.queryByText(/Set by/)).toBeNull();
  });

  const THEN = "2030-01-01T09:00:00Z";
  const COVERAGE = {
    clock: "record",
    known_as_of: THEN,
    namespace: "team",
    complete: true,
    gaps: [],
    summary: "Memory as recorded at 2030-01-01T09:00:00Z in team: complete.",
  };

  // Fails if the time chosen is not sent with the query or not kept in the address, if a
  // record of then carries no mark of what happened to it since, or if Today leaves the
  // time in place.
  it("reads the records of a time chosen in the control, keeps it in the address and marks each record", async () => {
    signIn("viewer");
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    const table = await screen.findByRole("table", { name: "Records of invoice" });
    expect(within(table).queryByRole("columnheader", { name: "Since then" })).toBeNull();
    // With no time chosen there is no Recorded column, and no mark.
    expect(within(table).queryByRole("columnheader", { name: RECORDED })).toBeNull();
    expect(within(table).queryByText(NO_STATED_DATE)).toBeNull();
    expect(vi.mocked(api.queryRecords).mock.lastCall?.[2]).toMatchObject({ known_as_of: null, as_of: null });

    vi.mocked(api.queryRecords).mockResolvedValueOnce({
      truncated: false,
      coverage: COVERAGE,
      rows: [
        {
          record_id: "r0",
          memory_key: "inv-0",
          record: { number: "A-0" },
          status: "active",
          valid_at: null,
          valid_to: null,
          recorded_at: "2029-12-30T10:00:00Z",
          since: "changed",
        },
      ],
    });
    fireEvent.change(screen.getByLabelText("As recorded at"), { target: { value: THEN } });
    fireEvent.click(screen.getByRole("button", { name: "Show" }));

    await waitFor(() =>
      expect(vi.mocked(api.queryRecords).mock.lastCall?.[2]).toMatchObject({ known_as_of: THEN, as_of: null }),
    );
    expect(new URLSearchParams(window.location.search).get("known_as_of")).toBe(THEN);
    await waitFor(() => expect(screen.getByText("inv-0")).toBeInTheDocument());
    const then = screen.getByRole("table", { name: "Records of invoice" });
    expect(within(then).getByRole("columnheader", { name: "Since then" })).toBeInTheDocument();
    expect(within(then).getByText("changed since")).toBeInTheDocument();
    expect(screen.getByTestId("past-time-coverage")).toHaveTextContent(COVERAGE.summary);

    fireEvent.click(screen.getByRole("button", { name: "Today" }));
    await waitFor(() => expect(new URLSearchParams(window.location.search).get("known_as_of")).toBeNull());
    await waitFor(() => expect(screen.queryByText("changed since")).toBeNull());
  });

  // Fails if a record of then does not say when its version was recorded, or if a record
  // whose period is counted from its first write reads like one that states its date.
  it("with a time chosen the records show when each was recorded, and mark one with no stated date", async () => {
    signIn("viewer");
    window.history.replaceState(null, "", `/?known_as_of=${THEN}&as_of=2029-12-31`);
    const row = (key: string, recordedAt: string, basis: string) => ({
      record_id: `r-${key}`,
      memory_key: key,
      record: { number: key },
      status: "active",
      valid_at: null,
      valid_to: null,
      recorded_at: recordedAt,
      since: "current",
      valid_basis: basis,
    });
    vi.mocked(api.queryRecords).mockResolvedValueOnce({
      truncated: false,
      coverage: COVERAGE,
      rows: [
        row("inv-stated", "2029-12-30T10:00:00Z", "stated"),
        row("inv-counted", "2029-12-29T10:00:00Z", "first_write"),
      ],
    });
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    const table = await screen.findByRole("table", { name: "Records of invoice" });
    // Key, Recorded, Since then, then the schema's fields.
    expect(
      within(table)
        .getAllByRole("columnheader")
        .map((header) => header.textContent),
    ).toEqual(["Key", RECORDED, "Since then", "number"]);
    const rowOf = (key: string) => must(within(table).getByText(key, { selector: ".font-mono" }).closest("tr"), key);
    const counted = rowOf("inv-counted");
    const stated = rowOf("inv-stated");
    for (const [line, at] of [
      [counted, "2029-12-29T10:00:00Z"],
      [stated, "2029-12-30T10:00:00Z"],
    ] as const) {
      expect(must(line.querySelector("time"), "the recorded time")).toHaveAttribute(
        "datetime",
        new Date(at).toISOString(),
      );
    }
    expect(within(counted).getByText(NO_STATED_DATE)).toBeInTheDocument();
    expect(within(stated).queryByText(NO_STATED_DATE)).toBeNull();
    // On a phone's card the key and the recorded time each take a whole line.
    const cells = counted.querySelectorAll("td");
    for (const cell of [cells[0], cells[1]]) expect(cell.className).toContain("basis-full");
    expect(cells[2].className).not.toContain("basis-full");
  });

  // Fails if today's records, answered by a server that did not read the time, are shown
  // as the records of the time in the address.
  it("shows no record when the answer for a time carries no coverage", async () => {
    signIn("viewer");
    window.history.replaceState(null, "", "/?known_as_of=" + THEN);
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Records" }));
    expect(await screen.findByText(/its answer carries no coverage/)).toBeInTheDocument();
    expect(screen.queryByRole("table", { name: "Records of invoice" })).toBeNull();
    expect(screen.queryByText("inv-1")).toBeNull();
  });
});

describe("StructureTab team vocabulary", () => {
  const listed = (...entries: OntologyEntry[]) => vi.mocked(api.listOntology).mockResolvedValue(entries);
  // A list a test sets stays for every read of that test, and goes back to the one term after it.
  beforeEach(() =>
    listed(term("relation_verb", "works_at", { status: "pending", description: "employer", cardinality: "one" })),
  );
  const openButton = (name: string) => screen.findByRole("button", { name: `Edit ${name}` });
  const rowOf = async (name: string) => must((await openButton(name)).closest("li"), `the row of ${name}`);
  const pick = (choice: string) => userEvent.click(screen.getByRole("radio", { name: choice }));
  /** The action a toast with `text` offers. */
  const toastAction = (text: string) => {
    const call = vi.mocked(toast).mock.calls.find((c) => c[0] === text);
    return must(call?.[2]?.action, `the action of the toast "${text}"`);
  };

  it("names the section, says what it is for, and counts its terms", async () => {
    signIn("admin");
    render(<StructureTab />);
    expect(await screen.findByRole("heading", { name: "Team vocabulary" })).toBeInTheDocument();
    const help = screen.getByText(/Definitions \(Review queue › Definitions\)/);
    expect(help).not.toHaveTextContent("applies_to");
    expect(await screen.findByText("1 term")).toBeInTheDocument();
  });

  it("finds a term by its name or an alias, case, -, _ and spaces aside, and says when none matches", async () => {
    listed(term("entity_type", "Customer", { aliases: ["account-holder"] }), term("relation_verb", "works_at"));
    signIn("viewer");
    render(<StructureTab />);
    await openButton("works_at");
    const find = screen.getByLabelText("Find a term");
    await userEvent.type(find, "Works At");
    await waitFor(() => expect(screen.queryByRole("button", { name: "Edit Customer" })).toBeNull());
    expect(screen.getByRole("button", { name: "Edit works_at" })).toBeInTheDocument();
    await userEvent.clear(find);
    await userEvent.type(find, "account holder");
    expect(await openButton("Customer")).toBeInTheDocument();
    // The alias Find matched shows on the row.
    expect(within(await rowOf("Customer")).getByText("Aliases: account-holder")).toBeInTheDocument();
    await userEvent.clear(find);
    await userEvent.type(find, "vendor");
    await waitFor(() =>
      expect(screen.getAllByRole("status").some((s) => s.textContent === "No term matches vendor.")).toBe(true),
    );
  });

  it("lists retired and rejected terms under their own filter, which the address keeps", async () => {
    listed(
      term("relation_verb", "works_at", { status: "pending" }),
      term("relation_verb", "backport_of", { status: "tombstoned", origin: "namespace" }),
    );
    signIn("admin");
    render(<StructureTab />);
    await openButton("works_at");
    expect(screen.queryByRole("button", { name: "Edit backport_of" })).toBeNull();
    await pick("Retired and rejected");
    expect(await openButton("backport_of")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Edit works_at" })).toBeNull();
    expect(window.location.search).toBe("?filter=retired");
    cleanup();
    // A reload keeps the filter.
    render(<StructureTab />);
    expect(await openButton("backport_of")).toBeInTheDocument();
    expect(screen.getByRole("radio", { name: "Retired and rejected" })).toBeChecked();
    await pick("Accepted and pending");
    expect(await openButton("works_at")).toBeInTheDocument();
    expect(window.location.search).toBe("");
  });

  it("says the retired filter is empty", async () => {
    signIn("admin");
    render(<StructureTab />);
    await openButton("works_at");
    await pick("Retired and rejected");
    expect(await screen.findByText("No retired or rejected term.")).toBeInTheDocument();
  });

  it("is one tab stop, drawn 50 rows at a time with the total", async () => {
    listed(...Array.from({ length: 60 }, (_, i) => term("entity_type", `T${String(i).padStart(2, "0")}`)));
    signIn("admin");
    render(<StructureTab />);
    expect(await screen.findByText("50 of 60 terms")).toBeInTheDocument();
    expect(await openButton("T00")).toHaveAttribute("tabindex", "0");
    expect(await openButton("T01")).toHaveAttribute("tabindex", "-1");
    expect(screen.queryByRole("button", { name: "Edit T50" })).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Show 10 more" }));
    expect(await openButton("T59")).toBeInTheDocument();
    expect(screen.getByText("60 terms")).toBeInTheDocument();
  });

  it("shows a term's notes, aliases and code refs in full, the refs as text, a repository named twice by its id", async () => {
    listed(
      term("entity_type", "Customer", {
        usage_notes: "Revenue is in cents.",
        code_refs: ["acme/app:src/a.py#Customer", "acme/app:src/b.py", "acme/web:src/c.ts"],
        code_refs_declared: ["0a1b2c3d4e:src/a.py#Customer", "9f8e7d6c5b:src/b.py", "1234567890:src/c.ts"],
        code_refs_hidden: 2,
      }),
    );
    signIn("viewer");
    render(<StructureTab />);
    const row = await rowOf("Customer");
    expect(within(row).getByText("Revenue is in cents.")).toBeInTheDocument();
    const refs = within(within(row).getByRole("list", { name: "Code refs" })).getAllByRole("listitem");
    expect(refs.map((r) => r.textContent)).toEqual([
      "acme/app (repo:0a1b2c3d4e)·src/a.py·Customer",
      "acme/app (repo:9f8e7d6c5b)·src/b.py",
      "acme/web·src/c.ts",
    ]);
    // A chip is text, never a tab stop.
    for (const r of refs) expect(r.querySelector("a, button, [tabindex]")).toBeNull();
    expect(within(row).getByText("+2 in repositories you cannot read")).toBeInTheDocument();
  });

  // Fails if two chips share a React key: one path in two repositories of one owner/name
  // has one shown form.
  it("draws one chip for each ref to one path in two repositories of one owner/name", async () => {
    listed(
      term("entity_type", "Customer", {
        code_refs: ["acme/app:src/a.py", "acme/app:src/a.py"],
        code_refs_declared: ["0a1b2c3d4e:src/a.py", "9f8e7d6c5b:src/a.py"],
      }),
    );
    const logged = vi.spyOn(console, "error");
    try {
      signIn("viewer");
      render(<StructureTab />);
      const row = await rowOf("Customer");
      const refs = within(within(row).getByRole("list", { name: "Code refs" })).getAllByRole("listitem");
      expect(refs.map((r) => r.textContent)).toEqual([
        "acme/app (repo:0a1b2c3d4e)·src/a.py",
        "acme/app (repo:9f8e7d6c5b)·src/a.py",
      ]);
      expect(logged.mock.calls.filter((call) => String(call[0]).includes("same key"))).toEqual([]);
    } finally {
      logged.mockRestore();
    }
  });

  it("retires an accepted term with an Undo that sends its status back", async () => {
    const customer = term("entity_type", "Customer");
    listed(customer);
    signIn("admin");
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Retire Customer" }));
    await waitFor(() =>
      expect(api.registerOntologyTerm).toHaveBeenCalledWith(expect.objectContaining(scope), customer, {
        status: "tombstoned",
      }),
    );
    const undo = toastAction("Retired Customer.");
    expect(undo.label).toBe("Undo");
    undo.run();
    await waitFor(() =>
      expect(api.registerOntologyTerm).toHaveBeenLastCalledWith(expect.objectContaining(scope), customer, {
        status: "accepted",
      }),
    );
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Restored Customer.", "ok"));
  });

  // Fails if Undo sends the entry of the moment Retire was pressed: the register replaces the
  // description and cardinality with what it is sent, so an edit made since would be undone.
  it("undoes a retire over the term as the list last read it, changing only its status", async () => {
    listed(term("entity_type", "Customer", { description: "A paying account." }));
    signIn("admin");
    render(<StructureTab />);
    const retire = await screen.findByRole("button", { name: "Retire Customer" });
    const edited = term("entity_type", "Customer", { status: "tombstoned", description: "Pays monthly." });
    listed(edited);
    await userEvent.click(retire);
    await waitFor(() => expect(screen.queryByRole("button", { name: "Edit Customer" })).toBeNull());
    toastAction("Retired Customer.").run();
    await waitFor(() =>
      expect(api.registerOntologyTerm).toHaveBeenLastCalledWith(expect.objectContaining(scope), edited, {
        status: "accepted",
      }),
    );
  });

  // A pending term accepted before is retired by a Reject, not rejected: the toast and the
  // row follow the answer.
  it.each([
    ["never accepted", true, "Rejected", "Restore as pending: works_at"],
    ["accepted before", false, "Retired", "Restore works_at"],
  ])(
    "rejects a pending term %s as the answer says, with an Undo back to pending",
    async (_, rejected, word, restore) => {
      const gone = term("relation_verb", "works_at", { status: "tombstoned", rejected });
      vi.mocked(api.registerOntologyTerm).mockResolvedValueOnce({ registered: true, entry: gone });
      signIn("admin");
      render(<StructureTab />);
      const row = await rowOf("works_at");
      expect(within(row).getByText("Pending")).toBeInTheDocument();
      expect(within(row).queryByRole("button", { name: "Retire works_at" })).toBeNull();
      expect(within(row).getByRole("button", { name: "Accept works_at" })).toBeInTheDocument();
      listed(gone);
      await userEvent.click(within(row).getByRole("button", { name: "Actions for works_at" }));
      await userEvent.click(await screen.findByRole("menuitem", { name: "Reject" }));
      await waitFor(() =>
        expect(api.registerOntologyTerm).toHaveBeenCalledWith(
          expect.objectContaining(scope),
          expect.objectContaining({ name: "works_at", status: "pending" }),
          { status: "tombstoned" },
        ),
      );
      await waitFor(() => expect(toast).toHaveBeenCalledWith(`${word} works_at.`, "ok", expect.anything()));
      await pick("Retired and rejected");
      const after = await rowOf("works_at");
      expect(within(after).getByText(word)).toBeInTheDocument();
      expect(within(after).getByRole("button", { name: restore })).toBeInTheDocument();
      toastAction(`${word} works_at.`).run();
      await waitFor(() =>
        expect(toast).toHaveBeenCalledWith("Restored works_at as pending; accept it to use it.", "ok"),
      );
    },
  );

  it("changes another row's status while one row's write runs, and ignores a second press of that row", async () => {
    listed(term("entity_type", "Alpha"), term("entity_type", "Beta"));
    let finish = () => {};
    vi.mocked(api.registerOntologyTerm).mockImplementationOnce(
      () => new Promise((resolve) => (finish = () => resolve({ registered: true }))),
    );
    signIn("admin");
    render(<StructureTab />);
    const alpha = await screen.findByRole("button", { name: "Retire Alpha" });
    await userEvent.click(alpha);
    expect(alpha).toHaveAttribute("aria-busy", "true");
    await userEvent.click(alpha);
    const beta = screen.getByRole("button", { name: "Retire Beta" });
    expect(beta).not.toHaveAttribute("aria-busy");
    await userEvent.click(beta);
    await waitFor(() => expect(api.registerOntologyTerm).toHaveBeenCalledTimes(2));
    expect(vi.mocked(api.registerOntologyTerm).mock.calls.map((c) => c[1].name)).toEqual(["Alpha", "Beta"]);
    finish();
    await waitFor(() => expect(alpha).not.toHaveAttribute("aria-busy"));
  });

  it("restores a retired term as accepted and a rejected one as pending, with no dialog", async () => {
    listed(
      term("entity_type", "Old", { status: "tombstoned" }),
      term("entity_type", "Never", { status: "tombstoned", rejected: true }),
    );
    signIn("admin");
    render(<StructureTab />);
    await pick("Retired and rejected");
    const retired = await rowOf("Old");
    expect(within(retired).getByText("Retired")).toBeInTheDocument();
    await userEvent.click(within(retired).getByRole("button", { name: "Restore Old" }));
    await waitFor(() =>
      expect(api.registerOntologyTerm).toHaveBeenCalledWith(
        expect.objectContaining(scope),
        expect.objectContaining({ name: "Old" }),
        { status: "accepted" },
      ),
    );
    expect(toast).toHaveBeenCalledWith("Restored Old.", "ok");
    const rejected = await rowOf("Never");
    expect(within(rejected).getByText("Rejected")).toBeInTheDocument();
    await userEvent.click(within(rejected).getByRole("button", { name: "Restore as pending: Never" }));
    await waitFor(() =>
      expect(api.registerOntologyTerm).toHaveBeenCalledWith(
        expect.objectContaining(scope),
        expect.objectContaining({ name: "Never" }),
        { status: "pending" },
      ),
    );
    expect(toast).toHaveBeenCalledWith("Restored Never as pending; accept it to use it.", "ok");
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("moves the focus to the next row, else the one before, else the heading, as rows leave", async () => {
    const [a, b, c] = ["Alpha", "Beta", "Gamma"].map((n) => term("entity_type", n));
    vi.mocked(api.listOntology)
      .mockResolvedValueOnce([a, b, c])
      .mockResolvedValueOnce([b, c])
      .mockResolvedValueOnce([b])
      .mockResolvedValueOnce([]);
    signIn("admin");
    render(<StructureTab />);
    await userEvent.click(await screen.findByRole("button", { name: "Retire Alpha" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Edit Beta" })).toHaveFocus());
    await userEvent.click(screen.getByRole("button", { name: "Retire Gamma" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Edit Beta" })).toHaveFocus());
    await userEvent.click(screen.getByRole("button", { name: "Retire Beta" }));
    await waitFor(() => expect(screen.getByRole("heading", { name: "Team vocabulary" })).toHaveFocus());
  });

  it("adds a term in the dialog, whose Kind select names every kind, and reads the list again", async () => {
    signIn("admin");
    render(<StructureTab />);
    await openButton("works_at");
    await userEvent.click(screen.getByRole("button", { name: "Add term" }));
    const dialog = await screen.findByRole("dialog", { name: "Add term" });
    await userEvent.click(within(dialog).getByLabelText("Kind"));
    const kinds = (await screen.findAllByRole("dialog")).at(-1) as HTMLElement;
    for (const word of ["Entity type", "Relation", "Attribute"])
      expect(within(kinds).getByText(word)).toBeInTheDocument();
    await userEvent.click(within(kinds).getByText("Attribute"));
    await userEvent.type(within(dialog).getByLabelText("Name"), "employer");
    const reads = vi.mocked(api.listOntology).mock.calls.length;
    await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
    await waitFor(() =>
      expect(api.registerOntologyTerm).toHaveBeenCalledWith(
        expect.objectContaining(scope),
        expect.objectContaining({ kind: "attribute", name: "employer" }),
        { description: "", cardinality: "", status: "accepted" },
      ),
    );
    await waitFor(() => expect(api.listOntology).toHaveBeenCalledTimes(reads + 1));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Add term" })).toBeNull());
  });

  it("opens the term a new name belongs to: an accepted one in its dialog, a retired one at its Restore", async () => {
    listed(term("entity_type", "Customer"), term("entity_type", "Old", { status: "tombstoned" }));
    signIn("admin");
    render(<StructureTab />);
    await openButton("Customer");
    await userEvent.click(screen.getByRole("button", { name: "Add term" }));
    let dialog = await screen.findByRole("dialog", { name: "Add term" });
    await userEvent.type(within(dialog).getByLabelText("Name"), "Customer");
    await userEvent.click(within(dialog).getByRole("button", { name: "Open Customer" }));
    dialog = await screen.findByRole("dialog", { name: "Entity type Customer" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());

    await userEvent.click(screen.getByRole("button", { name: "Add term" }));
    dialog = await screen.findByRole("dialog", { name: "Add term" });
    await userEvent.type(within(dialog).getByLabelText("Name"), "Old");
    await userEvent.click(within(dialog).getByRole("button", { name: "Open Old" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Restore Old" })).toHaveFocus());
    expect(screen.getByRole("radio", { name: "Retired and rejected" })).toBeChecked();
  });

  // Fails if the accepted term's row is not drawn when the dialog closes: its dialog opens
  // with no opener, and the focus is lost when it closes. A Find that matches it stays.
  it.each([
    ["under the Retired and rejected filter", "/?filter=retired", "", "1 term", ""],
    ["under that filter with a Find that matches it", "/?filter=retired", "Cust", "No term matches Cust.", "Cust"],
    ["with a Find that hides it", "/", "Old", "No term matches Old.", ""],
  ])("opens an accepted term a new name belongs to %s at its row", async (_, address, findText, shown, findAfter) => {
    listed(term("entity_type", "Customer"), term("entity_type", "Old", { status: "tombstoned" }));
    window.history.replaceState(null, "", address);
    signIn("admin");
    render(<StructureTab />);
    if (findText) await userEvent.type(screen.getByLabelText("Find a term"), findText);
    expect(await screen.findByText(shown)).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Edit Customer" })).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Add term" }));
    let dialog = await screen.findByRole("dialog", { name: "Add term" });
    await userEvent.type(within(dialog).getByLabelText("Name"), "Customer");
    await userEvent.click(within(dialog).getByRole("button", { name: "Open Customer" }));
    dialog = await screen.findByRole("dialog", { name: "Entity type Customer" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    expect(screen.getByRole("button", { name: "Edit Customer" })).toHaveFocus();
    expect(screen.getByRole("radio", { name: "Accepted and pending" })).toBeChecked();
    expect(screen.getByLabelText("Find a term")).toHaveValue(findAfter);
  });

  it("marks each relation seed or namespace, with its inverse and last change, and edits one in its dialog", async () => {
    const relation = { ...api.RELATION_DEFAULTS };
    listed(
      term("relation_verb", "fixes", {
        ...relation,
        origin: "seed",
        inverse: "fixed_by",
        created_by: "",
        updated_at: "1970-01-01T00:00:00Z",
      }),
      term("relation_verb", "supersedes", { ...relation, origin: "namespace" }),
    );
    signIn("admin");
    render(<StructureTab />);
    const seed = await rowOf("fixes");
    expect(within(seed).getByText("Seed")).toBeInTheDocument();
    expect(within(seed).getByText("inverse fixed_by")).toBeInTheDocument();
    // A seed relation was never changed here: no 1970 date, no author.
    expect(within(seed).getByText("—")).toBeInTheDocument();
    expect(seed).not.toHaveTextContent("1970");
    const own = await rowOf("supersedes");
    expect(within(own).getByText("Namespace")).toBeInTheDocument();
    expect(own).toHaveTextContent("by ana@acme.com");
    await userEvent.click(screen.getByRole("button", { name: "Edit fixes" }));
    const dialog = await screen.findByRole("dialog", { name: "Relation fixes" });
    expect(within(dialog).getByLabelText("Inverse")).toHaveValue("fixed_by");
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
    // The focus is back on the row it opened from.
    expect(screen.getByRole("button", { name: "Edit fixes" })).toHaveFocus();
  });

  describe("entity kinds", () => {
    const spec: api.EntitySpec = {
      key_pattern: "[a-z]+",
      names: [],
      match_keys: [{ name: "owner_email", contact: true }],
      context: ["team"],
      identity_attributes: [],
      tie_rule: { context: null, window_s: 0 },
      suggest_min_score: 0.8,
      person: true,
    };

    it("offers an admin Add entity kind on a type without a spec and Edit on one with a spec", async () => {
      listed(term("entity_type", "host"), term("entity_type", "person", { entity: spec }));
      signIn("admin");
      render(<StructureTab />);
      const host = await rowOf("host");
      expect(within(host).queryByText("Entity kind")).toBeNull();
      await userEvent.click(within(host).getByRole("button", { name: "Actions for host" }));
      await userEvent.click(await screen.findByRole("menuitem", { name: "Add entity kind" }));
      const empty = await screen.findByRole("dialog", { name: "Add entity kind: host" });
      expect(within(empty).getByLabelText("Key pattern (RE2, matched in full)")).toHaveValue("");
      await userEvent.click(within(empty).getByRole("button", { name: "Cancel" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
      const person = await rowOf("person");
      expect(within(person).getByText("Entity kind")).toBeInTheDocument();
      expect(person).toHaveTextContent("Key [a-z]+ · match keys owner_email (contact) · context team");
      await userEvent.click(within(person).getByRole("button", { name: "Actions for person" }));
      await userEvent.click(await screen.findByRole("menuitem", { name: "Edit entity kind" }));
      const filled = await screen.findByRole("dialog", { name: "Edit entity kind: person" });
      expect(within(filled).getByLabelText("Key pattern (RE2, matched in full)")).toHaveValue("[a-z]+");
    });

    it("shows a viewer the badge and summary, and the action unavailable with the admin reason", async () => {
      listed(term("entity_type", "person", { entity: spec }));
      signIn("viewer");
      render(<StructureTab />);
      const person = await rowOf("person");
      expect(within(person).getByText("Entity kind")).toBeInTheDocument();
      await userEvent.click(within(person).getByRole("button", { name: "Actions for person" }));
      const item = await screen.findByRole("menuitem", { name: "Edit entity kind" });
      expect(item).toHaveAttribute("aria-disabled", "true");
      expect(item).toHaveAccessibleDescription("Needs admin on team. An admin of it can grant that.");
      await userEvent.click(item);
      expect(screen.queryByRole("dialog")).toBeNull();
    });

    it("re-registers a type's status without sending its spec", async () => {
      listed(term("entity_type", "person", { entity: spec }));
      signIn("admin");
      render(<StructureTab />);
      await userEvent.click(await screen.findByRole("button", { name: "Retire person" }));
      await waitFor(() => expect(api.registerOntologyTerm).toHaveBeenCalled());
      const [, , changes] = vi.mocked(api.registerOntologyTerm).mock.calls[0];
      expect(changes).toEqual({ status: "tombstoned" });
    });
  });

  describe("possibly stale terms", () => {
    const SHA = "3f2a9c1e0b7d55aa11bb22cc33dd44ee55ff6677";
    /** A ref as the list serves it: current, never confirmed, unless `extra` says otherwise. */
    const ref = (path: string, extra: Partial<OntologyRef> = {}): OntologyRef => ({
      ref: `acme/app:${path}`,
      declared: `0a1b2c3d4e:${path}`,
      state: "current",
      now: "",
      change: "",
      commit: "",
      signature_before: "",
      signature_now: "",
      members_before: [],
      members_now: [],
      confirmed_by: "",
      confirmed_at: null,
      confirmed_note: "",
      ...extra,
    });
    const changedRef = ref("src/customer.py#Customer.charge", {
      state: "changed",
      change: "signature",
      commit: SHA,
      signature_before: "def charge(self, cents)",
      signature_now: "def charge(self, cents, currency)",
    });
    const renamedRef = ref("src/invoice.py#Invoice", {
      state: "renamed",
      now: "acme/app:src/bill.py#Bill",
      commit: SHA,
    });
    /** An accepted term flagged possibly stale by `refs`. */
    const stale = (name: string, refs: OntologyRef[] = [changedRef], extra: Partial<OntologyEntry> = {}) =>
      term("entity_type", name, {
        code_refs: refs.map((r) => r.ref),
        code_refs_declared: refs.map((r) => r.declared),
        refs,
        possibly_stale: true,
        ...extra,
      });
    const whatChanged = (name: string) => screen.getByRole("button", { name: `What changed in ${name}` });
    /** Whether a status line on the page says `text`. */
    const says = (text: string) => screen.getAllByRole("status").some((s) => s.textContent?.includes(text));
    const answer = (cleared: number) => ({
      confirmed: true,
      commits: [SHA],
      cleared,
      refs: [
        ref("src/customer.py#Customer.charge", { confirmed_by: "ana@acme.com", confirmed_at: "2026-12-01T10:00:00Z" }),
      ],
    });

    it("badges a possibly stale term and lists it under its own filter, which the address keeps without a history entry", async () => {
      listed(stale("Customer"), term("entity_type", "Plan"), term("relation_verb", "works_at", { status: "pending" }));
      signIn("admin");
      render(<StructureTab />);
      const row = await rowOf("Customer");
      expect(within(row).getByText("Possibly stale")).toBeInTheDocument();
      expect(within(await rowOf("Plan")).queryByText("Possibly stale")).toBeNull();
      // Closed under the default filter: a reviewer opens what changed.
      expect(whatChanged("Customer")).toHaveAttribute("aria-expanded", "false");
      expect(within(row).queryByRole("button", { name: "Still accurate: Customer" })).toBeNull();
      const length = window.history.length;
      await pick("Possibly stale (1)");
      await waitFor(() => expect(screen.queryByRole("button", { name: "Edit Plan" })).toBeNull());
      expect(screen.queryByRole("button", { name: "Edit works_at" })).toBeNull();
      expect(window.location.search).toBe("?filter=stale");
      expect(window.history.length).toBe(length);
      // Open under its filter.
      expect(whatChanged("Customer")).toHaveAttribute("aria-expanded", "true");
      expect(screen.getByRole("button", { name: "Still accurate: Customer" })).toBeInTheDocument();
      await userEvent.click(whatChanged("Customer"));
      expect(whatChanged("Customer")).toHaveAttribute("aria-expanded", "false");
      expect(whatChanged("Customer")).not.toHaveAttribute("aria-controls");
    });

    it("says the possibly stale filter is empty", async () => {
      window.history.replaceState(null, "", "/?filter=stale");
      signIn("admin");
      render(<StructureTab />);
      expect(await screen.findByText("No possibly stale term.")).toBeInTheDocument();
      expect(screen.getByRole("radio", { name: "Possibly stale (0)" })).toBeChecked();
    });

    it("shows each chip's state and where its code is now, a current chip with neither, and the last confirmation", async () => {
      const kept = ref("src/plan.py#Plan", {
        confirmed_by: "bo@acme.com",
        confirmed_at: "2026-01-02T10:00:00Z",
        confirmed_note: "still the plan",
      });
      listed(stale("Customer", [changedRef, renamedRef, kept]));
      signIn("viewer");
      render(<StructureTab />);
      const row = await rowOf("Customer");
      const refs = within(within(row).getByRole("list", { name: "Code refs" })).getAllByRole("listitem");
      expect(refs.map((r) => r.textContent)).toEqual([
        "acme/app·src/customer.py·Customer.charge·Changed · signature change",
        "acme/app·src/invoice.py·Invoice→now atsrc/bill.py·Bill·Renamed",
        "acme/app·src/plan.py·Plan",
      ]);
      expect(within(row).getByText(/^Last confirmed by bo@acme\.com, .+: still the plan$/)).toBeInTheDocument();
    });

    it("leaves Still accurate unavailable to a viewer, with the role it needs", async () => {
      window.history.replaceState(null, "", "/?filter=stale");
      listed(stale("Customer"));
      signIn("viewer");
      render(<StructureTab />);
      const still = await screen.findByRole("button", { name: "Still accurate: Customer" });
      expect(still).toHaveAttribute("aria-disabled", "true");
      expect(still).toHaveAccessibleDescription("Needs admin on team. An admin of it can grant that.");
    });

    // Fails if the confirmation reads the list again before its sentence is read, the status
    // line spells out a sha, or the sentence goes before another status takes its place.
    it("says a confirmation in the status line and the row, which keeps it until the next action reads the list", async () => {
      window.history.replaceState(null, "", "/?filter=stale");
      listed(stale("Customer"), stale("Order"));
      vi.mocked(api.confirmOntology).mockResolvedValueOnce(answer(2));
      signIn("admin");
      render(<StructureTab />);
      await userEvent.click(await screen.findByRole("button", { name: "Still accurate: Customer" }));
      const reads = vi.mocked(api.listOntology).mock.calls.length;
      await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
      await waitFor(() => expect(says("Confirmed Customer (2 refs).")).toBe(true));
      expect(says("3f2a9c1e0b7d")).toBe(false);
      expect(vi.mocked(api.confirmOntology).mock.calls[0].slice(1)).toEqual([
        expect.objectContaining({ name: "Customer" }),
        [SHA],
        "",
        { onBusy: expect.any(Function), onRetry: expect.any(Function), signal: expect.any(AbortSignal) },
      ]);
      const row = await rowOf("Customer");
      const sentence = within(row).getByText("Confirmed Customer (2 refs).");
      expect(sentence).toHaveFocus();
      expect(within(row).getByText("Commits read: 3f2a9c1e0b7d")).toBeInTheDocument();
      // The count and the badge follow at once; the row stays until the list is read again.
      expect(screen.getByRole("radio", { name: "Possibly stale (1)" })).toBeChecked();
      expect(within(row).queryByText("Possibly stale")).toBeNull();
      expect(within(row).queryByRole("button", { name: "What changed in Customer" })).toBeNull();
      expect(api.listOntology).toHaveBeenCalledTimes(reads);
      listed(term("entity_type", "Customer"), stale("Order"));
      await userEvent.type(screen.getByLabelText("Find a term"), "o");
      await waitFor(() => expect(api.listOntology).toHaveBeenCalledTimes(reads + 1));
      await waitFor(() => expect(screen.queryByRole("button", { name: "Edit Customer" })).toBeNull());
      // Still said after the re-read: no status of Find's own replaces it.
      expect(says("Confirmed Customer (2 refs).")).toBe(true);
      // Find that empties the list says so in its place.
      await userEvent.type(screen.getByLabelText("Find a term"), "x");
      await waitFor(() => expect(says("No term matches ox.")).toBe(true));
      expect(says("Confirmed Customer")).toBe(false);
    });

    // Fails if a term with nothing left to confirm loses its panel, and the focus on Confirm,
    // to a re-read before the outcome is said.
    it("keeps the row of a term with nothing left to confirm, saying so with the focus on it", async () => {
      listed(stale("Customer"), term("entity_type", "Plan"));
      const nothing = { confirmed: false, commits: [], cleared: 0, refs: [ref("src/customer.py#Customer.charge")] };
      vi.mocked(api.confirmOntology).mockResolvedValueOnce(nothing);
      signIn("admin");
      render(<StructureTab />);
      await rowOf("Customer");
      await userEvent.click(whatChanged("Customer"));
      await userEvent.click(screen.getByRole("button", { name: "Still accurate: Customer" }));
      const reads = vi.mocked(api.listOntology).mock.calls.length;
      await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
      const row = await rowOf("Customer");
      const sentence = "Customer is not flagged any more; nothing to confirm.";
      await waitFor(() => expect(within(row).getByText(sentence)).toHaveFocus());
      expect(says(sentence)).toBe(true);
      expect(within(row).queryByText("Possibly stale")).toBeNull();
      expect(within(row).queryByText(/^Commits read/)).toBeNull();
      expect(api.listOntology).toHaveBeenCalledTimes(reads);
    });

    // Fails if a refusal whose re-read finds the term settled by someone else drops the
    // focus to the page with the panel it was in.
    it("hands the focus to the row when a refusal's re-read no longer flags the term", async () => {
      listed(stale("Customer"), term("entity_type", "Plan"));
      vi.mocked(api.confirmOntology).mockRejectedValueOnce(
        new ApiError({
          status: 409,
          code: "PRECONDITION_FAILED",
          message: "Not confirmed: a ref changed at a commit you did not read.",
          detail: { reason: "ontology_changed_since_seen", unseen: [] },
        }),
      );
      signIn("admin");
      render(<StructureTab />);
      await rowOf("Customer");
      await userEvent.click(whatChanged("Customer"));
      await userEvent.click(screen.getByRole("button", { name: "Still accurate: Customer" }));
      // Another admin confirmed the term before the re-read.
      listed(term("entity_type", "Customer"), term("entity_type", "Plan"));
      await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
      await waitFor(() => expect(screen.queryByRole("button", { name: "What changed in Customer" })).toBeNull());
      expect(screen.getByRole("button", { name: "Edit Customer" })).toHaveFocus();
    });

    it("says one ref confirmed in the singular", async () => {
      window.history.replaceState(null, "", "/?filter=stale");
      listed(stale("Customer"));
      vi.mocked(api.confirmOntology).mockResolvedValueOnce(answer(1));
      signIn("admin");
      render(<StructureTab />);
      await userEvent.click(await screen.findByRole("button", { name: "Still accurate: Customer" }));
      await userEvent.click(screen.getByRole("button", { name: "Confirm Customer" }));
      await waitFor(() => expect(says("Confirmed Customer (1 ref).")).toBe(true));
    });

    it("under Possibly stale, moves the focus to the next row as rows leave, then to the filter", async () => {
      window.history.replaceState(null, "", "/?filter=stale");
      const [a, b] = [stale("Alpha"), stale("Beta")];
      vi.mocked(api.listOntology).mockResolvedValueOnce([a, b]).mockResolvedValueOnce([b]).mockResolvedValueOnce([]);
      signIn("admin");
      render(<StructureTab />);
      await userEvent.click(await screen.findByRole("button", { name: "Retire Alpha" }));
      await waitFor(() => expect(screen.getByRole("button", { name: "Edit Beta" })).toHaveFocus());
      await userEvent.click(screen.getByRole("button", { name: "Retire Beta" }));
      await waitFor(() => expect(screen.getByRole("radio", { name: "Possibly stale (0)" })).toHaveFocus());
    });

    // Fails if a worklist link lands on a term past Show more without drawing it, or a reload
    // of the address it leaves moves the focus again.
    it("opens a worklist link at its term past Show more, with what changed open and the focus on it, then drops the term", async () => {
      // Refs with no diff to draw: 60 open panels stay quick to render.
      const light = [ref("src/t.py", { state: "changed", change: "columns" })];
      listed(...Array.from({ length: 60 }, (_, i) => stale(`T${String(i).padStart(2, "0")}`, light)));
      window.history.replaceState(null, "", "/?tab=structure&filter=stale&term=entity_type%2FT55");
      const length = window.history.length;
      signIn("admin");
      render(<StructureTab />);
      await waitFor(() => expect(screen.getByRole("button", { name: "Edit T55" })).toHaveFocus());
      expect(screen.getByRole("button", { name: "Edit T55" })).toHaveAttribute("tabindex", "0");
      expect(whatChanged("T55")).toHaveAttribute("aria-expanded", "true");
      expect(window.location.search).toBe("?tab=structure&filter=stale");
      expect(window.history.length).toBe(length);
      cleanup();
      render(<StructureTab />);
      expect(await openButton("T00")).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Edit T55" })).toBeNull();
      expect(document.activeElement).toBe(document.body);
      // Two renders of 50 open panels.
    }, 15_000);

    // Fails if a worklist link that arrives on an open tab decides on the list read before it,
    // where a term flagged since reads as no longer stale, or if the arrival the shell runs on
    // a navigation stops waiting for the row and focuses the page heading.
    it("reads the list again for a worklist link that arrives on an open tab, and the arrival focuses the term's row", async () => {
      window.history.replaceState(null, "", "/?tab=structure&filter=stale");
      listed(term("entity_type", "Customer"), stale("Order"));
      signIn("admin");
      render(
        <main id="main">
          <h1>Settings</h1>
          <StructureTab />
        </main>,
      );
      expect(await openButton("Order")).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Edit Customer" })).toBeNull();
      const reads = vi.mocked(api.listOntology).mock.calls.length;
      // Customer is flagged after the tab read the list; the worklist card links to it.
      listed(stale("Customer"), stale("Order"));
      act(() =>
        useStore.getState().navigate("setup", {
          query: { tab: "structure", term: "entity_type/Customer", filter: "stale" },
          arriveFocus: "term:entity_type/Customer",
        }),
      );
      // What the shell does on a navigation: the arrival waits for the row it names.
      act(() => arriveAt(null, useStore.getState().arriveFocus));
      await waitFor(() => expect(screen.getByRole("button", { name: "Edit Customer" })).toHaveFocus());
      expect(api.listOntology).toHaveBeenCalledTimes(reads + 1);
      expect(whatChanged("Customer")).toHaveAttribute("aria-expanded", "true");
      expect(screen.getByRole("radio", { name: "Possibly stale (2)" })).toBeChecked();
      expect(says("Customer is no longer possibly stale.")).toBe(false);
      expect([urlParam("term"), urlParam("filter")]).toEqual([null, "stale"]);
    });

    it("says a linked term is no longer possibly stale, and keeps the filter", async () => {
      listed(term("entity_type", "Customer"), stale("Order"));
      window.history.replaceState(null, "", "/?tab=structure&filter=stale&term=entity_type%2FCustomer");
      const length = window.history.length;
      signIn("admin");
      render(<StructureTab />);
      await waitFor(() => expect(says("Customer is no longer possibly stale.")).toBe(true));
      expect(window.location.search).toBe("?tab=structure&filter=stale");
      expect(window.history.length).toBe(length);
      expect(screen.getByRole("radio", { name: "Possibly stale (1)" })).toBeChecked();
      expect(await openButton("Order")).toBeInTheDocument();
    });

    // Fails if a link is decided by one filter's rule under another: the term stays in the
    // address, and the row a later filter draws takes the focus from the radio just pressed.
    it("says a linked term its filter does not list, and leaves the focus where the next filter is picked", async () => {
      listed(term("entity_type", "Customer"));
      window.history.replaceState(null, "", "/?tab=structure&filter=retired&term=entity_type%2FCustomer");
      signIn("admin");
      render(<StructureTab />);
      await waitFor(() => expect(says("Customer is not under Retired and rejected.")).toBe(true));
      expect(window.location.search).toBe("?tab=structure&filter=retired");
      await pick("Accepted and pending");
      expect(await openButton("Customer")).toBeInTheDocument();
      expect(screen.getByRole("radio", { name: "Accepted and pending" })).toHaveFocus();
    });

    it("opens what changed after a save that leaves the term possibly stale, with the focus on Still accurate", async () => {
      const customer = stale("Customer", [changedRef], { description: "A paying account." });
      listed(customer);
      vi.mocked(api.registerOntologyTerm).mockResolvedValueOnce({ registered: true, entry: customer });
      signIn("admin");
      render(<StructureTab />);
      await userEvent.click(await openButton("Customer"));
      const dialog = await screen.findByRole("dialog", { name: "Entity type Customer" });
      await userEvent.type(within(dialog).getByLabelText("Description"), " Monthly.");
      await userEvent.click(within(dialog).getByRole("button", { name: "Save" }));
      await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
      await waitFor(() => expect(screen.getByRole("button", { name: "Still accurate: Customer" })).toHaveFocus());
      expect(whatChanged("Customer")).toHaveAttribute("aria-expanded", "true");
    });
  });
});
