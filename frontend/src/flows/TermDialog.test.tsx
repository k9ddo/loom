/**
 * Settings → Structure → a term's dialog: a save sends the stored description, cardinality
 * and status with the fields the person changed, a refusal shows on its field in words built
 * from its detail, a code ref field suggests without judging, and Add term refuses a name
 * already used.
 */
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  RELATION_DEFAULTS,
  listOntologyNames,
  refFiles,
  refSymbols,
  registerOntologyTerm,
  type OntologyEntry,
  type OntologyRef,
} from "../api/structure";
import { confirmAction } from "../components/ConfirmDialog";
import { toast } from "../components/Toast";
import { ROLLOUT_LINE } from "../lib/errorWords";
import { ApiError } from "../lib/errors";
import { NotAppliedError } from "../lib/notApplied";
import { axeViolations } from "../test/axe";
import { codeRepoFixture } from "../test/codeRepos";
import { must } from "../test/must";
import { TermDialog } from "./TermDialog";

vi.mock("../api/structure", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/structure")>()),
  registerOntologyTerm: vi.fn(),
  listOntologyNames: vi.fn(),
  refFiles: vi.fn(),
  refSymbols: vi.fn(),
}));
vi.mock("../lib/sharedReads", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../lib/sharedReads")>()),
  sharedCodeRepos: vi.fn(async () => [
    { ...codeRepoFixture, org: "acme", namespace: "code-app", primary_namespace: "code-app", readable: true },
  ]),
}));
vi.mock("../components/ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true) }));
vi.mock("../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));

const scope = { org: "acme", namespace: "team" };

/** A listed term with every field at its default. */
function term(kind: OntologyEntry["kind"], name: string, extra: Partial<OntologyEntry> = {}): OntologyEntry {
  return {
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
  };
}

const seedFixes = term("relation_verb", "fixes", {
  ...RELATION_DEFAULTS,
  description: "A change that fixes an issue.",
  origin: "seed",
  inverse: "fixed_by",
  from_types: ["item"],
  to_types: ["item"],
  created_by: "",
  updated_at: "1970-01-01T00:00:00Z",
});

/** Opens the select named `label` and picks `option` from its list. */
async function choose(label: string, option: string) {
  await userEvent.click(screen.getByLabelText(label));
  const list = (await screen.findAllByRole("dialog")).at(-1) as HTMLElement;
  await userEvent.click(within(list).getByText(option));
}

function open(entry: OntologyEntry | null, entries: OntologyEntry[] = []) {
  const props = { onClose: vi.fn(), onSaved: vi.fn(), onOpenOther: vi.fn() };
  render(<TermDialog scope={scope} entry={entry} entries={entries} {...props} />);
  return props;
}

/** Code ref field `n`: its suggestion list carries the same name. */
const refField = (n: number) => screen.getByRole("combobox", { name: `Code ref ${n}` });
const save = () => userEvent.click(screen.getByRole("button", { name: "Save" }));
/** The changes the one save sent. */
const sent = () => vi.mocked(registerOntologyTerm).mock.calls[0][2];
const refused = (detail: Record<string, unknown>) =>
  new ApiError({ status: 422, code: "VALIDATION_ERROR", message: "refused", detail });

beforeEach(() => {
  vi.mocked(registerOntologyTerm).mockResolvedValue({ registered: true });
  vi.mocked(listOntologyNames).mockResolvedValue([]);
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("TermDialog", () => {
  it("adds an entity type with what agents see, the focus on its name first", async () => {
    const { onClose, onSaved } = open(null);
    expect(screen.getByRole("dialog", { name: "Add term" })).toBeInTheDocument();
    expect(screen.getByLabelText("Name")).toHaveFocus();
    expect(screen.getByLabelText("Kind")).toHaveTextContent("Entity type");
    expect(screen.getByText("Other names of this type, separated by commas. At most 16.")).toBeInTheDocument();
    // An entity type has no graph rules.
    expect(screen.queryByRole("heading", { name: "Graph rules" })).toBeNull();
    await userEvent.type(screen.getByLabelText("Name"), "Customer");
    await userEvent.type(screen.getByLabelText("Description"), "A paying account.");
    await userEvent.type(screen.getByLabelText("Usage notes"), "Revenue is in cents.");
    await userEvent.type(screen.getByLabelText("Aliases"), "client, account holder,");
    await save();
    await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    expect(vi.mocked(registerOntologyTerm).mock.calls[0][1]).toMatchObject({ kind: "entity_type", name: "Customer" });
    expect(sent()).toEqual({
      description: "A paying account.",
      cardinality: "",
      status: "accepted",
      usage_notes: "Revenue is in cents.",
      aliases: ["client", "account holder"],
    });
    expect(toast).toHaveBeenCalledWith("Saved Customer.", "ok");
    expect(onSaved).toHaveBeenCalledTimes(1);
    expect(onClose).toHaveBeenCalledTimes(1);
  });

  it("sends every field of a new relation", async () => {
    open(null);
    await choose("Kind", "Relation");
    expect(screen.getByRole("heading", { name: "Graph rules" })).toBeInTheDocument();
    expect(
      screen.getByText("Upstream spellings stored under this name, separated by commas. At most 16."),
    ).toBeInTheDocument();
    await userEvent.type(screen.getByLabelText("Name"), "depends_on");
    await userEvent.type(screen.getByLabelText("Inverse"), "needed_by");
    await userEvent.type(screen.getByLabelText("From types"), "item:change");
    await userEvent.type(screen.getByLabelText("To types"), "item:change, item:issue");
    await choose("Direction from", "item:change");
    await choose("Direction to", "item:issue");
    await choose("Authority", "Always a lead");
    await choose("Cardinality", "Many");
    await userEvent.click(screen.getByRole("checkbox", { name: "Transitive" }));
    expect(screen.getByRole("checkbox", { name: "Transitive" })).toHaveAccessibleDescription(
      "A depends_on B and B depends_on C imply A depends_on C",
    );
    await userEvent.type(screen.getByLabelText("Aliases"), "requires");
    await userEvent.click(screen.getByRole("button", { name: "Add attribute" }));
    await userEvent.type(screen.getByLabelText("Attribute 1 name"), "reason");
    await choose("Attribute 1 type", "enum");
    await userEvent.type(screen.getByLabelText("Attribute 1 values"), "build, runtime");
    await userEvent.click(screen.getByRole("checkbox", { name: "Required" }));
    await save();
    await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    expect(vi.mocked(registerOntologyTerm).mock.calls[0][1]).toMatchObject({
      kind: "relation_verb",
      name: "depends_on",
    });
    expect(sent()).toEqual({
      description: "",
      cardinality: "many",
      status: "accepted",
      transitive: true,
      inverse: "needed_by",
      direction: "item:change->item:issue",
      authority_class: "lead",
      from_types: ["item:change"],
      to_types: ["item:change", "item:issue"],
      attributes: [{ name: "reason", type: "enum", enum: ["build", "runtime"], required: true }],
      aliases: ["requires"],
    });
  });

  it("offers an attribute no aliases and no graph rules", async () => {
    open(term("attribute", "employer", { cardinality: "one" }));
    expect(screen.getByRole("dialog", { name: "Attribute employer" })).toBeInTheDocument();
    expect(screen.queryByLabelText("Aliases")).toBeNull();
    expect(screen.queryByRole("heading", { name: "Graph rules" })).toBeNull();
    expect(screen.queryByLabelText("Kind")).toBeNull();
    // The name of a term is fixed once registered.
    expect(screen.queryByLabelText("Name")).toBeNull();
  });

  it("counts the description, marks what agents read past 160, and refuses one past 4000", async () => {
    open(term("entity_type", "Customer"));
    const description = screen.getByLabelText("Description");
    expect(description).toHaveFocus();
    expect(description).toHaveAccessibleDescription(
      "Agents read the first 160 characters; put operational detail in Usage notes. 0 / 4000",
    );
    fireEvent.change(description, { target: { value: "a".repeat(161) } });
    expect(screen.getByText("161 / 4000 · agents read 160")).toBeInTheDocument();
    fireEvent.change(description, { target: { value: "a".repeat(4001) } });
    expect(description).toHaveAccessibleDescription(
      expect.stringContaining("At most 4000 characters; this one has 4001."),
    );
    const button = screen.getByRole("button", { name: "Save" });
    expect(button).toHaveAttribute("aria-disabled", "true");
    await save();
    expect(registerOntologyTerm).not.toHaveBeenCalled();
  });

  it("sends back a stored description past 4000 that the person left as it was", async () => {
    open(term("entity_type", "Customer", { description: "a".repeat(4100) }));
    await userEvent.type(screen.getByLabelText("Usage notes"), "x");
    await save();
    await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    expect(sent()).toMatchObject({ description: "a".repeat(4100), usage_notes: "x" });
  });

  // Fails if the counter speaks at every keystroke, or never.
  it("announces the notes counter only at 50 left, 10 left and the limit", async () => {
    open(term("entity_type", "Customer"));
    const notes = screen.getByLabelText("Usage notes");
    const region = must(
      screen.getByRole("dialog").querySelector('.sr-only[aria-live="polite"]'),
      "the notes counter's live region",
    );
    const said = async (n: number, words: string) => {
      fireEvent.change(notes, { target: { value: "a".repeat(n) } });
      expect(screen.getByText(`${n} / 300`)).toBeInTheDocument();
      await waitFor(() => expect(region).toHaveTextContent(words));
    };
    await said(200, "");
    await act(() => new Promise((r) => setTimeout(r, 600)));
    expect(region).toHaveTextContent("");
    await said(250, "50 characters left");
    await said(290, "10 characters left");
    await said(300, "At the limit");
  });

  it("sends every alias when one is added to an entity type with stored aliases", async () => {
    open(term("entity_type", "Customer", { aliases: ["client"], description: "A paying account." }));
    const aliases = screen.getByLabelText("Aliases");
    expect(aliases).toHaveValue("client");
    await userEvent.type(aliases, ", buyer");
    await save();
    await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    expect(sent()).toEqual({
      description: "A paying account.",
      cardinality: "",
      status: "accepted",
      aliases: ["client", "buyer"],
    });
  });

  it("names the alias another term holds, on the Aliases field, and refuses more than 16 before a save", async () => {
    vi.mocked(registerOntologyTerm).mockRejectedValueOnce(
      refused({ reason: "alias_taken", field: "aliases[1]", other: "Vendor", other_kind: "entity_type" }),
    );
    const vendor = term("entity_type", "Vendor", { aliases: ["supplier"] });
    const { onClose } = open(term("entity_type", "Customer"), [vendor]);
    const aliases = screen.getByLabelText("Aliases");
    await userEvent.type(aliases, "client, Supplier");
    await save();
    await waitFor(() =>
      expect(aliases).toHaveAccessibleDescription(
        expect.stringContaining("Supplier is already an alias of entity type Vendor."),
      ),
    );
    expect(onClose).not.toHaveBeenCalled();
    vi.mocked(registerOntologyTerm).mockClear();
    fireEvent.change(aliases, { target: { value: Array.from({ length: 17 }, (_, i) => `a${i}`).join(", ") } });
    await save();
    expect(aliases).toHaveAccessibleDescription(expect.stringContaining("At most 16 aliases."));
    expect(aliases).toHaveFocus();
    expect(registerOntologyTerm).not.toHaveBeenCalled();
  });

  // Fails if a refusal on a field leaves the focus on Save, where nothing reads its words.
  it.each([
    [
      "Aliases",
      () => screen.getByLabelText("Aliases"),
      { reason: "alias_taken", field: "aliases[0]", other: "Vendor", other_kind: "entity_type" },
      "Supplier is already an alias of entity type Vendor.",
    ],
    [
      "Description",
      () => screen.getByLabelText("Description"),
      { reason: "description_too_long", count: 4001 },
      "At most 4000 characters; this one has 4001.",
    ],
    [
      "Code ref 1",
      () => refField(1),
      { reason: "ref_path_missing", index: 1, repo: "acme/app", path: "src/f0.py", head: "3f2a9c1e0b7d" },
      "src/f0.py is not in acme/app at 3f2a9c1e0b7d.",
    ],
    [
      "Add code ref",
      () => screen.getByRole("button", { name: "Add code ref" }),
      { reason: "code_refs_max", count: 9, hidden: 0 },
      "At most 8 code refs.",
    ],
  ])("moves the focus to %s, described by the words, when the server refuses it", async (_, control, detail, words) => {
    vi.mocked(registerOntologyTerm).mockRejectedValueOnce(refused(detail));
    const vendor = term("entity_type", "Vendor", { aliases: ["supplier"] });
    open(
      term("entity_type", "Customer", {
        code_refs: ["acme/app:src/f0.py"],
        code_refs_declared: ["0a1b2c3d4e:src/f0.py"],
      }),
      [vendor],
    );
    await userEvent.type(screen.getByLabelText("Aliases"), "Supplier");
    await save();
    await waitFor(() => expect(control()).toHaveFocus());
    expect(control()).toHaveAccessibleDescription(expect.stringContaining(words));
  });

  it("says an older server cannot store an entity type's aliases", async () => {
    vi.mocked(registerOntologyTerm).mockRejectedValueOnce(refused({ reason: "relation_fields_on_kind" }));
    open(term("entity_type", "Customer"));
    await userEvent.type(screen.getByLabelText("Aliases"), "client");
    await save();
    await waitFor(() =>
      expect(screen.getByLabelText("Aliases")).toHaveAccessibleDescription(
        expect.stringContaining("This server cannot store an entity type's aliases yet; try again after the upgrade."),
      ),
    );
  });

  it("keeps a pending term pending when its notes change, and sends a status picked", async () => {
    open(term("relation_verb", "works_at", { status: "pending", cardinality: "one" }));
    expect(screen.getByLabelText("Status")).toHaveTextContent("Pending");
    await userEvent.type(screen.getByLabelText("Usage notes"), "From HR.");
    await save();
    await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    expect(sent()).toEqual({ description: "", cardinality: "one", status: "pending", usage_notes: "From HR." });
    cleanup();
    vi.mocked(registerOntologyTerm).mockClear();
    open(term("relation_verb", "works_at", { status: "pending", cardinality: "one" }));
    await choose("Status", "Accepted");
    await save();
    await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    expect(sent()).toEqual({ description: "", cardinality: "one", status: "accepted" });
  });

  it.each([
    [false, "Retired"],
    [true, "Rejected"],
  ])("keeps a tombstoned term tombstoned when its notes change (rejected: %s)", async (rejected, word) => {
    open(term("entity_type", "Old", { status: "tombstoned", rejected }));
    expect(screen.getByLabelText("Status")).toHaveTextContent(word);
    await userEvent.type(screen.getByLabelText("Usage notes"), "Gone.");
    await save();
    await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    expect(sent()).toMatchObject({ status: "tombstoned", usage_notes: "Gone." });
  });

  it("keeps the dialog open and reads the list again when the server ignored a field", async () => {
    vi.mocked(registerOntologyTerm).mockRejectedValueOnce(
      new NotAppliedError("namespace.register_ontology", ["usage_notes", "code_refs"], {
        labels: { usage_notes: "Usage notes", code_refs: "Code refs" },
      }),
    );
    const { onClose, onSaved } = open(term("entity_type", "Customer"));
    await userEvent.type(screen.getByLabelText("Usage notes"), "x");
    await save();
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Not applied by this server: Usage notes and Code refs. Try again after the upgrade.",
    );
    expect(onSaved).toHaveBeenCalledTimes(1);
    expect(onClose).not.toHaveBeenCalled();
  });

  // Fails if the name check holds the term a partial save of a new term stored against its
  // own name, which leaves the retry the not-applied line asks for unavailable.
  it("saves a new term again after the server ignored a field, its own name not taken", async () => {
    vi.mocked(registerOntologyTerm).mockRejectedValueOnce(
      new NotAppliedError("namespace.register_ontology", ["usage_notes"], { labels: { usage_notes: "Usage notes" } }),
    );
    const props = { onClose: vi.fn(), onSaved: vi.fn(), onOpenOther: vi.fn() };
    const { rerender } = render(<TermDialog scope={scope} entry={null} entries={[]} {...props} />);
    const name = screen.getByLabelText("Name");
    await userEvent.type(name, "Customer");
    await userEvent.type(screen.getByLabelText("Usage notes"), "Revenue is in cents.");
    await save();
    expect(await screen.findByRole("alert")).toHaveTextContent("Not applied by this server: Usage notes.");
    // The list read again and the server's fold now both hold the term that save stored.
    const stored = term("entity_type", "Customer");
    vi.mocked(listOntologyNames).mockResolvedValue([stored]);
    rerender(<TermDialog scope={scope} entry={null} entries={[stored]} {...props} />);
    const asked = vi.mocked(listOntologyNames).mock.calls.length;
    await userEvent.type(name, "s{Backspace}");
    await waitFor(() => expect(vi.mocked(listOntologyNames).mock.calls.length).toBeGreaterThan(asked));
    await act(() => new Promise((r) => setTimeout(r, 50)));
    expect(name).toHaveAccessibleDescription("");
    expect(screen.queryByRole("button", { name: "Open Customer" })).toBeNull();
    expect(screen.getByRole("button", { name: "Save" })).not.toHaveAttribute("aria-disabled");
    await save();
    await waitFor(() => expect(props.onClose).toHaveBeenCalledTimes(1));
    const [, again, changes] = vi.mocked(registerOntologyTerm).mock.calls[1];
    expect(again).toMatchObject({ kind: "entity_type", name: "Customer" });
    expect(changes).toMatchObject({ usage_notes: "Revenue is in cents." });
  });

  it("words an unfinished upgrade as the upgrade's line and sends once", async () => {
    vi.mocked(registerOntologyTerm).mockRejectedValueOnce(
      new ApiError({
        status: 503,
        code: "OVERLOADED",
        message: "Not every replica runs this version yet.",
        detail: { reason: "rollout_incomplete", retry_after_s: 30, retryable: true, category: "capacity" },
      }),
    );
    open(term("entity_type", "Customer"));
    await save();
    expect(await screen.findByRole("alert")).toHaveTextContent(ROLLOUT_LINE);
    expect(registerOntologyTerm).toHaveBeenCalledTimes(1);
  });

  describe("code refs", () => {
    const withRefs = (n: number, hidden = 0) =>
      term("entity_type", "Customer", {
        code_refs: Array.from({ length: n }, (_, i) => `acme/app:src/f${i}.py`),
        code_refs_declared: Array.from({ length: n }, (_, i) => `0a1b2c3d4e:src/f${i}.py`),
        code_refs_hidden: hidden,
      });

    it("sends a kept ref in its id form and a new one as typed", async () => {
      open(withRefs(1));
      expect(refField(1)).toHaveValue("acme/app:src/f0.py");
      await userEvent.click(screen.getByRole("button", { name: "Add code ref" }));
      expect(refField(2)).toHaveFocus();
      await userEvent.type(refField(2), "acme/app:src/billing.py#Invoice");
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).toMatchObject({ code_refs: ["0a1b2c3d4e:src/f0.py", "acme/app:src/billing.py#Invoice"] });
    });

    it("sends no refs when they are left as stored", async () => {
      open(withRefs(2));
      await userEvent.type(screen.getByLabelText("Usage notes"), "x");
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).not.toHaveProperty("code_refs");
    });

    it("moves the focus to the next ref, else the one before, else Add code ref, as refs are removed", async () => {
      open(withRefs(2));
      await userEvent.click(screen.getByRole("button", { name: "Remove code ref 1" }));
      expect(refField(1)).toHaveValue("acme/app:src/f1.py");
      expect(refField(1)).toHaveFocus();
      await userEvent.click(screen.getByRole("button", { name: "Remove code ref 1" }));
      expect(screen.getByRole("button", { name: "Add code ref" })).toHaveFocus();
    });

    it("asks for a blank ref to be written or removed, before a save", async () => {
      open(term("entity_type", "Customer"));
      await userEvent.click(screen.getByRole("button", { name: "Add code ref" }));
      await save();
      expect(refField(1)).toHaveAccessibleDescription("Write <repo>:<path>#<Symbol>, or remove this ref.");
      expect(refField(1)).toHaveFocus();
      expect(registerOntologyTerm).not.toHaveBeenCalled();
    });

    it.each([
      [{ reason: "ref_syntax", detail: "colon_in_path" }, "A path cannot hold ':'. Write <repo>:<path>#<Symbol>."],
      [
        { reason: "ref_repository_required", path: "src/a.py", readable: ["acme/app", "acme/web"] },
        "Name the repository: <owner/name>:src/a.py. You can read: acme/app, acme/web.",
      ],
      [
        { reason: "ref_repository_unknown", repo: "acme/gone" },
        "No repository acme/gone that you can read. Add it on the Repositories page, or ask an admin of its code namespace for viewer.",
      ],
      [
        {
          reason: "ref_repository_ambiguous",
          repo: "acme/app",
          n: 2,
          candidates: [
            { id: "repo:0a1b2c3d4e", remote: "github.com/acme/app" },
            { id: "repo:9f8e7d6c5b", remote: "gitlab.com/acme/app" },
          ],
        },
        "acme/app names 2 repositories you can read. Write one by id: repo:0a1b2c3d4e (github.com/acme/app), repo:9f8e7d6c5b (gitlab.com/acme/app).",
      ],
      [
        { reason: "ref_not_indexed", repo: "acme/app" },
        "acme/app is not indexed yet. It can be referenced once its first index finishes.",
      ],
      [
        { reason: "ref_path_missing", repo: "acme/app", path: "src/x.py", head: "3f2a9c1e0b7d" },
        "src/x.py is not in acme/app at 3f2a9c1e0b7d.",
      ],
      [
        { reason: "ref_symbol_missing", path: "src/x.py", symbol: "Foo", names: ["Bar", "Baz"] },
        "No Foo in src/x.py. It defines Bar, Baz.",
      ],
      [
        { reason: "ref_symbol_missing", repo: "acme/app", path: "src/x.py", symbol: "Foo", names: [] },
        "No Foo in src/x.py. The index holds no symbol in it; refer to the file alone: acme/app:src/x.py.",
      ],
      [
        { reason: "ref_symbol_ambiguous", symbol: "run", n: 2, names: ["A.run", "B.run"] },
        "run names 2 symbols here (A.run, B.run). Write the qualified name.",
      ],
    ])("words the refusal %o on the ref it names", async (detail, words) => {
      vi.mocked(registerOntologyTerm).mockRejectedValueOnce(refused({ ...detail, index: 2, text: "t" }));
      open(withRefs(1));
      await userEvent.click(screen.getByRole("button", { name: "Add code ref" }));
      await userEvent.type(refField(2), "acme/app:src/x.py");
      await save();
      await waitFor(() => expect(refField(2)).toHaveAccessibleDescription(words));
      expect(refField(1)).not.toHaveAccessibleDescription(words);
    });

    it.each([
      [0, "At most 8 code refs."],
      [2, "At most 8 code refs; 2 more are in repositories you cannot read."],
    ])("says how many refs a term holds when the server refuses more (%i hidden)", async (hidden, words) => {
      vi.mocked(registerOntologyTerm).mockRejectedValueOnce(refused({ reason: "code_refs_max", count: 9, hidden }));
      open(withRefs(1));
      await userEvent.click(screen.getByRole("button", { name: "Add code ref" }));
      await userEvent.type(refField(2), "acme/app:src/x.py");
      await save();
      expect(await screen.findByText(words)).toBeInTheDocument();
    });

    it.each([
      [8, 0, "At most 8 code refs."],
      [6, 2, "At most 8 code refs; 2 more are in repositories you cannot read."],
    ])("makes Add code ref unavailable at 8 refs (%i readable, %i hidden)", async (n, hidden, reason) => {
      open(withRefs(n, hidden));
      const add = screen.getByRole("button", { name: "Add code ref" });
      expect(add).toHaveAttribute("aria-disabled", "true");
      expect(add).toHaveAccessibleDescription(reason);
      await userEvent.click(screen.getByRole("button", { name: "Remove code ref 1" }));
      expect(screen.getByRole("button", { name: "Add code ref" })).not.toHaveAttribute("aria-disabled");
    });

    // Fails if the dialog offers ref fields for a term whose refs the listing could not all read.
    it("offers no ref change for a term a degraded listing hid refs of, and saves the rest", async () => {
      open({ ...withRefs(1, 2), code_refs_unread: true });
      expect(screen.getByText(/Code refs can't be changed now/)).toBeInTheDocument();
      expect(screen.queryByRole("combobox", { name: "Code ref 1" })).not.toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Add code ref" })).not.toBeInTheDocument();
      await userEvent.type(screen.getByLabelText("Usage notes"), "Billing owns it.");
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).toMatchObject({ usage_notes: "Billing owns it." });
      expect(sent()).not.toHaveProperty("code_refs");
    });

    /** `withRefs(n)` whose ref `i` (from 0) is in `state`, the others current. */
    const flagged = (n: number, i: number, state: Partial<OntologyRef>) => {
      const e = withRefs(n);
      const refs = e.code_refs.map(
        (shown, j): OntologyRef => ({
          ref: shown,
          declared: e.code_refs_declared[j],
          state: "current",
          now: "",
          change: "",
          commit: "3f2a9c1e0b7d55aa11bb22cc33dd44ee55ff6677",
          signature_before: "",
          signature_now: "",
          members_before: [],
          members_now: [],
          confirmed_by: "",
          confirmed_at: null,
          confirmed_note: "",
          ...(j === i ? state : {}),
        }),
      );
      return { ...e, refs, possibly_stale: true };
    };

    it("says on a changed ref's field that a save keeps its flag, until the ref is typed over", async () => {
      open(flagged(2, 0, { state: "changed", change: "signature" }));
      const words = "Changed · signature change. Saving keeps this flag; after saving, use Still accurate to clear it.";
      expect(refField(1)).toHaveAccessibleDescription(words);
      expect(refField(2)).not.toHaveAccessibleDescription(words);
      await userEvent.type(refField(1), "x");
      expect(screen.queryByText(words)).toBeNull();
    });

    it("moves a renamed ref to where its code is now, sent in its id form, the focus kept on its field", async () => {
      open(flagged(1, 0, { state: "renamed", now: "acme/app:src/bill.py#Bill" }));
      expect(refField(1)).toHaveAccessibleDescription("Renamed: its code is now acme/app:src/bill.py#Bill.");
      await userEvent.click(screen.getByRole("button", { name: "Use new location for code ref 1" }));
      expect(refField(1)).toHaveValue("acme/app:src/bill.py#Bill");
      expect(refField(1)).toHaveFocus();
      expect(screen.queryByRole("button", { name: "Use new location for code ref 1" })).toBeNull();
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).toMatchObject({ code_refs: ["0a1b2c3d4e:src/bill.py#Bill"] });
    });

    // Fails if a save is let through that the server refuses for the removed code: the
    // person is told which ref to fix before saving.
    it("holds Save while a ref's code was removed, until that ref is removed", async () => {
      open(flagged(2, 1, { state: "missing" }));
      const words = "Remove or replace code ref 2; its code was removed.";
      expect(refField(2)).toHaveAccessibleDescription(words);
      const button = screen.getByRole("button", { name: "Save" });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(words);
      await save();
      expect(registerOntologyTerm).not.toHaveBeenCalled();
      await userEvent.click(screen.getByRole("button", { name: "Remove code ref 2" }));
      expect(screen.getByRole("button", { name: "Save" })).not.toHaveAttribute("aria-disabled");
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).toMatchObject({ code_refs: ["0a1b2c3d4e:src/f0.py"] });
    });

    it("saves a term with a removed ref's code when its refs could not all be read, since none can change", async () => {
      open({ ...flagged(2, 1, { state: "missing" }), code_refs_unread: true });
      await userEvent.type(screen.getByLabelText("Usage notes"), "x");
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
    });

    it("says a save that leaves the term possibly stale how to clear it, and hands the term back", async () => {
      const stored = flagged(1, 0, { state: "changed", change: "members" });
      vi.mocked(registerOntologyTerm).mockResolvedValueOnce({ registered: true, entry: stored });
      const { onSaved } = open(stored);
      await userEvent.type(screen.getByLabelText("Usage notes"), "x");
      await save();
      await waitFor(() => expect(onSaved).toHaveBeenCalledExactlyOnceWith(stored));
      expect(toast).toHaveBeenCalledWith("Saved Customer. Still possibly stale: confirm it with Still accurate.", "ok");
    });

    it("suggests a repository, a path and a symbol, picked with the arrows and Enter", async () => {
      vi.mocked(refFiles).mockResolvedValue(["src/a.py", "src/b.py"]);
      vi.mocked(refSymbols).mockResolvedValue(["Run", "Reset", "Billing.run"]);
      const { onClose } = open(term("entity_type", "Customer"));
      await userEvent.click(screen.getByRole("button", { name: "Add code ref" }));
      const field = screen.getByRole("combobox", { name: "Code ref 1" });
      await userEvent.type(field, "acme");
      const repo = await screen.findByRole("option", { name: "acme/app:" });
      expect(field).toHaveAttribute("aria-expanded", "true");
      expect(field).toHaveAttribute("aria-activedescendant", repo.id);
      await userEvent.keyboard("{Enter}");
      expect(field).toHaveValue("acme/app:");
      expect(field).toHaveAttribute("aria-expanded", "false");

      await userEvent.type(field, "src/");
      await screen.findByRole("option", { name: "acme/app:src/b.py" });
      expect(refFiles).toHaveBeenLastCalledWith("acme", "code-app", "src/", expect.anything());
      await userEvent.keyboard("{ArrowDown}");
      expect(field).toHaveAttribute(
        "aria-activedescendant",
        screen.getByRole("option", { name: "acme/app:src/b.py" }).id,
      );
      await userEvent.keyboard("{ArrowUp}{ArrowDown}{Enter}");
      expect(field).toHaveValue("acme/app:src/b.py");

      await userEvent.type(field, "#r");
      await screen.findByRole("option", { name: "acme/app:src/b.py#Billing.run" });
      expect(refSymbols).toHaveBeenCalledWith("acme", "code-app", "src/b.py");
      // Escape closes the list and leaves the dialog open; a second Escape closes the dialog.
      await userEvent.keyboard("{Escape}");
      expect(screen.queryByRole("option")).toBeNull();
      expect(onClose).not.toHaveBeenCalled();
      await userEvent.keyboard("{Escape}");
      expect(onClose).toHaveBeenCalledTimes(1);
    });

    it("drops an answer older than the newest lookup", async () => {
      let answerOld: (paths: string[]) => void = () => undefined;
      vi.mocked(refFiles)
        .mockImplementationOnce(() => new Promise((resolve) => (answerOld = resolve)))
        .mockResolvedValueOnce(["src/new.py"]);
      open(term("entity_type", "Customer"));
      await userEvent.click(screen.getByRole("button", { name: "Add code ref" }));
      const field = screen.getByRole("combobox", { name: "Code ref 1" });
      await userEvent.type(field, "acme/app:s");
      await waitFor(() => expect(refFiles).toHaveBeenCalledTimes(1));
      await userEvent.type(field, "r");
      await screen.findByRole("option", { name: "acme/app:src/new.py" });
      await act(async () => answerOld(["src/old.py"]));
      expect(screen.queryByRole("option", { name: "acme/app:src/old.py" })).toBeNull();
      expect(screen.getByRole("option", { name: "acme/app:src/new.py" })).toBeInTheDocument();
    });

    // Fails if a lookup that finds nothing, or fails, marks the ref wrong: only the save checks.
    it("never marks a ref from a lookup", async () => {
      vi.mocked(refFiles).mockRejectedValue(new Error("down"));
      open(term("entity_type", "Customer"));
      await userEvent.click(screen.getByRole("button", { name: "Add code ref" }));
      const field = screen.getByRole("combobox", { name: "Code ref 1" });
      await userEvent.type(field, "acme/app:src/nothing.py");
      await waitFor(() => expect(refFiles).toHaveBeenCalled());
      await userEvent.tab();
      expect(field).not.toHaveAttribute("aria-invalid", "true");
      expect(field).toHaveAccessibleDescription("");
    });
  });

  describe("a new term's name", () => {
    it("refuses the exact name of a listed term of the kind, at any status, with a way to open it", async () => {
      const retired = term("entity_type", "customer", { status: "tombstoned" });
      const { onOpenOther } = open(null, [retired]);
      const name = screen.getByLabelText("Name");
      await userEvent.type(name, "customer");
      expect(name).toHaveAccessibleDescription("customer is already an entity type (Retired).");
      const save = screen.getByRole("button", { name: "Save" });
      expect(save).toHaveAttribute("aria-disabled", "true");
      expect(save).toHaveAccessibleDescription("Change the name, or open customer.");
      await userEvent.click(screen.getByRole("button", { name: "Open customer" }));
      expect(onOpenOther).toHaveBeenCalledWith(retired);
      await userEvent.type(name, "s");
      expect(screen.queryByRole("button", { name: "Open customer" })).toBeNull();
    });

    it("refuses a name the server folds as another term's name or alias, of any kind", async () => {
      vi.mocked(listOntologyNames).mockImplementation(async (_scope, [name]) =>
        name === "Customers"
          ? [term("entity_type", "customer")]
          : name === "Supplier"
            ? [term("entity_type", "Vendor", { aliases: ["supplier"], status: "pending" })]
            : [],
      );
      open(null);
      await choose("Kind", "Attribute");
      const name = screen.getByLabelText("Name");
      await userEvent.type(name, "Customers");
      await waitFor(() =>
        expect(name).toHaveAccessibleDescription(
          "Customers matches the same words as entity type customer (Accepted).",
        ),
      );
      expect(listOntologyNames).toHaveBeenLastCalledWith(scope, ["Customers"], expect.anything());
      await userEvent.clear(name);
      await userEvent.type(name, "Supplier");
      await waitFor(() =>
        expect(name).toHaveAccessibleDescription("Supplier is an alias of entity type Vendor (Pending)."),
      );
      expect(screen.getByRole("button", { name: "Open Vendor" })).toBeInTheDocument();
    });

    it.each([
      ["fails", () => Promise.reject(new Error("down"))],
      ["is not applied", () => Promise.reject(new NotAppliedError("namespace.list_ontology", ["names"]))],
    ])("says nothing of the name when the check %s", async (_, answer) => {
      vi.mocked(listOntologyNames).mockImplementation(answer);
      open(null);
      await userEvent.type(screen.getByLabelText("Name"), "Customers");
      await waitFor(() => expect(listOntologyNames).toHaveBeenCalled());
      await act(() => new Promise((r) => setTimeout(r, 50)));
      expect(screen.getByLabelText("Name")).toHaveAccessibleDescription("");
      expect(screen.getByRole("button", { name: "Save" })).not.toHaveAttribute("aria-disabled");
    });

    it("shows the server's refusal of the name on the name", async () => {
      vi.mocked(registerOntologyTerm).mockRejectedValueOnce(
        refused({ reason: "name_taken", field: "name", other: "customer", other_kind: "entity_type" }),
      );
      open(null);
      await userEvent.type(screen.getByLabelText("Name"), "Customers");
      await save();
      await waitFor(() =>
        expect(screen.getByLabelText("Name")).toHaveAccessibleDescription(
          "Customers matches the same words as entity type customer (Accepted).",
        ),
      );
      expect(screen.getByLabelText("Name")).toHaveFocus();
    });
  });

  describe("relations", () => {
    it("says a changed field makes the namespace's copy of a seed relation, and sends that field", async () => {
      open(seedFixes);
      const dialog = screen.getByRole("dialog", { name: "Relation fixes" });
      expect(dialog).toHaveTextContent("makes a namespace copy of this seed relation.");
      expect(within(dialog).getByLabelText("Inverse")).toHaveValue("fixed_by");
      // A seed relation already follows the seed.
      expect(within(dialog).queryByRole("button", { name: "Follow the seed" })).toBeNull();
      await userEvent.type(within(dialog).getByLabelText("Aliases"), "resolves");
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).toEqual({
        description: "A change that fixes an issue.",
        cardinality: "",
        status: "accepted",
        aliases: ["resolves"],
      });
    });

    it("sends no relation field for a description edit, so an entry that follows the seed keeps following it", async () => {
      open({ ...seedFixes, origin: "namespace" });
      const description = screen.getByLabelText("Description");
      await userEvent.clear(description);
      await userEvent.type(description, "Ours.");
      await save();
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).toEqual({ description: "Ours.", cardinality: "", status: "accepted" });
    });

    it("follows the seed again by sending the relation fields at their defaults", async () => {
      const { onClose } = open({
        ...seedFixes,
        origin: "namespace",
        inverse: "fixed_in",
        authority_class: "strong",
        aliases: ["resolves"],
        cardinality: "one",
      });
      await userEvent.click(screen.getByRole("button", { name: "Follow the seed" }));
      expect(confirmAction).toHaveBeenCalledWith(
        expect.objectContaining({ confirmLabel: "Follow the seed", message: expect.stringContaining("fixes") }),
      );
      await waitFor(() => expect(registerOntologyTerm).toHaveBeenCalledTimes(1));
      expect(sent()).toEqual({
        ...RELATION_DEFAULTS,
        description: "A change that fixes an issue.",
        cardinality: "one",
        status: "accepted",
      });
      expect(onClose).toHaveBeenCalledTimes(1);
    });

    it("offers no follow-the-seed for a namespace relation of its own name", () => {
      open({ ...seedFixes, name: "supersedes", origin: "namespace" });
      expect(screen.queryByRole("button", { name: "Follow the seed" })).toBeNull();
    });
  });

  it("has no axe violations, adding a term or editing a relation with refs and an attribute", async () => {
    open(null);
    expect(await axeViolations(screen.getByRole("dialog", { name: "Add term" }))).toEqual([]);
    cleanup();
    open({
      ...seedFixes,
      origin: "namespace",
      code_refs: ["acme/app:src/fix.py#Fix"],
      code_refs_declared: ["0a1b2c3d4e:src/fix.py#Fix"],
      attributes: [{ name: "reason", type: "enum", enum: ["manual"], required: false }],
    });
    const dialog = screen.getByRole("dialog", { name: "Relation fixes" });
    expect(within(dialog).getByLabelText("Attribute 1 values")).toHaveValue("manual");
    expect(await axeViolations(dialog)).toEqual([]);
  });
});
