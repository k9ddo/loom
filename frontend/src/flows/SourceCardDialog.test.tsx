// The Edit card dialog: a refusal shown under the server's words with its findings, and
// nothing saved; only the changed fields sent, in one request; the examples checked as a
// JSON list; the archive saved with the card; the item rows from the card's own items,
// paged and filtered, each filled from the stored card, with a tag input on a taggable
// item alone; advice shown before the dialog closes; and a server a release behind that
// ignores a field named, with the draft kept.
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { CatalogItem } from "../api/catalog";
import * as catalog from "../api/catalog";
import * as api from "../api/knowledgeSources";
import { ApiError } from "../lib/errors";
import type { KnowledgeSourceDetail } from "../lib/knowledgeSources";
import { axeViolations } from "../test/axe";
import { cleanup, fireEvent, render, screen, waitFor, within } from "../test/rtl";
import { ITEM_PAGE, SourceCardDialog } from "./SourceCardDialog";

vi.mock("../api/knowledgeSources", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/knowledgeSources")>()),
  inspectKnowledgeSource: vi.fn(),
  updateKnowledgeSource: vi.fn(),
}));
vi.mock("../api/catalog", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/catalog")>()),
  readSourceItems: vi.fn(),
}));

const WAIT = { timeout: 5000 };
const SENTENCE = 'description: agent_phrase ("agents must"); a description says what the source holds';
const channel = (n: number): CatalogItem => ({
  key: `channel:C${String(n).padStart(3, "0")}`,
  name: `chan-${String(n).padStart(3, "0")}`,
  visibility: "full",
  follow_state: "ok",
  confirmation: "confirmed",
  listing_state: "",
  description: null,
  tags: [],
  documents: 1,
  oldest_at: null,
  newest_at: null,
  content_state: "current",
});
// A follow-mode chat source: inspect lists its one follow item, no channel; the catalogue's
// one-source read lists its 120 confirmed channels (a waiting one is no item).
const DETAIL: KnowledgeSourceDetail = {
  name: "chat",
  kind: "slack",
  credential_mode: "shared",
  access: "namespace",
  config: { items: [{ type: "follow" }] },
  created_by: "alice",
  created_at: "",
  sync: {
    requested_at: "",
    last_synced_at: "",
    status: "ok",
    documents_seen: 0,
    changed: 0,
    removed: 0,
    unconverted: 0,
    unconverted_reasons: {},
    skipped: 0,
    error: "",
  },
  documents: [],
  card: {
    description: "Holds the support channels since 2024; dates are message dates.",
    tags: ["team:support"],
    authority: "unrated",
    examples: [],
    lifecycle: null,
    item_descriptions: { "channel:C002": "Escalations." },
    item_tags: { "channel:C002": ["topic:escalation"] },
  },
};
const ITEMS = [
  ...Array.from({ length: 120 }, (_, n) => channel(n + 1)),
  { ...channel(999), key: "page:42", name: "Wiki page" },
];

const sentChanges = () => vi.mocked(api.updateKnowledgeSource).mock.calls.map((c) => c[2]);
const onClose = vi.fn();
const onSaved = vi.fn();

async function open() {
  const view = render(
    <SourceCardDialog
      org="acme"
      namespace="team"
      name="chat"
      siblings={["chat", "handbook"]}
      onSaved={onSaved}
      onClose={onClose}
    />,
  );
  const dialog = await screen.findByRole("dialog", { name: "Edit card: chat" }, WAIT);
  await within(dialog).findByLabelText("Description", {}, WAIT);
  return { dialog, view };
}
const save = () => userEvent.click(screen.getByRole("button", { name: "Save" }));

beforeEach(() => {
  vi.mocked(api.inspectKnowledgeSource).mockResolvedValue(DETAIL);
  vi.mocked(catalog.readSourceItems).mockResolvedValue({ items: ITEMS, cut: false });
  vi.mocked(api.updateKnowledgeSource).mockResolvedValue({ name: "chat", card: {} } as never);
});

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("SourceCardDialog", () => {
  // Fails when a refusal shows a sentence of the dialog's own, leaves out a finding's
  // field, detail or rule id, closes the dialog, or is sent twice.
  it("shows a refusal's sentence and each finding, and saves nothing", async () => {
    vi.mocked(api.updateKnowledgeSource).mockRejectedValue(
      new ApiError({
        status: 422,
        message: SENTENCE,
        detail: {
          reason: "description_lint",
          findings: [{ rule: "agent_phrase", action: "refuse", field: "description", detail: "agents must" }],
        },
      }),
    );
    const { dialog } = await open();
    fireEvent.change(within(dialog).getByLabelText("Description"), { target: { value: "Agents must call it first" } });
    await save();
    expect(await within(dialog).findByText(SENTENCE)).toBeInTheDocument();
    const finding = within(dialog).getByRole("list", { name: "Refusing findings" });
    expect(within(finding).getByText("description")).toBeInTheDocument();
    expect(within(finding).getByText("agents must")).toBeInTheDocument();
    expect(within(finding).getByText("agent_phrase")).toHaveClass("font-mono");
    expect(api.updateKnowledgeSource).toHaveBeenCalledTimes(1);
    expect(onClose).not.toHaveBeenCalled();
  });

  // Fails when a save sends a field that did not change.
  it("sends a changed authority grade alone", async () => {
    const { dialog } = await open();
    await userEvent.click(within(dialog).getByRole("radio", { name: "Primary" }));
    await save();
    await waitFor(() => expect(onClose).toHaveBeenCalled());
    expect(sentChanges()).toEqual([{ authority: "primary" }]);
  });

  // Fails when the examples are not sent as a list, or text that does not parse is sent or
  // shown without where it stops.
  it("checks the examples as a JSON list", async () => {
    const { dialog } = await open();
    const field = within(dialog).getByLabelText("Examples");
    fireEvent.change(field, { target: { value: '[\n  {"query": "Who is on call?"},\n  oops\n]' } });
    expect(within(dialog).getByText(/Examples are not valid JSON at line 3, column 3\./)).toBeInTheDocument();
    await save();
    expect(api.updateKnowledgeSource).not.toHaveBeenCalled();
    const two = [{ query: "Who is on call?" }, { query: "What broke last week?", fields: ["label"] }];
    fireEvent.change(field, { target: { value: JSON.stringify(two) } });
    await save();
    await waitFor(() => expect(sentChanges()).toEqual([{ examples: two }]));
  });

  // Fails when the archive does not save with the card's other fields in one request, or
  // its date's label is not the words the CLI and the search tooltip use.
  it("saves the archive with a description change in one request", async () => {
    const { dialog } = await open();
    fireEvent.change(within(dialog).getByLabelText("Archived on"), { target: { value: "2027-01-31" } });
    await userEvent.click(within(dialog).getByRole("button", { name: "Add handbook" }));
    fireEvent.change(within(dialog).getByLabelText("Description"), {
      target: { value: "Holds the support channels since 2024; dates are message dates; it stops at 2027." },
    });
    await save();
    await waitFor(() => expect(onClose).toHaveBeenCalled());
    expect(sentChanges()).toEqual([
      {
        description: "Holds the support channels since 2024; dates are message dates; it stops at 2027.",
        archived_on: "2027-01-31",
        preferred_sources: ["handbook"],
      },
    ]);
    expect(onSaved).toHaveBeenCalledTimes(1);
  });

  // Fails when the rows are not the card's served items in pages of 50, a row misses its
  // stored description or tags, the filter does not narrow them, a non-taggable item gets a
  // tag input, or an emptied description is not sent as '' for its key alone.
  it("lists the card's items in pages, each filled from the stored card", async () => {
    const { dialog, view } = await open();
    const rows = () => within(dialog).getAllByRole("textbox", { name: /^Description of / });
    await within(dialog).findByText(`Items 1–${ITEM_PAGE} of 121`, {}, WAIT);
    expect(rows()).toHaveLength(ITEM_PAGE);
    expect(within(dialog).getByRole("textbox", { name: "Description of chan-002" })).toHaveValue("Escalations.");
    expect(within(dialog).getByRole("textbox", { name: "Tags of chan-002" })).toHaveValue("topic:escalation");
    await userEvent.click(within(dialog).getByRole("button", { name: "Next" }));
    await userEvent.click(within(dialog).getByRole("button", { name: "Next" }));
    expect(within(dialog).getByText("Items 101–121 of 121")).toBeInTheDocument();
    expect(within(dialog).getByRole("textbox", { name: "Description of Wiki page" })).toBeInTheDocument();
    expect(within(dialog).queryByRole("textbox", { name: "Tags of Wiki page" })).toBeNull();
    fireEvent.change(within(dialog).getByLabelText("Filter items"), { target: { value: "chan-00" } });
    expect(rows()).toHaveLength(9);
    fireEvent.change(within(dialog).getByRole("textbox", { name: "Description of chan-002" }), {
      target: { value: "" },
    });
    await save();
    await waitFor(() => expect(sentChanges()).toEqual([{ item_descriptions: { "channel:C002": "" } }]));
    expect(await axeViolations(view.baseElement)).toEqual([]);
  });

  // Fails when a failed item read hides its request id, leaves the rows editable, or takes
  // the card's other fields with it.
  it("disables the items when their read fails, and the description still saves", async () => {
    vi.mocked(catalog.readSourceItems).mockRejectedValue(new ApiError({ status: 500, requestId: "req-items" }));
    const { dialog } = await open();
    expect(await within(dialog).findByText("request id req-items", {}, WAIT)).toBeInTheDocument();
    expect(within(dialog).queryByRole("textbox", { name: /^Description of / })).toBeNull();
    fireEvent.change(within(dialog).getByLabelText("Description"), { target: { value: "Holds support chats." } });
    await save();
    await waitFor(() => expect(sentChanges()).toEqual([{ description: "Holds support chats." }]));
  });

  // Fails when an advisory finding is not shown before the dialog closes, or shows as its
  // rule id alone.
  it("shows advice in words before closing", async () => {
    vi.mocked(api.updateKnowledgeSource).mockResolvedValue({
      name: "chat",
      card: { card_lint: [{ rule: "missing_limits", action: "advise", field: "description", detail: "" }] },
    } as never);
    const { dialog } = await open();
    fireEvent.change(within(dialog).getByLabelText("Description"), { target: { value: "Holds support chats." } });
    await save();
    expect(await within(dialog).findByText("Saved with 1 advisory finding.")).toBeInTheDocument();
    const advice = within(dialog).getByRole("list", { name: "Advisory findings" });
    expect(advice).toHaveTextContent("Does not say where it stops");
    expect(within(advice).getByText("missing_limits")).toHaveClass("font-mono");
    expect(onClose).not.toHaveBeenCalled();
  });

  // Fails when a field a server a release behind ignored is not named, another is, the
  // draft is dropped, or the dialog says it saved what it did not.
  it("names a field a server a release behind ignored, and keeps the draft", async () => {
    vi.mocked(api.updateKnowledgeSource).mockResolvedValue({
      name: "chat",
      card: {},
      ignored_args: ["authority"],
    } as never);
    const { dialog } = await open();
    fireEvent.change(within(dialog).getByLabelText("Description"), { target: { value: "Holds support chats." } });
    await userEvent.click(within(dialog).getByRole("radio", { name: "Primary" }));
    await save();
    expect(
      await within(dialog).findByText("Saved without the authority grade. Try again after the upgrade."),
    ).toBeInTheDocument();
    expect(dialog).not.toHaveTextContent(/the description|advisory/);
    expect(onClose).not.toHaveBeenCalled();
    expect(within(dialog).getByRole("radio", { name: "Primary" })).toBeChecked();
    // A save of the ignored field alone stored nothing.
    await save();
    expect(
      await within(dialog).findByText("Not applied by this server: the authority grade. Try again after the upgrade."),
    ).toBeInTheDocument();
    expect(sentChanges().at(-1)).toEqual({ authority: "primary" });
    expect(dialog).not.toHaveTextContent(/^Saved/);
  });
});
