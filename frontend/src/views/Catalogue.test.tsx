// The Library's Catalogue tab over a fake `fetch`: what a viewer and a namespace admin see
// of the same catalogue and what each read asks for, the empty state for each, the reads
// again on Refresh and after an Edit card dialog closes, a failed read with its request id,
// a server without the op, and every page read through `next.cursor`. The pages are the
// server-written answers of catalog.fixture.json.
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { KnowledgeCatalogOutput } from "../api/catalog";
import fixture from "../api/catalog.fixture.json";
import { axeViolations } from "../test/axe";
import { cleanup, render, screen, within } from "../test/rtl";
import { Catalogue, CATALOGUE_CUT, CATALOGUE_EMPTY_TITLE, LINT_ABSENT } from "./Catalogue";

// The dialog has its own tests: here it only has to open and close.
vi.mock("../flows/SourceCardDialog", () => ({
  SourceCardDialog: ({ name, onClose }: { name: string; onClose: () => void }) => (
    <div role="dialog" aria-label={`Edit card: ${name}`}>
      <button type="button" onClick={onClose}>
        Close
      </button>
    </div>
  ),
}));

const ADMIN: KnowledgeCatalogOutput = fixture.admin;
const VIEWER: KnowledgeCatalogOutput = fixture.viewer;
const EMPTY: KnowledgeCatalogOutput = { sources: [], repository_sets: [], pushed_sets: [], summary: [], next: null };
const WAIT = { timeout: 5000 };

// Each call's answer in order; the last answers every later call.
let answers: Array<() => Response>;
const fetchMock = vi.fn(async (path: string, _init: { body: string }) => {
  if (path !== "/v1/knowledge.catalog") throw new Error(`unexpected call: ${path}`);
  const next = (answers.length > 1 ? answers.shift() : answers[0]) ?? page(EMPTY);
  return next();
});
const page = (body: KnowledgeCatalogOutput) => () => Response.json(body);
/** The bodies sent, without the label the client puts on every call. */
const sent = () =>
  fetchMock.mock.calls.map(([, init]) => {
    const { consumer: _label, ...body } = JSON.parse(init.body) as Record<string, unknown>;
    return body;
  });

const onAbsent = vi.fn();
const show = (admin: boolean) =>
  render(
    <main>
      <Catalogue org="acme" namespace="eng" admin={admin} onAbsent={onAbsent} />
    </main>,
  );

beforeEach(() => vi.stubGlobal("fetch", fetchMock));

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.unstubAllGlobals();
});

describe("the Catalogue tab", () => {
  // Fails when a viewer's tab shows an admin's spend, rate or lint, or asks for lint, or a
  // mirrored item the viewer may not read shows.
  it("shows a viewer the cards without spend, rate or lint", async () => {
    answers = [page(VIEWER)];
    const { baseElement } = show(false);
    expect(await screen.findByRole("region", { name: "runbooks" }, WAIT)).toBeInTheDocument();
    expect(screen.queryByText(/Last 30 days/)).toBeNull();
    expect(screen.queryByText(/^Rate:/)).toBeNull();
    expect(screen.queryByRole("list", { name: "Lint findings" })).toBeNull();
    expect(screen.queryByText("p", { exact: true })).toBeNull();
    expect(screen.queryByRole("button", { name: "Edit card…" })).toBeNull();
    expect(sent()).toEqual([{ org: "acme", namespace: "eng", lint: false }]);
    expect(await axeViolations(baseElement)).toEqual([]);
  });

  // Fails when an admin's tab leaves out the spend, rate or lint the answer carries, or
  // does not ask for lint.
  it("shows an admin the spend, rate and lint the answer carries", async () => {
    answers = [page(ADMIN)];
    const { baseElement } = show(true);
    const card = await screen.findByRole("region", { name: "runbooks" }, WAIT);
    expect(within(card).getByText(/Last 30 days: \$0\.42 embedding/)).toBeInTheDocument();
    expect(within(card).getByText(/^Rate:/)).toBeInTheDocument();
    expect(within(card).getByRole("list", { name: "Lint findings" })).toHaveTextContent("missing_limits");
    expect(within(card).getByRole("button", { name: "Edit card…" })).toBeInTheDocument();
    expect(screen.getByText("p", { exact: true })).toBeInTheDocument();
    expect(sent()).toEqual([{ org: "acme", namespace: "eng", lint: true }]);
    expect(screen.queryByText(LINT_ABSENT)).toBeNull();
    expect(await axeViolations(baseElement)).toEqual([]);
  });

  // Fails when the empty state does not name the op in code, or tells a viewer to use a
  // tab their role cannot add from.
  it.each([
    [true, "Add one from the Sources tab, or call knowledge.source.add."],
    [false, "A namespace admin adds sources with knowledge.source.add."],
  ])("says how a source is added when there is none (admin %s)", async (admin, line) => {
    answers = [page(EMPTY)];
    show(admin);
    expect(await screen.findByText(CATALOGUE_EMPTY_TITLE, {}, WAIT)).toBeInTheDocument();
    const op = screen.getByText("knowledge.source.add");
    expect(op.tagName).toBe("CODE");
    expect(op.parentElement).toHaveTextContent(line);
  });

  // Fails when Refresh, or a closed Edit card dialog, does not read the catalogue again.
  it("reads again on Refresh and when the Edit card dialog closes", async () => {
    answers = [page(ADMIN)];
    const user = userEvent.setup();
    show(true);
    const card = await screen.findByRole("region", { name: "runbooks" }, WAIT);
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(2));
    await user.click(within(card).getByRole("button", { name: "Edit card…" }));
    const dialog = await screen.findByRole("dialog", { name: "Edit card: runbooks" }, WAIT);
    await user.click(within(dialog).getByRole("button", { name: "Close" }));
    await vi.waitFor(() => expect(fetchMock).toHaveBeenCalledTimes(3));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  // Fails when a failed read hides its request id or shows an empty catalogue.
  it("shows a failed read with its request id", async () => {
    answers = [() => Response.json({ detail: "boom" }, { status: 500, headers: { "X-Request-Id": "req-123" } })];
    show(true);
    expect(await screen.findByText(/req-123/, {}, WAIT)).toBeInTheDocument();
    expect(screen.queryByText(CATALOGUE_EMPTY_TITLE)).toBeNull();
    expect(onAbsent).not.toHaveBeenCalled();
  });

  // Fails when a server without the op shows an error in place of dropping the tab.
  it("calls onAbsent for a server without the op", async () => {
    answers = [() => Response.json({ detail: { code: "UNKNOWN_OP" } }, { status: 404 })];
    show(false);
    await vi.waitFor(() => expect(onAbsent).toHaveBeenCalledTimes(1));
    expect(screen.queryByRole("alert")).toBeNull();
  });

  // Fails when a cut answer's next page is not read with its cursor, or a card the second
  // page continues shows twice.
  it("reads every page through next.cursor", async () => {
    const header = {
      ...ADMIN.sources[0],
      continued: true,
      items: [{ ...ADMIN.sources[0].items[0], key: "folder:more", name: "More runbooks" }],
    };
    answers = [page({ ...ADMIN, next: { arguments: { cursor: "c2" } } }), page({ ...EMPTY, sources: [header] })];
    show(true);
    expect(await screen.findByText("More runbooks", {}, WAIT)).toBeInTheDocument();
    expect(screen.getAllByRole("region", { name: "runbooks" })).toHaveLength(1);
    expect(sent()).toEqual([
      { org: "acme", namespace: "eng", lint: true },
      { org: "acme", namespace: "eng", lint: true, cursor: "c2" },
    ]);
    expect(screen.queryByText(CATALOGUE_CUT, { exact: false })).toBeNull();
  });

  // Fails when an admin is not told that the server sent no lint, or a viewer is.
  it("says when the server ignored lint", async () => {
    answers = [page({ ...ADMIN, ignored_args: ["lint"] })];
    show(true);
    expect(await screen.findByText(LINT_ABSENT, {}, WAIT)).toBeInTheDocument();
    cleanup();
    answers = [page({ ...VIEWER, ignored_args: ["lint"] })];
    show(false);
    expect(await screen.findByRole("region", { name: "runbooks" }, WAIT)).toBeInTheDocument();
    expect(screen.queryByText(LINT_ABSENT)).toBeNull();
  });
});
